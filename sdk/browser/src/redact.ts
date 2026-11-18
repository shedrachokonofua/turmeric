import type { CapturedBody, ErrorRecord, NetworkRecord, VitalRecord } from "./wire.gen.ts";

// Port of crates/turmeric-protocol/src/redact.rs. spec/redaction-vectors.json is
// the shared corpus. Rules run in the same order as the Rust reference, and
// every rule emits a `[REDACTED:<kind>]` token that no rule matches, so both
// functions are idempotent. Character classes and boundaries are ASCII, as in
// the Rust reference.

const OAUTH_PARAMS: Record<string, true> = {
  code: true,
  state: true,
  access_token: true,
  id_token: true,
  refresh_token: true,
  token: true,
  client_secret: true,
  password: true,
  session_state: true,
};

// Network bodies can contain 150 KB unbroken tokens. Do not retry the same
// address candidate at every character when it has no @ delimiter.
const EMAIL = /(?<![A-Za-z0-9._%+-])[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}/g;
const JWT = /eyJ[A-Za-z0-9_-]*\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+/g;
const CARD = /\b\d(?:[ \t-]*\d){12,18}\b/g;
const DIGITS = /\p{Nd}{9,}/gu;
const JSON_FIELD = /("(?:[^"\\]|\\.)*")(\s*:\s*)"(?:[^"\\]|\\.)*"/g;

function redactJsonOAuth(input: string): string {
  return input.replace(JSON_FIELD, (field: string, key: string, separator: string) => {
    try {
      return Object.hasOwn(OAUTH_PARAMS, JSON.parse(key))
        ? `${key}${separator}"[REDACTED:oauth]"`
        : field;
    } catch {
      return field;
    }
  });
}

const SCHEME_CHAR = /[A-Za-z0-9+.-]/;

// The text floor: OAuth parameter values, then emails, the percent-encoded
// email walk, JWTs, cards and digit runs. A JSON header value skips the OAuth
// pass only, because that scan has no quote bound and would consume the rest of
// the value.
function textFloor(input: string, oauth: boolean): string {
  const json = redactJsonOAuth(input);
  const text = oauth ? applyEdits(json, oauthValueEdits(json, true, false)) : json;
  return redactEncodedEmails(text.replace(EMAIL, "[REDACTED:email]"))
    .replace(JWT, "[REDACTED:jwt]")
    .replace(CARD, redactIfCard)
    .replace(DIGITS, "[REDACTED:digits]");
}

export function redactText(input: string): string {
  return textFloor(input, true);
}

// `%40` is an encoded `@`, which EMAIL cannot match, and urlencoded form
// bodies are captured as their encoded text. The local part takes only
// escapes that decode to an address character, so an encoded delimiter such
// as `%2F` stays as written and the body's structure is unchanged. A regex
// for this backtracks over every address character when no valid candidate
// follows, which stalls the capture path on a large body; each `%40` is
// instead walked once, so the pass is linear.
const ADDRESS_CHAR = /[A-Za-z0-9._+-]/;
const DOMAIN_CHAR = /[A-Za-z0-9.-]/;
const HEX_PAIR = /^[0-9A-Fa-f]{2}$/;
const TLD_CHAR = /[A-Za-z]/;

function redactEncodedEmails(input: string): string {
  let out = "";
  let copied = 0;
  let from = 0;
  for (let at = input.indexOf("%40", from); at !== -1; at = input.indexOf("%40", from)) {
    let start = at;
    while (start > from) {
      if (start - 3 >= from && input[start - 3] === "%" && HEX_PAIR.test(input.slice(start - 2, start))) {
        if (!ADDRESS_CHAR.test(String.fromCharCode(parseInt(input.slice(start - 2, start), 16)))) break;
        start -= 3;
        continue;
      }
      if (!ADDRESS_CHAR.test(input[start - 1]!)) break;
      start--;
    }
    const domainEnd = (() => {
      let end = at + 3;
      while (end < input.length && DOMAIN_CHAR.test(input[end]!)) end++;
      return end;
    })();
    // The regex backtracks from the domain run's end to the rightmost dot
    // with two or more letters after it; the match ends after those letters,
    // so a later digit or hyphen stays outside the replacement.
    let matchEnd = -1;
    for (let k = domainEnd - 1; k > at + 3 && matchEnd === -1; k--) {
      if (input[k] !== ".") continue;
      let letters = k + 1;
      while (letters < domainEnd && TLD_CHAR.test(input[letters]!)) letters++;
      if (letters - k - 1 >= 2) matchEnd = letters;
    }
    // The regex needs at least one local token before `%40`, and a token is
    // an address character or any `%xx` escape. The backward scan starts the
    // replacement at the first token that does not decode to an address
    // character, so a delimiter escape such as `%25` stays in place while the
    // `%40` and domain are still replaced, as the regex baseline did.
    const hasLocal =
      at > from &&
      ((at - 3 >= from && input[at - 3] === "%" && HEX_PAIR.test(input.slice(at - 2, at))) ||
        ADDRESS_CHAR.test(input[at - 1]!));
    if (!hasLocal || matchEnd === -1) {
      from = at + 3;
      continue;
    }
    out += input.slice(copied, start) + "[REDACTED:email]";
    copied = matchEnd;
    from = matchEnd;
  }
  return copied === 0 ? input : out + input.slice(copied);
}

export function redactUrl(input: string): string {
  const withoutUserinfo = applyEdits(input, userinfoEdits(input, false));
  return redactText(applyEdits(withoutUserinfo, oauthValueEdits(withoutUserinfo, false, false)));
}

// The userinfo edits work on text rather than a parsed URL: `new URL` refuses
// to clear userinfo from a URL with no host (`foo://u:p@/x`), and it rejects
// inputs that the text pass must still cover. For a header value the whole
// value is scanned, so a later URL is covered too, and the authority also ends
// at `?`, `#` or a quote, so the scan cannot read past a JSON or form-encoded
// field and take its text for userinfo. Each edit removes `user[:password]@`
// and keeps the host.
function userinfoEdits(input: string, header: boolean): Edit[] {
  const queryOrFragment = input.search(/[?#]/);
  const limit = header || queryOrFragment === -1 ? input.length : queryOrFragment;
  const prefix = input.slice(0, limit);

  const edits: Edit[] = [];
  let from = 0;
  for (let slashes = prefix.indexOf("//"); slashes !== -1; slashes = prefix.indexOf("//", from)) {
    const afterSlashes = slashes + 2;
    if (!opensAuthority(prefix, slashes)) {
      from = afterSlashes;
      continue;
    }
    const authorityEnd = findAuthorityEnd(prefix, afterSlashes, header);
    const authority = prefix.slice(afterSlashes, authorityEnd);
    const at = authority.lastIndexOf("@");
    if (at !== -1) {
      edits.push([afterSlashes, afterSlashes + at + 1, false]);
    }
    from = authorityEnd;
  }
  return edits;
}

// `//` opens an authority at the start of the input or directly after a
// scheme. A scheme that is itself a path segment (`/p://y`) is path data.
function opensAuthority(prefix: string, slashes: number): boolean {
  if (slashes === 0) {
    return true;
  }
  const colon = slashes - 1;
  if (prefix[colon] !== ":") {
    return false;
  }
  let schemeStart = colon;
  while (schemeStart > 0 && SCHEME_CHAR.test(prefix[schemeStart - 1] ?? "")) {
    schemeStart--;
  }
  const scheme = prefix.slice(schemeStart, colon);
  const beforeScheme = prefix.slice(0, schemeStart);
  return scheme !== "" && !beforeScheme.endsWith("/");
}

// The authority ends at `/` or whitespace. For a header value the whole value
// is scanned, so a later URL is covered too, and the authority also ends at
// `?`, `#` or a quote, so the scan cannot read past a JSON or form-encoded
// field and take its text for userinfo.
function findAuthorityEnd(prefix: string, start: number, header: boolean): number {
  const end = prefix.slice(start).search(header ? /[/?#"\s]/ : /[/\s]/);
  return end === -1 ? prefix.length : start + end;
}

// The OAuth value spans in the query and fragment. A key may start the input,
// follow `?`, `&` or `#`, or in text mode follow whitespace, so
// `#/cb?code=…`, `next=/cb?code=…` and a form-encoded body are all covered. A
// value runs to the next `&` or `#`; in text mode it also ends at whitespace,
// so the rest of a message survives. In quote mode it ends at an unescaped
// `"`, so a JSON field's closing quote bounds it and a later field is not
// consumed. `copied` skips the spans already found, so a key inside a
// replaced value is not rescanned.
function oauthValueEdits(input: string, text: boolean, quote: boolean): Edit[] {
  const edits: Edit[] = [];
  let copied = 0;
  const spanAt = (keyStart: number): Edit | null => {
    if (keyStart >= input.length) {
      return null;
    }
    let keyEnd = keyStart;
    while (keyEnd < input.length && !"=?&#".includes(input[keyEnd] ?? "") && !WHITESPACE.test(input[keyEnd] ?? "")) {
      keyEnd++;
    }
    if (input[keyEnd] !== "=" || !isOAuthParam(input.slice(keyStart, keyEnd))) {
      return null;
    }
    const start = keyEnd + 1;
    let end = start;
    while (
      end < input.length &&
      input[end] !== "&" &&
      input[end] !== "#" &&
      !(text && WHITESPACE.test(input[end] ?? "")) &&
      !(quote && input[end] === '"' && !escaped(input, end))
    ) {
      end++;
    }
    return [start, end, true];
  };
  const first = spanAt(0);
  if (first) {
    edits.push(first);
    copied = first[1];
  }
  for (let i = 0; i < input.length; i++) {
    const c = input[i] ?? "";
    if (i < copied || !(c === "?" || c === "&" || c === "#" || (text && WHITESPACE.test(c)))) {
      continue;
    }
    const edit = spanAt(i + 1);
    if (edit) {
      edits.push(edit);
      copied = edit[1];
    }
  }
  return edits;
}
const WHITESPACE = /\s/;

// One replacement of `input.slice(start, end)`: the span is deleted, or
// replaced with `[REDACTED:oauth]` when `oauth` is set.
type Edit = [start: number, end: number, oauth: boolean];

// Applies edits sorted by start. Deletions remove userinfo; OAuth edits hide the
// value behind the token. Where an OAuth edit overlaps a deletion, the token
// covers the surviving part, so the union hides both secrets.
function applyEdits(input: string, edits: Edit[]): string {
  let out = "";
  let copied = 0;
  for (const [start, end, oauth] of edits) {
    if (end <= copied) continue;
    out += input.slice(copied, Math.max(start, copied)) + (oauth ? "[REDACTED:oauth]" : "");
    copied = end;
  }
  return out + input.slice(copied);
}

// True when the character at `at` is escaped by an odd run of backslashes.
function escaped(input: string, at: number): boolean {
  let slashes = 0;
  while (input[--at] === "\\") slashes++;
  return slashes % 2 === 1;
}

// A value whose own delimiters match and whose first element is a JSON value.
// Only those end an OAuth value at a quote, so a quote inside a raw URL stays.
function isJson(input: string): boolean {
  const value = input.trim();
  if (value[0] === "{" && value.endsWith("}")) return /^\{\s*["}]/.test(value);
  if (value[0] === "[" && value.endsWith("]")) return /^\[\s*["{}[\]tfn\d-]/.test(value);
  return false;
}
// Matches the decoded name, so `co%64e` is redacted as `code` is. A name that
// is not valid percent-encoding cannot decode to an OAuth name, so it stays as
// written.
function isOAuthParam(rawKey: string): boolean {
  const plusAsSpace = rawKey.replaceAll("+", " ");
  let name: string;
  try {
    name = decodeURIComponent(plusAsSpace);
  } catch {
    name = plusAsSpace;
  }
  return Object.hasOwn(OAUTH_PARAMS, name);
}

// A candidate that fails the Luhn check is returned unchanged: the digit rule
// then decides whether its digit runs are redacted.
function redactIfCard(candidate: string): string {
  const digits = candidate.replace(/\D/g, "");
  return luhnValid(digits) ? "[REDACTED:card]" : candidate;
}

function luhnValid(digits: string): boolean {
  if (digits.length < 13 || digits.length > 19) {
    return false;
  }
  let sum = 0;
  for (let i = 0; i < digits.length; i++) {
    let digit = digits.charCodeAt(digits.length - 1 - i) - 48;
    if (i % 2 === 1) {
      digit *= 2;
      if (digit > 9) {
        digit -= 9;
      }
    }
    sum += digit;
  }
  return sum % 10 === 0;
}

// The per-channel client redaction floor for diagnostic records (spec §17):
// applied where records enter delivery, so a producer cannot queue unredacted
// data even by accident. Free text and URLs run the shared text/URL rules;
// network headers additionally run the denylist, which cannot be overridden.

const DENIED_HEADERS: Record<string, true> = {
  authorization: true,
  cookie: true,
  "set-cookie": true,
  "proxy-authorization": true,
  "x-api-key": true,
};

// Replaces the value of every denied header with `[REDACTED:header]`, keeping
// the name so a reader can see the header was present. The denylist is the
// exact set above plus any name containing token, secret or session. Every
// other value takes redactHeaderValue.
export function redactHeaders(headers: Record<string, string>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [name, value] of Object.entries(headers)) {
    const lower = name.toLowerCase();
    out[name] = DENIED_HEADERS[lower] === true || /token|secret|session/.test(lower)
      ? "[REDACTED:header]"
      : redactHeaderValue(value);
  }
  return out;
}

// The value pass for a header that is not denied. JSON credential fields are
// masked first, then the userinfo and OAuth scans are applied as one
// conservative union over that same masked value, so neither scan can delete
// the `@` or the `&key=` the other needs. The value then takes the text rules,
// including the linear percent-encoded email walk, so a header is redacted
// like the same string in a URL or body. A JSON value skips the text floor's
// OAuth rescan only: that scan has no quote bound and would consume the rest
// of the value.
function redactHeaderValue(value: string): string {
  const masked = redactJsonOAuth(value);
  const unioned = applyEdits(masked, headerEdits(masked));
  return isJson(unioned) ? textFloor(unioned, false) : redactText(unioned);
}

// The header floor's edits: the userinfo and OAuth scans both read the same
// masked value, and their sorted spans are applied together. Where they overlap
// the whole span becomes the OAuth token, so an OAuth-looking key inside a URL
// password cannot hide the userinfo from the strip (`https://alice:SECRET&code=`
// `OTHER@localhost/` keeps no fragment of the password) and a password that
// itself contains `&key=` cannot survive as authority text. Ambiguous text is
// over-redacted rather than leaked.
function headerEdits(masked: string): Edit[] {
  return [...userinfoEdits(masked, true), ...oauthValueEdits(masked, false, true)].sort(
    (a, b) => a[0] - b[0],
  );
}

function redactBody(body: CapturedBody | null | undefined): CapturedBody | null | undefined {
  if (body === null || body === undefined || body.body === null || body.body === undefined) {
    return body;
  }
  return { ...body, body: redactText(body.body) };
}

export function redactNetworkRecord(record: NetworkRecord): NetworkRecord {
  return {
    ...record,
    url: redactUrl(record.url),
    request_headers: redactHeaders(record.request_headers),
    response_headers: redactHeaders(record.response_headers),
    request_body: redactBody(record.request_body),
    response_body: redactBody(record.response_body),
  };
}

export function redactErrorRecord(record: ErrorRecord): ErrorRecord {
  return {
    ...record,
    message: redactText(record.message),
    args: record.args.map(redactText),
    url: redactUrl(record.url),
    stack: record.stack.map((frame) => ({ ...frame, url: redactUrl(frame.url) })),
  };
}

export function redactVitalRecord(record: VitalRecord): VitalRecord {
  return {
    ...record,
    attribution: {
      ...record.attribution,
      ...(record.attribution.resource_url !== null && record.attribution.resource_url !== undefined
        ? { resource_url: redactUrl(record.attribution.resource_url) }
        : {}),
      element: redactOptionalText(record.attribution.element),
      interaction_target: redactOptionalText(record.attribution.interaction_target),
      largest_shift_target: redactOptionalText(record.attribution.largest_shift_target),
    },
    loaf_scripts: record.loaf_scripts.map((script) => ({ ...script, source_url: redactUrl(script.source_url) })),
  };
}

function redactOptionalText(text: string | null | undefined): string | null | undefined {
  return text === null || text === undefined ? text : redactText(text);
}
