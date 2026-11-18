import type { CapturedBody, ErrorRecord, NetworkRecord, VitalRecord } from "./wire.gen.ts";

// Port of crates/turmeric-protocol/src/redact.rs. spec/redaction-vectors.json is
// the shared corpus. Rules run in the same order as the Rust reference, and
// every rule emits a `[REDACTED:<kind>]` token that no rule matches, so both
// functions are idempotent. Character classes are ASCII; the Rust reference's
// `\d` and `\b` are Unicode-aware, which the shared vectors do not exercise.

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
const DIGITS = /\d{9,}/g;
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

export function redactText(input: string): string {
  return redactEncodedEmails(
    redactOAuthParams(redactJsonOAuth(input), true).replace(EMAIL, "[REDACTED:email]"),
  )
    .replace(JWT, "[REDACTED:jwt]")
    .replace(CARD, redactIfCard)
    .replace(DIGITS, "[REDACTED:digits]");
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
  return redactText(redactOAuthParams(stripUserinfo(input), false));
}

// Works on text rather than a parsed URL: `new URL` refuses to clear userinfo
// from a URL with no host (`foo://u:p@/x`), and it rejects inputs that the
// text pass must still cover.
function stripUserinfo(input: string): string {
  const queryOrFragment = input.search(/[?#]/);
  const limit = queryOrFragment === -1 ? input.length : queryOrFragment;
  const prefix = input.slice(0, limit);

  let out = "";
  let copied = 0;
  let from = 0;
  for (let slashes = prefix.indexOf("//"); slashes !== -1; slashes = prefix.indexOf("//", from)) {
    const afterSlashes = slashes + 2;
    if (!opensAuthority(prefix, slashes)) {
      from = afterSlashes;
      continue;
    }
    const authorityEnd = findAuthorityEnd(prefix, afterSlashes);
    const authority = prefix.slice(afterSlashes, authorityEnd);
    const at = authority.lastIndexOf("@");
    if (at !== -1) {
      out += prefix.slice(copied, afterSlashes) + authority.slice(at + 1);
      copied = authorityEnd;
    }
    from = authorityEnd;
  }
  return out + prefix.slice(copied) + input.slice(limit);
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

function findAuthorityEnd(prefix: string, start: number): number {
  const end = prefix.slice(start).search(/[/\s]/);
  return end === -1 ? prefix.length : start + end;
}

// Replaces the value of each OAuth parameter in the query and fragment. A key
// may start the input, follow `?`, `&` or `#`, or in text mode follow
// whitespace, so `#/cb?code=…`, `next=/cb?code=…` and a form-encoded body are
// all covered. A value runs to the next `&` or `#`; in text mode it also ends
// at whitespace, so the rest of a message survives.
function redactOAuthParams(input: string, text: boolean): string {
  let out = "";
  let copied = 0;
  const redactAt = (keyStart: number): void => {
    if (keyStart < copied || keyStart >= input.length) {
      return;
    }
    let keyEnd = keyStart;
    while (keyEnd < input.length && !"=?&#".includes(input[keyEnd] ?? "") && !WHITESPACE.test(input[keyEnd] ?? "")) {
      keyEnd++;
    }
    if (input[keyEnd] !== "=" || !isOAuthParam(input.slice(keyStart, keyEnd))) {
      return;
    }
    const valueStart = keyEnd + 1;
    let valueEnd = valueStart;
    while (
      valueEnd < input.length &&
      input[valueEnd] !== "&" &&
      input[valueEnd] !== "#" &&
      !(text && WHITESPACE.test(input[valueEnd] ?? ""))
    ) {
      valueEnd++;
    }
    out += input.slice(copied, valueStart) + "[REDACTED:oauth]";
    copied = valueEnd;
  };
  redactAt(0);
  for (let i = 0; i < input.length; i++) {
    const c = input[i] ?? "";
    if (i < copied || !(c === "?" || c === "&" || c === "#" || (text && WHITESPACE.test(c)))) {
      continue;
    }
    redactAt(i + 1);
  }
  return out + input.slice(copied);
}
const WHITESPACE = /\s/;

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
// exact set above plus any name containing token, secret or session.
export function redactHeaders(headers: Record<string, string>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [name, value] of Object.entries(headers)) {
    const lower = name.toLowerCase();
    out[name] = DENIED_HEADERS[lower] === true || /token|secret|session/.test(lower)
      ? "[REDACTED:header]"
      : redactText(value);
  }
  return out;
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
