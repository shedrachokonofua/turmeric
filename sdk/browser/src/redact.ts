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
// A form-encoded `@` (`%40`). The URL path already handled this; bodies now
// match the Rust floor.

const JWT = /eyJ[A-Za-z0-9_-]*\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+/g;
// A card is a run of digits. The separators a form body puts between groups
// (space, tab, hyphen, `+`, `%20`) are decided by `redactCards`, not by this
// pattern: bun's matcher drops a counted repeat of a separator-digit pair
// once the digits around it grow, which both misses a real PAN and retries a
// long digit string once per split. The run is at least 13 digits, so a
// shorter group never reaches the card check.
const CARD = /\b\d{13,}\b/g;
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
  return redactCards(
    redactEncodedEmails(
      redactOAuthParams(redactJsonOAuth(input), true)
        .replace(EMAIL, "[REDACTED:email]")
        .replace(JWT, "[REDACTED:jwt]"),
    ),
  ).replace(DIGITS, "[REDACTED:digits]");
}

export function redactUrl(input: string): string {
  return redactText(redactEncodedEmails(redactOAuthParams(stripUserinfo(input), false)));
}

// `%40` is an encoded `@`. The marker is the only place a scan starts, so a
// body with no encoded `@` never tries the local part. The local part takes
// only escapes that decode to an address character, so an encoded delimiter
// such as `%2F` stays as written.
const ENCODED_EMAIL = /%40[A-Za-z0-9.-]+\.[A-Za-z]{2,}/g;

function redactEncodedEmails(input: string): string {
  let out = "";
  let cursor = 0;
  for (const match of input.matchAll(ENCODED_EMAIL)) {
    const offset = match.index ?? 0;
    const head = input.slice(cursor, offset);
    const tokens = head.match(/%[0-9A-Fa-f]{2}|[\s\S]/g) ?? [];
    let localStart = tokens.length;
    while (localStart > 0 && isAddressToken(tokens[localStart - 1]!)) {
      localStart--;
    }
    const kept = tokens.slice(0, localStart).join("");
    out += input.slice(cursor, offset - (head.length - kept.length)) + "[REDACTED:email]";
    cursor = offset + match[0].length;
  }
  return out + input.slice(cursor);
}

function isAddressToken(token: string): boolean {
  const decoded = token.length === 3 ? String.fromCharCode(parseInt(token.slice(1), 16)) : token;
  return /^[A-Za-z0-9._+-]$/.test(decoded);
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

// A card number may sit beside another digit group (an expiry, a CVV, a
// leading group, a second card) with a space, tab, hyphen, `+` or `%20`
// between them. Walk the text once, split it where anything else appears,
// and collect every Luhn-valid 13-19 digit window of whole runs. Adjacent
// windows that overlap are one number split by an earlier false prefix, so
// merge them and redact the union. `%20` is a separator, so its `2` and `0`
// are not digits. A group with no valid window is unchanged, and the digit
// rule still decides a consecutive run over 19 digits.
function redactCards(input: string): string {
  let out = "";
  let copied = 0;
  let index = 0;
  while (index < input.length) {
    if (input.startsWith("%20", index)) {
      index += 3;
      continue;
    }
    if (input.charCodeAt(index) < 48 || input.charCodeAt(index) > 57) {
      index += 1;
      continue;
    }
    const runs: Array<[number, number]> = [];
    let cursor = index;
    for (;;) {
      if (
        cursor >= input.length ||
        input.charCodeAt(cursor) < 48 ||
        input.charCodeAt(cursor) > 57
      ) {
        break;
      }
      const start = cursor;
      while (
        cursor < input.length &&
        input.charCodeAt(cursor) >= 48 &&
        input.charCodeAt(cursor) <= 57
      ) {
        cursor += 1;
      }
      runs.push([start, cursor - start]);
      let separated = false;
      while (cursor < input.length) {
        if (input.startsWith("%20", cursor)) {
          cursor += 3;
          separated = true;
        } else {
          const code = input.charCodeAt(cursor);
          if (code === 32 || code === 9 || code === 43 || code === 45) {
            cursor += 1;
            separated = true;
          } else {
            break;
          }
        }
      }
      if (!separated) {
        break;
      }
    }
    let digits = "";
    const runAt: number[] = [];
    for (const [start, length] of runs) {
      runAt.push(digits.length);
      digits += input.slice(start, start + length);
    }
    const windows: Array<[number, number]> = [];
    for (let first = 0; first < runs.length; first++) {
      const base = runAt[first]!;
      const ends: Array<[number, number]> = [];
      for (let offset = first; offset < runs.length; offset++) {
        const [start, length] = runs[offset]!;
        const total = runAt[offset]! + length - base;
        if (total > 19) {
          break;
        }
        if (total >= 13) {
          ends.push([start + length, total]);
        }
      }
      for (const [end, length] of ends) {
        if (luhnRange(digits, base, length)) {
          windows.push([runs[first]![0], end]);
        }
      }
    }
    const merged: Array<[number, number]> = [];
    for (const window of windows) {
      const last = merged[merged.length - 1];
      if (last && window[0] < last[1]) {
        last[1] = Math.max(last[1], window[1]);
      } else {
        merged.push(window);
      }
    }
    for (const [begin, end] of merged) {
      out += input.slice(copied, begin) + "[REDACTED:card]";
      copied = end;
    }
    index = cursor;
  }
  return out + input.slice(copied);
}

function luhnRange(digits: string, start: number, length: number): boolean {
  let sum = 0;
  for (let i = 0; i < length; i++) {
    let digit = digits.charCodeAt(start + length - 1 - i) - 48;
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
