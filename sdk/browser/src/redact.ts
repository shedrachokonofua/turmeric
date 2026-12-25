import type { CapturedBody, ErrorRecord, NetworkRecord, VitalRecord } from "./wire.gen.ts";

// Port of crates/turmeric-protocol/src/redact.rs. spec/redaction-vectors.json is
// the shared corpus. Rules run in the same order as the Rust reference, and
// every rule emits a `[REDACTED:<kind>]` token that no rule matches, so both
// functions are idempotent. Card boundaries and card digits are ASCII; long
// digit runs are Unicode decimal digits, as in the Rust `\d` class.

const OAUTH_PARAMS: Record<string, number> = {
  code: 1,
  state: 1,
  access_token: 1,
  id_token: 1,
  refresh_token: 1,
  token: 1,
  client_secret: 1,
  password: 1,
  session_state: 1,
};

// Network bodies can contain 150 KB unbroken tokens. Do not retry the same
// address candidate at every character when it has no @ delimiter.
const EMAIL = /(?<![A-Za-z0-9._%+-])[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}/g;
const JWT = /eyJ[A-Za-z0-9_-]*\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+/g;
const CARD = /\b\d(?:[ \t-]*\d){12,18}\b/g;
const DIGITS = /\p{Nd}{9,}/gu;
const LABEL = /[A-Za-z0-9-]/, LETTER = /[A-Za-z]/;
const WS = " \t\n\r";
function byteAt(s: string, i: number): string {
  const h = s.slice(i + 1, i + 3);
  return s[i] === "%" && /^[0-9A-Fa-f]{2}$/.test(h) ? String.fromCharCode(parseInt(h, 16)) : "";
}
// True when the character at `at` is escaped by an odd run of backslashes.
function oddSlash(s: string, at: number): boolean {
  let n = 0;
  while (s[--at] === "\\") n++;
  return n % 2 === 1;
}
// Linear single-pass scan for `"key": "value"` pairs whose key is a credential
// parameter. Avoids O(N^2) regex backtracking on large bodies with escaped quotes.
function jsonStringEnd(s: string, start: number): number {
  for (let i = start + 1; i < s.length; i++) {
    const c = s[i];
    if (c === "\\") i++;
    else if (c === '"') return i;
  }
  return -1;
}
function redactJsonOAuth(s: string): string {
  let out = "", copied = 0, i = 0;
  while ((i = s.indexOf('"', i)) !== -1) {
    const end = jsonStringEnd(s, i);
    if (end < 0) break;
    let sep = end + 1;
    while (sep < s.length && WS.includes(s[sep]!)) sep++;
    if (s[sep] === ":") {
      let val = sep + 1;
      while (val < s.length && WS.includes(s[val]!)) val++;
      if (s[val] === '"') {
        const valEnd = jsonStringEnd(s, val);
        if (valEnd < 0) break;
        const key = s.slice(i, end + 1);
        let redact = false;
        try { redact = Object.hasOwn(OAUTH_PARAMS, JSON.parse(key)); } catch {}
        if (redact) {
          out += s.slice(copied, val) + '"[REDACTED:oauth]"';
          copied = valEnd + 1;
        }
        i = valEnd + 1;
        continue;
      }
    }
    i = end + 1;
  }
  return copied ? out + s.slice(copied) : s;
}

// The text floor: JSON credential fields, then the OAuth value spans, then the
// encoded-email walk before EMAIL (`%2F` ends a local part only while it is
// still encoded, and EMAIL's class accepts a raw `%` and would swallow it),
// then JWTs, cards and digit runs.
export function redactText(input: string): string {
  return textFloor(redactJsonOAuth(input));
}
// The text floor over a JSON-masked value: the OAuth value spans, then the
// text rules.
function textFloor(s: string): string {
  return applyTextRules(applyEdits(s, oauthEdits(s, true, isJson(s))));
}
function applyTextRules(s: string): string {
  return redactEncoded(s).replace(EMAIL, "[REDACTED:email]").replace(JWT, "[REDACTED:jwt]")
    .replace(CARD, (c) => luhn(c.replace(/\D/g, "")) ? "[REDACTED:card]" : c)
    .replace(DIGITS, "[REDACTED:digits]");
}

// A JSON value stops an OAuth value at an unescaped quote. A non-JSON URL does
// not: its value runs to `&` or `#`, so a space inside it stays covered. JSON
// credential fields are masked first, since the URL passes delete text that
// scan needs. The userinfo and OAuth spans are taken over the same masked
// value and applied as one union, so an embedded URL in a query keeps neither
// its credential nor its authority text. The text floor then redacts encoded
// emails, so URL, text and header values all reach the one encoded pass.
export function redactUrl(input: string): string {
  const masked = redactJsonOAuth(input);
  const json = isJson(masked);
  return applyTextRules(applyEdits(masked, oauthEdits(masked, false, json, userinfoEdits(masked, false, json))));
}

// `%40` is an encoded `@`, and a raw `@` whose domain contains an encoded byte
// is invisible to EMAIL too. The local part takes only escapes that decode to
// an address character, so an encoded delimiter such as `%2F` stays as written;
// a percent-encoded percent stays inside the local part unless it directly
// precedes the delimiter, where it ends it. The candidate scan visits each
// delimiter once, and the backward walk stops at the previous non-address
// character: a regex over the same class retries an unbroken run that never
// reaches the delimiter, which is quadratic on an opaque header. This is the
// only encoded-email pass: text, URL and header values all reach it through
// the text floor.
function redactEncoded(s: string): string {
  let out = "", copied = 0;
  const hit = /%40|@/g;
  for (let m; (m = hit.exec(s)); ) {
    const at = m.index;
    if (at < copied) continue;
    const enc = m[0] === "%40";
    let local = at;
    while (local > copied) {
      const b = local >= copied + 3 ? byteAt(s, local - 3) : "";
      if (!/^[A-Za-z0-9._%+-]$/.test(b || s[local - 1] || "") || (b === "%" && local === at)) break;
      local -= b ? 3 : 1;
    }
    let i = at + (enc ? 3 : 1), label = 0, dot = false, letters = true, end = -1;
    for (; i < s.length; ) {
      const b = byteAt(s, i);
      const c = b || s[i] || "";
      if (LABEL.test(c)) {
        if (!label) letters = true;
        label++;
        if (!LETTER.test(c)) letters = false;
        i += b ? 3 : 1;
        if (dot && label > 1 && letters) end = i;
        continue;
      }
      if (c !== ".") break;
      if (label) dot = true;
      label = 0;
      i += b ? 3 : 1;
    }
    if (end !== -1 && (enc || local < at || s.slice(at + 1, end).includes("%"))) {
      out += s.slice(copied, local) + "[REDACTED:email]";
      copied = end;
    }
  }
  return out + s.slice(copied);
}

// The userinfo spans work on text rather than a parsed URL: `new URL` refuses
// to clear userinfo from a URL with no host (`foo://u:p@/x`), and it rejects
// inputs that the text pass must still cover. Every embedded URL is scanned,
// so a URL inside a query parameter loses its credential too. The authority
// ends at `/`, `?` or whitespace. A header value scans the whole value and
// also ends at `#` or a quote, so a password containing `&` is covered. A JSON
// value ends at an unescaped quote, so a later field's `@` is not read as the
// end of the authority. Each span removes `user[:password]@` and keeps the
// host.
function userinfoEdits(s: string, header: boolean, json: boolean): Edit[] {
  const edits: Edit[] = [];
  let from = 0;
  for (let slashes = s.indexOf("//"); slashes !== -1; slashes = s.indexOf("//", from)) {
    if (!opens(s, slashes)) { from = slashes + 2; continue; }
    let end = slashes + 2;
    for (; end < s.length; end++) {
      const c = s[end] ?? "";
      if (c === "/" || c === "?" || c <= " " || (c === '"' && (header || json) && !(json && oddSlash(s, end))) || (c === "#" && header)) break;
    }
    const at = s.lastIndexOf("@", end - 1);
    if (at > slashes + 1) edits.push([slashes + 2, at + 1, false]);
    from = Math.max(end, slashes + 2);
  }
  return edits;
}
// `//` opens an authority at the start of the input or directly after a
// scheme. A scheme that is itself a path segment (`/p://y`) is path data.
function opens(s: string, slashes: number): boolean {
  if (!slashes) return true;
  if (s[slashes - 1] !== ":") return false;
  let i = slashes - 1;
  while (i && /[A-Za-z0-9+.-]/.test(s[i - 1] ?? "")) i--;
  return i < slashes - 1 && s[i - 1] !== "/";
}

// A complete JSON value. Only those are bounded at a quote, so a quote inside
// a raw URL stays.
function isJson(s: string): boolean {
  try { JSON.parse(s); return true; } catch { return false; }
}
// A JSON object field (`{"key":`) starting at the comma. A value followed by
// such a field ends before it, so a later field is not consumed; a raw URL
// value runs to `&` or `#` instead, so a comma and an object inside it stay
// covered.
const JSON_FIELD = /,[ \t\n\r]*\{[ \t\n\r]*"(?:[^"\\]|\\.)*"[ \t\n\r]*:/y;
function jsonField(s: string, at: number): boolean {
  JSON_FIELD.lastIndex = at;
  return JSON_FIELD.test(s);
}

// The OAuth value spans in the query and fragment. A key may start the input,
// follow `?`, `&` or `#`, or in text mode follow whitespace, so
// `#/cb?code=…`, `next=/cb?code=…` and a form-encoded body are all covered. A
// value runs to the next `&` or `#`, including spaces, raw quotes and a
// following object, so a non-JSON URL cannot leave part of the value exposed.
// In text mode it also ends at whitespace, so the rest of a message survives,
// and, like a JSON value, at a JSON object field (`{"key":`), so a later field
// is not consumed; inside a JSON value an unescaped `"` ends it too. An empty
// value is a span of zero width, so `code=&page=2` redacts the value and keeps
// the rest.
function oauthEdits(s: string, text: boolean, json: boolean, edits: Edit[] = []): Edit[] {
  let copied = 0;
  const atKey = (start: number): void => {
    if (start < copied || start >= s.length) return;
    let keyEnd = start;
    while (keyEnd < s.length && !"=?&# \t\n\r".includes(s[keyEnd] ?? "")) keyEnd++;
    if (s[keyEnd] !== "=" || !oauthName(s.slice(start, keyEnd))) return;
    const value = keyEnd + 1;
    let end = s.length;
    for (let at = value; at < s.length; ) {
      const c = s[at] ?? "";
      if (c === "&" || c === "#" || text && WS.includes(c) || json && c === '"' && !oddSlash(s, at)) { end = at; break; }
      if ((text || json) && jsonField(s, at)) { end = at; break; }
      at++;
    }
    edits.push([value, end, true]);
    copied = end;
  };
  atKey(0);
  const sep = text ? /[?&#\s]/g : /[?&#]/g;
  for (let m; (m = sep.exec(s)); ) if (m.index >= copied) atKey(m.index + 1);
  return edits;
}

// One replacement of `input.slice(start, end)`: the span is deleted, or
// replaced with `[REDACTED:oauth]` when `oauth` is set.
type Edit = [start: number, end: number, oauth: boolean];

// Applies the edits in start order, whatever order the scanners produced.
// Deletions remove userinfo; OAuth edits hide the value behind the token.
// Where an OAuth edit overlaps a deletion the token covers the whole union,
// so an OAuth-looking key inside a URL password cannot hide the userinfo from
// the strip and a password containing `&key=` cannot survive as authority
// text.
function applyEdits(input: string, edits: Edit[]): string {
  let out = "";
  let copied = 0;
  for (const [start, end, oauth] of edits.sort((a, b) => a[0] - b[0])) {
    if (end <= copied) continue;
    if (start > copied) out += input.slice(copied, start);
    if (oauth) out += "[REDACTED:oauth]";
    copied = end;
  }
  return out + input.slice(copied);
}
// Matches the decoded name, so `co%64e` is redacted as `code` is. A name that
// is not valid percent-encoding cannot decode to an OAuth name, so it stays as
// written.
function oauthName(raw: string): boolean {
  const plus = raw.replaceAll("+", " ");
  let key = plus;
  try { key = decodeURIComponent(plus); } catch { /* not valid encoding */ }
  return Object.hasOwn(OAUTH_PARAMS, key);
}
function luhn(digits: string): boolean {
  const n = digits.length;
  if (n < 13 || n > 19) return false;
  let sum = 0;
  for (let i = 0; i < n; i++) {
    let d = digits.charCodeAt(n - 1 - i) - 48;
    if (i % 2) { d *= 2; if (d > 9) d -= 9; }
    sum += d;
  }
  return sum % 10 === 0;
}


// The per-channel client redaction floor for diagnostic records (spec §17):
// applied where records enter delivery, so a producer cannot queue unredacted
// data even by accident. Free text and URLs run the shared text/URL rules;
// network headers additionally run the denylist, which cannot be overridden.

// Exact credential headers plus any name containing token, secret or session.
// Header names are lowercased before the test, so the pattern is case-neutral.
const DENIED_HEADERS = /^(?:authorization|cookie|set-cookie|proxy-authorization|x-api-key)$|token|secret|session/i;

// Replaces the value of every denied header with `[REDACTED:header]`, keeping
// the name so the reader can see the header was present. The denylist is the
// exact set above plus any name containing token, secret or session. Every
// other value masks its JSON credential fields first, then takes the userinfo
// and OAuth spans as one conservative union over that same masked value, the
// OAuth scan in quote mode so a later JSON field bounds it, so neither scan
// can delete the `@` or the `&key=` the other needs. The value then takes the
// text rules, including the linear percent-encoded email walk,
// so a header is redacted like the same string in a URL or body; the text
// floor's OAuth rescan keeps its whitespace bound and no quote bound unless
// the value is itself JSON.
export function redactHeaders(headers: Record<string, string>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [name, value] of Object.entries(headers)) {
    if (DENIED_HEADERS.test(name)) { out[name] = "[REDACTED:header]"; continue; }
    const masked = redactJsonOAuth(value);
    const json = isJson(masked);
    const unioned = applyEdits(masked, oauthEdits(masked, false, true, userinfoEdits(masked, true, json)));
    out[name] = textFloor(unioned);
  }
  return out;
}

const redactedBodyText = new WeakMap<CapturedBody, string>();

// Records that `captured.body` already passed the redaction floor so later
// stages skip re-scanning unchanged bodies. In-place mutations or replacement
// objects miss this entry and are redacted again.
export function markRedactedBody(captured: CapturedBody): CapturedBody {
  if (captured.body != null) redactedBodyText.set(captured, captured.body);
  return captured;
}

const textOr = (v: string | null | undefined) => v == null ? v : redactText(v);
const body = (b: CapturedBody | null | undefined): CapturedBody | null | undefined => {
  if (!b || b.body == null) return b;
  if (redactedBodyText.get(b) === b.body) return b;
  return markRedactedBody({ ...b, body: redactText(b.body) });
};

export function redactNetworkRecord(r: NetworkRecord): NetworkRecord {
  return { ...r, url: redactUrl(r.url), request_headers: redactHeaders(r.request_headers), response_headers: redactHeaders(r.response_headers), request_body: body(r.request_body), response_body: body(r.response_body) };
}

export function redactErrorRecord(r: ErrorRecord): ErrorRecord {
  return { ...r, message: redactText(r.message), args: r.args.map(redactText), url: redactUrl(r.url), stack: r.stack.map((f) => ({ ...f, url: redactUrl(f.url) })) };
}

export function redactVitalRecord(r: VitalRecord): VitalRecord {
  const a = r.attribution;
  return { ...r, ...(r.url !== undefined && { url: redactUrl(r.url) }), attribution: { ...a, ...(a.resource_url != null && { resource_url: redactUrl(a.resource_url) }), element: textOr(a.element), interaction_target: textOr(a.interaction_target), largest_shift_target: textOr(a.largest_shift_target) }, loaf_scripts: r.loaf_scripts.map((s) => ({ ...s, source_url: redactUrl(s.source_url) })) };
}
