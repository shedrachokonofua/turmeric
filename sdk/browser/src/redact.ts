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

const EMAIL = /[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}/g;
const JWT = /eyJ[A-Za-z0-9_-]*\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+/g;
const CARD = /\b\d(?:[ \t-]*\d){12,18}\b/g;
const DIGITS = /\d{9,}/g;

const SCHEME_CHAR = /[A-Za-z0-9+.-]/;

export function redactText(input: string): string {
  return input
    .replace(EMAIL, "[REDACTED:email]")
    .replace(JWT, "[REDACTED:jwt]")
    .replace(CARD, redactIfCard)
    .replace(DIGITS, "[REDACTED:digits]");
}

export function redactUrl(input: string): string {
  return redactText(redactOAuthParams(stripUserinfo(input)));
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
// may follow `?`, `&` or `#`, so `#/cb?code=…` and `next=/cb?code=…` are both
// covered. A value runs to the next `&` or `#`, so a `?` inside a secret is
// part of the value.
function redactOAuthParams(input: string): string {
  let out = "";
  let copied = 0;
  for (let i = 0; i < input.length; i++) {
    const c = input[i];
    if (i < copied || (c !== "?" && c !== "&" && c !== "#")) {
      continue;
    }
    const keyStart = i + 1;
    let keyEnd = keyStart;
    while (keyEnd < input.length && !"=?&#".includes(input[keyEnd] ?? "")) {
      keyEnd++;
    }
    if (input[keyEnd] !== "=" || !isOAuthParam(input.slice(keyStart, keyEnd))) {
      continue;
    }
    const valueStart = keyEnd + 1;
    let valueEnd = valueStart;
    while (valueEnd < input.length && input[valueEnd] !== "&" && input[valueEnd] !== "#") {
      valueEnd++;
    }
    out += input.slice(copied, valueStart) + "[REDACTED:oauth]";
    copied = valueEnd;
  }
  return out + input.slice(copied);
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
