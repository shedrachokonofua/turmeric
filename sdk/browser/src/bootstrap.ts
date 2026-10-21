import type { TurmericOptions } from "./index.ts";

export interface InjectedConsent {
  analytics: boolean;
  replay: boolean;
  network: boolean;
}

export interface InjectedRemoteConfig {
  autocapture: boolean;
  flush_interval_ms: number;
  navigation: boolean;
  sample_rate: number;
  version: number;
}

export interface InjectedConfig {
  v: 1;
  token: string;
  session_id: string;
  distinct_id: string | null;
  user: string | null;
  ingest_url: string;
  renew_url: string;
  release: string | null;
  cookieless: boolean;
  consent: InjectedConsent;
  remote_config: InjectedRemoteConfig;
}

const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const TOKEN_REGEX = /^tmt1\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]{43}$/;

export function validateInjectedConfig(raw: unknown): InjectedConfig | null {
  if (typeof raw !== "object" || raw === null || Array.isArray(raw)) return null;
  const c = raw as Record<string, unknown>;

  if (c.v !== 1) return null;
  if (typeof c.token !== "string" || !TOKEN_REGEX.test(c.token)) return null;
  if (typeof c.session_id !== "string" || !UUID_REGEX.test(c.session_id)) return null;
  if (c.distinct_id !== null && (typeof c.distinct_id !== "string" || !UUID_REGEX.test(c.distinct_id))) return null;
  if (c.user !== null && typeof c.user !== "string") return null;
  if (typeof c.ingest_url !== "string") return null;
  if (c.renew_url !== "/_turmeric/renew") return null;
  if (c.release !== null && typeof c.release !== "string") return null;
  if (typeof c.cookieless !== "boolean") return null;

  if (typeof c.consent !== "object" || c.consent === null || Array.isArray(c.consent)) return null;
  const consent = c.consent as Record<string, unknown>;
  if (typeof consent.analytics !== "boolean") return null;
  if (typeof consent.replay !== "boolean") return null;
  if (typeof consent.network !== "boolean") return null;

  if (typeof c.remote_config !== "object" || c.remote_config === null || Array.isArray(c.remote_config)) return null;
  const rc = c.remote_config as Record<string, unknown>;
  if (typeof rc.autocapture !== "boolean") return null;
  if (typeof rc.flush_interval_ms !== "number" || !Number.isSafeInteger(rc.flush_interval_ms) || rc.flush_interval_ms < 100) return null;
  if (typeof rc.navigation !== "boolean") return null;
  if (typeof rc.sample_rate !== "number" || !Number.isFinite(rc.sample_rate) || rc.sample_rate < 0 || rc.sample_rate > 1) return null;
  if (typeof rc.version !== "number" || !Number.isSafeInteger(rc.version) || rc.version < 0 || rc.version > 4294967295) return null;

  return {
    v: 1,
    token: c.token,
    session_id: c.session_id,
    distinct_id: c.distinct_id,
    user: c.user,
    ingest_url: c.ingest_url,
    renew_url: c.renew_url,
    release: c.release,
    cookieless: c.cookieless,
    consent: {
      analytics: consent.analytics,
      replay: consent.replay,
      network: consent.network,
    },
    remote_config: {
      autocapture: rc.autocapture,
      flush_interval_ms: rc.flush_interval_ms,
      navigation: rc.navigation,
      sample_rate: rc.sample_rate,
      version: rc.version,
    },
  };
}

export function readInjectedConfig(doc?: Document): InjectedConfig | null {
  try {
    const d = doc ?? (typeof document !== "undefined" ? document : undefined);
    if (!d) return null;
    const script = d.getElementById("turmeric-config");
    if (!script || !script.textContent) return null;
    const dt = script.getAttribute("data-turmeric");
    if (dt !== null && dt !== "v1") return null;
    const parsed: unknown = JSON.parse(script.textContent);
    return validateInjectedConfig(parsed);
  } catch {
    return null;
  }
}

export function optionsFromInjected(injected: InjectedConfig): TurmericOptions {
  return {
    token: injected.token,
    sessionId: injected.session_id,
    renewUrl: injected.renew_url,
    ingestUrl: injected.ingest_url,
    release: injected.release ?? undefined,
    flushIntervalMs: injected.remote_config.flush_interval_ms,
    autocapture: injected.remote_config.autocapture,
    navigation: injected.remote_config.navigation,
    cookieless: injected.cookieless,
    sampleRate: injected.remote_config.sample_rate,
    distinctId: injected.distinct_id ?? undefined,
  };
}
