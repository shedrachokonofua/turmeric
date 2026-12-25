import { createTokenBucket, type RateLimit, type TokenBucket } from "./capture.ts";
import { redactErrorRecord, redactNetworkRecord, redactVitalRecord } from "./redact.ts";
import { isSessionSampled } from "./sampling.ts";
import type { ErrorRecord, NetworkRecord, VitalRecord } from "./wire.gen.ts";

// Diagnostic records never pass through before_send: that callback sees Events
// only, and silently feeding it a NetworkRecord would corrupt caller data.
// Each channel gets its own typed callback with the same contract — return
// null to drop the record, return a record to replace it — called at the same
// position in the gate, after the redaction floor, so a callback rewrites
// already-redacted data.
export type BeforeSendNetwork = (record: NetworkRecord) => NetworkRecord | null;
export type BeforeSendError = (record: ErrorRecord) => ErrorRecord | null;
export type BeforeSendVital = (record: VitalRecord) => VitalRecord | null;

export interface DiagnosticsOptions {
  sampleRate?: number;
  // Read-only view of the current session for the sampling gate, so deciding
  // whether to drop never advances or mints a session.
  peekSessionId: () => string;
  rateLimit: RateLimit;
  clock: () => number;
  beforeSendNetwork?: BeforeSendNetwork;
  beforeSendErrors?: BeforeSendError;
  beforeSendVitals?: BeforeSendVital;
  pushNetwork: (record: NetworkRecord) => void;
  pushError: (record: ErrorRecord) => void;
  pushVital: (record: VitalRecord) => void;
}

export interface Diagnostics {
  enqueueNetwork(record: NetworkRecord): void;
  enqueueError(record: ErrorRecord): void;
  enqueueVital(record: VitalRecord): void;
  droppedByRateLimit(): number;
}

// Same order as the event gate in capture.ts: the rate cap runs first so a
// flood is cheap to discard, sampling drops before queueing so unsampled
// sessions mint no activity, and the per-channel redaction floor runs before
// the typed callback. Each channel has its own bucket, so a runaway network
// producer cannot eat the error budget.
export function createDiagnostics(opts: DiagnosticsOptions): Diagnostics {
  const networkBucket = createTokenBucket(opts.rateLimit, opts.clock);
  const errorBucket = createTokenBucket(opts.rateLimit, opts.clock);
  const vitalBucket = createTokenBucket(opts.rateLimit, opts.clock);
  let dropped = 0;

  function admitted(bucket: TokenBucket): boolean {
    if (bucket.take()) {
      return true;
    }
    dropped += 1;
    return false;
  }

  function sampled(): boolean {
    return opts.sampleRate === undefined || isSessionSampled(opts.peekSessionId(), opts.sampleRate);
  }

  return {
    enqueueNetwork(record) {
      if (!admitted(networkBucket) || !sampled()) return;
      const redacted = redactNetworkRecord(record);
      const final = opts.beforeSendNetwork ? opts.beforeSendNetwork(redacted) : redacted;
      if (final !== null) opts.pushNetwork(opts.beforeSendNetwork ? redactNetworkRecord(final) : final);
    },
    enqueueError(record) {
      if (!admitted(errorBucket) || !sampled()) return;
      const redacted = redactErrorRecord(record);
      const final = opts.beforeSendErrors ? opts.beforeSendErrors(redacted) : redacted;
      if (final !== null) opts.pushError(final);
    },
    enqueueVital(record) {
      if (!admitted(vitalBucket) || !sampled()) return;
      const redacted = redactVitalRecord(record);
      const final = opts.beforeSendVitals ? opts.beforeSendVitals(redacted) : redacted;
      if (final !== null) opts.pushVital(final);
    },
    droppedByRateLimit: () => dropped,
  };
}

let registered: Diagnostics | null = null;

// Called by init so the module-level enqueues deliver through the configured
// pipeline, mirroring registerCapture.
export function registerDiagnostics(diagnostics: Diagnostics): void {
  registered = diagnostics;
}

// Producer entry points for capture modules that run after init. Calling one
// before init is a programming error, so it throws instead of dropping the
// record.
export function enqueueNetwork(record: NetworkRecord): void {
  if (registered === null) {
    throw new Error("enqueueNetwork called before init");
  }
  registered.enqueueNetwork(record);
}

export function enqueueError(record: ErrorRecord): void {
  if (registered === null) {
    throw new Error("enqueueError called before init");
  }
  registered.enqueueError(record);
}

export function enqueueVital(record: VitalRecord): void {
  if (registered === null) {
    throw new Error("enqueueVital called before init");
  }
  registered.enqueueVital(record);
}
