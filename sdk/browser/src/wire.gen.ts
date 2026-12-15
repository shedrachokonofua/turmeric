/* Generated from spec/wire.schema.json by scripts/wire-gen.ts. Do not edit. */

/**
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "ErrorKind".
 */
export type ErrorKind = "exception" | "unhandledrejection" | "console";
/**
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "ConsoleLevel".
 */
export type ConsoleLevel = "log" | "info" | "warn" | "error" | "debug";
/**
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "EventType".
 */
export type EventType = "click" | "change" | "submit" | "copy" | "cut" | "paste";
/**
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "Initiator".
 */
export type Initiator = "fetch" | "xhr" | "resource";
/**
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "VitalName".
 */
export type VitalName = "lcp" | "inp" | "cls" | "ttfb" | "fcp" | "loaf" | "jank";
/**
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "VitalRating".
 */
export type VitalRating = "good" | "needs-improvement" | "poor";
/**
 * Existing success/error bodies remain valid: warnings are optional and additive.
 *
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "IngestResponse".
 */
export type IngestResponse =
  | {
      ok: boolean;
      warnings?: WarningReason[];
      [k: string]: unknown;
    }
  | {
      error: string;
      warnings?: WarningReason[];
      [k: string]: unknown;
    };
/**
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "WarningReason".
 */
export type WarningReason = "replay_disabled" | "network_bodies_removed" | "console_dropped" | "events_rejected";

export interface Batch {
  /**
   * Delivery attempt of this batch, starting at 1.
   */
  attempt: number;
  /**
   * SDK-generated UUID, reused on every retry of the same batch.
   */
  batch_id: string;
  /**
   * Absent on an old SDK batch, which is the same as an empty channel.
   */
  errors?: ErrorRecord[];
  events: Event[];
  /**
   * Absent on an old SDK batch, which is the same as an empty channel.
   */
  network?: NetworkRecord[];
  sdk: SdkInfo;
  /**
   * RFC 3339 UTC with milliseconds, from the client clock at send time.
   */
  sent_at: string;
  /**
   * Absent on an old SDK batch, which is the same as an empty channel.
   */
  vitals?: VitalRecord[];
  [k: string]: unknown;
}
/**
 * One exception, rejection or console call.
 *
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "ErrorRecord".
 */
export interface ErrorRecord {
  $interaction_id?: string | null;
  /**
   * Console arguments, each already capped by the SDK.
   */
  args: string[];
  /**
   * Number of identical occurrences the SDK coalesced into this record,
   * at least 1. An older SDK omits the field, which means one occurrence.
   */
  count?: number;
  distinct_id: string;
  kind: ErrorKind;
  /**
   * Console level. Null for an exception or a rejection.
   */
  level?: ConsoleLevel | null;
  message: string;
  release: string;
  session_id: string;
  /**
   * Frames parsed in the browser. Symbolication happens server-side.
   */
  stack: StackFrame[];
  /**
   * RFC 3339 UTC with milliseconds, from the client clock at capture time.
   */
  ts: string;
  /**
   * Error constructor name, or empty for a console call.
   */
  type: string;
  url: string;
  /**
   * UUID of the record, unique within the project.
   */
  uuid: string;
  [k: string]: unknown;
}
/**
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "StackFrame".
 */
export interface StackFrame {
  column?: number | null;
  function: string;
  line?: number | null;
  url: string;
  [k: string]: unknown;
}
/**
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "Event".
 */
export interface Event {
  distinct_id: string;
  event: string;
  properties: EventProperties;
  session_id: string;
  /**
   * RFC 3339 UTC with milliseconds, from the client clock at capture time.
   */
  ts: string;
  /**
   * UUID of the event, unique within the project.
   */
  uuid: string;
  [k: string]: unknown;
}
/**
 * Known property keys are named here so the schema documents them. Anything
 * else travels in `extra`.
 *
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "EventProperties".
 */
export interface EventProperties {
  $anon_distinct_id?: string | null;
  $current_url?: string | null;
  $el_name?: string | null;
  $el_text?: string | null;
  $elements?: Element[] | null;
  $event_type?: EventType | null;
  /**
   * Group type to group key.
   */
  $groups?: {
    [k: string]: string;
  } | null;
  $host?: string | null;
  $lib?: string | null;
  $lib_version?: string | null;
  $pathname?: string | null;
  $referrer?: string | null;
  $release?: string | null;
  $screen_height?: number | null;
  $screen_width?: number | null;
  /**
   * Maximum scroll depth as a percentage, 0 to 100.
   */
  $scroll_depth?: number | null;
  $scroll_depth_px?: number | null;
  /**
   * W3C span ID: 16 lowercase hex characters.
   */
  $span_id?: string | null;
  $title?: string | null;
  /**
   * W3C trace ID: 32 lowercase hex characters.
   */
  $trace_id?: string | null;
  $viewport_height?: number | null;
  $viewport_width?: number | null;
  [k: string]: unknown;
}
/**
 * One DOM element in an autocapture path. `elements[0]` is the target; later
 * entries are its ancestors up to `body`.
 *
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "Element".
 */
export interface Element {
  attributes: {
    [k: string]: string;
  };
  classes: string[];
  id?: string | null;
  nth_child: number;
  nth_of_type: number;
  tag: string;
  text?: string | null;
  [k: string]: unknown;
}
/**
 * One captured request. Resource timing carries no headers or bodies; a
 * fetch or XHR does.
 *
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "NetworkRecord".
 */
export interface NetworkRecord {
  $interaction_id?: string | null;
  distinct_id: string;
  /**
   * `PerformanceResourceTiming.duration`, milliseconds.
   */
  duration: number;
  /**
   * Why the request failed, or null when it completed.
   */
  error?: string | null;
  initiator: Initiator;
  method: string;
  request_body?: CapturedBody | null;
  request_headers: {
    [k: string]: string;
  };
  response_body?: CapturedBody | null;
  response_headers: {
    [k: string]: string;
  };
  session_id: string;
  /**
   * W3C span ID: 16 lowercase hex characters.
   */
  span_id?: string | null;
  /**
   * `PerformanceResourceTiming.startTime`, milliseconds.
   */
  start: number;
  /**
   * HTTP status, or null when the request failed before a response.
   */
  status?: number | null;
  timing: ResourceTiming;
  /**
   * W3C trace ID: 32 lowercase hex characters.
   */
  trace_id?: string | null;
  /**
   * RFC 3339 UTC with milliseconds, from the client clock at capture time.
   */
  ts: string;
  url: string;
  /**
   * UUID of the record, unique within the project.
   */
  uuid: string;
  [k: string]: unknown;
}
/**
 * A captured body, sliced at the SDK's cap. `original_size` is the size
 * before that slice.
 *
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "CapturedBody".
 */
export interface CapturedBody {
  body?: string | null;
  original_size: number;
  truncated: boolean;
  [k: string]: unknown;
}
/**
 * Resource-timing phases, in milliseconds. A phase the browser did not
 * report is null.
 *
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "ResourceTiming".
 */
export interface ResourceTiming {
  connect?: number | null;
  dns?: number | null;
  request?: number | null;
  response?: number | null;
  tls?: number | null;
  [k: string]: unknown;
}
/**
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "SdkInfo".
 */
export interface SdkInfo {
  name: string;
  version: string;
  [k: string]: unknown;
}
/**
 * One web vital, long animation frame or RAF jank sample.
 *
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "VitalRecord".
 */
export interface VitalRecord {
  attribution: VitalAttribution;
  distinct_id: string;
  /**
   * Scripts attributed to a long animation frame.
   */
  loaf_scripts: LoafScript[];
  name: VitalName;
  navigation_type?: string | null;
  /**
   * Reference to a JS self-profile, or null when none was taken.
   */
  profile?: string | null;
  rating?: VitalRating | null;
  /**
   * Application release identifier.
   */
  release?: string;
  session_id: string;
  /**
   * RFC 3339 UTC with milliseconds, from the client clock at capture time.
   */
  ts: string;
  /**
   * Page URL where the vital was measured (redacted).
   */
  url?: string;
  /**
   * UUID of the record, unique within the project.
   */
  uuid: string;
  value: number;
  [k: string]: unknown;
}
/**
 * Attribution-build fields, including the metric's sub-parts.
 */
export interface VitalAttribution {
  cache_duration?: number | null;
  connection_duration?: number | null;
  dns_duration?: number | null;
  element?: string | null;
  element_render_delay?: number | null;
  input_delay?: number | null;
  interaction_target?: string | null;
  largest_shift_target?: string | null;
  largest_shift_value?: number | null;
  load_state?: string | null;
  presentation_delay?: number | null;
  processing_duration?: number | null;
  request_duration?: number | null;
  resource_load_delay?: number | null;
  resource_load_duration?: number | null;
  resource_url?: string | null;
  time_to_first_byte?: number | null;
  waiting_duration?: number | null;
  [k: string]: unknown;
}
/**
 * One script invoker on a long animation frame.
 *
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "LoafScript".
 */
export interface LoafScript {
  duration: number;
  forced_style_and_layout_duration: number;
  function: string;
  invoker: string;
  invoker_type: string;
  source_url: string;
  start: number;
  [k: string]: unknown;
}
/**
 * web-vitals attribution fields. A field that does not apply to the metric
 * is null.
 *
 * This interface was referenced by `Batch`'s JSON-Schema
 * via the `definition` "VitalAttribution".
 */
export interface VitalAttribution1 {
  cache_duration?: number | null;
  connection_duration?: number | null;
  dns_duration?: number | null;
  element?: string | null;
  element_render_delay?: number | null;
  input_delay?: number | null;
  interaction_target?: string | null;
  largest_shift_target?: string | null;
  largest_shift_value?: number | null;
  load_state?: string | null;
  presentation_delay?: number | null;
  processing_duration?: number | null;
  request_duration?: number | null;
  resource_load_delay?: number | null;
  resource_load_duration?: number | null;
  resource_url?: string | null;
  time_to_first_byte?: number | null;
  waiting_duration?: number | null;
  [k: string]: unknown;
}
