/* Generated from spec/wire.schema.json by scripts/wire-gen.ts. Do not edit. */

export type EventType = "click" | "change" | "submit" | "copy" | "cut" | "paste";

export interface Batch {
  /**
   * Delivery attempt of this batch, starting at 1.
   */
  attempt: number;
  /**
   * SDK-generated UUID, reused on every retry of the same batch.
   */
  batch_id: string;
  events: Event[];
  sdk: SdkInfo;
  /**
   * RFC 3339 UTC with milliseconds, from the client clock at send time.
   */
  sent_at: string;
  [k: string]: unknown;
}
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
export interface SdkInfo {
  name: string;
  version: string;
  [k: string]: unknown;
}
