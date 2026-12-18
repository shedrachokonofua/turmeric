# Turmeric roadmap

## Rune capture using the existing Turmeric event model

**Proposed.** Start with Orion Next on the web. A user switching pages in Rune
should appear in the same funnel, session timeline, replay and MCP queries as
a user clicking a DOM tab. An investigator should be able to follow that
interaction through a network request to its backend trace.

Build a reusable Rune adapter at the browser SDK's capture boundary. Keep
identity, consent, sampling, redaction, delivery and storage in Turmeric.
Use the existing [wire contract](../spec/wire.schema.json) and
[replay contract](../spec/replay-sdk.md). The adapter should require no
per-widget analytics calls.

### 1. Capture one interaction once

| Turmeric primitive | Rune source and mapping |
| --- | --- |
| `$autocapture` and `$event_type` | Use `App::on_window_pointer` to resolve a synthesized click or tap to its dispatched target. Keep pointer moves out of click counts. |
| `$elements` and `$el_name` | Combine the target node ID with parent links from `Runtime::visit_layout`. Use static roles and opt-in `trace_name` values. Omit private text and dynamic keys. |
| `$el_rect`, click coordinates and disabled state | Convert logical bounds and pointer positions into viewport CSS pixels, accounting for canvas placement and scaling. |
| `$interaction_id` | Share the browser SDK's interaction context across the Rune event, requests and errors. Establish it before handlers issue requests. |

Coalesce DOM canvas clicks, accessibility mirror events and Rune dispatch.
Keep regular DOM capture working outside the Rune surface. Test pointer,
keyboard and assistive activation separately. A node ID identifies a live
element within its tree. Use static names for comparisons across sessions.

**Acceptance test** — Switch pages once in Orion. Verify one click with the
correct target and ancestry, then find it with the same query used for a DOM
control. Confirm that workspace titles and note contents never appear in the
event.

### 2. Connect input to frames

Use `App::on_frame_drawn` to inspect the presented layout. Use frame timing
hooks where the web runner supports them. Correlate input, dispatch and the
next drawn frame. Distinguish editor startup from first page navigation.
Check clipping, scrolling and disabled state against the actual UI before
using them for frustration findings. Measure capture overhead during drags
and scrolling and avoid sending an entire tree on every frame.

### 3. Verify private visual replay

The [browser recorder](../sdk/browser/src/recorder.ts) already samples
opt-in canvas frames every 250 ms and sends masked bitmaps through rrweb.
First verify that Rune's WebGPU surface yields current, nonblank frames
during startup, GPU handoff, resize and scrolling.

Derive mask regions from presented layout and application privacy rules.
Treat workspace content as private by default, including ordinary notes
outside secure inputs. Also protect the HTML preview and accessibility
mirror. If masks are missing, stale or cannot be matched to the captured
frame, skip the frame. Keep raw canvas recording disabled.

**Acceptance test** — Replay a page switch and pane drag in the existing
player. Check both recorded payloads and replay for seeded private text.
If WebGPU capture is unreliable, keep visual capture off and ship verified
interaction analytics independently. Track semantic tree reconstruction
as a separate follow-up if investigators need element inspection in replay.
