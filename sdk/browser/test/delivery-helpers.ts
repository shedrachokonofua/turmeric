import type { FetchLike, ScheduleRetry } from "../src/transport.ts";
import type { Batch } from "../src/wire.gen.ts";

export type Call = { url: string; init: RequestInit };
export type Answer = number | Error;

// Each queued answer resolves one request: an HTTP status, or an Error for a
// network failure. Unanswered requests succeed.
export function scriptedNetwork(answers: Answer[]) {
  const calls: Call[] = [];
  const fetch: FetchLike = async (url, init) => {
    calls.push({ url, init });
    const answer = answers.shift() ?? 200;
    if (answer instanceof Error) {
      throw answer;
    }
    return new Response(null, { status: answer });
  };
  return { calls, fetch };
}

// Retries are captured rather than run, so each test decides when the backoff
// fires instead of waiting on a real timer.
export function capturedRetries() {
  const retries: Array<{ run: () => Promise<void>; ms: number }> = [];
  const schedule: ScheduleRetry = (run, ms) => {
    retries.push({ run, ms });
  };
  return { retries, schedule };
}

export async function decodedBody(call: Call): Promise<Batch> {
  const bytes = new Uint8Array(await new Response(call.init.body as BodyInit).arrayBuffer());
  const gzipped = new URL(call.url).searchParams.get("c") === "gzip";
  const text = gzipped
    ? await new Response(new Response(bytes).body!.pipeThrough(new DecompressionStream("gzip"))).text()
    : new TextDecoder().decode(bytes);
  return JSON.parse(text) as Batch;
}
