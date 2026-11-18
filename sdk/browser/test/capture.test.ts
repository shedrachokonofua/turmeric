import { describe, expect, test } from "bun:test";
import { createCapture, type CaptureOptions, type PageContext } from "../src/capture.ts";
import type { Event } from "../src/wire.gen.ts";

const T0 = Date.UTC(2026, 9, 20, 12, 0, 0);
const PAGE: PageContext = {
  url: "https://app.example.test/checkout?order=1",
  referrer: "",
  title: "Checkout",
  viewportWidth: 1280,
  viewportHeight: 720,
  screenWidth: 1920,
  screenHeight: 1080,
};

function harness(overrides: Partial<CaptureOptions> = {}) {
  const pushed: Event[] = [];
  let now = T0;
  const capture = createCapture({
    distinctId: () => "anon-1",
    sessionId: () => "sess-1",
    release: undefined,
    beforeSend: undefined,
    rateLimit: { perSecond: 10, burst: 100 },
    push: (e) => pushed.push(e),
    clock: () => now,
    uuid: (() => {
      let n = 0;
      return () => `00000000-0000-7000-8000-${String(++n).padStart(12, "0")}`;
    })(),
    page: () => PAGE,
    ...overrides,
  });
  return {
    capture,
    pushed,
    advance(ms: number) {
      now += ms;
    },
  };
}

describe("enqueue", () => {
  test("builds an event with uuid, ts as ISO milliseconds, and the session and distinct ids", () => {
    const { capture, pushed } = harness();
    capture.enqueue("click", {});
    expect(pushed).toHaveLength(1);
    expect(pushed[0]).toMatchObject({
      uuid: "00000000-0000-7000-8000-000000000001",
      event: "click",
      ts: "2026-10-20T12:00:00.000Z",
      distinct_id: "anon-1",
      session_id: "sess-1",
    });
  });

  test("the caller's properties survive alongside the common ones", () => {
    const { capture, pushed } = harness();
    capture.enqueue("click", { $el_text: "Buy" });
    expect(pushed[0]!.properties.$el_text).toBe("Buy");
  });
});

describe("URL redaction before egress", () => {
  test("a caller cannot smuggle an unredacted $current_url past the redacted page URL", () => {
    const { capture, pushed } = harness();
    capture.enqueue("$pageview", { $current_url: "https://app.example.test/cb?code=abc123&state=xyz" });
    expect(pushed[0]!.properties.$current_url).toBe("https://app.example.test/checkout?order=1");
  });

  test("a $pathname carrying an email is redacted before it is queued", () => {
    const { capture, pushed } = harness({
      page: () => ({ ...PAGE, url: "https://app.example.test/users/ada@example.com/profile" }),
    });
    capture.enqueue("$pageview", {});
    expect(pushed[0]!.properties.$pathname).toBe("/users/[REDACTED:email]/profile");
  });

  test("a caller cannot pass a raw $pathname that bypasses redaction", () => {
    const { capture, pushed } = harness({
      page: () => ({ ...PAGE, url: "https://app.example.test/users/ada@example.com" }),
    });
    capture.enqueue("$pageview", { $pathname: "/users/ada@example.com" });
    expect(pushed[0]!.properties.$pathname).toBe("/users/[REDACTED:email]");
  });

  test("a percent-encoded email in the page path is redacted in $current_url and $pathname", () => {
    const { capture, pushed } = harness({
      page: () => ({ ...PAGE, url: "https://app.example.test/users/ada%40example.com" }),
    });
    capture.enqueue("$pageview", {});
    expect(pushed[0]!.properties.$current_url).toBe("https://app.example.test/users/[REDACTED:email]");
    expect(pushed[0]!.properties.$pathname).toBe("/users/[REDACTED:email]");
  });

  test("an encoded delimiter before an encoded email does not hide it", () => {
    const { capture, pushed } = harness({
      page: () => ({ ...PAGE, url: "https://app.example.test/customers/ada%25%40example.com" }),
    });
    capture.enqueue("$pageview", {});
    expect(pushed[0]!.properties.$current_url).toBe(
      "https://app.example.test/customers/ada%25[REDACTED:email]",
    );
    expect(pushed[0]!.properties.$pathname).toBe("/customers/ada%25[REDACTED:email]");
  });

  test("the page URL is redacted when it carries an OAuth code", () => {
    const { capture, pushed } = harness({
      page: () => ({ ...PAGE, url: "https://app.example.test/cb?code=abc123&state=xyz" }),
    });
    capture.enqueue("$pageview", {});
    expect(pushed[0]!.properties.$current_url).toBe("https://app.example.test/cb?code=[REDACTED:oauth]&state=[REDACTED:oauth]");
  });
});

describe("explicit distinct id", () => {
  test("an identified event is attributed to the identified id, not the anonymous one", () => {
    const { capture, pushed } = harness();
    capture.enqueue("$identify", {}, { distinctId: "user-42" });
    expect(pushed[0]!.distinct_id).toBe("user-42");
  });
});

describe("before_send", () => {
  test("returning null drops the event before it is queued", () => {
    const { capture, pushed } = harness({ beforeSend: () => null });
    capture.enqueue("click", {});
    expect(pushed).toEqual([]);
  });

  test("a mutated event is what gets queued", () => {
    const { capture, pushed } = harness({
      beforeSend: (e) => ({ ...e, event: "renamed" }),
    });
    capture.enqueue("click", {});
    expect(pushed[0]!.event).toBe("renamed");
  });
});

describe("client rate cap", () => {
  test("a burst of 100 is accepted and the 101st is dropped and counted", () => {
    const { capture, pushed } = harness();
    for (let i = 0; i < 101; i++) {
      capture.enqueue("click", {});
    }
    expect(pushed).toHaveLength(100);
    expect(capture.droppedByRateLimit()).toBe(1);
  });

  test("the bucket refills at 10 per second, so one second later 10 more are accepted", () => {
    const { capture, pushed, advance } = harness();
    for (let i = 0; i < 100; i++) {
      capture.enqueue("click", {});
    }
    capture.enqueue("click", {});
    advance(1000);
    for (let i = 0; i < 12; i++) {
      capture.enqueue("click", {});
    }
    expect(pushed).toHaveLength(110);
    expect(capture.droppedByRateLimit()).toBe(3);
  });
});

test("touchSession false reads the active session without recording activity", () => {
  let peeks = 0;
  let touches = 0;
  const { capture, pushed } = harness({
    peekSessionId: () => { peeks += 1; return "sess-idle"; },
    sessionId: () => { touches += 1; return "sess-idle"; },
  });
  capture.enqueue("$inactivity", {}, { touchSession: false });
  expect(peeks).toBe(1);
  expect(touches).toBe(0);
  expect(pushed[0]!.session_id).toBe("sess-idle");
  capture.enqueue("click", {});
  expect(touches).toBe(1);
});
