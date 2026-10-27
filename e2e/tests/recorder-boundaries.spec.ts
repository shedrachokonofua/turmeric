import { test, expect } from "@playwright/test";

const edge = "http://127.0.0.1:4174";
const api = "http://127.0.0.1:8082/api/v1/projects/e2e/sessions";
const headers = { Authorization: `Bearer ${process.env.TURMERIC_E2E_API_TOKEN!}` };
test.skip(process.env.TURMERIC_E2E_SKIP === "1" || process.env.TURMERIC_E2E_EDGE_SKIP === "1", "real services and Caddy required");

interface BoundaryEvent {
  type: number;
  data: { source?: number; id?: number; commands?: Array<{ args: Array<{ src: string } | number> }> };
}

async function restored(session: string) {
  const response = await fetch(`${api}/${session}/replay`, { headers });
  expect(response.status).toBe(200);
  expect(response.headers.get("x-replay-gaps")).toBeNull();
  expect(response.headers.get("x-replay-gaps-truncated")).toBeNull();
  const text = await response.text();
  expect(text.endsWith("\n")).toBe(true);
  return text.trimEnd().split("\n").map(line => JSON.parse(line));
}

test("deployed recorder forwards cross-origin children and masks shadow trees and canvas pixels", async ({ page }) => {
  test.setTimeout(120_000);
  await page.context().addCookies([
    { name: "stub_auth", value: "1", url: edge },
    { name: "turmeric_consent", value: "analytics,replay", url: edge },
  ]);
  // Keep Caddy's signed config and immutable SDK untouched. Opt into the public
  // canvas callback via explicit initialization rather than auto-bootstrap.
  await page.route(`${edge}/replay?boundaries=1`, async route => {
    const response = await route.fetch();
    await route.fulfill({ response, body: (await response.text()).replace('id="turmeric-config"', 'id="boundary-config"') });
  });
  await page.goto(`${edge}/replay?boundaries=1`);
  await expect.poll(() => page.evaluate(() => typeof Reflect.get(window, "turmeric"))).toBe("function");
  const session = await page.evaluate(async () => {
    for (const [id, text] of [["shadow-visible", "shadow-snapshot-visible"], ["shadow-private", "SHADOW_SECRET"]]) {
      document.getElementById(id!)!.attachShadow({ mode: "open" }).innerHTML = `<span>${text}</span><input value="SHADOW_INPUT_SECRET">`;
    }
    for (const canvas of document.querySelectorAll("canvas")) {
      const context = canvas.getContext("2d")!;
      context.fillStyle = "red"; context.fillRect(0, 0, 20, 10);
    }
    const config = JSON.parse(document.getElementById("boundary-config")!.textContent!);
    const sdk = await Reflect.get(window, "turmeric")({
      token: config.token, sessionId: config.session_id,
      ingestUrl: new URL(config.ingest_url || "/", location.origin).href.replace(/\/$/, ""),
      renewUrl: new URL(config.renew_url, location.origin).href,
      maskAllText: true,
      features: { replay: true, canvas: true, vitals: false, frustration: false, network: false, console: false, errors: false, navigation: false, autocapture: false },
      maskCanvasRegions: (canvas: HTMLCanvasElement) => canvas.id === "region" ? [{ x: 0, y: 0, width: 20, height: 20 }] : null,
    });
    return sdk.getSessionId();
  });
  await expect.poll(() => page.evaluate(() => Reflect.get(globalThis, Symbol.for("turmeric.asset.recorder")) !== undefined)).toBe(true);
  await page.waitForTimeout(500);
  await page.evaluate(() => {
    document.getElementById("shadow-visible")!.shadowRoot!.querySelector("span")!.textContent = "shadow-mutation-visible";
    document.getElementById("shadow-private")!.shadowRoot!.querySelector("span")!.textContent = "SHADOW_MUTATION_SECRET";
    const frame = document.createElement("iframe"); frame.id = "child"; frame.src = "http://127.0.0.1:4176/replay"; document.body.append(frame);
  });
  const child = page.frameLocator("#child");
  await expect(child.locator("#mutable")).toHaveText("snapshot-visible");
  const childFrame = page.frames().find(frame => frame.url().startsWith("http://127.0.0.1:4176/"))!;
  await expect.poll(() => childFrame.evaluate(() => Reflect.get(globalThis, Symbol.for("turmeric.asset.recorder")) !== undefined)).toBe(true);
  await page.waitForTimeout(500);
  await child.locator("#mutable").evaluate(node => { node.textContent = "cross-origin-child-visible"; });
  let events: BoundaryEvent[] = [];
  await expect(async () => {
    await page.evaluate(() => window.turmeric.instance!.flush());
    events = await restored(session);
    const json = JSON.stringify(events);
    expect(json).toContain("shadow-snapshot-visible");
    expect(json).toContain("shadow-mutation-visible");
    expect(json).toContain("cross-origin-child-visible");
    expect(json).not.toMatch(/SHADOW_SECRET|SHADOW_INPUT_SECRET|SHADOW_MUTATION_SECRET|MASK_SECRET|BLOCK_SECRET|INPUT_SECRET/);
    expect(events.some(event => event.type === 3 && event.data.source === 9)).toBe(true);
  }).toPass({ timeout: 30_000 });
  // Decode the actual emitted bitmap: CSS-to-bitmap scaling must blacken the
  // left half, preserve the red right half, and null masks emit no frames.
  const result = await page.evaluate(async events => {
    const frames = events.filter(event => event.type === 3 && event.data.source === 9);
    const ids = [...new Set(frames.map(event => event.data.id))];
    const imageArg = frames[0]!.data.commands![1]!.args[0]!;
    if (typeof imageArg === "number") throw new Error("expected bitmap image argument");
    const src = imageArg.src;
    const image = new Image(); image.src = src; await image.decode();
    const canvas = document.createElement("canvas"); canvas.width = 20; canvas.height = 10;
    const context = canvas.getContext("2d")!; context.drawImage(image, 0, 0);
    return { ids, left: [...context.getImageData(2, 2, 1, 1).data], right: [...context.getImageData(15, 2, 1, 1).data] };
  }, events);
  expect(result.ids).toHaveLength(1);
  expect(result.left).toEqual([0, 0, 0, 255]);
  expect(result.right).toEqual([255, 0, 0, 255]);
});
