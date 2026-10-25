import { beforeEach } from "bun:test";
import { GlobalRegistrator } from "@happy-dom/global-registrator";
import "fake-indexeddb/auto";

GlobalRegistrator.register({ url: "http://127.0.0.1:4173/" });

// Boundary tests explicitly drive idle callbacks. Core capture tests must not
// start optional browser recorders while asserting event-only delivery.
beforeEach(() => {
  globalThis.requestIdleCallback = () => 0;
  globalThis.cancelIdleCallback = () => {};
});
