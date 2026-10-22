import { expect, test } from "bun:test";
import fixture from "../../../spec/examples/sdk-config.json";
import vectors from "../../../spec/remote-config-vectors.json";
import { optionsFromInjected, validateInjectedConfig, validateRemoteConfig } from "../src/bootstrap.ts";
import {
  DEFAULT_FEATURES,
  effectiveFeatures,
  type CaptureSwitches,
  type ConsentGrants,
} from "../src/features.ts";

const allSwitches: CaptureSwitches = {
  autocapture: true,
  canvas: true,
  console: true,
  errors: true,
  flush_interval_ms: 3000,
  frustration: true,
  mask_all_text: false,
  navigation: true,
  network: true,
  network_bodies: true,
  profiling: true,
  replay: true,
  sample_rate: 1,
  vitals: true,
};

const allGrants: ConsentGrants = { analytics: true, replay: true, network: true };

function grants(partial: Partial<ConsentGrants>): ConsentGrants {
  return { analytics: false, replay: false, network: false, ...partial };
}

test("defaults are unsampled capture with profiling and canvas off", () => {
  expect(DEFAULT_FEATURES).toEqual({
    autocapture: true,
    canvas: false,
    console: true,
    errors: true,
    frustration: true,
    navigation: true,
    network: true,
    networkBodies: true,
    profiling: false,
    replay: true,
    vitals: true,
  });
});

test("all switches and all grants enable every capture feature", () => {
  expect(effectiveFeatures(allSwitches, allGrants, false)).toEqual({
    autocapture: true,
    canvas: true,
    console: true,
    errors: true,
    frustration: true,
    navigation: true,
    network: true,
    networkBodies: true,
    profiling: true,
    replay: true,
    vitals: true,
  });
});

test("analytics gates diagnostics, vitals and profiling", () => {
  const features = effectiveFeatures(allSwitches, grants({ replay: true, network: true }), false);
  expect({
    console: features.console,
    errors: features.errors,
    frustration: features.frustration,
    profiling: features.profiling,
    vitals: features.vitals,
  }).toEqual({
    console: false,
    errors: false,
    frustration: false,
    profiling: false,
    vitals: false,
  });
});


test("replay needs both its switch and its category", () => {
  expect(effectiveFeatures({ ...allSwitches, replay: false }, allGrants, false).replay).toBe(false);
  expect(effectiveFeatures(allSwitches, grants({ analytics: true }), false).replay).toBe(false);
  expect(effectiveFeatures(allSwitches, grants({ replay: true }), false).replay).toBe(true);
});

test("network capture needs both its switch and its category", () => {
  expect(effectiveFeatures({ ...allSwitches, network: false }, allGrants, false).network).toBe(false);
  expect(effectiveFeatures(allSwitches, grants({ replay: true }), false).network).toBe(false);
  expect(effectiveFeatures(allSwitches, grants({ network: true }), false).network).toBe(true);
});

test("network bodies also need network capture and their own switch", () => {
  expect(
    effectiveFeatures({ ...allSwitches, network_bodies: false }, allGrants, false).networkBodies,
  ).toBe(false);
  expect(
    effectiveFeatures({ ...allSwitches, network: false }, allGrants, false).networkBodies,
  ).toBe(false);
  expect(effectiveFeatures(allSwitches, grants({ replay: true }), false).networkBodies).toBe(false);
  expect(effectiveFeatures(allSwitches, allGrants, false).networkBodies).toBe(true);
});

test("canvas needs replay, the replay category and its own switch", () => {
  expect(effectiveFeatures({ ...allSwitches, canvas: false }, allGrants, false).canvas).toBe(false);
  expect(effectiveFeatures({ ...allSwitches, replay: false }, allGrants, false).canvas).toBe(false);
  expect(effectiveFeatures(allSwitches, grants({ analytics: true }), false).canvas).toBe(false);
  expect(effectiveFeatures(allSwitches, grants({ replay: true }), false).canvas).toBe(true);
});

test("cookieless mode enables no gated capture even with a malformed grant", () => {
  const features = effectiveFeatures(allSwitches, allGrants, true);
  expect(features).toEqual({
    autocapture: true,
    canvas: false,
    console: false,
    errors: false,
    frustration: false,
    navigation: true,
    network: false,
    networkBodies: false,
    profiling: false,
    replay: false,
    vitals: false,
  });
});

test("options from the injected fixture expose the computed feature set", () => {
  const injected = validateInjectedConfig(fixture);
  expect(injected).not.toBeNull();
  expect(optionsFromInjected(injected!).features).toEqual({
    autocapture: true,
    canvas: false,
    console: false,
    errors: false,
    frustration: false,
    navigation: true,
    network: false,
    networkBodies: false,
    profiling: false,
    replay: false,
    vitals: false,
  });
  expect(optionsFromInjected(injected!).maskAllText).toBe(false);
});

test("every signed vector carries a complete flattened config", () => {
  let checked = 0;
  for (const item of vectors.cases as Array<{
    name: string;
    claims?: { version: number; config: Record<string, unknown> };
  }>) {
    if (item.claims === undefined) continue;
    const remote = validateRemoteConfig({ ...item.claims.config, version: item.claims.version });
    expect(remote, item.name).not.toBeNull();
    expect(remote).toMatchObject(item.claims.config);
    checked += 1;
  }
  expect(checked).toBeGreaterThan(0);
});

test("a flattened config missing any switch is rejected", () => {
  const missing: Record<string, unknown> = { ...allSwitches, version: 1 };
  delete missing.console;
  expect(validateRemoteConfig(missing)).toBeNull();
});
