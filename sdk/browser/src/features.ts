/**
 * The capture switches signed into the edge's remote configuration. These are
 * raw policy values: feature modules must use EffectiveFeatures instead.
 */
export interface CaptureSwitches {
  autocapture: boolean;
  canvas: boolean;
  console: boolean;
  errors: boolean;
  flush_interval_ms: number;
  frustration: boolean;
  mask_all_text: boolean;
  navigation: boolean;
  network: boolean;
  network_bodies: boolean;
  profiling: boolean;
  replay: boolean;
  sample_rate: number;
  vitals: boolean;
}

export interface ConsentGrants {
  analytics: boolean;
  replay: boolean;
  network: boolean;
}

/** Effective capture policy after applying consent to the remote switches. */
export interface EffectiveFeatures {
  autocapture: boolean;
  canvas: boolean;
  console: boolean;
  errors: boolean;
  frustration: boolean;
  navigation: boolean;
  network: boolean;
  networkBodies: boolean;
  profiling: boolean;
  replay: boolean;
  vitals: boolean;
}

/** §5 defaults: unsampled capture with replay, network and diagnostics on. */
export const DEFAULT_FEATURES: EffectiveFeatures = {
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
};

/**
 * A feature is enabled iff its switch is on and its consent category is
 * granted. Cookieless mode has no grants, so gated capture stays off even if a
 * malformed bootstrap claimed otherwise.
 */
export function effectiveFeatures(
  remote: CaptureSwitches,
  consent: ConsentGrants,
  cookieless: boolean,
): EffectiveFeatures {
  const analytics = !cookieless && consent.analytics;
  const replay = !cookieless && consent.replay && remote.replay;
  const network = !cookieless && consent.network && remote.network;
  return {
    autocapture: remote.autocapture,
    canvas: replay && remote.canvas,
    console: analytics && remote.console,
    errors: analytics && remote.errors,
    frustration: analytics && remote.frustration,
    navigation: remote.navigation,
    network,
    networkBodies: network && remote.network_bodies,
    profiling: analytics && remote.profiling,
    replay,
    vitals: analytics && remote.vitals,
  };
}

/**
 * Resolves the policy for a programmatic `init`. The legacy `autocapture` and
 * `navigation` options remain aliases; an explicit `features` entry wins.
 */
export function resolveFeatures(
  features: Partial<EffectiveFeatures> | undefined,
  legacyAutocapture?: boolean,
  legacyNavigation?: boolean,
): EffectiveFeatures {
  return {
    ...DEFAULT_FEATURES,
    autocapture: legacyAutocapture ?? DEFAULT_FEATURES.autocapture,
    navigation: legacyNavigation ?? DEFAULT_FEATURES.navigation,
    ...features,
  };
}
