// The Playwright stack's project is a database row bootstrapped by
// global-setup. The deployment config carries no identity (spec §8.3), so
// these values are the contract the specs and the bootstrap share.
export const PROJECT = {
  slug: "e2e",
  name: "e2e",
  chProjectId: "e2e",
  origins: ["http://127.0.0.1:4173", "http://127.0.0.1:4174", "http://127.0.0.1:4176"],
  // Within the 90 s edge test: a 20 s token renews at 16 s.
  tokenTtlSecs: 20,
} as const;
