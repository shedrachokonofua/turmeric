# Security attack classes (vendored)

These files come from [cloudflare/security-audit-skill](https://github.com/cloudflare/security-audit-skill), MIT licensed (see `LICENSE`), at commit `c1c8a8c1471069fb0e188eeaff69b8e8db6564a8`, from `skills/security-audit/`. They are unmodified.

The `turmeric-security` review lens (`.cicada/prompts/lens-turmeric-security.md`) reads them in guidance mode: it picks the classes that match each change. It does not run the skill's six-phase audit. These files are a subset of the skill: companion files for targets turmeric does not have (memory-safety and binary, desktop and mobile) are left out. `ATTACK-CLASSES.md` still links to them, so ignore those links.
