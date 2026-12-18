# Constraints

## Floor
- npm run typecheck: 0 errors, strict TypeScript. No new error suppressions.
- npm test: 0 failed, 0 skipped tests. Exercise real SQLite, durable tasks, injected models and process restart, not a mocked storage API.
- git diff --check: no whitespace errors. Keep existing tests and the lockfile; document any removed checks.
- No global installs or settings writes, model secrets, real service access, outbound pushes or application-specific dependencies. No execution of model-generated code.
- Rehearse the Pi command path with an isolated home before delivery.
