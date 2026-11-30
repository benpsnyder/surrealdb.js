# Not in 3.0.0-alpha

What the first alpha of 3.0 does not have. A row of `v3/PARITY.md` still marked `todo` is listed here by its name, as `` - `name` (lane): reason ``, and no other row is; `bun run v3:parity` checks both. No row is `todo`, so none is listed. What else is here either waits on something outside this repository or is a known issue of a release, carried to the next; what was once here and is not is history, in `v3/TRACE.md`, "What this slice did not prove".

## Waiting on what is outside this repository

- Check 14 of `v3/GOAL.md`, a `.surql` file through a content mapper that targets 3.0: it waits for such a mapper, which is outside this repository.
- The regeneration of `bun.lock` with Bun 1.4.5: it waits until the Expo bundle and the Agent Memory build, which are outside this repository, survive the re-resolution it makes.

## Known in 3.0.0-alpha.2, for alpha.3

- MEDIUM. Of the 650 `done` rows of `v3/PARITY.md`, 137 were sampled by breaking the code each cites and running its proof; the 33 whose proof did not fail are fixed, and about 510 are not yet sampled.
- MEDIUM. In Chromium, 26 of the 57 integration test files run in the page, over WebSocket and HTTP, against a server the runner starts; the other 31 need Node or Bun, as `v3/TRACE.md` lists. Under Bun and Node 22.19 every file runs.
- LOW. The two Chromium jobs of CI, the unit suites and the integration set, do not gate it yet.
- LOW. In a page, a `DEFINE API` handler's response headers cannot be read through `/api`, because SurrealDB 3.3.4's `Access-Control-Expose-Headers` names only its own; by `api::invoke` they arrive. Recorded as a finding of the Chromium run.
- LOW. Under load on one machine, two integration tests have each failed once and passed on every run after: an HTTP test of an API call's limit (40 times of 40) and a live-query test (the next full run, and 4 runs of its file).
