/**
 * The tests that fail in headless Chromium and pass under Bun and Node, each with the finding
 * that explains it (`bun run v3:runtime:chromium:suites`). Each is a finding about the SDK,
 * reported and not fixed here: the run fails if one of these passes, so the list only shrinks,
 * and if any other test fails.
 */
export const chromiumFindings: ReadonlyMap<string, string> = new Map<string, string>([]);
