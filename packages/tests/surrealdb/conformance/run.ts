/**
 * The 3.0 conformance gate: `bun run test:conformance`.
 *
 * Runs SurrealDB's conformance scenarios through `driver.ts` with the runner of the installed
 * `@surrealdb/protocol`, then judges the report against `expected.ts`: it passes when every
 * requested scenario appears once per transport, each skip matches the pinned scenario and
 * driver limitation, and each listed failure occurs with its exact message.
 *
 * Use the installed `surreal` or set `SURREAL_BIN` to the database executable. Leave
 * `SURREAL_URL` unset for a full run: the deny scenarios need servers with their own flags.
 * Keep stderr captured so the runner can detect rejection of the experimental files target
 * and restart without it on server versions that have removed it.
 *
 * Arguments are passed to the runner: `--transport ws` and `--filter <regex>` narrow the run,
 * and a narrowed run does not ask that every listed scenario ran. `--report <file>` keeps the
 * runner's report: the runner always writes into a folder of this run's own, that file is
 * judged and then copied to `--report`, so a report an earlier run left is never judged, and a
 * runner that writes none fails the gate (N20).
 */
import { execFileSync } from "node:child_process";
import { copyFileSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { parseArgs } from "node:util";
import { startServer } from "../../../../node_modules/@surrealdb/protocol/conformance/lib/server.ts";
import { requiredCases } from "./coverage.ts";
import { type ConformanceTransport, expectedFailures } from "./expected.ts";
import { describeProblem, type ReportedResult, verdictOf } from "./verdict.ts";

const { values } = parseArgs({
    args: Bun.argv.slice(2),
    options: {
        transport: { type: "string", default: "ws,http" },
        filter: { type: "string" },
        report: { type: "string" },
    },
});

const transports = values.transport.split(",").flatMap((name): Array<ConformanceTransport> => {
    const trimmed = name.trim();
    return trimmed === "ws" || trimmed === "http" ? [trimmed] : [];
});

const folder = mkdtempSync(join(tmpdir(), "conformance-next-"));
const report = join(folder, "report.json");
const root = join(import.meta.dir, "../../../..");

const runner = Bun.spawn(
    [
        "bun",
        "node_modules/@surrealdb/protocol/conformance/runner/cli.ts",
        "--driver",
        "bun packages/tests/surrealdb/conformance/driver.ts",
        "--transport",
        transports.join(","),
        "--report",
        report,
        ...(values.filter === undefined ? [] : ["--filter", values.filter]),
    ],
    { cwd: root, stdout: "inherit", stderr: "inherit" },
);
await runner.exited;

let results: ReadonlyArray<ReportedResult> | undefined;
try {
    // The report is the runner's JSON, written by this run: `{ adapter, results }`.
    const parsed: { readonly results: ReadonlyArray<ReportedResult> } = JSON.parse(
        readFileSync(report, "utf8"),
    );
    results = parsed.results;
    if (values.report !== undefined) copyFileSync(report, values.report);
} catch (cause) {
    console.error(`the runner wrote no report (exit ${runner.exitCode}):`, cause);
} finally {
    rmSync(folder, { recursive: true, force: true });
}
if (results === undefined) process.exit(1);

// Check the selected server independently of its skip messages. With SURREAL_URL the
// runner's startServer reads /version on that server and starts no local process.
const version = process.env.SURREAL_URL
    ? (await startServer()).version.replace(/^surrealdb-/, "")
    : execFileSync(process.env.SURREAL_BIN ?? "surreal", ["version"], { encoding: "utf8" })
          .trim()
          .split(/\s+/)[0];
if (!version || !/^\d+\.\d+\.\d+([+-]|$)/.test(version)) {
    console.error("Cannot identify the conformance server version");
    process.exit(1);
}
const filter = values.filter === undefined ? undefined : new RegExp(values.filter);
const verdict = verdictOf(results, expectedFailures, requiredCases(version, transports, filter));

console.log(
    `\nconformance gate: ${verdict.passed} passed, ${verdict.failedAsExpected} failed as conformance/expected.ts says, ${verdict.skipped} skipped`,
);
for (const problem of verdict.problems) console.error(describeProblem(problem));
process.exit(verdict.problems.length === 0 && results.length > 0 ? 0 : 1);
