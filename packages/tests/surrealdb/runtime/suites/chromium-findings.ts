/**
 * The tests that fail in headless Chromium and pass under Bun and Node, each with the finding
 * that explains it (`bun run v3:runtime:chromium:suites`). Each is a finding about the SDK,
 * reported and not fixed here: the run fails if one of these passes, so the list only shrinks,
 * and if any other test fails.
 */
export const chromiumFindings: ReadonlyMap<string, string> = new Map([
    [
        "unit/client/urls.test.ts > decision 34: address guards > an address with the right scheme that cannot be read as a URL is rejected",
        "`isWebSocketUrl` and `isHttpUrl` (`packages/sdk/src/Url.ts`) read an address with `new URL`, and Chromium's parser accepts `ws://not a host` and `http://not a host`, which Bun's and Node's refuse",
    ],
    [
        "unit/client/malformed-url.test.ts > a malformed address > layerWebSocket and layerHttp do not throw, and their layers fail",
        "the same: Chromium accepts `ws://not a host`, so the layer is built and dials it, and fails only when the network does, after the test's deadline",
    ],
    ...(["ws", "http"] as const).map(
        (target) =>
            [
                `integration/ported/query/api.test.ts > api through the endpoint over ${target} > a handler's headers arrive by api::invoke and through /api alike`,
                "a page reads only the response headers a cross-origin answer exposes: the `Access-Control-Expose-Headers` of SurrealDB 3.3.4 names only `retry-after`, `mcp-session-id` and `mcp-protocol-version`, so the handler's `x-why` reaches the page's `fetch` as absent through `/api`, where Bun and Node read it; by `api::invoke` it comes in the RPC answer and arrives",
            ] as const,
    ),
]);
