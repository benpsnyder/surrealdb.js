import init, { SurrealWasmEngine } from "@surrealdb/wasm-native";

//#region src-ts/worker/worker-agent.ts
let engine;
let notifications;
const textOf = (error) => error instanceof Error ? `${error.name}: ${error.message}` : String(error);
const reply = (message, transfer = []) => {
	self.postMessage(message, { transfer });
};
const closed = "the engine is not open";
/** A chunk of one of the engine's streams, which are typed as any value. */
const bytesOf = (value) => value instanceof Uint8Array ? value : void 0;
const connect = async (endpoint, options) => {
	await close();
	await init();
	engine = await SurrealWasmEngine.connect(endpoint, options);
	notifications = engine.notifications().getReader();
	return SurrealWasmEngine.version();
};
const close = async () => {
	const reader = notifications;
	const opened = engine;
	notifications = void 0;
	engine = void 0;
	await reader?.cancel().catch(() => void 0);
	await opened?.close().catch(() => void 0);
	opened?.free();
};
const nextNotification = async () => {
	if (notifications === void 0) return null;
	const { done, value } = await notifications.read();
	if (done) return null;
	return bytesOf(value) ?? null;
};
/**
* Serves the frames of one query on its port, one for each pull. A cancel can come while a read
* is in flight, so `ended` keeps the port quiet after it.
*/
const serve = (reader, port) => {
	let ended = false;
	const end = (last) => {
		if (ended) return;
		ended = true;
		if (last !== void 0) port.postMessage(last);
		port.close();
	};
	port.onmessage = async (event) => {
		const request = event.data;
		if (request.kind === "cancel") {
			end(void 0);
			await reader.cancel().catch(() => void 0);
			return;
		}
		try {
			const { done, value } = await reader.read();
			if (ended) return;
			const bytes = bytesOf(value);
			if (done) return end({ kind: "done" });
			if (bytes === void 0) return end({
				kind: "error",
				error: "a frame is not bytes"
			});
			port.postMessage({
				kind: "frame",
				value: bytes
			}, [bytes.buffer]);
		} catch (error) {
			end({
				kind: "error",
				error: textOf(error)
			});
		}
	};
};
const answer = async (request) => {
	switch (request.kind) {
		case "connect": return connect(request.endpoint, request.options);
		case "close":
			await close();
			return null;
		case "notification": return nextNotification();
		case "execute":
			if (engine === void 0) return Promise.reject(closed);
			return engine.execute(request.payload);
		case "import":
			if (engine === void 0) return Promise.reject(closed);
			await engine.import(request.input);
			return null;
		case "export":
			if (engine === void 0) return Promise.reject(closed);
			return engine.export(request.config);
		case "query-stream": {
			if (engine === void 0) return Promise.reject(closed);
			const stream = await engine.query_stream(request.payload);
			serve(stream.getReader(), request.port);
			return null;
		}
	}
};
self.addEventListener("message", async (event) => {
	const request = event.data;
	try {
		const value = await answer(request);
		reply({
			id: request.id,
			ok: true,
			value
		}, value instanceof Uint8Array ? [value.buffer] : []);
	} catch (error) {
		reply({
			id: request.id,
			ok: false,
			error: textOf(error)
		});
	}
});

//#endregion