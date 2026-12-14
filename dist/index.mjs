import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Data from "effect/Data";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import { Capability, CborCodec, SurrealCallTerminatedError, SurrealConnectError, SurrealConnectionUnavailableError, SurrealEncodeError, SurrealLiveClosedError, SurrealProtocolError, SurrealTimeoutError, SurrealTransport, SurrealUnsupportedFeatureError, Transport, Uuid, isTransactionConflict, readServerError, versionSupports } from "surrealdb";
import init, { SurrealWasmEngine } from "@surrealdb/wasm-native";

//#region ../node/src-ts/embedded/engine.ts
/**
* The engine rejected a call: it was closed, or failed inside. It never leaves this module: a
* call that met one fails with `SurrealCallTerminatedError`, because the engine had the call and
* whether it ran is not known.
*/
var NativeRejection = class extends Data.TaggedError("NativeRejection") {};
/** The text of what an engine threw: its message, or the text a worker sent in its place. */
const messageOf = (cause) => cause instanceof Error ? cause.message : typeof cause === "string" ? cause : "";
const running = () => {
	let left = false;
	return {
		left: () => left,
		leave: () => {
			left = true;
		}
	};
};
/**
* Releases an engine in the scope that opened it (decision 21: nothing is left to run detached,
* and no wait is without a bound). `free` hands the engine its release, which the engine takes at
* once, so no call reaches it again; what it answers is the close of its storage. With nothing
* left running, that is waited for, within `limit`, so a file-backed store is unlocked once the
* layer is gone. When the close left a call running, the storage closes only once that call's
* statement ends, and the close does not wait for it: `free` is handed over and not waited for.
*/
const release = (left, free, limit) => Effect.suspend(() => left.left() ? Effect.raceFirst(Effect.ignore(free), Effect.void) : Effect.ignore(Effect.timeoutOrElse(free, {
	duration: limit,
	orElse: () => Effect.logWarning("surrealdb: the embedded engine did not close its storage in time")
})));
/**
* The codec of the engines' wire, `cbor` as 2.2.2 sends it to them: the core's own, so what it
* decodes is an instance of the classes `surrealdb` exports, prototype and all.
*/
const codec = new CborCodec({});
const isFields = (value) => typeof value === "object" && value !== null && !Array.isArray(value);
/** The request as the engine reads it: the call's id beside the call's own fields. */
const wire = (id, call) => ({
	id,
	method: call.method,
	...call.params.length === 0 ? {} : { params: call.params },
	...call.session === void 0 ? {} : { session: new Uuid(call.session) },
	...call.transaction === void 0 ? {} : { txn: new Uuid(call.transaction) }
});
const encode = (request) => Effect.try({
	try: () => codec.encode(request),
	catch: (cause) => new SurrealEncodeError({
		path: "",
		cause
	})
});
const decode = (bytes) => Effect.try({
	try: () => codec.decode(bytes),
	catch: (cause) => new SurrealProtocolError({
		reason: "unreadable-frame",
		cause
	})
});
/**
* True when an engine's answer is its refusal. An engine answers with the value itself, not an
* envelope, so a refusal is told from a value by its shape: an object whose one key is `error`,
* holding the server's numeric `code` and its `message`. No answer of a method the client sends
* has that shape: a query answers a list, and a record carries its `id`.
*/
const isRefusal = (answer) => {
	if (!isFields(answer)) return false;
	const keys = Object.keys(answer);
	if (keys.length !== 1 || keys[0] !== "error") return false;
	const error = answer.error;
	return isFields(error) && typeof error.code === "number" && typeof error.message === "string";
};
const answerOf = (bytes) => Effect.flatMap(decode(bytes), (answer) => isRefusal(answer) ? Effect.fail(readServerError(answer.error)) : Effect.succeed(answer));
/**
* Reads the frames of one `query_stream` into the contract's chunks, as 2.2.2 does
* (`sdk/src/engine/stream.ts:56-160`): each `rows` frame is a batch of its statement; a `value`
* is held until its statement's `finished`, which gives it as the statement's single value, or
* ends the statement, or fails it with the server's error for that statement. A failure on the
* terminal `end` belongs to no statement, and fails the stream. A frame of another shape is one
* the client cannot read. Made once for each stream, since it counts the batches of each
* statement.
*
* Each chunk keeps what its frames reported of a trace, as 2.2.2 does (`engine/rpc.ts:589`): a
* `rows` chunk its frame's, and a statement's last chunk its held `value`'s and its `finished`'s,
* in that order. They ride as `traces`, the field the WebSocket transport's chunks carry
* (`connection/src/streams.ts`), which the client reads into the chunk's `trace`.
*/
const chunker = () => {
	const open = /* @__PURE__ */ new Map();
	const entryOf = (index) => {
		const found = open.get(index);
		if (found !== void 0) return found;
		const made = { batch: 0 };
		open.set(index, made);
		return made;
	};
	const unreadable = (frame) => Stream.fail(new SurrealProtocolError({
		reason: "unexpected-answer",
		cause: frame
	}));
	return (frame) => {
		if (!isFields(frame)) return unreadable(frame);
		const index = frame.index;
		switch (frame.stream) {
			case "begin": return Stream.empty;
			case "end": return isFields(frame.error) ? Stream.fail(readServerError(frame.error)) : Stream.empty;
		}
		if (typeof index !== "number" || !Number.isInteger(index) || index < 0) return unreadable(frame);
		switch (frame.stream) {
			case "rows": {
				const entry = entryOf(index);
				const rows = Array.isArray(frame.values) ? frame.values : [];
				const traces = frame.trace === void 0 ? [] : [frame.trace];
				return Stream.make({
					kind: "rows",
					statement: index,
					batch: entry.batch++,
					rows,
					traces
				});
			}
			case "value": {
				const entry = entryOf(index);
				entry.value = frame.value;
				if (frame.trace !== void 0) entry.valueTrace = frame.trace;
				return Stream.empty;
			}
			case "finished": {
				const entry = open.get(index);
				open.delete(index);
				const batch = entry?.batch ?? 0;
				if (isFields(frame.error)) {
					const error = readServerError({
						...frame.error,
						result: frame.error.message
					}, { statement: index });
					return Stream.make({
						kind: "failed",
						statement: index,
						batch,
						error
					});
				}
				const traces = [entry?.valueTrace, frame.trace].filter((trace) => trace !== void 0);
				return frame.single === true ? Stream.make({
					kind: "single",
					statement: index,
					batch,
					value: entry?.value,
					traces
				}) : Stream.make({
					kind: "finished",
					statement: index,
					batch,
					traces
				});
			}
		}
		return unreadable(frame);
	};
};
/** How many notifications one live query holds before its reader takes them (decision 13). */
const liveBuffer = 1024;
/** How many live queries may hold notifications that nobody reads. The oldest goes first. */
const unreadQueries = 1024;
const actions = [
	"CREATE",
	"UPDATE",
	"DELETE"
];
const isAction = (value) => actions.some((action) => action === value);
/** Reads a notification. One that names no query cannot be routed, and is `undefined`. */
const routeOf = (payload) => {
	if (!isFields(payload)) return void 0;
	const id = payload.id;
	if (!(id instanceof Uuid) && typeof id !== "string") return void 0;
	const key = id.toString();
	const action = payload.action;
	if (action === "KILLED") return {
		id: key,
		killed: true
	};
	if (!isAction(action)) return void 0;
	return {
		id: key,
		notification: {
			action,
			record: payload.record,
			value: payload.result
		}
	};
};
const closedWith = (reason, cause) => Cause.fail(new SurrealLiveClosedError({
	reason,
	cause
}));
/**
* Routes notifications by the id of their live query. A notification that arrives before its
* reader is staged, so none is lost between `LIVE SELECT` answering and the reader starting. A
* full buffer fails its stream with `overflow` after the notifications it holds, and so does a
* query whose unread notifications were let go because too many queries had some.
*
* What it holds is bounded, and each notification costs the same however many ids came before,
* as staging does in `packages/connection/src/live.ts`: at most `unreadQueries` ids are staged
* with nobody reading them, and when one more comes the one staged longest is forgotten. A
* forgotten id holds no queue and is not counted as unread; at most `unreadQueries` of them are
* remembered, the oldest let go first, so that a reader that comes for one is told `overflow`.
* A notification for a forgotten id is let go of: its reader is told it lost some.
*/
const makeRouter = () => {
	/** Every id with a queue, read or not. */
	const queues = /* @__PURE__ */ new Map();
	/** The ids of `queues` that nobody reads yet, in the order they were first heard of. */
	const unread = /* @__PURE__ */ new Set();
	/** Ids whose notifications were let go of, oldest first. Bounded by `unreadQueries`. */
	const forgotten = /* @__PURE__ */ new Set();
	let ended = false;
	const forget = (id) => {
		const queue = queues.get(id);
		if (queue !== void 0) Queue.shutdownUnsafe(queue);
		queues.delete(id);
		unread.delete(id);
		forgotten.add(id);
		if (forgotten.size > unreadQueries) for (const oldest of forgotten) {
			forgotten.delete(oldest);
			break;
		}
	};
	const makeQueue = Effect.gen(function* () {
		const queue = yield* Queue.bounded(liveBuffer);
		if (ended) Queue.failCauseUnsafe(queue, closedWith("disconnected"));
		return queue;
	});
	const route = (routed) => Effect.gen(function* () {
		if (forgotten.has(routed.id)) return;
		let queue = queues.get(routed.id);
		if (queue === void 0) {
			queue = yield* makeQueue;
			queues.set(routed.id, queue);
			unread.add(routed.id);
			if (unread.size > unreadQueries) for (const oldest of unread) {
				forget(oldest);
				break;
			}
		}
		if ("killed" in routed) {
			Queue.failCauseUnsafe(queue, closedWith("killed"));
			return;
		}
		if (!Queue.offerUnsafe(queue, routed.notification)) Queue.failCauseUnsafe(queue, closedWith("overflow"));
	});
	const notifications = (id) => Stream.unwrap(Effect.gen(function* () {
		if (forgotten.delete(id)) return Stream.fail(new SurrealLiveClosedError({
			reason: "overflow",
			cause: void 0
		}));
		const found = queues.get(id);
		const queue = found ?? (yield* makeQueue);
		if (found === void 0) queues.set(id, queue);
		unread.delete(id);
		return Stream.ensuring(Stream.fromQueue(queue), Effect.sync(() => {
			if (queues.get(id) === queue) queues.delete(id);
		}));
	}));
	const end = Effect.sync(() => {
		ended = true;
		for (const queue of queues.values()) Queue.failCauseUnsafe(queue, closedWith("disconnected"));
	});
	const held = Effect.sync(() => queues.size + forgotten.size);
	return {
		route,
		notifications,
		end,
		held
	};
};
/** The UUID an answer is, or names as text, as `begin`'s answer may; nothing for any other. */
const uuidOf = (answer) => {
	if (answer instanceof Uuid) return answer;
	if (typeof answer !== "string") return void 0;
	try {
		return new Uuid(answer);
	} catch {
		return void 0;
	}
};
/** How long the call that undoes a late answer waits, as the client's clean-ups wait. */
const undoLimit = Duration.seconds(5);
/**
* How many times an undo is handed to the engine, at most, while the engine refuses it with a
* transaction conflict, as the client bounds its clean-ups. A refused undo did nothing.
*/
const undoAttempts = 3;
/**
* Whether an answer is a refusal by a transaction conflict: the error of a statement of a
* query's answer, read by its kind, never its message.
*/
const refusedByConflict = (answer) => Array.isArray(answer) && answer.some((statement) => typeof statement === "object" && statement !== null && Reflect.get(statement, "status") === "ERR" && isTransactionConflict(readServerError(statement)));
/** A call's own deadline, in milliseconds: none when it gives none, or one that is no length. */
const deadlineOf = (call) => call.timeout === void 0 ? void 0 : Option.getOrUndefined(Option.map(Duration.fromInput(call.timeout), Duration.toMillis));
/**
* Builds the transport and the capabilities of an open engine, in the scope that owns it. The
* scope's closing ends them: see the module's comment for the order.
*/
const shapesOf = (native, left = running()) => Effect.gen(function* () {
	const connection = Transport.connection();
	const layerScope = yield* Scope.fork(yield* Effect.scope);
	const status = yield* SubscriptionRef.make("connected");
	const router = makeRouter();
	let open = true;
	let calls = 0;
	let waiting = 0;
	const closing = yield* Deferred.make();
	yield* Effect.addFinalizer(() => Effect.andThen(Effect.sync(() => {
		open = false;
		if (waiting > 0) left.leave();
	}), Effect.andThen(Deferred.succeed(closing, void 0), Effect.andThen(Scope.close(layerScope, Exit.void), Effect.andThen(router.end, SubscriptionRef.set(status, "closed"))))));
	/** A step that waits on the engine, counted in `waiting` while it runs. */
	const counted = (step) => Effect.acquireUseRelease(Effect.sync(() => {
		waiting += 1;
	}), () => step, () => Effect.sync(() => {
		waiting -= 1;
	}));
	/** A step that waits on the engine, ended as `closed` when the layer starts to close. */
	const untilClosed = (method) => (step) => Effect.raceFirst(counted(step), Effect.andThen(Deferred.await(closing), Effect.fail(new SurrealCallTerminatedError({
		method,
		reason: "closed"
	}))));
	/** The engine had the call; whether it ran is not known. */
	const lost = (method) => (rejection) => Effect.andThen(Effect.logDebug("the embedded engine rejected a call", rejection.cause), Effect.fail(new SurrealCallTerminatedError({
		method,
		reason: open ? "disconnected" : "closed"
	})));
	const unavailable = new SurrealConnectionUnavailableError({ reason: "closed" });
	/**
	* The bytes of a call, made only while the engine is open, and only when the check the
	* call carries lets it go: the engine is handed the call in this same turn, so this is
	* the moment it is written (decision 33). A call the check refuses is never handed over.
	*/
	const payloadOf = (call, recheck) => Effect.suspend(() => {
		if (!open) return Effect.fail(unavailable);
		const refused = recheck?.();
		if (refused !== void 0) return Effect.fail(refused);
		calls += 1;
		return encode(wire(calls, call));
	});
	/**
	* Bounds one step of a call by what is left of its deadline, which began at `started`:
	* one deadline for the whole call, however many steps it takes. At the deadline the call
	* fails, as sent once it was handed to the engine. No deadline bounds nothing.
	*/
	const within = (deadline, started, attempt) => (step) => deadline === void 0 ? step : Effect.flatMap(Clock.currentTimeMillis, (now) => Effect.timeoutOrElse(step, {
		duration: Duration.millis(Math.max(0, deadline - (now - started))),
		orElse: () => Effect.fail(attempt.handed ? new SurrealTimeoutError({ sent: true }) : new SurrealTimeoutError({ sent: false }))
	}));
	const copy = (value) => codec.decode(codec.encode(value));
	const sessionView = yield* Transport.sessionLedger(copy);
	const send = (call, recheck) => Effect.flatMap(Clock.currentTimeMillis, (started) => {
		const attempt = { handed: false };
		return within(deadlineOf(call), started, attempt)(payloadOf(call, recheck).pipe(Effect.flatMap((payload) => {
			attempt.handed = true;
			const executed = Effect.catchTag(native.execute(payload), "NativeRejection", lost(call.method));
			const undo = compensationOf(call);
			return untilClosed(call.method)(undo === void 0 ? executed : compensated(executed, undo));
		}), Effect.flatMap(answerOf)));
	});
	/**
	* What undoes a call the engine answered after its caller stopped waiting (ruling 17), as
	* the WebSocket transport does: the call's own, or for a transaction begun late its
	* `cancel`, on the session it was begun on, and for a session attached late its `detach`.
	* A new call, sent once; the call itself is never sent again.
	*/
	const compensationOf = (call) => {
		if (call.compensate !== void 0) return call.compensate;
		const onSession = call.session === void 0 ? {} : { session: call.session };
		if (call.method === "attach") return () => ({
			method: "detach",
			params: [],
			...onSession
		});
		if (call.method !== "begin") return void 0;
		return (answer) => {
			const uuid = uuidOf(answer);
			return uuid === void 0 ? void 0 : {
				method: "cancel",
				params: [uuid],
				...onSession
			};
		};
	};
	/**
	* Hands the engine an undo, and again while it refuses it with a transaction conflict,
	* `undoAttempts` times in all. Any other answer ends it.
	*/
	const sendUndo = (call, left$1) => Effect.matchEffect(send(call), {
		onFailure: (error) => left$1 > 1 && isTransactionConflict(error) ? sendUndo(call, left$1 - 1) : Effect.fail(error),
		onSuccess: (answer) => left$1 > 1 && refusedByConflict(answer) ? sendUndo(call, left$1 - 1) : Effect.succeed(answer)
	});
	/**
	* The call that undoes a late answer, as the WebSocket transport's clean-ups are
	* (decision 21): within the clean-up limit, sent again only while the engine refuses it
	* with a transaction conflict, a bounded number of times, and a failure or a timeout is
	* logged as a warning, never tried again.
	*/
	const undoOnce = (call) => Effect.ignore(Effect.timeoutOrElse(sendUndo(call, undoAttempts), {
		duration: undoLimit,
		orElse: () => Effect.logWarning(`surrealdb: ${call.method} of a late answer timed out, and is not tried again`)
	}), {
		log: "Warn",
		message: `surrealdb: ${call.method} of a late answer failed, and is not tried again`
	});
	/**
	* The engine's answer to a call that may make something on it. The engine is given the
	* call apart from its caller, in the layer's scope: a caller that stops waiting, at its
	* deadline or interrupted, leaves the engine to answer, and what that answer made is
	* undone, once. The layer's closing ends both, as it ends every call.
	*/
	const compensated = (executed, undo) => Effect.gen(function* () {
		const answered = yield* Deferred.make();
		yield* Effect.forkIn(Deferred.into(counted(executed), answered), layerScope);
		return yield* Effect.onInterrupt(Deferred.await(answered), () => Effect.asVoid(Effect.forkIn(Deferred.await(answered).pipe(Effect.flatMap(answerOf), Effect.flatMap((answer) => {
			const next = undo(answer);
			return next === void 0 ? Effect.void : undoOnce(next);
		}), Effect.ignore), layerScope)));
	});
	function request(call) {
		const sent = "recheck" in call ? send(call, call.recheck) : send(call);
		return sessionView.observe(call, sent);
	}
	function stream(call) {
		return Stream.flatMap("recheck" in call ? frames(call, call.recheck) : frames(call), chunker());
	}
	const frames = (call, recheck) => Stream.unwrap(Effect.gen(function* () {
		const started = yield* Clock.currentTimeMillis;
		const attempt = { handed: false };
		const bounded = within(deadlineOf(call), started, attempt);
		const payload = yield* payloadOf(call.method === "query" ? {
			...call,
			method: "query_stream"
		} : call, recheck);
		attempt.handed = true;
		const frames$1 = yield* Effect.acquireRelease(bounded(untilClosed(call.method)(Effect.catchTag(native.queryStream(payload), "NativeRejection", lost(call.method)))), (opened) => Effect.asVoid(Effect.forkIn(counted(opened.close), layerScope)));
		return Stream.unfold(void 0, () => bounded(untilClosed(call.method)(Effect.catchTag(frames$1.next, "NativeRejection", lost(call.method)))).pipe(Effect.flatMap((bytes) => bytes === null ? Effect.succeed(void 0) : Effect.map(decode(bytes), (frame) => [frame, void 0]))));
	}));
	yield* Effect.forkScoped(Effect.gen(function* () {
		for (;;) {
			const bytes = yield* native.notification;
			if (bytes === null) return;
			const payload = yield* Effect.option(decode(bytes));
			const routed = payload._tag === "Some" ? routeOf(payload.value) : void 0;
			if (routed === void 0) {
				yield* Effect.logDebug("an engine notification names no live query");
				continue;
			}
			yield* router.route(routed);
		}
	}).pipe(Effect.catchTag("NativeRejection", (rejection) => Effect.logDebug("the embedded engine stopped its notifications", rejection.cause)), Effect.ensuring(router.end)));
	const unsupported = (feature) => new SurrealUnsupportedFeatureError({
		feature,
		version: native.version
	});
	/**
	* The transaction id of `begin`'s answer, made only from a UUID: the answer, or text that
	* reads as one. Anything else is an answer the client cannot use, and fails here, so a
	* later `new Uuid` of the id, in `commit` or in a call's `txn`, cannot throw.
	*/
	const transactionOf = (answer) => {
		const unexpected = new SurrealProtocolError({
			reason: "unexpected-answer",
			cause: answer
		});
		if (!(answer instanceof Uuid) && typeof answer !== "string") return Effect.fail(unexpected);
		return Effect.try({
			try: () => {
				const uuid = answer instanceof Uuid ? answer : new Uuid(answer);
				return uuid.toString();
			},
			catch: () => unexpected
		});
	};
	const transport = {
		connection,
		request,
		copy,
		session: sessionView.session,
		credentials: sessionView.credentials,
		supports: (feature) => versionSupports(native.version, feature),
		status: {
			current: SubscriptionRef.get(status),
			changes: SubscriptionRef.changes(status)
		}
	};
	const live = {
		capability: "live",
		connection,
		notifications: router.notifications
	};
	const sessions = {
		capability: "sessions",
		connection,
		attach: Effect.suspend(() => {
			const session = Uuid.v4().toString();
			return Effect.as(request({
				method: "attach",
				params: [],
				session
			}), session);
		}),
		detach: (session) => Effect.asVoid(request({
			method: "detach",
			params: [],
			session
		}))
	};
	const sessionOf = (session) => session === void 0 ? {} : { session };
	function begin(session, options = {}) {
		if (!versionSupports(native.version, "transactions")) return Effect.fail(unsupported("transactions"));
		const call = {
			method: "begin",
			params: [],
			...sessionOf(session),
			...options.timeout === void 0 ? {} : { timeout: options.timeout }
		};
		return Effect.flatMap("recheck" in options ? send(call, options.recheck) : send(call), transactionOf);
	}
	const transactions = {
		capability: "transactions",
		connection,
		begin,
		commit: (transaction, session) => Effect.asVoid(request({
			method: "commit",
			params: [new Uuid(transaction)],
			...sessionOf(session)
		})),
		cancel: (transaction, session) => Effect.asVoid(request({
			method: "cancel",
			params: [new Uuid(transaction)],
			...sessionOf(session)
		}))
	};
	const streaming = {
		capability: "streaming",
		connection,
		stream
	};
	/**
	* An import or an export, handed to the engine's own function as 2.2.2 handed it: only
	* while the engine is open and the check lets it go, under its one deadline. The engine
	* refuses one with the server's error as text, read as an internal error: an engine
	* gives no kind for it.
	*/
	const transferred = (run, request$1) => Effect.suspend(() => {
		const attempt = { handed: false };
		const handed = Effect.suspend(() => {
			if (!open) return Effect.fail(unavailable);
			const refused = request$1.recheck();
			if (refused !== void 0) return Effect.fail(refused);
			attempt.handed = true;
			return Effect.catchTag(run(), "NativeRejection", (rejection) => Effect.fail(readServerError({ message: messageOf(rejection.cause) })));
		});
		return Effect.timeoutOrElse(handed, {
			duration: request$1.timeout,
			orElse: () => Effect.fail(attempt.handed ? new SurrealTimeoutError({ sent: true }) : new SurrealTimeoutError({ sent: false }))
		});
	});
	const transfer = {
		capability: "transfer",
		connection,
		via: {
			kind: "engine",
			import: (text, request$1) => transferred(() => native.import(text), request$1),
			export: (options, request$1) => transferred(() => native.export(options), request$1)
		}
	};
	return {
		transport,
		live,
		sessions,
		transactions,
		streaming,
		transfer
	};
});
/**
* The layer of an engine: `open` acquires the engine in the layer's scope, and releases it when
* the scope closes, with `release` and the `Running` it is given. Its channels are exactly
* `Transport.EngineTransportLayer`'s, which `typecheck/engines/layers.ts` asserts on the
* implementation before any signature widens it.
*/
const layer = (open) => Layer.unwrap(Effect.suspend(() => {
	const left = running();
	return Effect.map(Effect.flatMap(open(left), (native) => shapesOf(native, left)), (shapes) => Layer.mergeAll(Layer.succeed(SurrealTransport, shapes.transport), Layer.succeed(Capability.Live, shapes.live), Layer.succeed(Capability.Sessions, shapes.sessions), Layer.succeed(Capability.Transactions, shapes.transactions), Layer.succeed(Capability.Streaming, shapes.streaming), Layer.succeed(Capability.Transfer, shapes.transfer)));
}));

//#endregion
//#region src-ts/local.ts
const rejected$1 = (cause) => new NativeRejection({ cause });
/**
* The module is instantiated once per thread, however many engines open: a second
* instantiation running beside the first would replace the memory the first engine uses.
*/
let instantiating;
const instantiate = Effect.tryPromise({
	try: () => {
		instantiating ??= init();
		return instantiating;
	},
	catch: (cause) => new SurrealConnectError({
		attempts: 1,
		cause
	})
});
/** One chunk of one of the engine's streams, which are typed as any value. */
const chunkOf = (result) => result.done ? Effect.succeed(null) : result.value instanceof Uint8Array ? Effect.succeed(result.value) : Effect.fail(rejected$1(result.value));
/** Reads a stream of the engine one chunk at a time: each read is one pull of the engine. */
const readerOf = (reader) => ({
	next: Effect.flatMap(Effect.tryPromise({
		try: () => reader.read(),
		catch: rejected$1
	}), chunkOf),
	close: Effect.ignore(Effect.tryPromise({
		try: () => reader.cancel(),
		catch: rejected$1
	}))
});
const framesOf$1 = (stream) => readerOf(stream.getReader());
/** How long a close waits for the engine to close its storage, when it left no call running. */
const releaseLimit = Duration.seconds(5);
/**
* Opens the engine in the current scope, and closes and frees it when the scope closes. The
* engine's close waits for a call it still runs, so a close that ended one does not wait for it
* (`release`).
*/
const openLocal = (endpoint, options, left) => Effect.gen(function* () {
	yield* instantiate;
	const engine = yield* Effect.acquireRelease(Effect.tryPromise({
		try: () => SurrealWasmEngine.connect(endpoint, options),
		catch: (cause) => new SurrealConnectError({
			attempts: 1,
			cause
		})
	}), (opened) => Effect.andThen(release(left, Effect.tryPromise({
		try: () => opened.close(),
		catch: rejected$1
	}), releaseLimit), Effect.ignore(Effect.try({
		try: () => opened.free(),
		catch: rejected$1
	}))));
	const notifications = yield* Effect.acquireRelease(Effect.sync(() => readerOf(engine.notifications().getReader())), (reader) => reader.close);
	const native = {
		version: SurrealWasmEngine.version(),
		execute: (payload) => Effect.tryPromise({
			try: () => engine.execute(payload),
			catch: rejected$1
		}),
		queryStream: (payload) => Effect.map(Effect.tryPromise({
			try: () => engine.query_stream(payload),
			catch: rejected$1
		}), framesOf$1),
		notification: notifications.next,
		import: (text) => Effect.tryPromise({
			try: () => engine.import(text),
			catch: rejected$1
		}),
		export: (options$1) => Effect.tryPromise({
			try: () => engine.export(options$1),
			catch: rejected$1
		})
	};
	return native;
});

//#endregion
//#region src-ts/remote.ts
/** How long closing waits for the worker to close its engine before it terminates the worker. */
const closeLimit = Duration.seconds(5);
const rejected = (cause) => new NativeRejection({ cause });
/** The frames of one query, pulled over its own port: one request, one frame. */
const framesOf = (port, death) => {
	let waiting;
	let ended = false;
	const finish = (exit) => {
		const settle = waiting;
		waiting = void 0;
		if (settle !== void 0) Deferred.doneUnsafe(settle, exit);
	};
	const end = () => {
		ended = true;
		death.waiting.delete(died);
		port.close();
	};
	/** The worker died: the pull waiting fails, and so does every later one. */
	const died = (rejection) => {
		end();
		finish(Exit.fail(rejection));
	};
	death.waiting.add(died);
	port.onmessage = (event) => {
		const reply = event.data;
		if (reply.kind === "frame") return finish(Exit.succeed(reply.value));
		end();
		finish(reply.kind === "done" ? Exit.succeed(null) : Exit.fail(rejected(reply.error)));
	};
	const post = (request) => port.postMessage(request);
	return {
		next: Effect.suspend(() => {
			if (death.cause !== void 0) return Effect.fail(death.cause);
			if (ended) return Effect.succeed(null);
			const settle = Deferred.makeUnsafe();
			waiting = settle;
			post({ kind: "pull" });
			return Deferred.await(settle);
		}),
		close: Effect.sync(() => {
			if (ended) return;
			if (death.cause === void 0) post({ kind: "cancel" });
			end();
			finish(Exit.succeed(null));
		})
	};
};
/** Opens a worker and its engine in the current scope. */
const openWorker = (createWorker, endpoint, options, left) => Effect.gen(function* () {
	const failed = (cause) => new SurrealConnectError({
		attempts: 1,
		cause
	});
	const worker = yield* Effect.acquireRelease(Effect.try({
		try: createWorker,
		catch: failed
	}), (opened) => Effect.sync(() => opened.terminate()));
	const pending = /* @__PURE__ */ new Map();
	let count = 0;
	const death = {
		cause: void 0,
		waiting: /* @__PURE__ */ new Set()
	};
	const onMessage = (event) => {
		const reply = event.data;
		const settle = pending.get(reply.id);
		if (settle === void 0) return;
		pending.delete(reply.id);
		Deferred.doneUnsafe(settle, reply.ok ? Exit.succeed(reply.value) : Exit.fail(rejected(reply.error)));
	};
	/**
	* A worker that failed to load or died answers nothing: the death is latched, and every
	* waiting request and frame pull fails with it.
	*/
	const onError = (event) => {
		const rejection = death.cause ?? rejected(event instanceof ErrorEvent ? event.message : event.type);
		death.cause = rejection;
		for (const settle of pending.values()) Deferred.doneUnsafe(settle, Exit.fail(rejection));
		pending.clear();
		for (const fail of [...death.waiting]) fail(rejection);
	};
	yield* Effect.acquireRelease(Effect.sync(() => {
		worker.addEventListener("message", onMessage);
		worker.addEventListener("error", onError);
	}), () => Effect.sync(() => {
		worker.removeEventListener("message", onMessage);
		worker.removeEventListener("error", onError);
		const closed = rejected("the worker was closed");
		for (const settle of pending.values()) Deferred.doneUnsafe(settle, Exit.fail(closed));
		pending.clear();
		for (const fail of [...death.waiting]) fail(closed);
	}));
	/** One request and its answer, of the type its kind has. */
	const ask = (kind, request, transfer = []) => Effect.acquireUseRelease(Effect.suspend(() => {
		if (death.cause !== void 0) return Effect.fail(death.cause);
		count += 1;
		const settle = Deferred.makeUnsafe();
		pending.set(count, settle);
		worker.postMessage({
			...request,
			id: count,
			kind
		}, transfer);
		return Effect.succeed({
			id: count,
			settle
		});
	}), ({ settle }) => Effect.map(Deferred.await(settle), (value) => value), ({ id }) => Effect.sync(() => pending.delete(id)));
	const version = yield* Effect.acquireRelease(Effect.mapError(ask("connect", {
		endpoint,
		options
	}), (rejection) => failed(rejection.cause)), () => release(left, Effect.asVoid(ask("close", {})), closeLimit), { interruptible: true });
	const native = {
		version,
		execute: (payload) => ask("execute", { payload }),
		queryStream: (payload) => Effect.suspend(() => {
			const { port1, port2 } = new MessageChannel();
			return Effect.map(Effect.onExit(ask("query-stream", {
				payload,
				port: port2
			}, [port2]), (exit) => Exit.isFailure(exit) ? Effect.sync(() => port1.close()) : Effect.void), () => framesOf(port1, death));
		}),
		notification: ask("notification", {}),
		import: (text) => Effect.asVoid(ask("import", { input: text })),
		export: (options$1) => ask("export", { config: options$1 })
	};
	return native;
});

//#endregion
//#region src-ts/index.ts
/** The address the engine opens. `memory` is its `mem://`. */
const endpointOf = (storage) => storage === "memory" ? "mem://" : storage;
const defaultWorker = () => new Worker(new URL(
	/* @vite-ignore */
	"./worker-agent.mjs",
	import.meta.url
), { type: "module" });
const WasmEngine = Object.freeze({
	layerLocal: (options) => layer((left) => openLocal(endpointOf(options.storage), options.engine, left)),
	layerWorker: (options) => layer((left) => openWorker(options.createWorker ?? defaultWorker, endpointOf(options.storage), options.engine, left))
});

//#endregion
export { WasmEngine };