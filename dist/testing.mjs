import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import { Capability, CborCodec, SurrealCallTerminatedError, SurrealConnectionUnavailableError, SurrealEncodeError, SurrealEndpointTerminatedError, SurrealHttpError, SurrealLiveClosedError, SurrealProtocolError, SurrealTimeoutError, SurrealTransport, SurrealUnsupportedFeatureError, Transport, serverFeatures } from "./index.mjs";

//#region src/testing/TestTransport.ts
/** The constructors of each fault. Each fault is frozen. */
const Fault = Object.freeze({
	refuse: (reason) => Object.freeze({
		_tag: "Refuse",
		reason
	}),
	stall: Object.freeze({ _tag: "Stall" }),
	drop: Object.freeze({ _tag: "Drop" }),
	delay: (duration) => Object.freeze({
		_tag: "Delay",
		duration
	}),
	hold: Object.freeze({ _tag: "Hold" }),
	garble: Object.freeze({ _tag: "Garble" })
});
/**
* A call that was written to the scripted server, in the order it was written. An instance of a
* class this module does not export, so `release` takes only what the transport itself recorded.
*/
var ReceivedRecord = class {
	#received = true;
	call;
	/** The clock's time, in milliseconds, when the call was written. */
	at;
	constructor(call, at) {
		this.call = call;
		this.at = at;
		Object.freeze(this);
	}
	/** True for every record the transport made. It reads a private field. */
	get genuine() {
		return this.#received;
	}
};
/** The controls of the scripted transport in the context. */
var TestTransport = class extends Context.Service()("surrealdb/testing/TestTransport") {};
const nullAnswer = Effect.succeed(null);
/**
* Builds the transport, its controls and every capability's value. The layers below provide
* what each kind of transport has.
*/
const build = (options) => Effect.gen(function* () {
	const connection = Transport.connection();
	const wire = new CborCodec({});
	const features = new Set(options.features ?? serverFeatures);
	const version = options.version ?? "surrealdb-3.0.0";
	const script = options.script ?? {};
	const status = yield* SubscriptionRef.make(options.startup === "connecting" ? "connecting" : "connected");
	let link = options.startup === "connecting" ? {
		phase: "waiting",
		ready: Deferred.makeUnsafe()
	} : { phase: "connected" };
	const inFlight = /* @__PURE__ */ new Set();
	const received = [];
	const holding = [];
	const rules = [];
	const live = /* @__PURE__ */ new Map();
	let sessions = 0;
	let transactions = 0;
	/** The first rule that matches the call, used once. */
	const takeFault = (method) => {
		const index = rules.findIndex((rule$1) => rule$1.method === void 0 || rule$1.method === method);
		const rule = rules[index];
		if (rule === void 0) return void 0;
		rule.remaining -= 1;
		if (rule.remaining <= 0) rules.splice(index, 1);
		return rule.fault;
	};
	const liveQueue = (id) => {
		const found = live.get(id);
		if (found !== void 0) return Effect.succeed(found);
		return Effect.map(Queue.unbounded(), (queue) => {
			live.set(id, queue);
			return queue;
		});
	};
	/** Ends every live query's stream with `reason`, after what it holds. */
	const endLive = (reason) => Effect.suspend(() => {
		const queues = [...live.values()];
		return Effect.forEach(queues, (queue) => Queue.fail(queue, new SurrealLiveClosedError({
			reason,
			cause: void 0
		})), { discard: true });
	});
	/** Ends every written call, in one step. */
	const endWritten = (reason) => {
		const ending = [...inFlight];
		inFlight.clear();
		for (const call of ending) Deferred.doneUnsafe(call.ended, Exit.fail(new SurrealCallTerminatedError({
			method: call.method,
			reason
		})));
		holding.length = 0;
	};
	const disconnect = Effect.suspend(() => {
		if (link.phase !== "connected") return Effect.void;
		link = {
			phase: "waiting",
			ready: Deferred.makeUnsafe()
		};
		endWritten("disconnected");
		return Effect.andThen(SubscriptionRef.set(status, "reconnecting"), endLive("disconnected"));
	});
	const connect = Effect.suspend(() => {
		if (link.phase !== "waiting") return Effect.void;
		const { ready } = link;
		link = { phase: "connected" };
		Deferred.doneUnsafe(ready, Exit.void);
		return SubscriptionRef.set(status, "connected");
	});
	/** Done when the connection closes: what ends a request to an endpoint in flight. */
	const shut = Deferred.makeUnsafe();
	const close = (reason = "closed") => Effect.suspend(() => {
		if (link.phase === "closed") return Effect.void;
		const before = link;
		link = {
			phase: "closed",
			reason
		};
		Deferred.doneUnsafe(shut, Exit.void);
		if (before.phase === "waiting") Deferred.doneUnsafe(before.ready, Exit.fail(new SurrealConnectionUnavailableError({ reason })));
		endWritten("closed");
		return Effect.andThen(SubscriptionRef.set(status, "closed"), endLive("disconnected"));
	});
	/** Waits until the connection is ready, or fails if it is closed. */
	const admitted = Effect.suspend(() => {
		switch (link.phase) {
			case "connected": return Effect.void;
			case "closed": return Effect.fail(new SurrealConnectionUnavailableError({ reason: link.reason }));
			case "waiting": return Effect.andThen(Deferred.await(link.ready), admitted);
		}
	});
	/** What the script answers to a call. */
	const answerOf = (call) => {
		const handler = script[call.method];
		if (handler !== void 0) return handler(call);
		if (call.method === "version") return Effect.succeed(version);
		if (call.method === "begin") {
			transactions += 1;
			return Effect.succeed(`transaction-${transactions}`);
		}
		return nullAnswer;
	};
	/** The life of one written call, with the fault it was given. */
	const written = (call, record, fault) => {
		const answered = (() => {
			if (fault === void 0) return answerOf(call);
			switch (fault._tag) {
				case "Stall": return Effect.never;
				case "Drop": return Effect.andThen(disconnect, Effect.never);
				case "Delay": return Effect.andThen(Effect.sleep(fault.duration), answerOf(call));
				case "Hold": return Effect.flatMap(Effect.exit(answerOf(call)), (answer) => {
					const held = {
						received: record,
						answer,
						released: Deferred.makeUnsafe()
					};
					holding.push(held);
					return Effect.ensuring(Effect.flatten(Deferred.await(held.released)), Effect.sync(() => {
						const index = holding.indexOf(held);
						if (index >= 0) holding.splice(index, 1);
					}));
				});
				case "Garble": return Effect.fail(new SurrealProtocolError({
					reason: "unreadable-frame",
					cause: fault
				}));
			}
		})();
		const flight = {
			method: call.method,
			ended: Deferred.makeUnsafe()
		};
		inFlight.add(flight);
		return Effect.ensuring(Effect.raceFirst(answered, Deferred.await(flight.ended)), Effect.sync(() => {
			inFlight.delete(flight);
		}));
	};
	const timedOut = (attempt) => attempt.written ? Effect.fail(new SurrealTimeoutError({ sent: true })) : Effect.fail(new SurrealTimeoutError({ sent: false }));
	/** The encoding error of a call's parameters, if the wire cannot carry them. */
	const unencodable = (call) => {
		try {
			wire.encode(call.params);
			return void 0;
		} catch (cause) {
			return new SurrealEncodeError({
				path: "",
				cause
			});
		}
	};
	/**
	* One call. A check it carries is made in the turn the call is about to be written, after
	* the wait for a connection, as the real transports make it: a call it refuses is not
	* written, is not received, and fails with the check's error.
	*/
	const copy = (value) => wire.decode(wire.encode(value));
	const sessionView = yield* Transport.sessionLedger(copy);
	const send = (call, recheck) => Effect.suspend(() => {
		const attempt = { written: false };
		const life = Effect.andThen(admitted, Effect.flatMap(Clock.currentTimeMillis, (at) => {
			if (link.phase === "closed") return Effect.fail(new SurrealConnectionUnavailableError({ reason: link.reason }));
			if (link.phase === "waiting") return life;
			const withheld = recheck?.();
			if (withheld !== void 0) return Effect.fail(withheld);
			const fault = takeFault(call.method);
			if (fault?._tag === "Refuse") return Effect.fail(new SurrealConnectionUnavailableError({ reason: fault.reason }));
			const refused = unencodable(call);
			if (refused !== void 0) return Effect.fail(refused);
			const record = new ReceivedRecord(Object.freeze({ ...call }), at);
			received.push(record);
			attempt.written = true;
			return written(call, record, fault);
		}));
		const deadline = call.timeout ?? options.requestTimeout;
		return deadline === void 0 ? life : Effect.timeoutOrElse(life, {
			duration: deadline,
			orElse: () => timedOut(attempt)
		});
	});
	/** The fields of a call, each read by its name: a check it carries is not one of them. */
	const fieldsOf = (call) => ({
		method: call.method,
		params: call.params,
		...call.session === void 0 ? {} : { session: call.session },
		...call.transaction === void 0 ? {} : { transaction: call.transaction },
		...call.timeout === void 0 ? {} : { timeout: call.timeout }
	});
	function request(call) {
		const sent = "recheck" in call ? send(fieldsOf(call), call.recheck) : send(call);
		return sessionView.observe(call, sent);
	}
	const unsupported = (feature) => new SurrealUnsupportedFeatureError({
		feature,
		version
	});
	function begin(session, options$1 = {}) {
		if (!features.has("transactions")) return Effect.fail(unsupported("transactions"));
		const call = inSession({
			method: "begin",
			params: []
		}, session);
		const timed = options$1.timeout === void 0 ? call : {
			...call,
			timeout: options$1.timeout
		};
		return Effect.flatMap("recheck" in options$1 ? send(timed, options$1.recheck) : send(timed), transactionOf);
	}
	/** A list is streamed one row to a chunk, and anything else is the statement's value. */
	const chunksOf = (answer) => Stream.concat(Array.isArray(answer) ? Stream.fromIterable(answer.map((row, batch) => ({
		kind: "rows",
		statement: 0,
		batch,
		rows: [row]
	}))) : Stream.make({
		kind: "single",
		statement: 0,
		batch: 0,
		value: answer
	}), Stream.make({
		kind: "finished",
		statement: 0,
		batch: Array.isArray(answer) ? answer.length : 1
	}));
	function stream(call) {
		if (!features.has("query-streaming")) return Stream.fail(unsupported("query-streaming"));
		const answer = "recheck" in call ? send(fieldsOf(call), call.recheck) : send(call);
		return Stream.unwrap(Effect.map(answer, chunksOf));
	}
	const transport = Object.freeze({
		connection,
		request,
		copy,
		session: sessionView.session,
		credentials: sessionView.credentials,
		supports: (feature) => features.has(feature),
		status: Object.freeze({
			current: SubscriptionRef.get(status),
			changes: SubscriptionRef.changes(status)
		})
	});
	const controls = Object.freeze({
		inject: (fault, faultOptions) => Effect.sync(() => {
			rules.push({
				fault,
				method: faultOptions?.method,
				remaining: faultOptions?.times ?? 1
			});
		}),
		received: Effect.sync(() => Object.freeze([...received])),
		held: Effect.sync(() => Object.freeze(holding.map((held) => held.received))),
		release: (order) => Effect.sync(() => {
			const chosen = order === void 0 ? holding.splice(0) : order.flatMap((record) => {
				const index = holding.findIndex((held) => held.received === record);
				return index < 0 ? [] : holding.splice(index, 1);
			});
			for (const held of chosen) Deferred.doneUnsafe(held.released, Exit.succeed(held.answer));
			return chosen.length;
		}),
		connect,
		disconnect,
		close,
		notify: (id, notification) => Effect.flatMap(liveQueue(id), (queue) => Effect.asVoid(Queue.offer(queue, notification))),
		kill: (id) => Effect.flatMap(liveQueue(id), (queue) => Effect.asVoid(Queue.fail(queue, new SurrealLiveClosedError({
			reason: "killed",
			cause: void 0
		}))))
	});
	const liveShape = Object.freeze({
		capability: "live",
		connection,
		notifications: (id) => Stream.unwrap(Effect.map(liveQueue(id), (queue) => Stream.fromQueue(queue)))
	});
	const sessionsShape = Object.freeze({
		capability: "sessions",
		connection,
		attach: Effect.suspend(() => {
			sessions += 1;
			const session = `session-${sessions}`;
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
	});
	const transactionsShape = Object.freeze({
		capability: "transactions",
		connection,
		begin,
		commit: (transaction, session) => Effect.asVoid(request(inSession({
			method: "commit",
			params: [],
			transaction
		}, session))),
		cancel: (transaction, session) => Effect.asVoid(request(inSession({
			method: "cancel",
			params: [],
			transaction
		}, session)))
	});
	const streamingShape = Object.freeze({
		capability: "streaming",
		connection,
		stream
	});
	const answerEndpoint = options.endpoints ?? (() => Effect.succeed({
		status: 200,
		contentType: null,
		body: new Uint8Array()
	}));
	const endpointRequest = (endpoint) => Effect.suspend(() => {
		if (link.phase === "closed") return Effect.fail(new SurrealConnectionUnavailableError({ reason: link.reason }));
		const refused = endpoint.recheck();
		if (refused !== void 0) return Effect.fail(refused);
		const answered = Effect.raceFirst(answerEndpoint(endpoint), Effect.andThen(Deferred.await(shut), Effect.fail(new SurrealEndpointTerminatedError({
			path: endpoint.path,
			reason: "closed"
		}))));
		const deadline = endpoint.timeout ?? options.requestTimeout;
		return deadline === void 0 ? answered : Effect.timeoutOrElse(answered, {
			duration: deadline,
			orElse: () => Effect.fail(new SurrealTimeoutError({ sent: true }))
		});
	});
	const endpointsShape = Object.freeze({
		capability: "endpoints",
		connection,
		request: endpointRequest,
		stream: (endpoint) => Stream.unwrap(Effect.map(endpointRequest(endpoint), (answered) => answered.status === 200 ? Stream.make(answered.body) : Stream.fail(new SurrealHttpError({
			status: answered.status,
			body: new TextDecoder().decode(answered.body)
		}))))
	});
	yield* Effect.addFinalizer(() => close("closed"));
	return {
		transport,
		controls,
		liveShape,
		sessionsShape,
		transactionsShape,
		streamingShape,
		endpointsShape
	};
});
/** The id of a transaction, read from the answer to `begin`. */
const transactionOf = (answer) => {
	if (typeof answer !== "string") return Effect.fail(new SurrealProtocolError({
		reason: "unexpected-answer",
		cause: answer
	}));
	const transaction = answer;
	return Effect.succeed(transaction);
};
/** The call, in the session when there is one. */
const inSession = (call, session) => session === void 0 ? call : {
	...call,
	session
};
const callsOnly = (built) => Context.make(SurrealTransport, built.transport).pipe(Context.add(TestTransport, built.controls), Context.add(Capability.Endpoints, built.endpointsShape), Context.add(Capability.Transfer, {
	capability: "transfer",
	connection: built.endpointsShape.connection,
	via: {
		kind: "endpoints",
		endpoints: built.endpointsShape
	}
}));
const everyCapability = (built) => callsOnly(built).pipe(Context.add(Capability.Live, built.liveShape), Context.add(Capability.Sessions, built.sessionsShape), Context.add(Capability.Transactions, built.transactionsShape), Context.add(Capability.Streaming, built.streamingShape));
/**
* A scripted transport with every capability. Closing its scope closes the connection: written
* calls are terminated and waiting ones refused.
*/
const layer = (options = {}) => Layer.effectContext(Effect.map(build(options), everyCapability));
/** A scripted transport with none of the four capabilities, for code that runs over HTTP. */
const layerCallsOnly = (options = {}) => Layer.effectContext(Effect.map(build(options), callsOnly));

//#endregion
export { Fault, TestTransport, layer, layerCallsOnly };