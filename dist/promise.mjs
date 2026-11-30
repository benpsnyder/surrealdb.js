import { Auth, LIVE_ACTIONS, Surreal, SurrealAlreadyExistsError, SurrealAlreadyExistsError as SurrealAlreadyExistsError$1, SurrealAuthResolverError, SurrealAuthResolverError as SurrealAuthResolverError$1, SurrealAuthenticationError, SurrealAuthenticationError as SurrealAuthenticationError$1, SurrealCallTerminatedError, SurrealCallTerminatedError as SurrealCallTerminatedError$1, SurrealConfigurationError, SurrealConfigurationError as SurrealConfigurationError$1, SurrealConnectError, SurrealConnectError as SurrealConnectError$1, SurrealConnectionUnavailableError, SurrealConnectionUnavailableError as SurrealConnectionUnavailableError$1, SurrealDecodeError, SurrealDecodeError as SurrealDecodeError$1, SurrealEncodeError, SurrealEncodeError as SurrealEncodeError$1, SurrealEndpointTerminatedError, SurrealExpressionError, SurrealHttpError, SurrealHttpError as SurrealHttpError$1, SurrealImportError, SurrealLiveClosedError, SurrealLiveClosedError as SurrealLiveClosedError$1, SurrealNotAllowedError, SurrealNotAllowedError as SurrealNotAllowedError$1, SurrealNotFoundError, SurrealNotFoundError as SurrealNotFoundError$1, SurrealProtocolError, SurrealProtocolError as SurrealProtocolError$1, SurrealQueryError, SurrealQueryError as SurrealQueryError$1, SurrealSerializationError, SurrealSerializationError as SurrealSerializationError$1, SurrealServerConnectionError, SurrealServerConnectionError as SurrealServerConnectionError$1, SurrealServerInternalError, SurrealServerInternalError as SurrealServerInternalError$1, SurrealThrownError, SurrealThrownError as SurrealThrownError$1, SurrealTimeoutError, SurrealTimeoutError as SurrealTimeoutError$1, SurrealTransactionOutcomeUnknownError, SurrealTransactionOutcomeUnknownError as SurrealTransactionOutcomeUnknownError$1, SurrealUnsuccessfulApiError, SurrealUnsuccessfulApiError as SurrealUnsuccessfulApiError$1, SurrealUnsupportedFeatureError, SurrealUnsupportedFeatureError as SurrealUnsupportedFeatureError$1, SurrealUnsupportedVersionError, SurrealUnsupportedVersionError as SurrealUnsupportedVersionError$1, SurrealUsageError, SurrealUsageError as SurrealUsageError$1, SurrealValidationError, SurrealValidationError as SurrealValidationError$1, delivery, deliveryOf, isTransactionConflict, timeoutOf } from "./index.mjs";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as Clock from "effect/Clock";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Pull from "effect/Pull";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as Option from "effect/Option";

//#region src/promise/iterate.ts
/** When a loop must end, by the runtime's clock. A timeout that is not a duration is a defect. */
const deadlineOf = (timeout) => timeout === void 0 ? Effect.succeed(void 0) : Effect.flatMap(Effect.sync(() => Duration.toMillis(timeout)), (millis) => Effect.map(Clock.currentTimeMillis, (now) => now + millis));
/** The iterable of a stream that needs `R`, run by `runner`, inside `runner`'s scope. */
const iterate = (runner, stream, options) => ({ [Symbol.asyncIterator]: () => new Loop(runner, stream, options) });
/** A loop that has already ended. */
const ended = () => ({
	next: () => Promise.resolve(finished),
	return: () => Promise.resolve(finished)
});
/** The iterator of one loop. Its calls are served one at a time, in the order they were made. */
var Loop = class {
	#open;
	#buffer = [];
	#index = 0;
	#done = false;
	/** Set by `return`: a pull that its closing interrupts settles `done`, not rejected. */
	#returned = false;
	#ending;
	#last = Promise.resolve();
	constructor(runner, stream, options, onEnd = () => Promise.resolve()) {
		this.runner = runner;
		this.stream = stream;
		this.options = options;
		this.onEnd = onEnd;
	}
	next() {
		return this.#serial(() => this.#next());
	}
	/**
	* Ends the loop early: closes its scope and so stops the stream. The scope closes first, not
	* in turn, so a pull that waits is interrupted and its `next` settles `done`; only then does
	* `return` take its turn. Waiting behind that pull would wait for an element that may never
	* come.
	*/
	return() {
		this.#returned = true;
		const ending = this.#end();
		return this.#serial(() => ending.then(() => finished));
	}
	#serial(task) {
		const result = this.#last.then(task, task);
		this.#last = result.then(() => void 0, () => void 0);
		return result;
	}
	#next() {
		if (this.#done) return Promise.resolve(finished);
		if (this.#index < this.#buffer.length) {
			const value = this.#buffer[this.#index];
			this.#index += 1;
			return Promise.resolve({
				done: false,
				value
			});
		}
		const open = this.#open;
		if (open === void 0) {
			const opening = {
				signal: this.options?.signal,
				requestTimeout: this.options?.requestTimeout
			};
			return this.runner.run(this.#start(), opening).then((started) => {
				if (this.#done) return this.runner.release(started.scope).then(() => finished);
				this.#open = started;
				return this.#next();
			}, (reason) => {
				this.#done = true;
				return this.#returned ? finished : Promise.reject(reason);
			});
		}
		return this.#remaining(open).then((timeout) => this.runner.settle(open.pull, this.#callOptions(timeout)).then((chunk) => {
			if (chunk === void 0) return this.#end().then(() => finished);
			this.#buffer = chunk;
			this.#index = 0;
			return this.#next();
		}, (reason) => this.#end().then(() => this.#returned ? finished : Promise.reject(reason))));
	}
	/**
	* Opens the loop's scope as a child of the runner's, and the pull of the stream inside it. A
	* pull does not settle by itself once its scope has closed, so each pull also waits for the
	* scope to close, and is interrupted when it does: the scope's owner closed under the loop.
	*/
	#start() {
		const stream = this.stream;
		const parent = this.runner.scope;
		const timeout = this.options?.timeout;
		return Effect.gen(function* () {
			const scope = yield* Scope.fork(parent, "sequential");
			const closed = yield* Deferred.make();
			yield* Scope.addFinalizer(scope, Deferred.succeed(closed, void 0));
			const pull = yield* Scope.provide(scope)(Stream.toPull(stream));
			const deadline = yield* deadlineOf(timeout);
			return {
				scope,
				pull: Effect.raceFirst(pull.pipe(Pull.catchDone(() => Effect.succeed(void 0))), Effect.andThen(Deferred.await(closed), Effect.interrupt)),
				deadline
			};
		});
	}
	#remaining(open) {
		const deadline = open.deadline;
		if (deadline === void 0) return Promise.resolve(void 0);
		return this.runner.settle(Clock.currentTimeMillis).then((now) => Math.max(0, deadline - now));
	}
	#callOptions(timeout) {
		return {
			signal: this.options?.signal,
			timeout
		};
	}
	/** Closes the loop's scope once. It runs even after the client began to close. */
	#end() {
		this.#done = true;
		this.#buffer = [];
		if (this.#ending === void 0) {
			const open = this.#open;
			this.#open = void 0;
			const closed = open === void 0 ? Promise.resolve() : this.runner.release(open.scope);
			this.#ending = closed.then(this.onEnd);
		}
		return this.#ending;
	}
};
const finished = Object.freeze({
	done: true,
	value: void 0
});

//#endregion
//#region src/promise/run.ts
/** The tag of every error. The `satisfies` clause rejects the table unless it names each tag once. */
const errorClasses = {
	SurrealConnectError: SurrealConnectError$1,
	SurrealUnsupportedVersionError: SurrealUnsupportedVersionError$1,
	SurrealConnectionUnavailableError: SurrealConnectionUnavailableError$1,
	SurrealUnsupportedFeatureError: SurrealUnsupportedFeatureError$1,
	SurrealUsageError: SurrealUsageError$1,
	SurrealEncodeError: SurrealEncodeError$1,
	SurrealAuthResolverError: SurrealAuthResolverError$1,
	SurrealTimeoutError: SurrealTimeoutError$1,
	SurrealCallTerminatedError: SurrealCallTerminatedError$1,
	SurrealEndpointTerminatedError,
	SurrealImportError,
	SurrealTransactionOutcomeUnknownError: SurrealTransactionOutcomeUnknownError$1,
	SurrealProtocolError: SurrealProtocolError$1,
	SurrealHttpError: SurrealHttpError$1,
	SurrealAuthenticationError: SurrealAuthenticationError$1,
	SurrealDecodeError: SurrealDecodeError$1,
	SurrealLiveClosedError: SurrealLiveClosedError$1,
	SurrealUnsuccessfulApiError: SurrealUnsuccessfulApiError$1,
	SurrealValidationError: SurrealValidationError$1,
	SurrealConfigurationError: SurrealConfigurationError$1,
	SurrealThrownError: SurrealThrownError$1,
	SurrealQueryError: SurrealQueryError$1,
	SurrealSerializationError: SurrealSerializationError$1,
	SurrealNotAllowedError: SurrealNotAllowedError$1,
	SurrealNotFoundError: SurrealNotFoundError$1,
	SurrealAlreadyExistsError: SurrealAlreadyExistsError$1,
	SurrealServerConnectionError: SurrealServerConnectionError$1,
	SurrealServerInternalError: SurrealServerInternalError$1,
	SurrealExpressionError
};
const classes = Object.values(errorClasses);
/**
* True when a value is one of the client's errors: an instance of a class the core exports. A
* look-alike object with a `_tag` is not one.
*/
const isSurrealError = (value) => classes.some((errorClass) => value instanceof errorClass);
/** A rejection of the caller's own Promise, carried through the client's error channel. */
var Thrown = class {
	constructor(thrown) {
		this.thrown = thrown;
	}
};
/** The facade's own timeout, carried through the error channel until the Promise settles. */
var TimedOut = class {};
/** Rejects a call that never ran. */
const rejected = (reason) => Promise.reject(reason);
/** The reason a Promise rejects with, read from the cause in the order the module states. */
const rejection = (cause, signal) => {
	const failure = Cause.findErrorOption(cause);
	if (Option.isSome(failure)) {
		const error = failure.value;
		if (error instanceof TimedOut) return new DOMException("The call timed out.", "TimeoutError");
		if (error instanceof Thrown) return error.thrown;
		return error;
	}
	if (signal?.aborted === true) return signal.reason;
	for (const reason of cause.reasons) if (Cause.isDieReason(reason)) return reason.defect;
	return new DOMException("The call was interrupted.", "AbortError");
};
/** Bounds an effect by the call's `timeout`, through the runtime's clock. */
const bounded = (effect, timeout) => timeout === void 0 ? effect : Effect.timeoutOrElse(effect, {
	duration: timeout,
	orElse: () => Effect.fail(new TimedOut())
});
/** Carries the call's own `requestTimeout`, read by its name, to the core. */
const limited = (effect, limit) => limit === void 0 ? effect : Surreal.withRequestTimeout(limit)(effect);
/** What every runner of one client shares: the runtime, the calls in flight and whether it closes. */
var Shared = class {
	/** The root fiber of every call in flight, so that closing can wait for each to settle. */
	inflight = /* @__PURE__ */ new Set();
	#closing = false;
	constructor(runtime) {
		this.runtime = runtime;
	}
	get closing() {
		return this.#closing;
	}
	/** From now on every call rejects at once. It cannot be undone. */
	close() {
		this.#closing = true;
	}
};
/**
* The facade's one boundary of services. Its public types admit a call only when the client's
* layer provided everything the call needs: a capability (`Gate`), the services of a decoder or
* of a statement's hooks (`Within`), and a program's own (`runEffect`). So the context every
* runner holds, which is what that layer built, has what the effect needs, and its requirements
* are taken as met here and nowhere else.
*/
const provided = (effect) => effect;
/** The same boundary, for a stream. */
const providedStream = (stream) => stream;
/**
* Runs effects with the context the client's layer built, inside a scope that the client's scope
* owns: streams and live queries opened through this runner end when it closes.
*/
var Runner = class Runner {
	constructor(shared, context, scope) {
		this.shared = shared;
		this.context = context;
		this.scope = scope;
	}
	/** The same runner, for streams and queries that end with `scope`. */
	within(scope) {
		return new Runner(this.shared, this.context, scope);
	}
	/** The same runner, with the context of a transaction's body, which holds its transaction. */
	with(context) {
		return new Runner(this.shared, Context.merge(this.context, context), this.scope);
	}
	/**
	* Runs one call. After the client began to close, it rejects at once with
	* `SurrealConnectionUnavailableError`, whose `reason` is `closed`: nothing was sent.
	*/
	run(effect, options) {
		if (this.shared.closing) return rejected(new SurrealConnectionUnavailableError$1({ reason: "closed" }));
		return this.settle(effect, options);
	}
	/** Runs a call even while the client closes. */
	settle(effect, options) {
		return settle(this.shared, Effect.provideContext(effect, this.context), options);
	}
	/**
	* Closes a scope of this client: the end of a loop, a live query or a session. It never
	* rejects. Once the client has closed, its runtime is gone and so is every scope it owned,
	* so there is nothing left to close.
	*/
	release(scope) {
		return this.settle(Scope.close(scope, Exit.void)).then(() => void 0, () => void 0);
	}
};
/** Runs an effect on the runtime and settles a Promise from its exit, in the order stated above. */
const settle = (shared, effect, options) => {
	const signal = options?.signal;
	if (signal?.aborted === true) return rejected(signal.reason);
	const inflight = shared.inflight;
	let root;
	return shared.runtime.runPromiseExit(bounded(limited(effect, options?.requestTimeout), options?.timeout), {
		signal,
		onFiberStart: (fiber) => {
			if (root !== void 0) return;
			root = fiber;
			inflight.add(fiber);
		}
	}).then((exit) => {
		if (root !== void 0) inflight.delete(root);
		return Exit.isSuccess(exit) ? exit.value : Promise.reject(rejection(exit.cause, signal));
	});
};

//#endregion
//#region src/promise/client.ts
/** True when an object is a plain one, whose options are all its own fields. */
const isPlain = (value) => {
	const prototype = Object.getPrototypeOf(value);
	return prototype === Object.prototype || prototype === null;
};
/**
* `options` with `fields` in place of its own, and a field given as `undefined` left out.
*
* Never a copy: a copy holds only the fields it can list, so it would lose a decoder that is a
* getter of a class, one inherited, or an own field that is not enumerable, and a getter that
* reads a private field fails on a copy (review findings F09 and N07). The core reads each option
* by its name, so it is given a view of the caller's own object, with `fields` in front.
*
* The view is a proxy with a target of its own, an empty object that is never frozen, and every
* trap reads the caller's object or `fields` by name. A proxy over the caller's object would be
* bound by its invariants: of a frozen object it could neither hide `signal` nor give another
* `auth`, and each read of such a field would throw a `TypeError` (finding A-R12). So every field
* the view lists is configurable, which an extensible target allows.
*/
/**
* The fields of an options object: its own, then those of its prototypes up to a plain object's,
* each once. The prototype of a class lists its methods and `constructor`, which are no options:
* only its getters are taken from it.
*/
const listed = (options) => {
	const keys = new Set(Reflect.ownKeys(options));
	for (let prototype = Reflect.getPrototypeOf(options); prototype !== null && prototype !== Object.prototype; prototype = Reflect.getPrototypeOf(prototype)) for (const key of Reflect.ownKeys(prototype)) {
		const descriptor = Reflect.getOwnPropertyDescriptor(prototype, key);
		if (descriptor !== void 0 && (descriptor.get !== void 0 || typeof descriptor.value !== "function")) keys.add(key);
	}
	return [...keys];
};
const overlay = (options, fields) => {
	const own = (key) => typeof key === "string" && Object.hasOwn(fields, key);
	const given = (key) => Reflect.get(fields, key) !== void 0;
	return new Proxy(Object.create(null), {
		get: (_view, key) => own(key) ? Reflect.get(fields, key) : Reflect.get(options, key, options),
		has: (_view, key) => own(key) ? given(key) : Reflect.has(options, key),
		ownKeys: () => [...listed(options).filter((key) => !own(key)), ...Reflect.ownKeys(fields).filter((key) => own(key) && given(key))],
		getOwnPropertyDescriptor: (_view, key) => {
			if (own(key) ? !given(key) : !listed(options).includes(key)) return void 0;
			const descriptor = own(key) ? void 0 : Reflect.getOwnPropertyDescriptor(options, key);
			return {
				value: own(key) ? Reflect.get(fields, key) : Reflect.get(options, key, options),
				writable: false,
				enumerable: descriptor?.enumerable ?? true,
				configurable: true
			};
		},
		getPrototypeOf: () => Reflect.getPrototypeOf(options),
		set: () => false,
		defineProperty: () => false,
		deleteProperty: () => false
	});
};
/** The facade's own options, which the core is not given. */
const callFields = {
	signal: void 0,
	timeout: void 0
};
/** The same, with the call's own `requestTimeout`: those of an operation. */
const operationFields = {
	signal: void 0,
	timeout: void 0,
	requestTimeout: void 0
};
const part = (options) => {
	if (options === void 0) return {
		call: {},
		rest: void 0
	};
	const call$1 = {
		signal: options.signal,
		timeout: options.timeout,
		requestTimeout: options.requestTimeout
	};
	const onlyCall = isPlain(options) && Reflect.ownKeys(options).every((key) => Object.hasOwn(operationFields, key));
	return {
		call: call$1,
		rest: onlyCall ? void 0 : overlay(options, operationFields)
	};
};
const operation = (target, name) => Reflect.get(target, name);
/** Calls an operation with its positional arguments, and the options when there are any. */
const call = (target, name, positional, rest) => operation(target, name).apply(target, rest === void 0 ? [...positional] : [...positional, rest]);
/**
* The core's `Auth` for what the facade takes. A function becomes a credentials provider, asked
* each time the core asks it, and a throw or a rejection becomes `SurrealAuthResolverError`.
*/
const authOf = (auth) => typeof auth === "function" ? Auth.provider(Effect.tryPromise({
	try: () => Promise.resolve(auth()),
	catch: (cause) => new SurrealAuthResolverError$1({ cause })
})) : auth;
/** Options whose `auth` the facade takes, with the core's `Auth` in its place. */
const withAuth = (options) => overlay(options, { auth: options.auth === void 0 ? void 0 : authOf(options.auth) });
var QueryableFacade = class {
	constructor(target, runner) {
		this.target = target;
		this.runner = runner;
	}
	/** Runs one operation that answers with an Effect. */
	one(name, positional, options) {
		const { call: own, rest } = part(options);
		const target = this.target;
		return this.runner.run(provided(Effect.suspend(() => call(target, name, positional, rest))), own);
	}
	/** Opens one operation that answers with a Stream. */
	many(name, positional, options) {
		const { call: own, rest } = part(options);
		const target = this.target;
		return iterate(this.runner, providedStream(Stream.suspend(() => call(target, name, positional, rest))), own);
	}
	execute = (statement, args, options) => this.one("execute", [statement, ...args], options);
	query = (query, options) => this.one("query", [query], options);
	queryRows = (query, options) => this.many("queryRows", [query], options);
	gql = (query, options) => this.one("gql", [query], options);
	queryAnswers = (query, options) => this.one("queryAnswers", [query], options);
	gqlAnswers = (query, options) => this.one("gqlAnswers", [query], options);
	queryTraced = (query, options) => this.one("queryTraced", [query], options);
	queryStream = (query, options) => this.many("queryStream", [query], options);
	queryStatements = (query, options) => this.many("queryStatements", [query], options);
	auth = (options) => this.one("auth", [], options);
	select = (what, options) => this.one("select", [what], options);
	create = (what, options) => this.one("create", [what], options);
	upsert = (what, options) => this.one("upsert", [what], options);
	update = (what, options) => this.one("update", [what], options);
	insert = (into, options) => this.one("insert", [into], options);
	delete = (what, options) => this.one("delete", [what], options);
	relate = (from, edge, to, options) => this.one("relate", [
		from,
		edge,
		to
	], options);
	run = (name, args, options) => this.one("run", options === void 0 && args === void 0 ? [name] : [name, args ?? []], options);
	api = (options) => new ApiFacade(operation(this.target, "api").call(this.target, options), this.runner);
};
/**
* The facade of one API value: each call runs the core's call of the same name, and `header`
* gives the facade of the new value the core's `header` gives.
*/
var ApiFacade = class ApiFacade {
	constructor(target, runner) {
		this.target = target;
		this.runner = runner;
	}
	one(name, positional, options) {
		const { call: own, rest } = part(options);
		const target = this.target;
		return this.runner.run(provided(Effect.suspend(() => call(target, name, positional, rest))), own);
	}
	header = (name, value) => new ApiFacade(operation(this.target, "header").call(this.target, name, value), this.runner);
	invoke = (path, request) => this.one("invoke", [path], request);
	get = (path, options) => this.one("get", [path], options);
	post = (path, options) => this.one("post", [path], options);
	put = (path, options) => this.one("put", [path], options);
	delete = (path, options) => this.one("delete", [path], options);
	patch = (path, options) => this.one("patch", [path], options);
	trace = (path, options) => this.one("trace", [path], options);
};
/** The facade of a queryable, under its public type. */
const queryable = (facade) => facade;
var Subscription = class {
	#killed;
	constructor(handle, runner, scope, signal) {
		this.handle = handle;
		this.runner = runner;
		this.scope = scope;
		this.signal = signal;
	}
	id = (options) => this.runner.run(this.handle.id.current, options);
	ids = (options) => iterate(this.runner, this.handle.id.changes, options);
	[Symbol.asyncIterator]() {
		if (this.#killed !== void 0) return ended();
		return new Loop(this.runner, this.handle.events, { signal: this.signal }, this.kill);
	}
	/** Closes the query's scope, which kills it. It never rejects, and runs once. */
	kill = () => {
		if (this.#killed === void 0) this.#killed = this.runner.release(this.scope);
		return this.#killed;
	};
	[Symbol.asyncDispose]() {
		return this.kill();
	}
};
const subscription = (facade) => facade;
/** Opens a scope under `runner`'s, and an Effect that needs one in it, closing it if that fails. */
const scoped = (runner, open) => Effect.gen(function* () {
	const scope = yield* Scope.fork(runner.scope, "sequential");
	const value = yield* open.pipe(Scope.provide(scope), Effect.onError((cause) => Scope.close(scope, Exit.failCause(cause))));
	return {
		scope,
		value
	};
});
/**
* The client as a session's program sees it: the connection, with every call of a session taken
* from `session`. A new object, frozen as the connection is; neither is changed.
*/
const asSurreal = (connection, session) => Object.freeze({
	...connection,
	...session
});
var SessionFacade = class extends QueryableFacade {
	constructor(session, runner) {
		super(session, runner);
		this.session = session;
	}
	use = (target, options) => this.one("use", [target], options);
	set = (name, value, options) => this.one("set", [name, value], options);
	unset = (name, options) => this.one("unset", [name], options);
	signin = (credentials, options) => this.one("signin", [credentials], options);
	signup = (credentials, options) => this.one("signup", [credentials], options);
	authenticate = (token, options) => this.one("authenticate", [token], options);
	refresh = (tokens, options) => this.one("refresh", [tokens], options);
	invalidate = (options) => this.runner.run(this.session.invalidate, options);
	reset = (options) => this.runner.run(this.session.reset, options);
	revoke = (tokens, options) => this.one("revoke", tokens === void 0 ? [] : [tokens], options);
	pgsql = (statements, options) => this.one("pgsql", [statements], options);
	mysql = (statements, options) => this.one("mysql", [statements], options);
	/** The session on the server, read from the core's session each time. */
	get id() {
		return this.session.id;
	}
	namespace = (options) => this.runner.run(this.session.namespace, options);
	database = (options) => this.runner.run(this.session.database, options);
	variables = (options) => this.runner.run(this.session.variables, options);
	accessToken = (options) => this.runner.run(this.session.accessToken, options);
	tokens = (options) => this.runner.run(this.session.tokens.current, options);
	tokensChanges = (options) => iterate(this.runner, this.session.tokens.changes, options);
	using = (options) => this.runner.run(this.session.using.current, options);
	usingChanges = (options) => iterate(this.runner, this.session.using.changes, options);
	closed = (options) => this.runner.run(this.session.closed, options);
	/** A copy of this session in a scope of its own, which `close` on the handle closes. */
	fork = (options) => {
		const runner = this.runner;
		const session = this.session;
		return runner.run(scoped(runner, provided(Effect.suspend(() => session.fork))), options).then(({ scope, value }) => sessionHandle(new SessionHandleFacade(value, runner.within(scope), scope)));
	};
	transaction = (queries, options) => this.one("transaction", [queries], options);
	withTransaction = (body, options) => {
		const own = {
			signal: options?.signal,
			timeout: options?.timeout,
			requestTimeout: options?.requestTimeout
		};
		const rest = options === void 0 ? {} : overlay(options, operationFields);
		const runner = this.runner;
		const session = this.session;
		const inBody = (tx) => Effect.flatMap(Effect.context(), (context) => Effect.tryPromise({
			try: (signal) => Promise.resolve(body(queryable(new QueryableFacade(tx, runner.with(context))), signal)),
			catch: (thrown) => isSurrealError(thrown) ? thrown : new Thrown(thrown)
		}));
		return runner.run(provided(Effect.suspend(() => session.withTransaction((tx) => inBody(tx), rest))), own);
	};
	/**
	* Runs a program with the client's services and this session as `Surreal`: each call of the
	* program's goes to this session, and what only the connection has (`newSession`, `status`,
	* `version`, the transfers) is the connection's. It runs as every call of the facade does,
	* with the call's `signal`, `timeout` and `requestTimeout`, and settles the same way.
	*/
	runEffect = (program, options) => {
		const session = this.session;
		return this.runner.run(provided(Effect.flatMap(Effect.service(Surreal), (connection) => Effect.provideService(Surreal)(asSurreal(connection, session))(program))), options);
	};
	live = (what, options) => this.#live("live", what, options);
	liveOf = (id, options) => this.#live("liveOf", id, options);
	#live(name, what, options) {
		const { call: own, rest } = part(options);
		const runner = this.runner;
		const session = this.session;
		const signal = own.signal;
		let opened;
		const abort = () => {
			opened?.kill();
		};
		const listening = signal === void 0 ? Effect.void : Effect.acquireRelease(Effect.sync(() => signal.addEventListener("abort", abort, { once: true })), () => Effect.sync(() => signal.removeEventListener("abort", abort)));
		return runner.run(scoped(runner, Effect.andThen(listening, provided(Effect.suspend(() => call(session, name, [what], rest))))), own).then(({ scope, value }) => {
			opened = new Subscription(value, runner.within(scope), scope, signal);
			if (signal?.aborted === true) opened.kill();
			return subscription(opened);
		});
	}
};
var SessionHandleFacade = class extends SessionFacade {
	#closed;
	constructor(session, runner, scope) {
		super(session, runner);
		this.scope = scope;
	}
	close = () => {
		this.#closed ??= this.runner.release(this.scope);
		return this.#closed;
	};
	[Symbol.asyncDispose]() {
		return this.close();
	}
};
var ClientFacade = class extends SessionFacade {
	#closed;
	constructor(connection, runner, clientScope) {
		super(connection, runner);
		this.connection = connection;
		this.clientScope = clientScope;
	}
	newSession = (options) => {
		const { call: own, rest } = part(options);
		const runner = this.runner;
		const connection = this.connection;
		return runner.run(scoped(runner, provided(Effect.suspend(() => call(connection, "newSession", [], rest === void 0 ? void 0 : withAuth(rest))))), own).then(({ scope, value }) => sessionHandle(new SessionHandleFacade(value, runner.within(scope), scope)));
	};
	status = (options) => this.runner.run(this.connection.status.current, options);
	statusChanges = (options) => iterate(this.runner, this.connection.status.changes, options);
	restored = (options) => this.runner.run(this.connection.status.restored.current, options);
	restoredChanges = (options) => iterate(this.runner, this.connection.status.restored.changes, options);
	failure = (options) => this.runner.run(this.connection.status.failure.current, options);
	failureChanges = (options) => iterate(this.runner, this.connection.status.failure.changes, options);
	renewal = (options) => this.runner.run(this.connection.status.renewal.current, options);
	renewalChanges = (options) => iterate(this.runner, this.connection.status.renewal.changes, options);
	version = (options) => this.runner.run(this.connection.version, options);
	health = (options) => this.runner.run(this.connection.health, options);
	import = (input, options) => {
		const progress = options?.progress;
		return this.runner.run(provided(this.connection.import(input, progress === void 0 ? {} : { progress })), part(options).call);
	};
	export = (options) => this.runner.run(provided(this.connection.export(options)), part(options).call);
	exportStream = (options) => iterate(this.runner, providedStream(Stream.suspend(() => this.connection.exportStream(options))), part(options).call);
	exportModelStream = (options) => {
		const name = options.name;
		const version = options.version;
		return iterate(this.runner, providedStream(Stream.suspend(() => this.connection.exportModelStream({
			name,
			version
		}))), part(options).call);
	};
	exportModel = (options) => {
		const name = options.name;
		const version = options.version;
		const progress = options.progress;
		return this.runner.run(provided(this.connection.exportModel(progress === void 0 ? {
			name,
			version
		} : {
			name,
			version,
			progress
		})), part(options).call);
	};
	supports = (feature) => this.connection.supports(feature);
	startup = (options) => this.runner.run(this.connection.startup, options);
	/** The client's session is the connection's own, which is `Surreal` already. */
	runEffect = (program, options) => this.runner.run(provided(program), options);
	close = (options) => {
		if (this.#closed !== void 0) return this.#closed;
		const shared = this.runner.shared;
		shared.close();
		const quiet = () => void 0;
		this.#closed = settle(shared, Scope.close(this.clientScope, Exit.void)).then(() => settle(shared, Fiber.awaitAll([...shared.inflight]), options)).then(quiet, quiet).then(() => shared.runtime.dispose());
		return this.#closed;
	};
	[Symbol.asyncDispose]() {
		return this.close();
	}
};
const sessionHandle = (facade) => facade;
const client = (facade) => facade;
/** True when the address is a WebSocket one. The type of each form has checked the scheme already. */
const overWebSocket = (url) => url.startsWith("ws://") || url.startsWith("wss://");
/** Parts the options of the URL form into the call's and the client's. */
const configOf = (options) => {
	if (options === void 0) return {
		call: {},
		config: {}
	};
	const call$1 = {
		signal: options.signal,
		timeout: options.timeout
	};
	return {
		call: call$1,
		config: withAuth(overlay(options, callFields))
	};
};
/** HTTP takes no reconnect schedule; the form for an HTTP address gives none. */
const httpConfigOf = (config) => overlay(config, { reconnect: void 0 });
/**
* Builds the client from its layer, on a runtime of its own, and resolves when it is ready. With
* the default `startup` that is when the first connection is ready, so a failed dial, an
* unsupported server or a rejected sign-in rejects here, with the error instance the layer failed
* with.
*/
const connectLayer = (layer, options) => {
	const shared = new Shared(ManagedRuntime.make(Layer.empty));
	const build = Effect.gen(function* () {
		const scope = yield* Scope.make("sequential");
		const context = yield* Layer.buildWithScope(layer, scope).pipe(Effect.onError((cause) => Scope.close(scope, Exit.failCause(cause))));
		const connection = yield* Effect.provideContext(provided(Effect.service(Surreal)), context);
		return {
			scope,
			context,
			connection
		};
	});
	return settle(shared, build, options).then(({ scope, context, connection }) => client(new ClientFacade(connection, new Runner(shared, context, scope), scope)), (reason) => shared.runtime.dispose().then(() => Promise.reject(reason)));
};
function connect(target, options) {
	if (typeof target !== "string") return connectLayer(target, options);
	const { call: call$1, config } = configOf(options);
	return connectLayer(overWebSocket(target) ? Surreal.layerWebSocket(target, config) : Surreal.layerHttp(target, httpConfigOf(config)), call$1);
}
/** The facade of the client. */
const SurrealClient = Object.freeze({ connect });

//#endregion
export { LIVE_ACTIONS, SurrealAlreadyExistsError, SurrealAuthResolverError, SurrealAuthenticationError, SurrealCallTerminatedError, SurrealClient, SurrealConfigurationError, SurrealConnectError, SurrealConnectionUnavailableError, SurrealDecodeError, SurrealEncodeError, SurrealHttpError, SurrealLiveClosedError, SurrealNotAllowedError, SurrealNotFoundError, SurrealProtocolError, SurrealQueryError, SurrealSerializationError, SurrealServerConnectionError, SurrealServerInternalError, SurrealThrownError, SurrealTimeoutError, SurrealTransactionOutcomeUnknownError, SurrealUnsuccessfulApiError, SurrealUnsupportedFeatureError, SurrealUnsupportedVersionError, SurrealUsageError, SurrealValidationError, connect, delivery, deliveryOf, isSurrealError, isTransactionConflict, timeoutOf };