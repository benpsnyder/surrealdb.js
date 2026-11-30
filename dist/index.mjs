import { SurrealNodeEngine } from "@surrealdb/node-native";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import { Capability, SurrealCallTerminatedError, SurrealConnectError, SurrealConnectionUnavailableError, SurrealEncodeError, SurrealLiveClosedError, SurrealProtocolError, SurrealTimeoutError, SurrealTransport, SurrealUnsupportedFeatureError, Transport, Uuid, isTransactionConflict, readServerError, versionSupports } from "surrealdb";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Data from "effect/Data";
import * as Deferred from "effect/Deferred";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";

//#region ../sqon/dist/sqon.mjs
/**
* The base error class for all SQON errors.
*/
var SqonError = class extends Error {};
/**
* Thrown when a parsed date or datetime is invalid
*/
var InvalidDateError = class extends SqonError {
	name = "InvalidDateError";
	constructor(dateOrMessage) {
		if (typeof dateOrMessage === "string") super(dateOrMessage);
		else super(`The provided date is invalid: ${dateOrMessage}`);
	}
};
/**
* Thrown when a RecordId or RecordIdRange is constructed with invalid parts
*/
var InvalidRecordIdError = class extends SqonError {
	name = "InvalidRecordIdError";
};
/**
* Thrown when a Duration string cannot be parsed or a duration operation is invalid
*/
var InvalidDurationError = class extends SqonError {
	name = "InvalidDurationError";
};
/**
* Thrown when a Decimal operation fails (division by zero, invalid input, etc.)
*/
var InvalidDecimalError = class extends SqonError {
	name = "InvalidDecimalError";
};
/**
* Thrown when a number does not fit the kind it is made or sent as: a sized number out of its
* range, an integer past the signed 64-bit range of a SurrealDB `int`, or CBOR which gives a
* number the wrong kind of content
*/
var InvalidNumberError = class extends SqonError {
	name = "InvalidNumberError";
};
/**
* Thrown when a Table or StringRecordId is constructed with an invalid value
*/
var InvalidTableError = class extends SqonError {
	name = "InvalidTableError";
};
/**
* Thrown when a SQON text value cannot be parsed
*/
var TextParseError = class extends SqonError {
	name = "TextParseError";
	/** The zero-based character offset at which parsing failed */
	offset;
	constructor(message, offset) {
		super(`${message} (at offset ${offset})`);
		this.offset = offset;
	}
};
/**
* Thrown when shaped frame bytes cannot be read: a block whose version this decoder does not
* know, a shape which breaks the wire rules or passes a limit, or a row which does not fit the
* shape it names. The decoder refuses such bytes rather than reading past them.
*/
var ShapedFrameError = class extends SqonError {
	name = "ShapedFrameError";
	constructor(message) {
		super(`Invalid shaped frame: ${message}`);
	}
};
/**
* Thrown when a regex value is constructed from something other than a pattern
*/
var InvalidRegexError = class extends SqonError {
	name = "InvalidRegexError";
};
/**
* Thrown when a codec is asked to write a value its format cannot carry, or reads a tag its
* format does not have
*/
var UnsupportedValueError = class extends SqonError {
	name = "UnsupportedValueError";
};
const WIRE_MESSAGES = {
	map: "a Map, which has no form on the wire: send a plain object",
	instance: "an instance of a class that is not a SurrealDB value",
	symbol: "a symbol",
	function: "a function",
	"symbol-key": "an object with a symbol key, which the wire would drop",
	cycle: "a value that contains itself",
	"lone-surrogate": "text with a lone surrogate, which UTF-8 cannot carry",
	"out-of-range": "a datetime outside the years -262143 to 262142, which the server holds",
	"non-finite": "NaN or an infinite number, which JSON has no form for"
};
/** `path` as an accessor from the root, `$`: `$.people[2]["first name"]` */
function renderWirePath(path) {
	let out = "$";
	for (const step of path) out += typeof step === "number" ? `[${step}]` : /^[A-Za-z_$][\w$]*$/.test(step) ? `.${step}` : `[${JSON.stringify(step)}]`;
	return out;
}
/**
* Thrown before anything is written, when a value holds something the wire cannot represent.
* `reason` names the rule and `path` leads from the value given to the codec to the offending
* one. Nothing of the value has been sent.
*/
var WireValueError = class extends UnsupportedValueError {
	name = "WireValueError";
	/** The rule the value broke */
	reason;
	/** The steps from the value given to the codec to the one that broke it */
	path;
	/** What the value was, where the rule alone does not say: a class's name, a symbol's */
	detail;
	/** The path as an accessor from the root, `$`: `$.people[2]["first name"]` */
	get at() {
		return renderWirePath(this.path);
	}
	constructor(reason, path, detail) {
		super(`Cannot send ${WIRE_MESSAGES[reason]}${detail === void 0 ? "" : ` (${detail})`} at ${renderWirePath(path)}`);
		this.reason = reason;
		this.path = Object.freeze([...path]);
		this.detail = detail;
	}
};
/**
* Symbol-based type checking utilities for handling multiple library instances.
* This allows instanceof-like checks to work across different instances/versions of the library.
*/
const VALUE_SYMBOL = Symbol.for("surrealdb.Value");
const RECORD_ID_SYMBOL = Symbol.for("surrealdb.RecordId");
const STRING_RECORD_ID_SYMBOL = Symbol.for("surrealdb.StringRecordId");
const RECORD_ID_RANGE_SYMBOL = Symbol.for("surrealdb.RecordIdRange");
const UUID_SYMBOL = Symbol.for("surrealdb.Uuid");
const DATETIME_SYMBOL = Symbol.for("surrealdb.DateTime");
const DURATION_SYMBOL = Symbol.for("surrealdb.Duration");
const DECIMAL_SYMBOL = Symbol.for("surrealdb.Decimal");
const TABLE_SYMBOL = Symbol.for("surrealdb.Table");
const RANGE_SYMBOL = Symbol.for("surrealdb.Range");
const FUTURE_SYMBOL = Symbol.for("surrealdb.Future");
const FILE_REF_SYMBOL = Symbol.for("surrealdb.FileRef");
const GEOMETRY_SYMBOL = Symbol.for("surrealdb.Geometry");
const GEOMETRY_POINT_SYMBOL = Symbol.for("surrealdb.GeometryPoint");
const BOUND_INCLUDED_SYMBOL = Symbol.for("surrealdb.BoundIncluded");
const BOUND_EXCLUDED_SYMBOL = Symbol.for("surrealdb.BoundExcluded");
const GEOMETRY_LINE_SYMBOL = Symbol.for("surrealdb.GeometryLine");
const GEOMETRY_POLYGON_SYMBOL = Symbol.for("surrealdb.GeometryPolygon");
const GEOMETRY_MULTI_POINT_SYMBOL = Symbol.for("surrealdb.GeometryMultiPoint");
const GEOMETRY_MULTI_LINE_SYMBOL = Symbol.for("surrealdb.GeometryMultiLine");
const GEOMETRY_MULTI_POLYGON_SYMBOL = Symbol.for("surrealdb.GeometryMultiPolygon");
const GEOMETRY_COLLECTION_SYMBOL = Symbol.for("surrealdb.GeometryCollection");
const SIZED_NUMBER_SYMBOL = Symbol.for("surrealdb.SizedNumber");
const PLAIN_DATE_SYMBOL = Symbol.for("surrealdb.PlainDate");
const PLAIN_TIME_SYMBOL = Symbol.for("surrealdb.PlainTime");
const TIMESTAMP_SYMBOL = Symbol.for("surrealdb.Timestamp");
const INTERVAL_SYMBOL = Symbol.for("surrealdb.Interval");
const BIG_DECIMAL_SYMBOL = Symbol.for("surrealdb.BigDecimal");
const REGEX_SYMBOL = Symbol.for("surrealdb.Regex");
/**
* Helper function to mark an object with a symbol
*/
function markSymbol(obj, symbol) {
	if (obj && typeof obj === "object") obj[symbol] = true;
}
/**
* Helper function to check if an object has a symbol
*/
function hasSymbol(obj, symbol) {
	return !!(obj && typeof obj === "object" && obj[symbol]);
}
/**
* A complex SurrealQL value type
*/
var Value = class Value$1 {
	static _useExperimentalToJson = false;
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, VALUE_SYMBOL);
	}
	constructor() {
		markSymbol(this, VALUE_SYMBOL);
	}
	/**
	* Enable the new experimental toJSON implementation.
	*
	* When enabled, the `toJSON` method will return values encoded by the `JsonCodec` resulting in a type-safe JSON representation.
	*/
	static useExperimentalToJson(enabled) {
		Value$1._useExperimentalToJson = enabled ?? true;
	}
};
/**
* Recursively compare supported SurrealQL values for equality.
*
* @param x The first value to compare
* @param y The second value to compare
* @returns Whether the two values are recursively equal
*/
function equals(x, y) {
	if (typeof x === "bigint" && typeof y === "number") return x <= Number.MAX_SAFE_INTEGER ? Number(x) === y : x === BigInt(y);
	if (typeof x === "number" && typeof y === "bigint") return y <= Number.MAX_SAFE_INTEGER ? x === Number(y) : BigInt(x) === y;
	if (Object.is(x, y)) return true;
	if (x instanceof Date && y instanceof Date) return x.getTime() === y.getTime();
	if (x instanceof RegExp && y instanceof RegExp) return x.toString() === y.toString();
	if (x instanceof Value && y instanceof Value) return x.equals(y);
	if (typeof x !== "object" || x === null || typeof y !== "object" || y === null) return false;
	const keysX = Reflect.ownKeys(x);
	const keysY = Reflect.ownKeys(y);
	if (keysX.length !== keysY.length) return false;
	for (let i = 0; i < keysX.length; i++) {
		if (!Reflect.has(y, keysX[i])) return false;
		if (!equals(x[keysX[i]], y[keysX[i]])) return false;
	}
	return true;
}
/**
* Represents a range bound which includes the value within the range
*/
var BoundIncluded = class {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, BOUND_INCLUDED_SYMBOL);
	}
	constructor(value) {
		this.value = value;
		markSymbol(this, BOUND_INCLUDED_SYMBOL);
	}
};
/**
* Represents a range bound which excludes the value from the range
*/
var BoundExcluded = class {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, BOUND_EXCLUDED_SYMBOL);
	}
	constructor(value) {
		this.value = value;
		markSymbol(this, BOUND_EXCLUDED_SYMBOL);
	}
};
function toBase64Url(bytes) {
	let binary = "";
	for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]);
	return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}
function fromBase64Url(str) {
	const padded = str.replace(/-/g, "+").replace(/_/g, "/");
	const binary = atob(padded);
	const bytes = new Uint8Array(binary.length);
	for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
	return bytes;
}
/** The first and last seconds chrono holds: -262143-01-01T00:00:00Z and +262142-12-31T23:59:59Z */
const DATETIME_MIN = -8334601228800n;
const DATETIME_MAX = 8210266876799n;
/**
* Nanoseconds a datetime may carry past its second. Chrono carries a leap second as a fraction
* past a billion, so up to two billion, as the shaped codec reads it.
*/
const DATETIME_NANOS_LIMIT = 2000000000n;
const NANOS_PER_SECOND$2 = 1000000000n;
/** The largest mantissa of a decimal, 2^96 - 1, and its most fractional digits */
const DECIMAL_MANTISSA_MAX = 2n ** 96n - 1n;
const DECIMAL_SCALE_MAX = 28;
const DECIMAL_WIRE_TEXT = /^-?(\d+)(?:\.(\d+))?$/;
const isInteger = (value) => typeof value === "bigint" || typeof value === "number" && Number.isInteger(value);
/** A datetime's `[seconds, nanoseconds]`, within what chrono holds */
/** Whether a datetime of `seconds` is one the server holds */
const datetimeInRange = (seconds) => seconds >= DATETIME_MIN && seconds <= DATETIME_MAX;
function compactDatetime(value) {
	if (!Array.isArray(value) || value.length !== 2 || !value.every(isInteger)) throw new InvalidDateError("CBOR tag 12 (datetime) must hold two integers");
	const seconds = BigInt(value[0]);
	const nanos = BigInt(value[1]);
	if (nanos < 0n || nanos >= DATETIME_NANOS_LIMIT) throw new InvalidDateError(`A datetime's nanoseconds are out of range: ${nanos}`);
	if (!datetimeInRange(seconds)) throw new InvalidDateError(`A datetime of ${seconds} seconds is outside what the server holds`);
	return [seconds, nanos];
}
/** A duration's `[seconds, nanoseconds]`, `[seconds]` or `[]`, with no carried fraction */
function compactDuration(value) {
	if (!Array.isArray(value) || value.length > 2 || !value.every(isInteger)) throw new InvalidDurationError("CBOR tag 14 (duration) must hold at most two integers");
	const seconds = BigInt(value[0] ?? 0);
	const nanos = BigInt(value[1] ?? 0);
	if (nanos < 0n || nanos >= NANOS_PER_SECOND$2) throw new InvalidDurationError(`A duration's nanoseconds are out of range: ${nanos}`);
	return [seconds, nanos];
}
/** A decimal's text, within the 96 bits and 28 places the server holds */
function wireDecimal(value) {
	if (typeof value !== "string") throw new InvalidDecimalError("CBOR tag 10 (decimal) must hold text");
	const parts = DECIMAL_WIRE_TEXT.exec(value);
	if (!parts) return value;
	const [, whole = "", fraction = ""] = parts;
	if (fraction.length > DECIMAL_SCALE_MAX) throw new InvalidDecimalError(`A decimal has at most ${DECIMAL_SCALE_MAX} places: ${value}`);
	if (BigInt(whole + fraction) > DECIMAL_MANTISSA_MAX) throw new InvalidDecimalError(`A decimal's mantissa is past 96 bits: ${value}`);
	return value;
}
/** Whether the content of `tag` holds two items; it is refused when it does not */
function pair(tag, value) {
	if (!Array.isArray(value) || value.length !== 2) throw new UnsupportedValueError(`CBOR tag ${tag} must hold two items`);
	return true;
}
/** A point's two coordinates */
function point(value) {
	if (!Array.isArray(value) || value.length !== 2 || !value.every((coordinate) => typeof coordinate === "number")) throw new UnsupportedValueError("CBOR tag 88 (point) must hold two numbers");
	return [value[0], value[1]];
}
var POW_2_53$1 = 9007199254740992, POW_2_64 = BigInt(0x10000000000000000);
var Encoded = class {
	constructor(encoded) {
		this.encoded = encoded;
	}
};
var CborError = class {
	message;
	constructor(message) {
		this.message = message;
	}
}, CborNumberError = class extends CborError {
	name = "CborNumberError";
}, CborRangeError = class extends CborError {
	name = "CborRangeError";
}, CborInvalidMajorError = class extends CborError {
	name = "CborInvalidMajorError";
}, CborBreak = class extends CborError {
	name = "CborBreak";
	constructor() {
		super("Came across a break which was not intercepted by the decoder");
	}
}, CborPartialDisabled = class extends CborError {
	name = "CborPartialDisabled";
	constructor() {
		super("Tried to insert a Gap into a CBOR value, while partial mode is not enabled");
	}
}, CborFillMissing = class extends CborError {
	name = "CborFillMissing";
	constructor() {
		super("Fill for a gap is missing, and gap has no default");
	}
};
var Gap = class {
	args = [];
	constructor(...args) {
		this.args = args;
	}
	fill(value) {
		return [this, value];
	}
	hasDefault() {
		return this.args.length === 1;
	}
	get default() {
		return this.args[0];
	}
};
var Writer = class {
	constructor(byteLength = 256) {
		this.byteLength = byteLength;
		this._buf = new ArrayBuffer(this.byteLength), this._view = new DataView(this._buf), this._byte = new Uint8Array(this._buf);
	}
	_chunks = [];
	_pos = 0;
	_buf;
	_view;
	_byte;
	chunk(gap) {
		this._chunks.push([this._byte.subarray(0, this._pos), gap]), this._buf = new ArrayBuffer(this.byteLength), this._view = new DataView(this._buf), this._byte = new Uint8Array(this._buf), this._pos = 0;
	}
	get chunks() {
		return this._chunks;
	}
	get buffer() {
		return this._byte.subarray(0, this._pos);
	}
	claim(length) {
		let pos = this._pos;
		if (this._pos += length, this._pos <= this._buf.byteLength) return pos;
		let newLen = this._buf.byteLength << 1;
		for (; newLen < this._pos;) newLen <<= 1;
		let oldb = this._byte;
		return this._buf = new ArrayBuffer(newLen), this._view = new DataView(this._buf), this._byte = new Uint8Array(this._buf), this._byte.set(oldb), pos;
	}
	writeUint8(value) {
		let pos = this.claim(1);
		this._byte[pos] = value;
	}
	writeUint16(value) {
		let pos = this.claim(2);
		this._view.setUint16(pos, value, !1);
	}
	writeUint32(value) {
		let pos = this.claim(4);
		this._view.setUint32(pos, value, !1);
	}
	writeUint64(value) {
		let pos = this.claim(8);
		this._view.setBigUint64(pos, value, !1);
	}
	writeFloat32(value) {
		let pos = this.claim(4);
		this._view.setFloat32(pos, value, !1);
	}
	writeFloat64(value) {
		let pos = this.claim(8);
		this._view.setFloat64(pos, value, !1);
	}
	writeUint8Array(data) {
		if (data.byteLength === 0) return;
		let pos = this.claim(data.byteLength);
		this._byte.set(data, pos);
	}
	writePartiallyEncoded(data) {
		for (let [buf, gap] of data.chunks) this.writeUint8Array(buf), this.chunk(gap);
		this.writeUint8Array(data.end);
	}
	writeMajor(type, length) {
		let base = type << 5;
		typeof length == "number" ? length < 24 ? this.writeUint8(base + length) : length < 256 ? (this.writeUint8(base + 24), this.writeUint8(length)) : length < 65536 ? (this.writeUint8(base + 25), this.writeUint16(length)) : length < 4294967296 ? (this.writeUint8(base + 26), this.writeUint32(length)) : (this.writeUint8(base + 27), this.writeUint64(BigInt(length))) : length < 24n ? this.writeUint8(base + Number(length)) : length < 256n ? (this.writeUint8(base + 24), this.writeUint8(Number(length))) : length < 65536n ? (this.writeUint8(base + 25), this.writeUint16(Number(length))) : length < 4294967296n ? (this.writeUint8(base + 26), this.writeUint32(Number(length))) : (this.writeUint8(base + 27), this.writeUint64(length));
	}
	output(partial = !1, replacer) {
		return partial ? new PartiallyEncoded(this._chunks, this.buffer, replacer) : this.buffer;
	}
};
var PartiallyEncoded = class {
	constructor(chunks$1, end, replacer) {
		this.chunks = chunks$1;
		this.end = end;
		this.replacer = replacer;
	}
	build(fills, partial) {
		let writer = new Writer(), map = new Map(fills);
		for (let [buffer, gap] of this.chunks) {
			let hasValue = map.has(gap) || gap.hasDefault();
			if (!partial && !hasValue) throw new CborFillMissing();
			if (writer.writeUint8Array(buffer), hasValue) {
				let data = map.get(gap) ?? gap.default;
				encode$1(data, {
					writer,
					replacer: this.replacer
				});
			} else writer.chunk(gap);
		}
		return writer.writeUint8Array(this.end), partial ? writer.output(!0, this.replacer) : writer.output(!1, this.replacer);
	}
};
var Tagged = class {
	constructor(tag, value) {
		this.tag = tag;
		this.value = value;
	}
};
var textEncoder = new TextEncoder();
function encode$1(input, options = {}) {
	let w = options.writer ?? new Writer(), fillsMap = new Map(options.fills ?? []);
	function inner(input2) {
		if (input2 = options.replacer?.(input2) ?? input2, input2 === void 0) return w.writeUint8(247);
		if (input2 === null) return w.writeUint8(246);
		if (input2 === !0) return w.writeUint8(245);
		if (input2 === !1) return w.writeUint8(244);
		switch (typeof input2) {
			case "number":
				if (Number.isInteger(input2)) if (input2 >= 0 && input2 <= 9007199254740992) w.writeMajor(0, input2);
				else if (input2 < 0 && input2 >= -9007199254740992) w.writeMajor(1, -(input2 + 1));
				else throw new CborNumberError("Number too big to be encoded");
				else w.writeUint8(251), w.writeFloat64(input2);
				return;
			case "bigint":
				if (input2 >= 0 && input2 < POW_2_64) w.writeMajor(0, input2);
				else if (input2 <= 0 && input2 >= -POW_2_64) w.writeMajor(1, -(input2 + 1n));
				else throw new CborNumberError("BigInt too big to be encoded");
				return;
			case "string": {
				let encoded = textEncoder.encode(input2);
				w.writeMajor(3, encoded.byteLength), w.writeUint8Array(encoded);
				return;
			}
			default:
				if (Array.isArray(input2)) {
					w.writeMajor(4, input2.length);
					for (let v of input2) inner(v);
					return;
				}
				if (input2 instanceof Tagged) {
					w.writeMajor(6, input2.tag), inner(input2.value);
					return;
				}
				if (input2 instanceof Encoded) {
					w.writeUint8Array(input2.encoded);
					return;
				}
				if (input2 instanceof Gap) {
					if (fillsMap.has(input2)) inner(fillsMap.get(input2));
					else if (options.partial) w.chunk(input2);
					else throw new CborPartialDisabled();
					return;
				}
				if (input2 instanceof PartiallyEncoded) {
					let res = options.partial ? input2.build(options.fills ?? [], !0) : input2.build(options.fills ?? [], !1);
					res instanceof PartiallyEncoded ? w.writePartiallyEncoded(res) : w.writeUint8Array(res);
					return;
				}
				if (input2 instanceof Uint8Array || input2 instanceof Uint16Array || input2 instanceof Uint32Array || input2 instanceof Int8Array || input2 instanceof Int16Array || input2 instanceof Int32Array || input2 instanceof Float32Array || input2 instanceof Float64Array || input2 instanceof ArrayBuffer) {
					let v = input2 instanceof Uint8Array ? input2 : new Uint8Array(input2);
					w.writeMajor(2, v.byteLength), w.writeUint8Array(v);
					return;
				}
				if (input2 instanceof Map) {
					w.writeMajor(5, input2.size);
					for (let [k, v] of input2) inner(k), inner(v);
				} else {
					let entries = Object.entries(input2);
					w.writeMajor(5, entries.length);
					for (let [k, v] of entries) inner(k), inner(v);
				}
		}
	}
	return inner(input), options.partial ? w.output(!0, options.replacer) : w.output(!1, options.replacer);
}
var F16_SIGN_MASK = 32768, F16_EXP_MASK = 31744, F16_FRAC_MASK = 1023, F16_EXP_SHIFT = 10, F16_EXP_BIAS = 15, F16_EXP_INF_NAN = 31, F16_FRAC_SCALE = 1024, F16_SUBNORMAL_SCALE = 2 ** -14, FLOAT16_EXP_LUT = Array.from({ length: 31 }, (_, e) => 2 ** (e - F16_EXP_BIAS)), Reader = class {
	_view;
	_byte;
	_pos = 0;
	constructor(buffer) {
		this._byte = buffer, this._view = new DataView(buffer.buffer, buffer.byteOffset, buffer.byteLength);
	}
	skip(amount = 1) {
		let pos = this._pos;
		if (this._byte.length - pos < amount) throw new CborRangeError("Tried to read 1 byte beyond buffer bounds");
		this._pos = pos + amount;
	}
	peekUint8() {
		let pos = this._pos;
		if (this._byte.length - pos < 1) throw new CborRangeError("Tried to read 1 byte beyond buffer bounds");
		return this._view.getUint8(pos);
	}
	readUint8() {
		let pos = this._pos;
		if (this._byte.length - pos < 1) throw new CborRangeError("Tried to read 1 byte beyond buffer bounds");
		let val = this._view.getUint8(pos);
		return this._pos = pos + 1, val;
	}
	readUint16() {
		let pos = this._pos;
		if (this._byte.length - pos < 2) throw new CborRangeError("Tried to read 2 bytes beyond buffer bounds");
		let val = this._view.getUint16(pos);
		return this._pos = pos + 2, val;
	}
	readUint32() {
		let pos = this._pos;
		if (this._byte.length - pos < 4) throw new CborRangeError("Tried to read 4 bytes beyond buffer bounds");
		let val = this._view.getUint32(pos);
		return this._pos = pos + 4, val;
	}
	readUint64() {
		let pos = this._pos;
		if (this._byte.length - pos < 8) throw new CborRangeError("Tried to read 8 bytes beyond buffer bounds");
		let val = this._view.getBigUint64(pos);
		return this._pos = pos + 8, val;
	}
	readFloat16() {
		let val = this.readUint16(), sign = val & F16_SIGN_MASK ? -1 : 1, exp = (val & F16_EXP_MASK) >> F16_EXP_SHIFT, frac = val & F16_FRAC_MASK;
		return exp === 0 ? sign * (frac / F16_FRAC_SCALE) * F16_SUBNORMAL_SCALE : exp === F16_EXP_INF_NAN ? frac ? NaN : sign * Number.POSITIVE_INFINITY : sign * (1 + frac / F16_FRAC_SCALE) * FLOAT16_EXP_LUT[exp];
	}
	readFloat32() {
		let pos = this._pos;
		if (this._byte.length - pos < 4) throw new CborRangeError("Tried to read 4 bytes for float32 beyond buffer bounds");
		let val = this._view.getFloat32(pos);
		return this._pos = pos + 4, val;
	}
	readFloat64() {
		let pos = this._pos;
		if (this._byte.length - pos < 8) throw new CborRangeError("Tried to read 8 bytes for float64 beyond buffer bounds");
		let val = this._view.getFloat64(pos);
		return this._pos = pos + 8, val;
	}
	readBytes(amount) {
		let pos = this._pos;
		if (this._byte.length - pos < amount) throw new CborRangeError(`Tried to read ${amount} bytes beyond buffer`);
		return this._pos = pos + amount, this._byte.subarray(pos, this._pos);
	}
	readMajor() {
		let byte = this.readUint8(), major = byte >> 5;
		if (major < 0 || major > 7) throw new CborInvalidMajorError("Received invalid major type");
		return [major, byte & 31];
	}
	readMajorLength(length) {
		if (length <= 23) return length;
		if (length === 24) return this.readUint8();
		if (length === 25) return this.readUint16();
		if (length === 26) return this.readUint32();
		if (length === 27) {
			let read = this.readUint64();
			return read > 9007199254740992 ? read : Number(read);
		}
		throw new CborRangeError("Expected a final length");
	}
};
new TextDecoder();
/** A lone surrogate: a high one not followed by a low one, or a low one not after a high one */
const LONE_SURROGATE = /[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/;
const isWellFormed = typeof String.prototype.isWellFormed === "function" ? (text$3) => text$3.isWellFormed() : (text$3) => !LONE_SURROGATE.test(text$3);
/** Whether `value` is an object the encoder writes as a map of its own string keys */
function isPlain(value) {
	const proto = Object.getPrototypeOf(value);
	return proto === Object.prototype || proto === null;
}
/** The name of the class `value` is an instance of, for the message */
function classOf$1(value) {
	const name = value.constructor?.name;
	return typeof name === "string" && name !== "" ? name : "an anonymous class";
}
/**
* `value` itself, when the wire can carry it as the encoder will write it, or a refusal. It is
* given only what the replacer passes on unchanged: primitives, arrays, plain objects, bytes,
* the encoder's own tags and pre-encoded items, and whatever else the caller handed in.
*/
function strict(value) {
	switch (typeof value) {
		case "string":
			if (isWellFormed(value)) return value;
			throw new WireValueError("lone-surrogate", []);
		case "object":
			if (value === null || Array.isArray(value)) return value;
			if (isPlain(value)) {
				const symbols = Object.getOwnPropertySymbols(value);
				if (symbols.length === 0) return value;
				throw new WireValueError("symbol-key", [], String(symbols[0]));
			}
			if (value instanceof Uint8Array || value instanceof ArrayBuffer || value instanceof Tagged || value instanceof Encoded) return value;
			if (value instanceof Map) throw new WireValueError("map", []);
			throw new WireValueError("instance", [], classOf$1(value));
		case "symbol": throw new WireValueError("symbol", [], String(value));
		case "function": throw new WireValueError("function", [], value.name || void 0);
		default: return value;
	}
}
/** The steps of `trail` from the root */
function pathOf(trail) {
	const path = [];
	for (let at = trail; at !== void 0; at = at.up) path.push(at.step);
	return path.reverse();
}
/**
* Where in `root` the strict check fails, as the encoder would meet it, or `undefined` when it
* does not. Run only after an encode has failed, so its cost is never paid by a value that is
* sent. The walk keeps its own stack, so a value deep enough to overflow the encoder's does
* not overflow this one, and it tracks the nodes above the current one to find a cycle.
*
* @param root The value given to the codec
* @param replace The codec's replacer, which shapes each node as the encoder will see it
*/
function locate(root, replace) {
	const above = /* @__PURE__ */ new Map();
	const steps = [{
		node: root,
		trail: void 0,
		key: false
	}];
	for (let step = steps.pop(); step !== void 0; step = steps.pop()) {
		if ("leave" in step) {
			above.delete(step.leave);
			continue;
		}
		const { node, trail, key } = step;
		if (typeof node === "object" && node !== null && above.has(node)) return new WireValueError("cycle", pathOf(trail), `it is the value at ${new WireValueError("cycle", pathOf(above.get(node))).at}`);
		let shaped;
		try {
			shaped = replace(node) ?? node;
		} catch (error) {
			if (!(error instanceof WireValueError)) return void 0;
			const detail = key ? `in a key${error.detail ? `: ${error.detail}` : ""}` : error.detail;
			return new WireValueError(error.reason, pathOf(trail), detail);
		}
		if (typeof node === "object" && node !== null) {
			above.set(node, trail);
			steps.push({ leave: node });
		}
		if (Array.isArray(shaped)) for (let i = shaped.length - 1; i >= 0; i--) steps.push({
			node: shaped[i],
			trail: {
				step: i,
				up: trail
			},
			key: false
		});
		else if (shaped instanceof Tagged) steps.push({
			node: shaped.value,
			trail,
			key: false
		});
		else if (typeof shaped === "object" && shaped !== null && isPlain(shaped)) {
			const entries = Object.entries(shaped);
			for (let i = entries.length - 1; i >= 0; i--) {
				const [name, value] = entries[i];
				const next = {
					step: name,
					up: trail
				};
				steps.push({
					node: value,
					trail: next,
					key: false
				});
				steps.push({
					node: name,
					trail: next,
					key: true
				});
			}
		}
	}
	return void 0;
}
/**
* The result of `run`, which encodes `root`; or, when it fails on the strict check or overflows
* the stack, the strict check's error with the path to the value that failed. Any other error,
* and a failure the walk cannot place, is thrown as it was.
*/
function guarded(root, replace, run) {
	try {
		return run();
	} catch (error) {
		if (!(error instanceof WireValueError) && !(error instanceof RangeError)) throw error;
		throw locate(root, replace) ?? error;
	}
}
const SIZED_KINDS = [
	"i8",
	"u8",
	"i16",
	"u16",
	"i32",
	"u32",
	"u64",
	"f16",
	"f32"
];
const createNone = () => ({ $none: true });
const createDatetime = (value) => ({ $datetime: value });
const createDecimal = (value) => ({ $decimal: value });
const createDuration = (value) => ({ $duration: value });
const createUuid = (value) => ({ $uuid: value });
const createRecordId = (tb, id) => ({ $recordId: {
	tb,
	id
} });
const createStringRecordId = (value) => ({ $recordIdString: value });
const createTable = (name) => ({ $table: name });
const createRange = (begin, end) => ({ $range: {
	begin,
	end
} });
const createBoundIncluded = (value) => ({ $boundIncluded: value });
const createBoundExcluded = (value) => ({ $boundExcluded: value });
const createFile = (bucket, key) => ({ $file: {
	bucket,
	key
} });
const createFuture = (body) => ({ $future: body });
const createBytes = (value) => ({ $bytes: value });
const createGeometry = (value) => ({ $geometry: value });
const createSet = (items) => ({ $set: items });
const createObject = (value) => ({ $object: value });
const createDate = (value) => ({ $date: value });
const createTime = (value) => ({ $time: value });
const createTimestamp = (value) => ({ $timestamp: value });
const createInterval = (months, days, micros) => ({ $interval: {
	months,
	days,
	micros
} });
const createBigDecimal = (value) => ({ $bigdecimal: value });
const createRegex = (pattern) => ({ $regex: pattern });
const createSized = (kind, value) => ({ [`$${kind}`]: value });
const isNone = (value) => {
	return "$none" in value && value.$none === true;
};
const isDatetime = (value) => {
	return "$datetime" in value && typeof value.$datetime === "string";
};
const isDecimal = (value) => {
	return "$decimal" in value && typeof value.$decimal === "string";
};
const isDuration = (value) => {
	return "$duration" in value && typeof value.$duration === "string";
};
const isUuid = (value) => {
	return "$uuid" in value && typeof value.$uuid === "string";
};
const isStringRecordId = (value) => {
	return "$recordIdString" in value && typeof value.$recordIdString === "string";
};
const isRecordId = (value) => {
	return "$recordId" in value && !!value.$recordId && typeof value.$recordId === "object" && "tb" in value.$recordId && typeof value.$recordId.tb === "string" && "id" in value.$recordId;
};
const isTable = (value) => {
	return "$table" in value && typeof value.$table === "string";
};
const isGeometry = (value) => {
	return "$geometry" in value && typeof value.$geometry === "object" && value.$geometry !== null;
};
const isSet = (value) => {
	return "$set" in value && Array.isArray(value.$set);
};
const isFile = (value) => {
	return "$file" in value && typeof value.$file === "object" && value.$file !== null;
};
const isRange = (value) => {
	return "$range" in value && typeof value.$range === "object" && value.$range !== null;
};
const isBytes = (value) => {
	return "$bytes" in value && typeof value.$bytes === "string";
};
const isFuture = (value) => {
	return "$future" in value && typeof value.$future === "string";
};
const isBoundIncluded = (value) => {
	return "$boundIncluded" in value;
};
const isBoundExcluded = (value) => {
	return "$boundExcluded" in value;
};
const isObject = (value) => {
	return "$object" in value && typeof value.$object === "object" && value.$object !== null;
};
const isDate = (value) => {
	return "$date" in value && typeof value.$date === "string";
};
const isTime = (value) => {
	return "$time" in value && typeof value.$time === "string";
};
const isTimestamp = (value) => {
	return "$timestamp" in value && typeof value.$timestamp === "string";
};
const isInterval = (value) => {
	if (!("$interval" in value) || typeof value.$interval !== "object" || !value.$interval) return false;
	const parts = value.$interval;
	return typeof parts.months === "number" && typeof parts.days === "number" && typeof parts.micros === "string";
};
const isBigDecimal = (value) => {
	return "$bigdecimal" in value && typeof value.$bigdecimal === "string";
};
const isRegex = (value) => {
	return "$regex" in value && typeof value.$regex === "string";
};
/**
* The kind of a sized number, `{ $u8: 5 }` and so on, or undefined for anything else
*/
const sizedKind = (value) => {
	const keys = Object.keys(value);
	if (keys.length !== 1) return void 0;
	const kind = SIZED_KINDS.find((kind$1) => keys[0] === `$${kind$1}`);
	const arg = value[keys[0]];
	return kind && (typeof arg === "number" || typeof arg === "string") ? kind : void 0;
};
const sizedClass = (kind) => ({
	i8: I8,
	u8: U8,
	i16: I16,
	u16: U16,
	i32: I32,
	u32: U32,
	u64: U64,
	f16: F16,
	f32: F32
})[kind];
/**
* A refusal of the strict wire check on its way up from the offender. Each container it is in
* adds its step, so a value that is sent pays for no path, and the error is made once, at the
* root. It never leaves the codec.
*/
var Refusal = class {
	/** The steps from the offender up to the root */
	steps = [];
	/**
	* @param reason The rule broken
	* @param detail What the value was, where the rule alone does not say
	* @param repeats For a cycle, how deep the container it repeats is
	*/
	constructor(reason, detail, repeats) {
		this.reason = reason;
		this.detail = detail;
		this.repeats = repeats;
	}
	toError() {
		const path = [...this.steps].reverse();
		if (this.repeats === void 0) return new WireValueError(this.reason, path, this.detail);
		const first = new WireValueError("cycle", path.slice(0, this.repeats)).at;
		return new WireValueError("cycle", path, `it is the value at ${first}`);
	}
};
/** Mark `container` as above what is written next, unless it is above already: a cycle */
function enter(container, above, depth) {
	const repeats = above.get(container);
	if (repeats !== void 0) throw new Refusal("cycle", void 0, repeats);
	above.set(container, depth);
}
/** `value`, when UTF-8 can carry it */
function text$2(value) {
	if (isWellFormed(value)) return value;
	throw new Refusal("lone-surrogate");
}
/** A datetime's text, when the server holds it */
function datetime$2(value) {
	if (datetimeInRange(value.toCompact()[0])) return value.toISOString();
	throw new Refusal("out-of-range", value.toISOString());
}
/** What `#write` gives for a container, whose result comes once its members are written */
const OPENED = Symbol("opened");
/** What `#advance` gives for a container whose members are all written */
const DONE = Symbol("done");
/** The frame of an array or a set, whose members are one step deeper than it */
function members(container, items, isSet$1, depth) {
	const out = new Array(items.length);
	return {
		kind: "items",
		container,
		items,
		out,
		isSet: isSet$1,
		depth: depth + 1,
		step: -1
	};
}
/** The frame of a range, or of a record id range of `table`, whose bounds are as deep as it */
function range(table, begin, end, depth) {
	return {
		kind: "range",
		table,
		bounds: [begin, end],
		out: [null, null],
		depth,
		index: -1,
		step: void 0
	};
}
/** The name of the class `value` is an instance of, for the message */
function classOf(value) {
	const name = value.constructor?.name;
	return typeof name === "string" && name !== "" ? name : "an anonymous class";
}
/**
* A codec for encoding and decoding SurrealQL values using the SQON Json format.
*/
var JsonCodec = class JsonCodec$1 {
	/**
	* The default JsonCodec instance.
	*/
	static DEFAULT = new JsonCodec$1({});
	#options;
	constructor(options) {
		this.#options = options;
	}
	/**
	* Encode a value tree to a SQON-J structure (JSON-safe plain object tree).
	*
	* What JSON cannot carry is refused before anything is returned, with a `WireValueError` that
	* gives the path to it: the rules of the CBOR codec's strict check, and `NaN` and the
	* infinities, which JSON text has no form for. A bigint is left as it is, for a writer that
	* puts it in the text as the integer it is; `JSON.stringify` cannot.
	*/
	encode(data) {
		const above = /* @__PURE__ */ new Map();
		const frames = [];
		try {
			let result = this.#write(data, 0, above, frames);
			for (;;) {
				const frame$1 = frames[frames.length - 1];
				if (frame$1 === void 0) return result;
				if (result !== OPENED) this.#accept(frame$1, result);
				const member = this.#advance(frame$1);
				if (member === DONE) {
					frames.pop();
					if (frame$1.kind === "items" || frame$1.kind === "object") above.delete(frame$1.container);
					result = this.#close(frame$1);
				} else result = this.#write(member, frame$1.depth, above, frames);
			}
		} catch (error) {
			if (!(error instanceof Refusal)) throw error;
			for (let i = frames.length - 1; i >= 0; i--) {
				const step = frames[i]?.step;
				if (step !== void 0) error.steps.push(step);
			}
			throw error.toError();
		}
	}
	/**
	* Decode a SQON-J structure back to value instances.
	*/
	decode(data) {
		return this.#deserialize(data);
	}
	/**
	* `input` as SQON-J, when it is a leaf; or, when it is a container, `OPENED`, with a frame
	* for it pushed on `frames`, whose members the loop of `encode` then writes.
	*
	* @param depth How many steps `input` is below the root
	* @param above The containers between the root and `input`, each with how deep it is, so
	*   that a value which contains itself is refused
	* @param frames The containers being written, the innermost last
	*/
	#write(input, depth, above, frames) {
		const value = this.#encodeValue(input);
		const wasEncoded = value !== input;
		switch (typeof value) {
			case "string": return text$2(value);
			case "number":
				if (Number.isFinite(value)) return value;
				throw new Refusal("non-finite", String(value));
			case "boolean":
			case "bigint": return value;
			case "undefined": return createNone();
			case "symbol": throw new Refusal("symbol", String(value));
			case "function": throw new Refusal("function", value.name || void 0);
		}
		if (typeof value !== "object" || value === null) return value;
		if (value instanceof Date) return createDatetime(datetime$2(new DateTime(value)));
		if (value instanceof DateTime) return createDatetime(datetime$2(value));
		if (value instanceof Decimal) return createDecimal(value.toString());
		if (value instanceof Duration$1) return createDuration(value.toString());
		if (value instanceof Uuid$1) return createUuid(value.toString());
		if (value instanceof _RecordId) {
			const table = text$2(value.table.name);
			frames.push({
				kind: "record",
				table,
				id: value.id,
				depth,
				taken: false,
				out: void 0,
				step: void 0
			});
			return OPENED;
		}
		if (value instanceof StringRecordId) return createStringRecordId(text$2(value.toString()));
		if (value instanceof _RecordIdRange) {
			const table = text$2(value.table.name);
			frames.push(range(table, value.begin, value.end, depth));
			return OPENED;
		}
		if (value instanceof _Table) return createTable(text$2(value.name));
		if (value instanceof Range) {
			frames.push(range(void 0, value.begin, value.end, depth));
			return OPENED;
		}
		if (value instanceof FileRef) return createFile(text$2(value.bucket), text$2(value.key));
		if (value instanceof Future) return createFuture(text$2(value.body));
		if (value instanceof Uint8Array) return createBytes(toBase64Url(value));
		if (value instanceof ArrayBuffer) return createBytes(toBase64Url(new Uint8Array(value)));
		if (value instanceof Geometry) return createGeometry(value.toJSON());
		if (value instanceof PlainDate) return createDate(value.toString());
		if (value instanceof PlainTime) return createTime(value.toString());
		if (value instanceof Timestamp) return createTimestamp(value.toString());
		if (value instanceof Interval) return createInterval(value.months, value.days, value.micros.toString());
		if (value instanceof BigDecimal) return createBigDecimal(value.toString());
		if (value instanceof Regex) return createRegex(text$2(value.pattern));
		if (value instanceof SizedNumber) return createSized(value.kind, this.#encodeSized(value.value));
		if (value instanceof Set) {
			const items = [...value];
			enter(value, above, depth);
			frames.push(members(value, items, true, depth));
			return OPENED;
		}
		if (Array.isArray(value)) {
			enter(value, above, depth);
			frames.push(members(value, value, false, depth));
			return OPENED;
		}
		if (value instanceof Map) throw new Refusal("map");
		const proto = Object.getPrototypeOf(value);
		if (proto !== Object.prototype && proto !== null) throw new Refusal("instance", classOf(value));
		const obj = value;
		const symbols = Object.getOwnPropertySymbols(obj);
		if (symbols.length > 0) throw new Refusal("symbol-key", String(symbols[0]));
		enter(obj, above, depth);
		frames.push({
			kind: "object",
			container: obj,
			keys: Object.keys(obj),
			out: {},
			escapes: !wasEncoded,
			escaped: false,
			depth: depth + 1,
			index: -1,
			step: ""
		});
		return OPENED;
	}
	/** Take `result`, the member of `frame` just written */
	#accept(frame$1, result) {
		switch (frame$1.kind) {
			case "items":
				frame$1.out[frame$1.step] = result;
				return;
			case "object": {
				const key = frame$1.step;
				if (key === "__proto__") Object.defineProperty(frame$1.out, key, {
					value: result,
					enumerable: true,
					writable: true,
					configurable: true
				});
				else frame$1.out[key] = result;
				if (frame$1.escapes && key[0] === "$") frame$1.escaped = true;
				return;
			}
			case "record":
				frame$1.out = result;
				return;
			case "range":
				frame$1.out[frame$1.index] = frame$1.bounds[frame$1.index] instanceof BoundIncluded ? createBoundIncluded(result) : createBoundExcluded(result);
				return;
		}
	}
	/** The next member of `frame` to write, or `DONE` when every one is written */
	#advance(frame$1) {
		switch (frame$1.kind) {
			case "items":
				frame$1.step++;
				return frame$1.step < frame$1.items.length ? frame$1.items[frame$1.step] : DONE;
			case "object": {
				frame$1.index++;
				const key = frame$1.keys[frame$1.index];
				if (key === void 0) return DONE;
				frame$1.step = key;
				if (!isWellFormed(key)) throw new Refusal("lone-surrogate", "in a key");
				return frame$1.container[key];
			}
			case "record":
				if (frame$1.taken) return DONE;
				frame$1.taken = true;
				return frame$1.id;
			case "range":
				for (frame$1.index++; frame$1.index < 2; frame$1.index++) {
					const bound = frame$1.bounds[frame$1.index];
					if (bound instanceof BoundIncluded || bound instanceof BoundExcluded) return bound.value;
					frame$1.out[frame$1.index] = null;
				}
				return DONE;
		}
	}
	/** `frame` as SQON-J, once every member of it is written */
	#close(frame$1) {
		switch (frame$1.kind) {
			case "items": return frame$1.isSet ? createSet(frame$1.out) : frame$1.out;
			case "object": return frame$1.escaped ? createObject(frame$1.out) : frame$1.out;
			case "record": return createRecordId(frame$1.table, frame$1.out);
			case "range": {
				const value = createRange(frame$1.out[0], frame$1.out[1]);
				return frame$1.table === void 0 ? value : createRecordId(frame$1.table, value);
			}
		}
	}
	/** A number within ±2^53 as itself, and anything JSON cannot hold as a string */
	#encodeSized(value) {
		if (typeof value === "bigint") return value <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(value) : value.toString();
		if (Object.is(value, -0)) return "-0";
		return Number.isFinite(value) ? value : String(value);
	}
	#deserialize(input) {
		if (this.#isDecodePrimitive(input)) return this.#decodeValue(input);
		if (Array.isArray(input)) return this.#decodeValue(input.map((v) => this.#deserialize(v)));
		const obj = input;
		if (isObject(obj)) return Object.fromEntries(Object.entries(obj.$object).map(([k, v]) => [k, this.#deserialize(v)]));
		if (isNone(obj)) return this.#decodeValue(void 0);
		if (isDatetime(obj)) return this.#decodeValue(this.#resolveSpecDate(obj.$datetime));
		if (isDecimal(obj)) return this.#decodeValue(new Decimal(obj.$decimal));
		if (isDuration(obj)) return this.#decodeValue(new Duration$1(obj.$duration));
		if (isUuid(obj)) return this.#decodeValue(new Uuid$1(obj.$uuid));
		if (isRecordId(obj)) {
			const id = this.#deserialize(obj.$recordId.id);
			if (id instanceof Range) return this.#decodeValue(new _RecordIdRange(obj.$recordId.tb, id.begin, id.end));
			return this.#decodeValue(new _RecordId(obj.$recordId.tb, id));
		}
		if (isStringRecordId(obj)) return this.#decodeValue(new StringRecordId(obj.$recordIdString));
		if (isTable(obj)) return this.#decodeValue(new _Table(obj.$table));
		if (isGeometry(obj)) return this.#decodeValue(Geometry.fromJSON(obj.$geometry));
		if (isSet(obj)) return this.#decodeValue(new Set(obj.$set.map((v) => this.#deserialize(v))));
		if (isFile(obj)) return this.#decodeValue(new FileRef(obj.$file.bucket, obj.$file.key));
		if (isRange(obj)) return this.#decodeValue(new Range(this.#decodeBound(obj.$range.begin), this.#decodeBound(obj.$range.end)));
		if (isBytes(obj)) return this.#decodeValue(fromBase64Url(obj.$bytes));
		if (isFuture(obj)) return this.#decodeValue(new Future(obj.$future));
		if (isDate(obj)) return this.#decodeValue(new PlainDate(obj.$date));
		if (isTime(obj)) return this.#decodeValue(new PlainTime(obj.$time));
		if (isTimestamp(obj)) return this.#decodeValue(new Timestamp(obj.$timestamp));
		if (isInterval(obj)) {
			const { months, days, micros } = obj.$interval;
			return this.#decodeValue(new Interval([
				months,
				days,
				BigInt(micros)
			]));
		}
		if (isBigDecimal(obj)) return this.#decodeValue(new BigDecimal(obj.$bigdecimal));
		if (isRegex(obj)) return this.#decodeValue(new Regex(obj.$regex));
		const kind = sizedKind(obj);
		if (kind) {
			const arg = obj[`$${kind}`];
			const value = kind === "u64" ? BigInt(arg) : arg === "-0" ? -0 : Number(arg);
			return this.#decodeValue(new (sizedClass(kind))(value));
		}
		return this.#decodeValue(Object.fromEntries(Object.entries(obj).map(([k, v]) => [k, this.#deserialize(v)])));
	}
	#decodeBound(input) {
		if (this.#isDecodePrimitive(input)) return void 0;
		const obj = input;
		if (isBoundIncluded(obj)) return new BoundIncluded(this.#deserialize(obj.$boundIncluded));
		if (isBoundExcluded(obj)) return new BoundExcluded(this.#deserialize(obj.$boundExcluded));
		return void 0;
	}
	#isDecodePrimitive(value) {
		return value === null || value === void 0 || typeof value !== "object";
	}
	#resolveSpecDate(v) {
		return this.#options.useNativeDates ? new DateTime(v).toDate() : new DateTime(v);
	}
	#encodeValue(v) {
		return this.#options.valueEncodeVisitor ? this.#options.valueEncodeVisitor(v) : v;
	}
	#decodeValue(v) {
		return this.#options.valueDecodeVisitor ? this.#options.valueDecodeVisitor(v) : v;
	}
};
/**
* The readable form `util.inspect` gives a value, as 2.2.2 rendered it.
*
* Node, Bun and Deno look up a method under the registered symbol
* `nodejs.util.inspect.custom` and call it with `(depth, options, inspect)`.
* The symbol comes from the global registry, so this module imports nothing:
* a browser or worker never loads `node:util`, and no export condition is
* needed.
*/
const INSPECT = Symbol.for("nodejs.util.inspect.custom");
/**
* The ANSI colours 2.2.2 gave each value class.
*/
const Colour = {
	blue: "\x1B[94m",
	cyan: "\x1B[96m",
	green: "\x1B[92m",
	purple: "\x1B[95m",
	yellow: "\x1B[93m"
};
const RESET = "\x1B[0m";
/**
* Wrap `text` in `colour` when the options ask for colours.
*/
function paint(text$3, colour, options) {
	return options?.colors ? `${colour}${text$3}${RESET}` : text$3;
}
/**
* `count word`, or `count plural` when there is not exactly one.
*/
function plural(count, word, many) {
	return `${count} ${count === 1 ? word : many ?? `${word}s`}`;
}
/**
* Lay out the members of a geometry on one line or several, as 2.2.2 did.
*/
function formatArray(options, layout) {
	const { items, formatter, prefix, separator, suffix } = layout;
	const maxLen = options.maxArrayLength ?? 100;
	const inline = layout.inline ?? 3;
	if (items.length === 0) return `${prefix}${suffix}`;
	const limited = maxLen >= 0 && items.length > maxLen;
	const visible = limited ? items.slice(0, maxLen) : items;
	const remaining = items.length - visible.length;
	let formatted;
	const chunking = layout.chunking;
	if (chunking) {
		const acc = visible.reduce((a, item$1) => chunking(a, item$1), {
			chunks: [],
			chunk: []
		});
		if (acc.chunk.length > 0) acc.chunks.push(acc.chunk);
		formatted = acc.chunks.map((chunk) => chunk.map(formatter).join(separator));
	} else formatted = visible.map(formatter);
	if (items.length <= inline) return `${prefix}${formatted.join(separator)}${limited ? `${separator}... ${remaining} more` : ""}${suffix}`;
	const indent = "  ";
	const lines = formatted.map((f$1) => indent + f$1.replace(/\n/g, `\n${indent}`));
	if (limited) lines.push(`${indent}... ${remaining} more`);
	return `${prefix}\n${lines.join(`${separator}\n`)}\n${suffix}`;
}
/**
* Group points four to a line, as 2.2.2 did in compact mode.
*/
function chunkFour(acc, item$1) {
	if (acc.chunk.length < 4) acc.chunk.push(item$1);
	else {
		acc.chunks.push(acc.chunk);
		acc.chunk = [item$1];
	}
	return acc;
}
/**
* The text of a decimal: a sign, digits with an optional point, and an optional exponent. No
* whitespace, no `NaN` and no `Infinity`. A digit comes first or straight after the point. The
* groups are the sign, the whole digits, the fraction's digits and the exponent.
*/
const DECIMAL_TEXT = /^([+-]?)(?=\.?\d)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/;
/**
* A SurrealQL decimal number value with support for parsing, formatting, arithmetic, and high precision.
*/
var Decimal = class Decimal$1 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, DECIMAL_SYMBOL);
	}
	_int;
	_frac;
	_scale;
	constructor(input) {
		super();
		if (input instanceof Decimal$1) {
			this._int = input._int;
			this._frac = input._frac;
			this._scale = input._scale;
		} else if (typeof input === "bigint") {
			this._int = input;
			this._frac = 0n;
			this._scale = 0;
		} else if (Array.isArray(input)) {
			let [int$1, frac, scale] = input;
			const maxFrac = 10n ** BigInt(scale);
			if (frac >= maxFrac) {
				int$1 += frac / maxFrac;
				frac %= maxFrac;
			}
			this._int = int$1;
			this._frac = frac;
			this._scale = scale;
		} else {
			if (typeof input === "number" && !Number.isFinite(input)) throw new InvalidDecimalError(`A decimal is a finite number, not ${input}`);
			const text$3 = typeof input === "number" ? String(input) : input;
			const parts = DECIMAL_TEXT.exec(text$3);
			if (!parts) throw new InvalidDecimalError(`Invalid decimal: ${JSON.stringify(text$3)}`);
			const [, sign = "", whole = "", fraction = "", exponent] = parts;
			if (exponent !== void 0) {
				const dec = Decimal$1.fromScientificNotation(`${sign}${whole || "0"}${fraction ? `.${fraction}` : ""}e${exponent}`);
				this._int = dec._int;
				this._frac = dec._frac;
				this._scale = dec._scale;
			} else {
				const negative = sign === "-";
				const absInt = BigInt(whole || "0");
				const absFrac = BigInt(fraction || "0");
				this._int = negative ? -absInt : absInt;
				this._frac = negative ? -absFrac : absFrac;
				this._scale = fraction.length || 1;
			}
		}
		markSymbol(this, DECIMAL_SYMBOL);
	}
	equals(other) {
		if (!(other instanceof Decimal$1)) return false;
		const a = this.toBigIntWithScale();
		const b = other.toBigIntWithScale();
		const scale = Math.max(a.scale, b.scale);
		const aVal = a.value * 10n ** BigInt(scale - a.scale);
		const bVal = b.value * 10n ** BigInt(scale - b.scale);
		return aVal === bVal;
	}
	toJSON() {
		if (Value._useExperimentalToJson) return JsonCodec.DEFAULT.encode(this);
		return this.toString();
	}
	/**
	* @returns The canonical string representation of the decimal with
	* trailing zeros in fractional part trimmed
	*/
	toString() {
		const sign = this._int < 0n || this._frac < 0n ? "-" : "";
		const absInt = this._int < 0n ? -this._int : this._int;
		const absFrac = this._frac < 0n ? -this._frac : this._frac;
		if (this._scale === 0) return `${sign}${absInt}`;
		let fracStr = absFrac.toString().padStart(this._scale, "0");
		let end = fracStr.length;
		while (end > 0 && fracStr.charCodeAt(end - 1) === 48) end--;
		fracStr = fracStr.slice(0, end);
		return fracStr === "" ? `${sign}${absInt}` : `${sign}${absInt}.${fracStr}`;
	}
	/** The form `util.inspect` gives this value, as 2.2.2 did: its text with the `dec` suffix. */
	[INSPECT](_depth, options) {
		return paint(`${this.toString()}dec`, Colour.yellow, options);
	}
	/** Returns the integer part of the number */
	get int() {
		return this._int;
	}
	/** Returns the fractional part of the number */
	get frac() {
		return this._frac;
	}
	/** Returns the scale (number of decimal places) */
	get scale() {
		return this._scale;
	}
	/**
	* Adds another Decimal to this one
	*
	* @param other The Decimal to add
	* @returns A new Decimal representing the sum
	*/
	add(other) {
		const a = this.toBigIntWithScale();
		const b = other.toBigIntWithScale();
		const scale = Math.max(a.scale, b.scale);
		const scaleDiffA = BigInt(scale - a.scale);
		const scaleDiffB = BigInt(scale - b.scale);
		const valA = a.value * 10n ** scaleDiffA;
		const valB = b.value * 10n ** scaleDiffB;
		const sum = valA + valB;
		const intPart = sum / 10n ** BigInt(scale);
		const fracPart = sum % 10n ** BigInt(scale);
		return new Decimal$1([
			intPart,
			fracPart,
			scale
		]);
	}
	/**
	* Subtracts another Decimal from this one
	*
	* @param other The Decimal to subtract
	* @returns A new Decimal representing the difference
	*/
	sub(other) {
		const a = this.toBigIntWithScale();
		const b = other.toBigIntWithScale();
		const scale = Math.max(a.scale, b.scale);
		const factorA = 10n ** BigInt(scale - a.scale);
		const factorB = 10n ** BigInt(scale - b.scale);
		const valA = a.value * factorA;
		const valB = b.value * factorB;
		const result = valA - valB;
		const intPart = result / 10n ** BigInt(scale);
		const fracPart = result % 10n ** BigInt(scale);
		return new Decimal$1([
			intPart,
			fracPart,
			scale
		]);
	}
	/**
	* Multiplies this Decimal by another
	*
	* @param other The Decimal to multiply by
	* @returns A new Decimal representing the product
	*/
	mul(other) {
		const a = this.toBigIntWithScale();
		const b = other.toBigIntWithScale();
		const result = a.value * b.value;
		const scale = a.scale + b.scale;
		const intPart = result / 10n ** BigInt(scale);
		const fracPart = result % 10n ** BigInt(scale);
		return new Decimal$1([
			intPart,
			fracPart,
			scale
		]);
	}
	/**
	* Divides this Decimal by another, with fixed precision
	*
	* @param other The Decimal to divide by
	* @returns A new Decimal representing the quotient
	*/
	div(other) {
		const a = this.toBigIntWithScale();
		const b = other.toBigIntWithScale();
		if (b.value === 0n) throw new InvalidDecimalError("Division by zero");
		const targetScale = 38;
		const scaleDiff = BigInt(targetScale + b.scale - a.scale);
		const scaledA = a.value * 10n ** scaleDiff;
		const result = scaledA / b.value;
		const intPart = result / 10n ** BigInt(targetScale);
		const fracPart = result % 10n ** BigInt(targetScale);
		return new Decimal$1([
			intPart,
			fracPart,
			targetScale
		]);
	}
	/**
	* Computes the remainder of this Decimal divided by another
	*
	* @param other The divisor Decimal
	* @returns A new Decimal representing the remainder
	*/
	mod(other) {
		const a = this.toBigIntWithScale();
		const b = other.toBigIntWithScale();
		if (b.value === 0n) throw new InvalidDecimalError("Modulo by zero");
		const scale = Math.max(a.scale, b.scale);
		const scaleDiffA = BigInt(scale - a.scale);
		const scaleDiffB = BigInt(scale - b.scale);
		const valA = a.value * 10n ** scaleDiffA;
		const valB = b.value * 10n ** scaleDiffB;
		const result = valA % valB;
		const intPart = result / 10n ** BigInt(scale);
		const fracPart = result % 10n ** BigInt(scale);
		return new Decimal$1([
			intPart,
			fracPart,
			scale
		]);
	}
	/**
	* Returns the absolute value of this Decimal
	* @returns A new Decimal with non-negative components
	*/
	abs() {
		return this._int < 0n || this._frac < 0n ? new Decimal$1([
			this._int < 0n ? -this._int : this._int,
			this._frac < 0n ? -this._frac : this._frac,
			this._scale
		]) : this;
	}
	/**
	* Returns the negated value of this Decimal
	* @returns A new Decimal with inverted sign
	*/
	neg() {
		return new Decimal$1([
			-this._int,
			-this._frac,
			this._scale
		]);
	}
	/**
	* Checks if the value is exactly zero
	* @returns True if both int and frac parts are zero
	*/
	isZero() {
		return this._int === 0n && this._frac === 0n;
	}
	/**
	* Checks if the value is negative
	* @returns True if negative
	*/
	isNegative() {
		return this._int < 0n || this._int === 0n && this._frac < 0n;
	}
	/**
	* Compares this Decimal with another
	*
	* @param other The Decimal to compare with
	* @returns -1 if less, 0 if equal, 1 if greater
	*/
	compare(other) {
		const a = this.toBigIntWithScale();
		const b = other.toBigIntWithScale();
		const scale = Math.max(a.scale, b.scale);
		const aVal = a.value * 10n ** BigInt(scale - a.scale);
		const bVal = b.value * 10n ** BigInt(scale - b.scale);
		if (aVal < bVal) return -1;
		if (aVal > bVal) return 1;
		return 0;
	}
	/**
	* Rounds the Decimal to a fixed number of decimal places
	*
	* @param precision Number of digits to keep after the decimal point
	* @returns The new decimal instance
	*/
	round(precision) {
		if (precision < 0) throw new InvalidDecimalError("Precision must be >= 0");
		const full = this.toBigIntWithScale();
		if (this._scale <= precision) {
			const factor$1 = 10n ** BigInt(precision - this._scale);
			const newValue = full.value * factor$1;
			const intPart$1 = newValue / 10n ** BigInt(precision);
			const fracPart$1 = newValue % 10n ** BigInt(precision);
			return new Decimal$1([
				intPart$1,
				fracPart$1,
				precision
			]);
		}
		const factor = 10n ** BigInt(this._scale - precision);
		const half = factor / 2n;
		const rounded = full.value >= 0n ? (full.value + half) / factor : (full.value - half) / factor;
		const intPart = rounded / 10n ** BigInt(precision);
		const fracPart = rounded % 10n ** BigInt(precision);
		return new Decimal$1([
			intPart,
			fracPart,
			precision
		]);
	}
	/**
	* Converts the number to fixed-point notation string
	*
	* @param precision Number of digits after the decimal point
	*/
	toFixed(precision) {
		const rounded = this.round(precision);
		const sign = rounded.int < 0n || rounded.frac < 0n ? "-" : "";
		const absInt = rounded.int < 0n ? -rounded.int : rounded.int;
		if (precision === 0) return `${sign}${absInt}`;
		const absFrac = rounded.frac < 0n ? -rounded.frac : rounded.frac;
		const fracStr = absFrac.toString().padStart(precision, "0");
		return `${sign}${absInt}.${fracStr}`;
	}
	/**
	* Converts the Decimal to a native JavaScript number
	* @returns A number approximation (may lose precision)
	*/
	toFloat() {
		return Number(this.toString());
	}
	/**
	* Converts to bigint by truncating the fractional part
	* @returns An bigint approximation (may lose precision)
	*/
	toBigInt() {
		if (this._int >= 0n) return this._int;
		if (this._frac !== 0n) return this._int - 1n;
		return this._int;
	}
	/**
	* Returns the raw parts of the Decimal
	* @returns An object with int, frac, and scale
	*/
	toParts() {
		return {
			int: this._int,
			frac: this._frac,
			scale: this._scale
		};
	}
	/**
	* Converts to scientific notation string (e.g., "1.23e4")
	*/
	toScientific() {
		if (this.isZero()) return "0e0";
		const negative = this.isNegative();
		const abs = negative ? this.neg() : this;
		const str = abs.toString();
		const [intPart, fracPart = ""] = str.split(".");
		const raw = (intPart + fracPart).replace(/^0+/, "");
		const firstSig = raw.search(/[1-9]/);
		if (firstSig === -1) return "0e0";
		let exponent;
		if (intPart !== "0") exponent = intPart.length - 1;
		else {
			let leading = 0;
			while (leading < fracPart.length && fracPart.charCodeAt(leading) === 48) leading++;
			exponent = -leading - 1;
		}
		let end = raw.length;
		while (end > 0 && raw.charCodeAt(end - 1) === 48) end--;
		const digits = raw.slice(0, end);
		const mantissa = digits.length > 1 ? `${digits[0]}.${digits.slice(1)}` : digits[0];
		return `${negative ? "-" : ""}${mantissa}e${exponent}`;
	}
	/**
	* Parses a number in scientific notation into a Decimal
	*
	* @param input The scientific notation string
	*/
	static fromScientificNotation(input) {
		const trimmed = input.trim();
		if (!/^[+-]?\d+(\.\d+)?[eE][+-]?\d+$/.test(trimmed)) throw new InvalidDecimalError(`Invalid scientific notation: ${input}`);
		const [baseStr, expStr] = trimmed.split(/[eE]/);
		const exp = Number.parseInt(expStr, 10);
		const negative = baseStr.startsWith("-");
		const [intPart, fracPart = ""] = baseStr.replace(/^[-+]/, "").split(".");
		const raw = intPart + fracPart;
		let start = 0;
		while (start < raw.length && raw.charCodeAt(start) === 48) start++;
		const digits = raw.slice(start) || "0";
		const pointIndex = intPart.length - start;
		const newPointIndex = pointIndex + exp;
		let result;
		if (newPointIndex <= 0) result = `0.${"0".repeat(-newPointIndex)}${digits}`;
		else if (newPointIndex >= digits.length) result = digits + "0".repeat(newPointIndex - digits.length);
		else result = `${digits.slice(0, newPointIndex)}.${digits.slice(newPointIndex)}`;
		return new Decimal$1(negative ? `-${result}` : result);
	}
	toBigIntWithScale() {
		return {
			value: this._int * 10n ** BigInt(this._scale) + this._frac,
			scale: this._scale
		};
	}
};
const NUMBER = /^-?\d+(\.\d+)?([eE][+-]?\d+)?$/;
/**
* A SurrealDB 4.0 `bigdecimal`: a decimal of arbitrary precision, past the 28 significant
* digits of a `decimal`. It keeps the text the server writes, in positional notation, and
* converts to a {@link Decimal} for arithmetic, which loses nothing.
*
* A `cbor.2` connection reads a `bigdecimal` the server cannot write as a `decimal` as a
* `BigDecimal`, and sends one as tag 192. Plain `cbor` has no bigdecimal: the server sends one
* as a decimal when it fits one and as text otherwise, and the SDK sends a `BigDecimal` the same
* way.
*/
var BigDecimal = class BigDecimal$1 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, BIG_DECIMAL_SYMBOL);
	}
	#text;
	/**
	* A bigdecimal from its text, in positional or scientific notation, or from a
	* {@link Decimal}, a `bigint` or an integer `number`
	*/
	constructor(input) {
		super();
		if (input instanceof BigDecimal$1) this.#text = input.#text;
		else if (input instanceof Decimal) this.#text = input.toString();
		else if (typeof input === "bigint") this.#text = input.toString();
		else if (typeof input === "number") {
			if (!Number.isSafeInteger(input)) throw new InvalidDecimalError(`A bigdecimal is made from an exact number: pass ${input} as text`);
			this.#text = input.toString();
		} else {
			const text$3 = input.trim();
			if (!NUMBER.test(text$3)) throw new InvalidDecimalError(`Invalid bigdecimal: ${JSON.stringify(input)}`);
			this.#text = /e/i.test(text$3) ? new Decimal(text$3).toString() : text$3;
		}
		markSymbol(this, BIG_DECIMAL_SYMBOL);
	}
	/**
	* Whether a SurrealDB `decimal` holds the value exactly: a coefficient below 2^96 with at
	* most 28 digits after the point, as the server's `rust_decimal` does. The server writes such
	* a bigdecimal as a decimal, and the SDK sends one the same way.
	*/
	fitsDecimal() {
		const { int: int$1, frac, scale } = this.toDecimal().toParts();
		let places = scale;
		let coefficient = (int$1 < 0n ? -int$1 : int$1) * 10n ** BigInt(scale) + (frac < 0n ? -frac : frac);
		while (places > 0 && coefficient % 10n === 0n) {
			coefficient /= 10n;
			places--;
		}
		return places <= 28 && coefficient < 2n ** 96n;
	}
	/**
	* The value as a {@link Decimal}, which holds it exactly
	*/
	toDecimal() {
		return new Decimal(this.#text);
	}
	/**
	* Equal to a bigdecimal or decimal of the same value, whatever its notation
	*/
	equals(other) {
		if (other instanceof BigDecimal$1) other = other.toDecimal();
		return other instanceof Decimal && this.toDecimal().compare(other) === 0;
	}
	toJSON() {
		if (Value._useExperimentalToJson) return JsonCodec.DEFAULT.encode(this);
		return this.toString();
	}
	/**
	* The text of the value, as it was made or as the server wrote it
	*/
	toString() {
		return this.#text;
	}
};
/** Nanoseconds in a second. */
const NANOS_PER_SECOND = 1e9;
/** Seconds in a day. */
const SECONDS_PER_DAY = 86400;
/** Nanoseconds in a day, the latest time of day (`24:00:00`). */
const NANOS_PER_DAY = SECONDS_PER_DAY * NANOS_PER_SECOND;
/**
* Days since 1970-01-01 of a proleptic Gregorian date, after Howard Hinnant's
* `days_from_civil`.
*/
function daysFromCivil(year, month, day) {
	const y = month <= 2 ? year - 1 : year;
	const era = Math.floor(y / 400);
	const yoe = y - era * 400;
	const doy = Math.floor((153 * (month + (month > 2 ? -3 : 9)) + 2) / 5) + day - 1;
	const doe = yoe * 365 + Math.floor(yoe / 4) - Math.floor(yoe / 100) + doy;
	return era * 146097 + doe - 719468;
}
/**
* The proleptic Gregorian `[year, month, day]` of a count of days since 1970-01-01.
*/
function civilFromDays(days) {
	const z = days + 719468;
	const era = Math.floor(z / 146097);
	const doe = z - era * 146097;
	const yoe = Math.floor((doe - Math.floor(doe / 1460) + Math.floor(doe / 36524) - Math.floor(doe / 146096)) / 365);
	const doy = doe - (365 * yoe + Math.floor(yoe / 4) - Math.floor(yoe / 100));
	const mp = Math.floor((5 * doy + 2) / 153);
	const day = doy - Math.floor((153 * mp + 2) / 5) + 1;
	const month = mp < 10 ? mp + 3 : mp - 9;
	return [
		yoe + era * 400 + (month <= 2 ? 1 : 0),
		month,
		day
	];
}
/**
* The earliest and latest days the server holds a date in, those of its `chrono::NaiveDate`
* (-262143-01-01 to +262142-12-31). They stand for `-infinity` and `infinity`.
*/
const MIN_DAYS = daysFromCivil(-262143, 1, 1);
const MAX_DAYS = daysFromCivil(262142, 12, 31);
/**
* A date as the server displays one: `YYYY-MM-DD`, with a sign and at least five digits for a
* year outside 0 to 9999.
*/
function formatDate(days) {
	const [year, month, day] = civilFromDays(days);
	const yyyy = year >= 0 && year <= 9999 ? String(year).padStart(4, "0") : `${year < 0 ? "-" : "+"}${String(Math.abs(year)).padStart(4, "0")}`;
	return `${yyyy}-${pad2(month)}-${pad2(day)}`;
}
/** The latest whole second `Date` holds, either side of 1970: 8.64e15 milliseconds */
const DATE_SECONDS_LIMIT = 8640000000000n;
/**
* `seconds` since 1970 as `Date.prototype.toISOString` writes a whole second, for any count of
* seconds, where `Date` holds only those within `DATE_SECONDS_LIMIT` and throws a `RangeError`
* past them: `YYYY-MM-DDTHH:MM:SS.000Z`, with a sign and at least six digits for a year outside
* 0 to 9999. The era is a bigint, so the date is exact however far the moment is.
*/
function formatIsoSeconds(seconds) {
	const day = BigInt(SECONDS_PER_DAY);
	const floorDiv = (n, d) => n % d < 0n ? n / d - 1n : n / d;
	const days = floorDiv(seconds, day);
	const time = Number(seconds - days * day);
	const z = days + 719468n;
	const era = floorDiv(z, 146097n);
	const doe = Number(z - era * 146097n);
	const yoe = Math.floor((doe - Math.floor(doe / 1460) + Math.floor(doe / 36524) - Math.floor(doe / 146096)) / 365);
	const doy = doe - (365 * yoe + Math.floor(yoe / 4) - Math.floor(yoe / 100));
	const mp = Math.floor((5 * doy + 2) / 153);
	const dd = doy - Math.floor((153 * mp + 2) / 5) + 1;
	const mm = mp < 10 ? mp + 3 : mp - 9;
	const year = BigInt(yoe) + era * 400n + (mm <= 2 ? 1n : 0n);
	const yyyy = year >= 0n && year <= 9999n ? String(year).padStart(4, "0") : `${year < 0n ? "-" : "+"}${String(year < 0n ? -year : year).padStart(6, "0")}`;
	const hh = pad2(Math.floor(time / 3600));
	const mi = pad2(Math.floor(time / 60) % 60);
	const ss = pad2(time % 60);
	return `${yyyy}-${pad2(mm)}-${pad2(dd)}T${hh}:${mi}:${ss}.000Z`;
}
/**
* The days of a `YYYY-MM-DD` date, which may carry a sign and more year digits.
*/
function parseDate(text$3) {
	const match = /^([+-]?\d{4,})-(\d{2})-(\d{2})$/.exec(text$3.trim());
	if (!match) throw new InvalidDateError(`Invalid date: ${JSON.stringify(text$3)}`);
	const year = Number(match[1]);
	const month = Number(match[2]);
	const day = Number(match[3]);
	const days = daysFromCivil(year, month, day);
	const [y, m, d] = civilFromDays(days);
	if (y !== year || m !== month || d !== day) throw new InvalidDateError(`Invalid date: ${JSON.stringify(text$3)}`);
	if (days < MIN_DAYS || days > MAX_DAYS) throw new InvalidDateError(`Date out of range: ${JSON.stringify(text$3)}`);
	return days;
}
/**
* A datetime as the server reads one in `d"..."`, checked against SurrealDB 3.3.4:
*
* ```text
* datetime = year "-" MM "-" DD [ ( "T" | "t" | " " ) HH ":" MM ":" SS [ "." 1*9DIGIT ] zone ]
* year     = [ "+" | "-" ] 4*7DIGIT
* zone     = "Z" | "z" | ( "+" | "-" ) HH ":" MM
* ```
*
* Hours run to 23, minutes and seconds to 59, the hours of an offset to 23. A date alone is
* midnight UTC. A time with no zone is refused, as the server refuses it, rather than read in
* the machine's own zone. The server's range of years is not applied here: the wire check refuses
* a datetime outside it, however it was made.
*/
const DATETIME_TEXT = /^([+-]?)(\d{4,7})-(\d{2})-(\d{2})(?:[Tt ](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(?:([Zz])|([+-])(\d{2}):(\d{2})))?$/;
/**
* The seconds since 1970 and the nanoseconds after them of a datetime's text, or `undefined`
* when the text is not a datetime: a form the server does not read, or fields that name no
* moment, such as `2023-02-29` or `24:00:00`.
*/
function parseDateTime(text$3) {
	const match = DATETIME_TEXT.exec(text$3);
	if (!match) return void 0;
	const [, sign, digits, mm, dd, hh, mi, ss, fraction, utc, offsetSign, oh, om] = match;
	const year = sign === "-" ? -Number(digits) : Number(digits);
	const month = Number(mm);
	const day = Number(dd);
	if (month < 1 || month > 12 || day < 1 || day > 31) return void 0;
	const days = daysFromCivil(year, month, day);
	const [y, m, d] = civilFromDays(days);
	if (y !== year || m !== month || d !== day) return void 0;
	if (hh === void 0) return [BigInt(days) * BigInt(SECONDS_PER_DAY), 0n];
	const hours = Number(hh);
	const minutes = Number(mi);
	const seconds = Number(ss);
	if (hours > 23 || minutes > 59 || seconds > 59) return void 0;
	let offset = 0;
	if (utc === void 0) {
		const offsetHours = Number(oh);
		const offsetMinutes = Number(om);
		if (offsetHours > 23 || offsetMinutes > 59) return void 0;
		offset = (offsetSign === "-" ? -1 : 1) * (offsetHours * 60 + offsetMinutes) * 60;
	}
	const whole = BigInt(days) * BigInt(SECONDS_PER_DAY) + BigInt((hours * 60 + minutes) * 60 + seconds - offset);
	return [whole, fraction === void 0 ? 0n : BigInt(fraction.padEnd(9, "0"))];
}
/**
* A time of day as the server displays one: `HH:MM:SS`, with a fraction of 3, 6 or 9 digits
* when it has one.
*/
function formatTime(nanos) {
	const secs = Math.floor(nanos / NANOS_PER_SECOND);
	const hh = pad2(Math.floor(secs / 3600));
	const mm = pad2(Math.floor(secs / 60) % 60);
	const ss = pad2(secs % 60);
	return `${hh}:${mm}:${ss}${formatFraction(nanos % NANOS_PER_SECOND)}`;
}
/**
* The nanoseconds since midnight of `H:MM[:SS[.fraction]]`, up to `24:00:00`, as the server
* reads a time.
*/
function parseTime(text$3) {
	const invalid = () => new InvalidDateError(`Invalid time: ${JSON.stringify(text$3)}`);
	const match = /^(\d{1,2}):(\d{1,2})(?::(\d{1,2})(?:\.(\d{1,9}))?)?$/.exec(text$3.trim());
	if (!match) throw invalid();
	const hours = Number(match[1]);
	const mins = Number(match[2]);
	const secs = Number(match[3] ?? 0);
	const frac = match[4] ? Number(match[4].padEnd(9, "0")) : 0;
	if (hours > 24 || mins > 59 || secs > 59) throw invalid();
	const nanos = ((hours * 60 + mins) * 60 + secs) * NANOS_PER_SECOND + frac;
	if (nanos > NANOS_PER_DAY) throw invalid();
	return nanos;
}
/**
* The fraction of a second the server writes: none for a whole second, otherwise milli-,
* micro- or nanoseconds, whichever is the shortest exact one.
*/
function formatFraction(nanos) {
	if (nanos === 0) return "";
	if (nanos % 1e6 === 0) return `.${String(nanos / 1e6).padStart(3, "0")}`;
	if (nanos % 1e3 === 0) return `.${String(nanos / 1e3).padStart(6, "0")}`;
	return `.${String(nanos).padStart(9, "0")}`;
}
function pad2(value) {
	return String(value).padStart(2, "0");
}
/**
* A moment as whole seconds and the nanoseconds after them. The seconds are rounded down, so the
* nanoseconds are never negative: a second before 1970 still counts forwards to the next one.
*/
/** Nanoseconds in one second */
const NANOS_PER_SECOND$1 = 1000000000n;
/**
* Seconds and nanoseconds, carried and rounded down so that the nanoseconds lie in `[0, 1e9)`.
*
* @param seconds Whole seconds, of any sign
* @param nanoseconds Nanoseconds to add to them, of any sign and size
*/
function split(seconds, nanoseconds) {
	if (nanoseconds >= 0n && nanoseconds < NANOS_PER_SECOND$1) return [seconds, nanoseconds];
	let carry = nanoseconds / NANOS_PER_SECOND$1;
	let rest = nanoseconds % NANOS_PER_SECOND$1;
	if (rest < 0n) {
		carry -= 1n;
		rest += NANOS_PER_SECOND$1;
	}
	return [seconds + carry, rest];
}
/** The longest duration the server holds: `u64::MAX` seconds and 999,999,999 nanoseconds */
const MAX_DURATION_SECONDS = 2n ** 64n - 1n;
/**
* Seconds and nanoseconds of a duration, carried as `split` carries them, or `undefined` when the
* duration is negative or longer than the server holds.
*
* @param seconds Whole seconds, of any sign
* @param nanoseconds Nanoseconds to add to them, of any sign and size
*/
function splitDuration(seconds, nanoseconds) {
	const [whole, fraction] = split(seconds, nanoseconds);
	if (whole < 0n || whole > MAX_DURATION_SECONDS) return void 0;
	return [whole, fraction];
}
function escapeRegex(str) {
	return str.replace(/[-/\\^$*+?.()|[\]{}]/g, "\\$&");
}
const NANOSECOND$1 = 1n;
const MICROSECOND$1 = 1000n * NANOSECOND$1;
const MILLISECOND$1 = 1000n * MICROSECOND$1;
const SECOND$1 = 1000n * MILLISECOND$1;
const MINUTE = 60n * SECOND$1;
const HOUR = 60n * MINUTE;
const DAY = 24n * HOUR;
const WEEK = 7n * DAY;
const YEAR = 365n * DAY;
const UNITS = new Map([
	["ns", NANOSECOND$1],
	["µs", MICROSECOND$1],
	["μs", MICROSECOND$1],
	["us", MICROSECOND$1],
	["ms", MILLISECOND$1],
	["s", SECOND$1],
	["m", MINUTE],
	["h", HOUR],
	["d", DAY],
	["w", WEEK],
	["y", YEAR]
]);
const UNITS_REVERSED = Array.from(UNITS).reduce((map, [unit, size]) => {
	map.set(size, unit);
	return map;
}, /* @__PURE__ */ new Map());
const DURATION_PART_REGEX = /* @__PURE__ */ new RegExp(`^(\\d+)\\.?\\d*(${Array.from(UNITS.keys()).map(escapeRegex).join("|")})`);
const FLOAT_DURATION_REGEX = /* @__PURE__ */ new RegExp(`^(\\d+(?:\\.\\d+)?)(${Array.from(UNITS.keys()).map(escapeRegex).join("|")})$`);
/**
* A SurrealQL duration value with support for parsing, formatting, arithmetic, and nanosecond precision.
*/
var Duration$1 = class Duration$2 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, DURATION_SYMBOL);
	}
	/** Never negative, and never past what the server holds */
	_seconds;
	_nanoseconds;
	constructor(input) {
		super();
		if (input instanceof Duration$2) {
			this._seconds = input._seconds;
			this._nanoseconds = input._nanoseconds;
		} else if (typeof input === "string") [this._seconds, this._nanoseconds] = Duration$2.#unsigned(...Duration$2.parseString(input));
		else {
			const s = typeof input[0] === "bigint" ? input[0] : BigInt(Math.floor(input[0] ?? 0));
			const ns = typeof input[1] === "bigint" ? input[1] : BigInt(Math.floor(input[1] ?? 0));
			[this._seconds, this._nanoseconds] = Duration$2.#unsigned(s, ns);
		}
		markSymbol(this, DURATION_SYMBOL);
	}
	/**
	* A duration's parts, or a refusal: a negative duration, which 2.x rendered and encoded as
	* zero, and one longer than the server holds, which the wire would wrap
	*/
	static #unsigned(seconds, nanoseconds) {
		const parts = splitDuration(seconds, nanoseconds);
		if (parts) return parts;
		const total = seconds * SECOND$1 + nanoseconds;
		throw new InvalidDurationError(total < 0n ? `A duration is never negative, not ${total}ns` : `A duration is at most ${MAX_DURATION_SECONDS}s and 999999999ns, not ${total}ns`);
	}
	equals(other) {
		if (!(other instanceof Duration$2)) return false;
		return this._seconds === other._seconds && this._nanoseconds === other._nanoseconds;
	}
	toJSON() {
		if (Value._useExperimentalToJson) return JsonCodec.DEFAULT.encode(this);
		return this.toString();
	}
	/**
	* @returns Human readable duration string
	*/
	toString() {
		let remainingSeconds = this._seconds;
		let result = "";
		for (const [size, unit] of Array.from(UNITS_REVERSED).reverse()) if (size >= SECOND$1) {
			const amount = remainingSeconds / (size / SECOND$1);
			if (amount > 0n) {
				remainingSeconds %= size / SECOND$1;
				result += `${amount}${unit}`;
			}
		}
		let remainingNanoseconds = remainingSeconds * SECOND$1 + this._nanoseconds;
		for (const [size, unit] of Array.from(UNITS_REVERSED).reverse()) if (size < SECOND$1) {
			const amount = remainingNanoseconds / size;
			if (amount > 0n) {
				remainingNanoseconds %= size;
				result += `${amount}${unit}`;
			}
		}
		return result || "0ns";
	}
	/** The form `util.inspect` gives this value, as 2.2.2 did: its text. */
	[INSPECT](_depth, options) {
		return paint(this.toString(), Colour.cyan, options);
	}
	/**
	* Converts the duration to a tuple
	*/
	toCompact() {
		return this._nanoseconds > 0n ? [this._seconds, this._nanoseconds] : this._seconds > 0n ? [this._seconds] : [];
	}
	/**
	* Parses a duration string like "1h30m"
	*
	* @param input Input string
	* @returns [seconds, nanoseconds]
	*/
	static parseString(input) {
		let seconds = 0n;
		let nanoseconds = 0n;
		let left = input;
		while (left !== "") {
			const match = left.match(DURATION_PART_REGEX);
			if (match) {
				const amount = BigInt(match[1]);
				const unit = match[2];
				const factor = UNITS.get(unit);
				if (!factor) throw new InvalidDurationError(`Invalid duration unit: ${unit}`);
				if (factor >= SECOND$1) seconds += amount * (factor / SECOND$1);
				else nanoseconds += amount * factor;
				left = left.slice(match[0].length);
			} else throw new InvalidDurationError("Could not match a next duration part");
		}
		seconds += nanoseconds / SECOND$1;
		nanoseconds %= SECOND$1;
		return [seconds, nanoseconds];
	}
	/**
	* Compare this duration with another
	*
	* @param other The duration to compare with
	* @returns -1 if this is shorter, 0 if equal, 1 if this is longer
	*/
	compare(other) {
		if (this._seconds < other._seconds) return -1;
		if (this._seconds > other._seconds) return 1;
		if (this._nanoseconds < other._nanoseconds) return -1;
		if (this._nanoseconds > other._nanoseconds) return 1;
		return 0;
	}
	/**
	* Adds two durations together
	*
	* @param other The duration to add
	* @returns The resulting duration
	*/
	add(other) {
		let sec = this._seconds + other._seconds;
		let ns = this._nanoseconds + other._nanoseconds;
		if (ns >= SECOND$1) {
			sec += 1n;
			ns -= SECOND$1;
		}
		return new Duration$2([sec, ns]);
	}
	/**
	* Subtracts another duration from this one
	*
	* @param other The duration to subtract
	* @returns The resulting duration
	*/
	sub(other) {
		let sec = this._seconds - other._seconds;
		let ns = this._nanoseconds - other._nanoseconds;
		if (ns < 0n) {
			sec -= 1n;
			ns += SECOND$1;
		}
		return new Duration$2([sec, ns]);
	}
	/**
	* Multiplies the duration by a scalar
	*
	* @param factor The factor to multiply by
	* @returns The resulting duration
	*/
	mul(factor) {
		const factorBig = typeof factor === "bigint" ? factor : BigInt(Math.floor(factor));
		const totalNs = this._seconds * SECOND$1 + this._nanoseconds;
		const resultNs = totalNs * factorBig;
		return new Duration$2([resultNs / SECOND$1, resultNs % SECOND$1]);
	}
	div(divisor) {
		if (typeof divisor === "object" && divisor instanceof Duration$2) {
			const a = this._seconds * SECOND$1 + this._nanoseconds;
			const b = divisor._seconds * SECOND$1 + divisor._nanoseconds;
			if (b === 0n) throw new InvalidDurationError("Division by zero duration");
			return a / b;
		}
		const divisorBig = typeof divisor === "bigint" ? divisor : BigInt(Math.floor(divisor));
		if (divisorBig === 0n) throw new InvalidDurationError("Division by zero");
		const totalNs = this._seconds * SECOND$1 + this._nanoseconds;
		const resultNs = totalNs / divisorBig;
		return new Duration$2([resultNs / SECOND$1, resultNs % SECOND$1]);
	}
	/**
	* Computes the remainder after division
	*
	* @param mod The divisor
	* @returns The remainder duration
	*/
	mod(mod) {
		const a = this._seconds * SECOND$1 + this._nanoseconds;
		const b = mod._seconds * SECOND$1 + mod._nanoseconds;
		if (b === 0n) throw new InvalidDurationError("Modulo by zero duration");
		const resultNs = a % b;
		return new Duration$2([resultNs / SECOND$1, resultNs % SECOND$1]);
	}
	/**
	* Total nanoseconds in this duration
	*/
	get nanoseconds() {
		return this._seconds * SECOND$1 + this._nanoseconds;
	}
	/**
	* Total microseconds
	*/
	get microseconds() {
		return this.nanoseconds / MICROSECOND$1;
	}
	/**
	* Total milliseconds
	*/
	get milliseconds() {
		return this.nanoseconds / MILLISECOND$1;
	}
	/**
	* Whole seconds in the duration
	*/
	get seconds() {
		return this._seconds;
	}
	/**
	* Total whole minutes in the duration
	*/
	get minutes() {
		return this._seconds / (MINUTE / SECOND$1);
	}
	/**
	* Total whole hours in the duration
	*/
	get hours() {
		return this._seconds / (HOUR / SECOND$1);
	}
	/**
	* Total whole days in the duration
	*/
	get days() {
		return this._seconds / (DAY / SECOND$1);
	}
	/**
	* Total whole weeks in the duration
	*/
	get weeks() {
		return this._seconds / (WEEK / SECOND$1);
	}
	/**
	* Total whole years in the duration
	*/
	get years() {
		return this._seconds / (YEAR / SECOND$1);
	}
	/**
	* Creates a Duration from nanoseconds
	*
	* @param ns Nanoseconds value
	* @returns The resulting duration
	*/
	static nanoseconds(ns) {
		const n = typeof ns === "bigint" ? ns : BigInt(Math.floor(ns));
		return new Duration$2([n / SECOND$1, n % SECOND$1]);
	}
	/**
	* Creates a Duration from microseconds
	*
	* @param µs Microseconds value
	* @returns The resulting duration
	*/
	static microseconds(µs) {
		const n = typeof µs === "bigint" ? µs : BigInt(Math.floor(µs));
		return Duration$2.nanoseconds(n * MICROSECOND$1);
	}
	/**
	* Creates a Duration from milliseconds
	*
	* @param ms Milliseconds value
	* @returns The resulting duration
	*/
	static milliseconds(ms) {
		const n = typeof ms === "bigint" ? ms : BigInt(Math.floor(ms));
		return Duration$2.nanoseconds(n * MILLISECOND$1);
	}
	/**
	* Creates a Duration from seconds
	*
	* @param s Seconds value
	* @returns The resulting duration
	*/
	static seconds(s) {
		const n = typeof s === "bigint" ? s : BigInt(Math.floor(s));
		return new Duration$2([n, 0n]);
	}
	/**
	* Creates a Duration from minutes
	*
	* @param m Minutes value
	* @returns The resulting duration
	*/
	static minutes(m) {
		const n = typeof m === "bigint" ? m : BigInt(Math.floor(m));
		return new Duration$2([n * (MINUTE / SECOND$1), 0n]);
	}
	/**
	* Creates a Duration from hours
	*
	* @param h Hours value
	* @returns The resulting duration
	*/
	static hours(h) {
		const n = typeof h === "bigint" ? h : BigInt(Math.floor(h));
		return new Duration$2([n * (HOUR / SECOND$1), 0n]);
	}
	/**
	* Creates a Duration from days
	*
	* @param d Days value
	* @returns The resulting duration
	*/
	static days(d) {
		const n = typeof d === "bigint" ? d : BigInt(Math.floor(d));
		return new Duration$2([n * (DAY / SECOND$1), 0n]);
	}
	/**
	* Creates a Duration from weeks
	*
	* @param w Weeks value
	* @returns The resulting duration
	*/
	static weeks(w) {
		const n = typeof w === "bigint" ? w : BigInt(Math.floor(w));
		return new Duration$2([n * (WEEK / SECOND$1), 0n]);
	}
	/**
	* Creates a Duration from years
	*
	* @param y Years value
	* @returns The resulting duration
	*/
	static years(y) {
		const n = typeof y === "bigint" ? y : BigInt(Math.floor(y));
		return new Duration$2([n * (YEAR / SECOND$1), 0n]);
	}
	/**
	* Parses a duration from a float string with a single time unit, e.g. "1.998487792s", "1.5m", "500.0ms"
	*
	* @param input Float duration string
	* @returns The resulting duration
	*/
	static parseFloat(input) {
		const match = input.match(FLOAT_DURATION_REGEX);
		if (!match) throw new InvalidDurationError(`Invalid float duration string: ${input}`);
		const numStr = match[1];
		const unit = match[2];
		const factor = UNITS.get(unit);
		if (!factor) throw new InvalidDurationError(`Invalid duration unit: ${unit}`);
		const [intPart, fracPart = ""] = numStr.split(".");
		const scale = 10n ** BigInt(fracPart.length);
		const scaledValue = BigInt(intPart) * scale + BigInt(fracPart || "0");
		const totalNs = scaledValue * factor / scale;
		return new Duration$2([totalNs / SECOND$1, totalNs % SECOND$1]);
	}
	/**
	* Measures the elapsed time since the function was called
	* If the Performance API is available, it uses it to measure the elapsed time in nanoseconds
	*
	* @returns A function that returns the elapsed time as a Duration
	*/
	static measure() {
		if (typeof performance !== "undefined" && performance.now) {
			const start$1 = performance.now();
			return () => {
				const end = performance.now();
				return Duration$2.nanoseconds((end - start$1) * 1e6);
			};
		}
		const start = Date.now();
		return () => {
			const end = Date.now();
			return Duration$2.milliseconds(end - start);
		};
	}
};
const NANOSECOND = 1n;
const MICROSECOND = 1000n * NANOSECOND;
const MILLISECOND = 1000n * MICROSECOND;
const SECOND = NANOS_PER_SECOND$1;
/**
* The high-resolution clock of Node and Bun, `process.hrtime.bigint`, where the engine has one.
* It is read through `globalThis`, so the package needs no Node types to compile.
*/
const hrtime = (() => {
	const clock = globalThis.process?.hrtime;
	const read = clock?.bigint;
	return typeof read === "function" ? () => read.call(clock) : void 0;
})();
/**
* A SurrealQL datetime value with support for parsing, formatting, arithmetic, and nanosecond precision.
*/
var DateTime = class DateTime$1 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, DATETIME_SYMBOL);
	}
	_seconds;
	/** Never negative: a moment before 1970 is the second below it and a fraction forwards */
	_nanoseconds;
	static loadHr = hrtime ? {
		ns: hrtime(),
		ms: BigInt(Date.now())
	} : void 0;
	constructor(input) {
		super();
		if (input === void 0) {
			const now = DateTime$1.now();
			this._seconds = now._seconds;
			this._nanoseconds = now._nanoseconds;
		} else if (input instanceof DateTime$1) {
			this._seconds = input._seconds;
			this._nanoseconds = input._nanoseconds;
		} else if (input instanceof Date) {
			const time = input.getTime();
			if (Number.isNaN(time)) throw new InvalidDateError(input);
			[this._seconds, this._nanoseconds] = split(0n, BigInt(time) * MILLISECOND);
		} else if (typeof input === "string") {
			const [s, ns] = DateTime$1.parseString(input);
			[this._seconds, this._nanoseconds] = split(s, ns);
		} else if (typeof input === "number") [this._seconds, this._nanoseconds] = split(BigInt(Math.floor(input)), 0n);
		else if (typeof input === "bigint") [this._seconds, this._nanoseconds] = split(input, 0n);
		else {
			const s = typeof input[0] === "bigint" ? input[0] : BigInt(Math.floor(input[0] ?? 0));
			const ns = typeof input[1] === "bigint" ? input[1] : BigInt(Math.floor(input[1] ?? 0));
			[this._seconds, this._nanoseconds] = split(s, ns);
		}
		markSymbol(this, DATETIME_SYMBOL);
	}
	equals(other) {
		if (!(other instanceof DateTime$1)) return false;
		return this._seconds === other._seconds && this._nanoseconds === other._nanoseconds;
	}
	toJSON() {
		if (Value._useExperimentalToJson) return JsonCodec.DEFAULT.encode(this);
		return this.toISOString();
	}
	/**
	* @returns The ISO 8601 string representation of the datetime
	*/
	toString() {
		return this.toISOString();
	}
	/** The form `util.inspect` gives this value, as 2.2.2 did: its ISO text. */
	[INSPECT](_depth, options) {
		return paint(this.toISOString(), Colour.purple, options);
	}
	/**
	* Converts the datetime to a tuple
	*/
	toCompact() {
		return [this._seconds, this._nanoseconds];
	}
	/**
	* Formats the datetime as an ISO 8601 string
	*/
	toISOString() {
		const s = this._seconds;
		const isoString = s >= -DATE_SECONDS_LIMIT && s <= DATE_SECONDS_LIMIT ? (/* @__PURE__ */ new Date(Number(s) * 1e3)).toISOString() : formatIsoSeconds(s);
		if (this._nanoseconds === 0n) return isoString;
		const nanoseconds = this._nanoseconds.toString().padStart(9, "0");
		const trimmed = nanoseconds.replace(/0+$/, "");
		return isoString.replace(/\.\d{3}Z$/, `.${trimmed}Z`);
	}
	/**
	* Converts to JavaScript Date object
	*/
	toDate() {
		const milliseconds = Number(this._seconds) * 1e3 + Math.floor(Number(this._nanoseconds) / 1e6);
		return new Date(milliseconds);
	}
	/**
	* Parses a datetime string
	*
	* @param input Input string (ISO 8601 format)
	* @returns [seconds, nanoseconds] tuple
	*/
	static parseString(input) {
		const parsed = parseDateTime(input);
		if (parsed === void 0) throw new InvalidDateError(`Invalid datetime format: ${input}`);
		return [parsed[0], parsed[1]];
	}
	/**
	* Adds a duration to this datetime
	*
	* @param duration The duration to add
	* @returns The new datetime instance
	*/
	add(duration$1) {
		const [durSeconds, durNanoseconds] = duration$1.toCompact();
		return new DateTime$1([this._seconds + (durSeconds || 0n), this._nanoseconds + (durNanoseconds || 0n)]);
	}
	/**
	* Subtracts a duration from this datetime
	*
	* @param duration The duration to subtract
	* @returns The new datetime instance
	*/
	sub(duration$1) {
		const [durSeconds, durNanoseconds] = duration$1.toCompact();
		return new DateTime$1([this._seconds - (durSeconds || 0n), this._nanoseconds - (durNanoseconds || 0n)]);
	}
	/**
	* Calculates the duration between two datetimes
	*
	* @param other The other datetime
	*/
	diff(other) {
		const totalThis = this._seconds * SECOND + this._nanoseconds;
		const totalOther = other._seconds * SECOND + other._nanoseconds;
		const diff = totalThis > totalOther ? totalThis - totalOther : totalOther - totalThis;
		return Duration$1.nanoseconds(diff);
	}
	/**
	* Compares this DateTime with another
	*
	* @param other The DateTime to compare with
	* @returns -1 if other is after, 0 if equal, 1 if other is before
	*/
	compare(other) {
		const a = this.nanoseconds;
		const b = other.nanoseconds;
		if (a < b) return -1;
		if (a > b) return 1;
		return 0;
	}
	/** Total nanoseconds since Unix epoch */
	get nanoseconds() {
		return this._seconds * SECOND + this._nanoseconds;
	}
	/** Total microseconds since Unix epoch */
	get microseconds() {
		return this.nanoseconds / MICROSECOND;
	}
	/** Total milliseconds since Unix epoch */
	get milliseconds() {
		return Number(this.nanoseconds / MILLISECOND);
	}
	/** Seconds since Unix epoch */
	get seconds() {
		return Number(this._seconds);
	}
	/**
	* Creates a DateTime from nanoseconds since Unix epoch
	*
	* @param ns Nanoseconds value
	*/
	static fromEpochNanoseconds(ns) {
		const n = typeof ns === "bigint" ? ns : BigInt(Math.floor(ns));
		return new DateTime$1([0n, n]);
	}
	/**
	* Creates a DateTime from microseconds since Unix epoch
	*
	* @param µs Microseconds value
	*/
	static fromEpochMicroseconds(µs) {
		const n = typeof µs === "bigint" ? µs : BigInt(Math.floor(µs));
		return DateTime$1.fromEpochNanoseconds(n * MICROSECOND);
	}
	/**
	* Creates a DateTime from milliseconds since Unix epoch
	*
	* @param ms Milliseconds value
	*/
	static fromEpochMilliseconds(ms) {
		const n = typeof ms === "bigint" ? ms : BigInt(Math.floor(ms));
		return DateTime$1.fromEpochNanoseconds(n * MILLISECOND);
	}
	/**
	* Creates a DateTime from seconds since Unix epoch
	*
	* @param s Seconds value
	*/
	static fromEpochSeconds(s) {
		const n = typeof s === "bigint" ? s : BigInt(Math.floor(s));
		return new DateTime$1([n, 0n]);
	}
	/**
	* Returns a new DateTime representing the current time
	*/
	static now() {
		if (DateTime$1.loadHr && hrtime) {
			const diffNs = hrtime() - DateTime$1.loadHr.ns;
			const totalNanoseconds = DateTime$1.loadHr.ms * 1000000n + diffNs;
			const seconds$1 = totalNanoseconds / 1000000000n;
			const nanoseconds$1 = totalNanoseconds % 1000000000n;
			return new DateTime$1([seconds$1, nanoseconds$1]);
		}
		if (typeof performance !== "undefined" && performance.now && performance.timeOrigin) {
			const totalMilliseconds = performance.timeOrigin + performance.now();
			const seconds$1 = BigInt(Math.floor(totalMilliseconds / 1e3));
			const nanoseconds$1 = BigInt(Math.floor(totalMilliseconds % 1e3 * 1e6));
			return new DateTime$1([seconds$1, nanoseconds$1]);
		}
		const now = Date.now();
		const seconds = BigInt(Math.floor(now / 1e3));
		const nanoseconds = BigInt(now % 1e3 * 1e6);
		return new DateTime$1([seconds, nanoseconds]);
	}
	/**
	* Returns a new DateTime representing the Unix epoch (1970-01-01T00:00:00Z)
	*/
	static epoch() {
		return new DateTime$1([0n, 0n]);
	}
};
/**
* A SurrealQL file reference value.
*/
var FileRef = class FileRef$1 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, FILE_REF_SYMBOL);
	}
	_bucket;
	_key;
	constructor(bucket, key) {
		super();
		this._bucket = bucket;
		this._key = key.startsWith("/") ? key : `/${key}`;
		markSymbol(this, FILE_REF_SYMBOL);
	}
	get bucket() {
		return this._bucket;
	}
	get key() {
		return this._key;
	}
	equals(other) {
		if (!(other instanceof FileRef$1)) return false;
		return this._bucket === other._bucket && this._key === other._key;
	}
	toJSON() {
		if (Value._useExperimentalToJson) return JsonCodec.DEFAULT.encode(this);
		return this.toString();
	}
	toString() {
		return `${fmtInner(this._bucket, true)}:${fmtInner(this._key, false)}`;
	}
	/** The form `util.inspect` gives this value, as 2.2.2 did: its text in `f"…"`. */
	[INSPECT](_depth, options) {
		return paint(`f"${this.toString()}"`, Colour.green, options);
	}
};
function fmtInner(str, escapeSlash) {
	let result = "";
	for (let i = 0; i < str.length; i++) {
		const char = str[i];
		const code = str.charCodeAt(i);
		if (code >= 48 && code <= 57 || code >= 65 && code <= 90 || code >= 97 && code <= 122 || code === 95 || code === 45 || code === 46 || !escapeSlash && code === 47) result += char;
		else result += `\\${char}`;
	}
	return result;
}
/**
* An uncomputed SurrealQL future value.
*
* @deprecated Futures were removed in SurrealDB 3.0
*/
var Future = class Future$1 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, FUTURE_SYMBOL);
	}
	_body;
	constructor(body) {
		super();
		this._body = body;
		markSymbol(this, FUTURE_SYMBOL);
	}
	equals(other) {
		if (!(other instanceof Future$1)) return false;
		return this._body === other._body;
	}
	toJSON() {
		if (Value._useExperimentalToJson) return JsonCodec.DEFAULT.encode(this);
		return this.toString();
	}
	/**
	* @returns The uncomputed future notation
	*/
	toString() {
		return `<future> ${this._body}`;
	}
	/**
	* The body of the future
	*/
	get body() {
		return this._body;
	}
};
/**
* A SurrealQL geometry value.
*/
var Geometry = class Geometry$1 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, GEOMETRY_SYMBOL);
	}
	constructor() {
		super();
		markSymbol(this, GEOMETRY_SYMBOL);
	}
	equals(other) {
		if (!(other instanceof Geometry$1)) return false;
		return this.is(other);
	}
	toString() {
		return JSON.stringify(this.toJSON());
	}
	/**
	* Create a Geometry instance from a GeoJSON object.
	*/
	static fromJSON(json) {
		switch (json.type) {
			case "Point": return new GeometryPoint(json);
			case "LineString": return new GeometryLine(json);
			case "Polygon": return new GeometryPolygon(json);
			case "MultiPoint": return new GeometryMultiPoint(json);
			case "MultiLineString": return new GeometryMultiLine(json);
			case "MultiPolygon": return new GeometryMultiPolygon(json);
			case "GeometryCollection": return new GeometryCollection(json);
		}
	}
};
/**
* A SurrealQL point geometry value.
*/
var GeometryPoint = class GeometryPoint$1 extends Geometry {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, GEOMETRY_POINT_SYMBOL);
	}
	point;
	constructor(input) {
		super();
		if (input instanceof GeometryPoint$1) this.point = [...input.point];
		else if (Array.isArray(input)) this.point = [f(input[0]), f(input[1])];
		else this.point = [...input.coordinates];
		markSymbol(this, GEOMETRY_POINT_SYMBOL);
	}
	toJSON() {
		return {
			type: "Point",
			coordinates: this.coordinates
		};
	}
	get coordinates() {
		return this.point;
	}
	is(geometry) {
		if (!(geometry instanceof GeometryPoint$1)) return false;
		return this.point[0] === geometry.point[0] && this.point[1] === geometry.point[1];
	}
	/** The form `util.inspect` gives this value, as 2.2.2 did: its coordinates. */
	[INSPECT](_depth, options) {
		return paint(fmtPoint(this), Colour.yellow, options);
	}
	clone() {
		return new GeometryPoint$1([...this.point]);
	}
};
/**
* A SurrealQL line geometry value.
*/
var GeometryLine = class GeometryLine$1 extends Geometry {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, GEOMETRY_LINE_SYMBOL);
	}
	line;
	constructor(input) {
		super();
		if (input instanceof GeometryLine$1) this.line = [...input.line];
		else if (Array.isArray(input)) this.line = input;
		else this.line = input.coordinates.map((c) => new GeometryPoint(c));
		markSymbol(this, GEOMETRY_LINE_SYMBOL);
	}
	toJSON() {
		return {
			type: "LineString",
			coordinates: this.coordinates
		};
	}
	get coordinates() {
		return this.line.map((g) => g.coordinates);
	}
	close() {
		if (!this.line[0].is(this.line.at(-1))) this.line.push(this.line[0]);
	}
	is(geometry) {
		if (!(geometry instanceof GeometryLine$1)) return false;
		if (this.line.length !== geometry.line.length) return false;
		for (let i = 0; i < this.line.length; i++) if (!this.line[i].is(geometry.line[i])) return false;
		return true;
	}
	/** The form `util.inspect` gives this value, as 2.2.2 did: its point count, or its points from depth 2. */
	[INSPECT](_depth, options) {
		const depth = options.depth ?? 0;
		const text$3 = depth < 2 ? `Line(${plural(this.line.length, "point", "pts")})` : formatArray(options, {
			items: this.line,
			formatter: fmtPoint,
			...options.compact ? { chunking: chunkFour } : {},
			prefix: "Line[",
			separator: " → ",
			suffix: "]"
		});
		return paint(text$3, Colour.yellow, options);
	}
	clone() {
		return new GeometryLine$1(this.line.map((p) => p.clone()));
	}
};
/**
* A SurrealQL polygon geometry value.
*/
var GeometryPolygon = class GeometryPolygon$1 extends Geometry {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, GEOMETRY_POLYGON_SYMBOL);
	}
	polygon;
	constructor(input) {
		super();
		if (input instanceof GeometryPolygon$1) this.polygon = [...input.polygon];
		else if (Array.isArray(input)) this.polygon = input.map((l) => {
			const line = l.clone();
			line.close();
			return line;
		});
		else this.polygon = input.coordinates.map((ring) => {
			const line = new GeometryLine(ring.map((c) => new GeometryPoint(c)));
			line.close();
			return line;
		});
		markSymbol(this, GEOMETRY_POLYGON_SYMBOL);
	}
	toJSON() {
		return {
			type: "Polygon",
			coordinates: this.coordinates
		};
	}
	get coordinates() {
		return this.polygon.map((g) => g.coordinates);
	}
	is(geometry) {
		if (!(geometry instanceof GeometryPolygon$1)) return false;
		if (this.polygon.length !== geometry.polygon.length) return false;
		for (let i = 0; i < this.polygon.length; i++) if (!this.polygon[i].is(geometry.polygon[i])) return false;
		return true;
	}
	/** The form `util.inspect` gives this value, as 2.2.2 did: its ring count, or its rings from depth 2. */
	[INSPECT](_depth, options, inspect) {
		const depth = options.depth ?? 0;
		const text$3 = depth < 2 ? `Polygon(${plural(this.polygon.length, "ring")})` : formatArray(options, {
			items: this.polygon,
			formatter: (l) => depth === 2 ? `Ring(${plural(l.line.length, "point", "pts")})` : inspect(l, {
				...options,
				colors: false
			}).replace(/Line/, "Ring"),
			inline: 0,
			prefix: "Polygon[",
			separator: ", ",
			suffix: "]"
		});
		return paint(text$3, Colour.yellow, options);
	}
	clone() {
		return new GeometryPolygon$1(this.polygon.map((p) => p.clone()));
	}
};
/**
* A SurrealQL multi-point geometry value.
*/
var GeometryMultiPoint = class GeometryMultiPoint$1 extends Geometry {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, GEOMETRY_MULTI_POINT_SYMBOL);
	}
	points;
	constructor(input) {
		super();
		if (input instanceof GeometryMultiPoint$1) this.points = [...input.points];
		else if (Array.isArray(input)) this.points = input;
		else this.points = input.coordinates.map((c) => new GeometryPoint(c));
		markSymbol(this, GEOMETRY_MULTI_POINT_SYMBOL);
	}
	toJSON() {
		return {
			type: "MultiPoint",
			coordinates: this.coordinates
		};
	}
	get coordinates() {
		return this.points.map((g) => g.coordinates);
	}
	is(geometry) {
		if (!(geometry instanceof GeometryMultiPoint$1)) return false;
		if (this.points.length !== geometry.points.length) return false;
		for (let i = 0; i < this.points.length; i++) if (!this.points[i].is(geometry.points[i])) return false;
		return true;
	}
	/** The form `util.inspect` gives this value, as 2.2.2 did: its point count, or its points from depth 2. */
	[INSPECT](_depth, options) {
		const depth = options.depth ?? 0;
		const text$3 = depth < 2 ? `MultiPoint(${plural(this.points.length, "point")})` : formatArray(options, {
			items: this.points,
			formatter: fmtPoint,
			prefix: "MultiPoint[",
			separator: ", ",
			suffix: "]"
		});
		return paint(text$3, Colour.yellow, options);
	}
	clone() {
		return new GeometryMultiPoint$1(this.points.map((p) => p.clone()));
	}
};
/**
* A SurrealQL multi-line geometry value.
*/
var GeometryMultiLine = class GeometryMultiLine$1 extends Geometry {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, GEOMETRY_MULTI_LINE_SYMBOL);
	}
	lines;
	constructor(input) {
		super();
		if (input instanceof GeometryMultiLine$1) this.lines = [...input.lines];
		else if (Array.isArray(input)) this.lines = input;
		else this.lines = input.coordinates.map((coords) => new GeometryLine(coords.map((c) => new GeometryPoint(c))));
		markSymbol(this, GEOMETRY_MULTI_LINE_SYMBOL);
	}
	toJSON() {
		return {
			type: "MultiLineString",
			coordinates: this.coordinates
		};
	}
	get coordinates() {
		return this.lines.map((g) => g.coordinates);
	}
	is(geometry) {
		if (!(geometry instanceof GeometryMultiLine$1)) return false;
		if (this.lines.length !== geometry.lines.length) return false;
		for (let i = 0; i < this.lines.length; i++) if (!this.lines[i].is(geometry.lines[i])) return false;
		return true;
	}
	/** The form `util.inspect` gives this value, as 2.2.2 did: its line count, or its lines from depth 2. */
	[INSPECT](_depth, options, inspect) {
		const depth = options.depth ?? 0;
		const text$3 = depth < 2 ? `MultiLine(${plural(this.lines.length, "line")})` : formatArray(options, {
			items: this.lines,
			formatter: (l) => depth === 2 ? `Line(${plural(l.line.length, "point", "pts")})` : inspect(l, {
				...options,
				colors: false
			}),
			inline: 0,
			prefix: "MultiLine[",
			separator: ", ",
			suffix: "]"
		});
		return paint(text$3, Colour.yellow, options);
	}
	clone() {
		return new GeometryMultiLine$1(this.lines.map((p) => p.clone()));
	}
};
/**
* A SurrealQL multi-polygon geometry value.
*/
var GeometryMultiPolygon = class GeometryMultiPolygon$1 extends Geometry {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, GEOMETRY_MULTI_POLYGON_SYMBOL);
	}
	polygons;
	constructor(input) {
		super();
		if (input instanceof GeometryMultiPolygon$1) this.polygons = [...input.polygons];
		else if (Array.isArray(input)) this.polygons = input;
		else this.polygons = input.coordinates.map((rings) => new GeometryPolygon(rings.map((ring) => new GeometryLine(ring.map((c) => new GeometryPoint(c))))));
		markSymbol(this, GEOMETRY_MULTI_POLYGON_SYMBOL);
	}
	toJSON() {
		return {
			type: "MultiPolygon",
			coordinates: this.coordinates
		};
	}
	get coordinates() {
		return this.polygons.map((g) => g.coordinates);
	}
	is(geometry) {
		if (!(geometry instanceof GeometryMultiPolygon$1)) return false;
		if (this.polygons.length !== geometry.polygons.length) return false;
		for (let i = 0; i < this.polygons.length; i++) if (!this.polygons[i].is(geometry.polygons[i])) return false;
		return true;
	}
	/** The form `util.inspect` gives this value, as 2.2.2 did: its polygon count, or its polygons from depth 2. */
	[INSPECT](_depth, options, inspect) {
		const depth = options.depth ?? 0;
		const text$3 = depth < 2 ? `MultiPolygon(${plural(this.polygons.length, "polygon")})` : formatArray(options, {
			items: this.polygons,
			formatter: (p) => depth === 2 ? `Polygon(${plural(p.polygon.length, "ring")})` : inspect(p, {
				...options,
				colors: false
			}),
			inline: 0,
			prefix: "MultiPolygon[",
			separator: ", ",
			suffix: "]"
		});
		return paint(text$3, Colour.yellow, options);
	}
	clone() {
		return new GeometryMultiPolygon$1(this.polygons.map((p) => p.clone()));
	}
};
/**
* A SurrealQL geometry collection value.
*/
var GeometryCollection = class GeometryCollection$1 extends Geometry {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, GEOMETRY_COLLECTION_SYMBOL);
	}
	collection;
	constructor(input) {
		super();
		if (input instanceof GeometryCollection$1) this.collection = [...input.collection];
		else if (Array.isArray(input)) this.collection = input;
		else this.collection = input.geometries.map((g) => Geometry.fromJSON(g));
		markSymbol(this, GEOMETRY_COLLECTION_SYMBOL);
	}
	toJSON() {
		return {
			type: "GeometryCollection",
			geometries: this.geometries
		};
	}
	get geometries() {
		return this.collection.map((g) => g.toJSON());
	}
	is(geometry) {
		if (!(geometry instanceof GeometryCollection$1)) return false;
		if (this.collection.length !== geometry.collection.length) return false;
		for (let i = 0; i < this.collection.length; i++) if (!this.collection[i].is(geometry.collection[i])) return false;
		return true;
	}
	/** The form `util.inspect` gives this value, as 2.2.2 did: its member count, or its members from depth 2. */
	[INSPECT](_depth, options, inspect) {
		const depth = options.depth ?? 0;
		const text$3 = depth < 2 ? `Collection(${plural(this.collection.length, "geometry", "geometries")})` : formatArray(options, {
			items: this.collection,
			formatter: (g) => inspect(g, {
				...options,
				colors: false,
				depth: depth - 1
			}),
			inline: 0,
			prefix: "Collection[",
			separator: ", ",
			suffix: "]"
		});
		return paint(text$3, Colour.yellow, options);
	}
	clone() {
		return new GeometryCollection$1(this.collection.map((p) => p.clone()));
	}
};
function f(num) {
	if (num instanceof Decimal) return num.toFloat();
	return num;
}
/** A point as 2.2.2's `util.inspect` form wrote it. */
function fmtPoint(p) {
	return `(${p.point[0]}, ${p.point[1]})`;
}
const I32_MIN = -(2 ** 31);
const I32_MAX = 2 ** 31 - 1;
const I64_MIN$3 = -(2n ** 63n);
const I64_MAX$4 = 2n ** 63n - 1n;
const MICROS_PER_DAY = 86400000000n;
const MICROS_PER_MONTH = 30n * MICROS_PER_DAY;
function checkI32(name, value) {
	if (!Number.isInteger(value) || value < I32_MIN || value > I32_MAX) throw new InvalidDurationError(`An interval's ${name} must be a 32-bit integer: ${value}`);
	return value;
}
/**
* A SurrealDB 4.0 `interval`: a calendar-aware span of months, days and microseconds, kept
* apart because a month and a day have no fixed length.
*
* As on the server, {@link Interval.equals} compares the total in which a month is 30 days and
* a day is 24 hours, so `1 month` equals `30 days`; {@link Interval.identical} compares the
* parts as written.
*
* A `cbor.2` connection reads an `interval` as an `Interval` and sends one as tag 191. Plain
* `cbor` has no interval: the server sends one as its ISO 8601 text, and the SDK sends an
* `Interval` the same way.
*/
var Interval = class Interval$1 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, INTERVAL_SYMBOL);
	}
	/** The months, a 32-bit integer */
	months;
	/** The days, a 32-bit integer */
	days;
	/** The microseconds, a 64-bit integer */
	micros;
	/**
	* An interval from its parts, or from a `[months, days, micros]` tuple
	*/
	constructor(input) {
		super();
		const [months, days, micros] = Array.isArray(input) ? input : [
			input.months ?? 0,
			input.days ?? 0,
			input.micros ?? 0
		];
		this.months = checkI32("months", Number(months));
		this.days = checkI32("days", Number(days));
		if (typeof micros === "number" && !Number.isSafeInteger(micros)) throw new InvalidDurationError(`An interval's micros must be an integer: ${micros}`);
		this.micros = BigInt(micros);
		if (this.micros < I64_MIN$3 || this.micros > I64_MAX$4) throw new InvalidDurationError(`An interval's micros must be a 64-bit integer: ${micros}`);
		markSymbol(this, INTERVAL_SYMBOL);
	}
	/**
	* The total in microseconds, in which a month is 30 days and a day is 24 hours
	*/
	get normalisedMicros() {
		return BigInt(this.months) * MICROS_PER_MONTH + BigInt(this.days) * MICROS_PER_DAY + this.micros;
	}
	/**
	* The `[months, days, micros]` of the interval, as `cbor.2` carries one
	*/
	toCompact() {
		return [
			this.months,
			this.days,
			this.micros
		];
	}
	/**
	* Equal to an interval of the same total, in which a month is 30 days and a day 24 hours
	*/
	equals(other) {
		return other instanceof Interval$1 && other.normalisedMicros === this.normalisedMicros;
	}
	/**
	* Whether both intervals have the same parts, which is stricter than {@link equals}
	*/
	identical(other) {
		return other.months === this.months && other.days === this.days && other.micros === this.micros;
	}
	toJSON() {
		if (Value._useExperimentalToJson) return JsonCodec.DEFAULT.encode(this);
		return this.toString();
	}
	/**
	* The interval as the server displays it, in ISO 8601: `P1Y2M3DT4H5M6.5S`, or `PT0S`
	*/
	toString() {
		let out = "P";
		const years = Math.trunc(this.months / 12);
		const mons = this.months % 12;
		if (years !== 0) out += `${years}Y`;
		if (mons !== 0) out += `${mons}M`;
		if (this.days !== 0) out += `${this.days}D`;
		if (this.micros !== 0n) {
			out += "T";
			const sign = this.micros < 0n ? "-" : "";
			const abs = this.micros < 0n ? -this.micros : this.micros;
			const hours = abs / 3600000000n;
			const mins = abs % 3600000000n / 60000000n;
			const secs = abs % 60000000n / 1000000n;
			const frac = abs % 1000000n;
			if (hours !== 0n) out += `${sign}${hours}H`;
			if (mins !== 0n) out += `${sign}${mins}M`;
			if (secs !== 0n || frac !== 0n) {
				out += `${sign}${secs}`;
				if (frac !== 0n) out += `.${frac.toString().padStart(6, "0").replace(/0+$/, "")}`;
				out += "S";
			}
		}
		return out === "P" ? "PT0S" : out;
	}
};
/**
* A SurrealDB 4.0 `date`: a calendar date without a time or a time zone, held as a count of
* days since 1970-01-01 in the proleptic Gregorian calendar.
*
* The earliest and latest dates the server holds stand for `-infinity` and `infinity`, which
* {@link PlainDate.NEG_INFINITY} and {@link PlainDate.INFINITY} are.
*
* A `cbor.2` connection reads a `date` as a `PlainDate` and sends one as tag 100. Plain `cbor`
* has no date: the server sends one as a datetime at midnight UTC, and the SDK sends a
* `PlainDate` the same way.
*/
var PlainDate = class PlainDate$1 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, PLAIN_DATE_SYMBOL);
	}
	/** `infinity`, the latest date */
	static INFINITY = new PlainDate$1(MAX_DAYS);
	/** `-infinity`, the earliest date */
	static NEG_INFINITY = new PlainDate$1(MIN_DAYS);
	/**
	* The number of days since 1970-01-01
	*/
	days;
	/**
	* A date from its days since 1970-01-01, from `YYYY-MM-DD`, from `infinity`, `-infinity` or
	* `epoch`, or from the UTC date of a `Date`.
	*/
	constructor(input) {
		super();
		if (input instanceof PlainDate$1) this.days = input.days;
		else if (input instanceof Date) {
			if (Number.isNaN(input.getTime())) throw new InvalidDateError(input);
			this.days = daysFromCivil(input.getUTCFullYear(), input.getUTCMonth() + 1, input.getUTCDate());
		} else if (typeof input === "string") {
			const text$3 = input.trim().toLowerCase();
			if (text$3 === "infinity" || text$3 === "+infinity") this.days = MAX_DAYS;
			else if (text$3 === "-infinity") this.days = MIN_DAYS;
			else if (text$3 === "epoch") this.days = 0;
			else this.days = parseDate(input);
		} else if (Number.isSafeInteger(input) && input >= MIN_DAYS && input <= MAX_DAYS) this.days = input;
		else throw new InvalidDateError(`A date cannot be ${input} days from 1970-01-01`);
		markSymbol(this, PLAIN_DATE_SYMBOL);
	}
	/** The year, which is 0 for 1 BCE */
	get year() {
		return civilFromDays(this.days)[0];
	}
	/** The month, from 1 to 12 */
	get month() {
		return civilFromDays(this.days)[1];
	}
	/** The day of the month, from 1 to 31 */
	get day() {
		return civilFromDays(this.days)[2];
	}
	/** Whether this is `infinity` or `-infinity` */
	get isInfinite() {
		return this.days === MAX_DAYS || this.days === MIN_DAYS;
	}
	/**
	* Midnight UTC of this date as a `Date`, or an invalid `Date` past its range
	*/
	toDate() {
		return /* @__PURE__ */ new Date(this.days * 864e5);
	}
	equals(other) {
		return other instanceof PlainDate$1 && other.days === this.days;
	}
	toJSON() {
		if (Value._useExperimentalToJson) return JsonCodec.DEFAULT.encode(this);
		return this.toString();
	}
	/**
	* The date as the server displays it: `YYYY-MM-DD`, `infinity` or `-infinity`
	*/
	toString() {
		if (this.days === MAX_DAYS) return "infinity";
		if (this.days === MIN_DAYS) return "-infinity";
		return formatDate(this.days);
	}
};
/**
* A SurrealDB 4.0 `time`: a time of day without a date or a time zone, held as nanoseconds
* since midnight, from `00:00:00` to `24:00:00` inclusive.
*
* A `cbor.2` connection reads a `time` as a `PlainTime` and sends one as tag 189. Plain `cbor`
* has no time: the server sends one as a duration since midnight, and the SDK sends a
* `PlainTime` the same way.
*/
var PlainTime = class PlainTime$1 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, PLAIN_TIME_SYMBOL);
	}
	/**
	* The number of nanoseconds since midnight
	*/
	nanos;
	/**
	* A time from its nanoseconds since midnight, or from `H:MM[:SS[.fraction]]`.
	*/
	constructor(input) {
		super();
		if (input instanceof PlainTime$1) this.nanos = input.nanos;
		else if (typeof input === "string") this.nanos = parseTime(input);
		else {
			const nanos = Number(input);
			if (!Number.isSafeInteger(nanos) || nanos < 0 || nanos > NANOS_PER_DAY) throw new InvalidDateError(`A time cannot be ${input} nanoseconds past midnight`);
			this.nanos = nanos;
		}
		markSymbol(this, PLAIN_TIME_SYMBOL);
	}
	/** The hour, from 0 to 24 */
	get hours() {
		return Math.floor(this.nanos / (3600 * NANOS_PER_SECOND));
	}
	/** The minute, from 0 to 59 */
	get minutes() {
		return Math.floor(this.nanos / (60 * NANOS_PER_SECOND)) % 60;
	}
	/** The second, from 0 to 59 */
	get seconds() {
		return Math.floor(this.nanos / NANOS_PER_SECOND) % 60;
	}
	/** The nanoseconds within the second */
	get nanoseconds() {
		return this.nanos % NANOS_PER_SECOND;
	}
	equals(other) {
		return other instanceof PlainTime$1 && other.nanos === this.nanos;
	}
	toJSON() {
		if (Value._useExperimentalToJson) return JsonCodec.DEFAULT.encode(this);
		return this.toString();
	}
	/**
	* The time as the server displays it: `HH:MM:SS`, with a fraction when it has one
	*/
	toString() {
		return formatTime(this.nanos);
	}
};
/**
* Recursively convert any supported SurrealQL value into a string representation.
*
* @param input The input value
* @returns Stringified SurrealQL representation
*/
function toSurqlString(input) {
	if (typeof input === "string") return `s${JSON.stringify(input)}`;
	if (input === null) return "NULL";
	if (input === void 0) return "NONE";
	if (typeof input === "object") {
		if (input instanceof Uuid$1) return `u${JSON.stringify(input.toString())}`;
		if (input instanceof Date || input instanceof DateTime) return `d${JSON.stringify(input.toISOString())}`;
		if (input instanceof _RecordId || input instanceof StringRecordId) return `r${JSON.stringify(input.toString())}`;
		if (input instanceof FileRef) return `f${JSON.stringify(input.toString())}`;
		if (input instanceof Geometry) return toSurqlString(input.toJSON());
		if (input instanceof Decimal) return `${input.toJSON()}dec`;
		if (input instanceof BigDecimal) return `${input.toString()}bigdec`;
		if (input instanceof PlainDate) return `pd${JSON.stringify(input.toString())}`;
		if (input instanceof PlainTime) return `pt${JSON.stringify(input.toString())}`;
		if (input instanceof Timestamp) return `ts${JSON.stringify(input.toString())}`;
		if (input instanceof Interval) return `ivl${JSON.stringify(input.toString())}`;
		if (input instanceof Regex) return input.toString();
		if (input instanceof SizedNumber) {
			const value = input.value;
			if (typeof value === "number" && (!Number.isFinite(value) || Object.is(value, -0))) return `<${input.kind}>${Object.is(value, -0) ? "-0.0" : value}`;
			return `${value}${input.kind}`;
		}
		if (input instanceof Duration$1 || input instanceof Future || input instanceof Range || input instanceof _Table) return input.toString();
		switch (Object.getPrototypeOf(input)) {
			case Object.prototype: {
				let output = "{ ";
				const entries = Object.entries(input);
				for (const [i, [k, v]] of entries.entries()) {
					output += `${JSON.stringify(k)}: ${toSurqlString(v)}`;
					if (i < entries.length - 1) output += ", ";
				}
				output += " }";
				return output;
			}
			case Map.prototype: {
				let output = "{ ";
				const entries = Array.from(input.entries());
				for (const [i, [k, v]] of entries.entries()) {
					output += `${JSON.stringify(k)}: ${toSurqlString(v)}`;
					if (i < entries.length - 1) output += ", ";
				}
				output += " }";
				return output;
			}
			case Array.prototype: {
				const array$1 = input.map(toSurqlString);
				return `[ ${array$1.join(", ")} ]`;
			}
			case Set.prototype: {
				const set = [...input].map(toSurqlString);
				return `[ ${set.join(", ")} ]`;
			}
		}
	}
	return `${input}`;
}
function getRangeJoin(beg, end) {
	let output = "";
	if (beg instanceof BoundExcluded) output += ">";
	output += "..";
	if (end instanceof BoundIncluded) output += "=";
	return output;
}
/**
* A bound of a value range, written as the value it holds.
*
* A record id range's bounds are keys, where `a` is the key `a`. A value range's bounds are
* values, where `a` is the field `a`: SurrealDB 3.3.4 reads `..z` as `..NONE`. So text is
* written as a string, `s"z"`, and every other bound as `toSurqlString` writes it. A bound
* that is itself a range is put in parentheses, so that its `..` is not read as this one's.
*/
function valueBound(bound) {
	if (bound === void 0) return "";
	const text$3 = toSurqlString(bound.value);
	return hasSymbol(bound.value, RANGE_SYMBOL) ? `(${text$3})` : text$3;
}
/**
* A SurrealQL range value.
*/
var Range = class Range$1 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, RANGE_SYMBOL);
	}
	_beg;
	_end;
	constructor(beg, end) {
		super();
		this._beg = beg;
		this._end = end;
		markSymbol(this, RANGE_SYMBOL);
	}
	equals(other) {
		if (!(other instanceof Range$1)) return false;
		if (this._beg?.constructor !== other._beg?.constructor) return false;
		if (this._end?.constructor !== other._end?.constructor) return false;
		return equals(this._beg?.value, other._beg?.value) && equals(this._end?.value, other._end?.value);
	}
	toJSON() {
		if (Value._useExperimentalToJson) return JsonCodec.DEFAULT.encode(this);
		return this.toString();
	}
	/**
	* @returns The range as SurrealQL: each bound is the value it holds, so text is a string
	*/
	toString() {
		const beg = valueBound(this._beg);
		const end = valueBound(this._end);
		return `${beg}${getRangeJoin(this._beg, this._end)}${end}`;
	}
	/** The form `util.inspect` gives this value, as 2.2.2 did: its text. */
	[INSPECT](_depth, options) {
		return paint(this.toString(), Colour.yellow, options);
	}
	/**
	* The range bound beginning
	*/
	get begin() {
		return this._beg;
	}
	/**
	* The range bound ending
	*/
	get end() {
		return this._end;
	}
};
/**
* A SurrealQL table value.
*
* @typeParam Tb The table name, as a string literal type
* @typeParam T The type of the records stored in the table. This is a compile-time
* annotation only: it is not validated against the data returned by the server.
*
* @internal
*/
var Table = class Table$1 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, TABLE_SYMBOL);
	}
	/**
	* Declares the record type of a table, while inferring its name.
	*
	* @example
	* ```ts
	* const users = Table.of<User>()("users"); // Table<"users", User>
	* ```
	*/
	static of() {
		return (tb) => new Table$1(tb);
	}
	_name;
	constructor(tb) {
		super();
		if (typeof tb !== "string") throw new InvalidTableError("Table must be a string");
		this._name = tb;
		markSymbol(this, TABLE_SYMBOL);
	}
	equals(other) {
		if (!(other instanceof Table$1)) return false;
		return this._name === other._name;
	}
	toJSON() {
		if (Value._useExperimentalToJson) return JsonCodec.DEFAULT.encode(this);
		return this.toString();
	}
	/**
	* @returns The escaped table name
	*/
	toString() {
		return escapeIdent(this._name);
	}
	/** The form `util.inspect` gives this value, as 2.2.2 did: its name. */
	[INSPECT](_depth, options) {
		return paint(this.toString(), Colour.blue, options);
	}
	/**
	* The unescaped table name
	*/
	get name() {
		return this._name;
	}
};
const _Table = Table;
/**
* A SurrealQL record ID value.
*
* @typeParam Tb The table name, as a string literal type
* @typeParam Id The type of the ID part
* @typeParam T The type of the records in the table. This is a compile-time annotation only, taken
* from the `Table` the record ID was created from. It is not validated against the data returned
* by the server.
*
* @internal
*/
var RecordId = class RecordId$1 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, RECORD_ID_SYMBOL);
	}
	_table;
	_id;
	constructor(table, id) {
		super();
		if (!isValidTable(table)) throw new InvalidRecordIdError("Table part is not valid");
		if ((typeof id === "number" || typeof id === "bigint") && !isValidIdPart(id)) throw new InvalidRecordIdError(`${id} cannot be a record id key: a number key is an integer from -2^63 to 2^63-1`);
		if (!isValidIdPart(id)) throw new InvalidRecordIdError("ID part is not valid");
		this._table = typeof table === "string" ? new _Table(table) : table;
		this._id = id;
		markSymbol(this, RECORD_ID_SYMBOL);
	}
	equals(other) {
		if (!(other instanceof RecordId$1)) return false;
		return this._table.equals(other._table) && equals(this._id, other._id);
	}
	toJSON() {
		if (Value._useExperimentalToJson) return JsonCodec.DEFAULT.encode(this);
		return this.toString();
	}
	/**
	* @returns The escaped record ID string including the table name
	*/
	toString() {
		const tb = escapeIdent(this._table.name);
		const id = escapeIdPart(this._id);
		return `${tb}:${id}`;
	}
	/** The form `util.inspect` gives this value, as 2.2.2 did: its text. */
	[INSPECT](_depth, options) {
		return paint(this.toString(), Colour.blue, options);
	}
	/**
	* The table part value
	*/
	get table() {
		return this._table;
	}
	/**
	* The ID part value
	*/
	get id() {
		return this._id;
	}
};
const _RecordId = RecordId;
/**
* A SurrealQL record ID range value.
*
* @typeParam Tb The table name, as a string literal type
* @typeParam Id The type of the range bounds
* @typeParam T The type of the records in the table. This is a compile-time annotation only, taken
* from the `Table` the range was created from. It is not validated against the data returned by
* the server.
*
* @internal
*/
var RecordIdRange = class RecordIdRange$1 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, RECORD_ID_RANGE_SYMBOL);
	}
	_table;
	_beg;
	_end;
	constructor(table, beg, end) {
		super();
		if (!isValidTable(table)) throw new InvalidRecordIdError("Table part is not valid");
		if (!isValidIdBound(beg)) throw new InvalidRecordIdError("Begin bound is not valid");
		if (!isValidIdBound(end)) throw new InvalidRecordIdError("End bound is not valid");
		this._table = typeof table === "string" ? new _Table(table) : table;
		this._beg = beg;
		this._end = end;
		markSymbol(this, RECORD_ID_RANGE_SYMBOL);
	}
	equals(other) {
		if (!(other instanceof RecordIdRange$1)) return false;
		if (this._beg?.constructor !== other._beg?.constructor) return false;
		if (this._end?.constructor !== other._end?.constructor) return false;
		return this._table.equals(other._table) && equals(this._beg?.value, other._beg?.value) && equals(this._end?.value, other._end?.value);
	}
	toJSON() {
		if (Value._useExperimentalToJson) return JsonCodec.DEFAULT.encode(this);
		return this.toString();
	}
	/**
	* @returns The escaped record ID range string
	*/
	toString() {
		const tb = escapeIdent(this._table.name);
		const beg = escapeRangeBound(this._beg);
		const end = escapeRangeBound(this._end);
		return `${tb}:${beg}${getRangeJoin(this._beg, this._end)}${end}`;
	}
	/** The form `util.inspect` gives this value, as 2.2.2 did: its text. */
	[INSPECT](_depth, options) {
		return paint(this.toString(), Colour.blue, options);
	}
	/**
	* The table part value
	*/
	get table() {
		return this._table;
	}
	/**
	* The range bound beginning
	*/
	get begin() {
		return this._beg;
	}
	/**
	* The range bound ending
	*/
	get end() {
		return this._end;
	}
};
const _RecordIdRange = RecordIdRange;
/**
* A SurrealQL `regex`: the text of a pattern in the syntax SurrealQL regexes use, that of the
* Rust `regex` crate. It is not a JavaScript `RegExp`, whose syntax differs, so the SDK never
* converts between them; {@link Regex.toRegExp} compiles the pattern with JavaScript's engine
* when the pattern means the same in both.
*
* A `cbor.2` connection reads a `regex` as a `Regex` and sends one as tag 193. Plain `cbor`
* has no regex, and the server refuses to send one over it.
*/
var Regex = class Regex$1 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, REGEX_SYMBOL);
	}
	/** The pattern, without delimiters */
	pattern;
	constructor(pattern) {
		super();
		if (pattern instanceof Regex$1) this.pattern = pattern.pattern;
		else if (typeof pattern === "string") this.pattern = pattern;
		else throw new InvalidRegexError("A regex is made from the text of its pattern");
		markSymbol(this, REGEX_SYMBOL);
	}
	/**
	* The pattern compiled by JavaScript's engine. Its syntax is close to, but not the same as,
	* the Rust `regex` crate's which the server uses.
	*/
	toRegExp(flags) {
		return new RegExp(this.pattern, flags);
	}
	equals(other) {
		return other instanceof Regex$1 && other.pattern === this.pattern;
	}
	toJSON() {
		if (Value._useExperimentalToJson) return JsonCodec.DEFAULT.encode(this);
		return this.toString();
	}
	/**
	* The regex as SurrealQL writes it: `/pattern/`, with each `/` escaped
	*/
	toString() {
		return `/${this.pattern.replaceAll("/", "\\/")}/`;
	}
};
const INTEGER_RANGES = {
	i8: [-(2n ** 7n), 2n ** 7n - 1n],
	u8: [0n, 2n ** 8n - 1n],
	i16: [-(2n ** 15n), 2n ** 15n - 1n],
	u16: [0n, 2n ** 16n - 1n],
	i32: [-(2n ** 31n), 2n ** 31n - 1n],
	u32: [0n, 2n ** 32n - 1n],
	u64: [0n, 2n ** 64n - 1n]
};
function checkInteger(kind, value) {
	if (typeof value === "number" && !Number.isSafeInteger(value)) throw new InvalidNumberError(`${value} is not an integer which ${kind} can hold exactly`);
	const int$1 = BigInt(value);
	const [min, max] = INTEGER_RANGES[kind];
	if (int$1 < min || int$1 > max) throw new InvalidNumberError(`${int$1} is outside the range of ${kind} (${min} to ${max})`);
	return int$1;
}
/**
* The exponent of the highest power of two not above `a`, for a positive finite `a`.
*/
function floorLog2(a) {
	let e = Math.floor(Math.log2(a));
	if (2 ** e > a) e--;
	else if (2 ** (e + 1) <= a) e++;
	return e;
}
/**
* Round a number to the nearest IEEE 754 half-precision value, ties to even.
*/
function f16round(value) {
	if (!Number.isFinite(value) || value === 0) return value;
	const sign = Math.sign(value);
	const abs = Math.abs(value);
	if (abs >= 65520) return sign * Number.POSITIVE_INFINITY;
	const exponent = floorLog2(abs);
	const quantum = exponent < -14 ? 2 ** -24 : 2 ** (exponent - 10);
	const steps = abs / quantum;
	let rounded = Math.round(steps);
	if (rounded - steps === .5 && rounded % 2 !== 0) rounded--;
	return sign * rounded * quantum;
}
/**
* The bits of a half-precision float, for a value which a half holds exactly.
*/
function f16Bits$1(value) {
	if (Number.isNaN(value)) return 32256;
	const sign = value < 0 || Object.is(value, -0) ? 32768 : 0;
	const abs = Math.abs(value);
	if (abs === Number.POSITIVE_INFINITY) return sign | 31744;
	if (abs === 0) return sign;
	if (abs < 2 ** -14) return sign | abs / 2 ** -24;
	const exponent = floorLog2(abs);
	return sign | exponent + 15 << 10 | (abs / 2 ** exponent - 1) * 1024;
}
/**
* A number of one of SurrealDB 4.0's fixed-width kinds: `i8`, `u8`, `i16`, `u16`, `i32`,
* `u32` and `u64`, and the floats `f16` and `f32`.
*
* A connection which speaks `cbor.2` reads values of these kinds as instances of the
* subclasses, and sends instances of them tagged, so that the server stores them with their
* width. Over plain `cbor`, which servers before 4.0 speak, the server sends them widened, as
* plain numbers, and the SDK sends instances widened in the same way: integers as integers (a
* `u64` above the signed 64-bit range as a {@link Decimal}) and floats as floats.
*
* Each instance converts to its number with `valueOf()`, so arithmetic and comparisons with
* plain numbers work on it (a `U64` to a `bigint`).
*/
var SizedNumber = class SizedNumber$1 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, SIZED_NUMBER_SYMBOL);
	}
	/**
	* The value, which the kind holds exactly
	*/
	value;
	constructor(value) {
		super();
		this.value = value;
		markSymbol(this, SIZED_NUMBER_SYMBOL);
	}
	/**
	* Equal to a number of the same kind and value. NaN equals NaN, and -0 differs from 0.
	*/
	equals(other) {
		return other instanceof SizedNumber$1 && other.kind === this.kind && Object.is(other.value, this.value);
	}
	valueOf() {
		return this.value;
	}
	toJSON() {
		if (Value._useExperimentalToJson) return JsonCodec.DEFAULT.encode(this);
		return typeof this.value === "bigint" ? this.value.toString() : this.value;
	}
	toString() {
		return Object.is(this.value, -0) ? "-0" : String(this.value);
	}
};
/**
* Whether a value is a sized number of the given kind.
*/
function isKind(instance, kind) {
	return hasSymbol(instance, SIZED_NUMBER_SYMBOL) && instance.kind === kind;
}
/** A SurrealDB `i8`: an integer from -128 to 127. */
var I8 = class extends SizedNumber {
	static [Symbol.hasInstance](instance) {
		return isKind(instance, "i8");
	}
	constructor(value) {
		super(Number(checkInteger("i8", value)));
	}
	get kind() {
		return "i8";
	}
};
/** A SurrealDB `u8`: an integer from 0 to 255. */
var U8 = class extends SizedNumber {
	static [Symbol.hasInstance](instance) {
		return isKind(instance, "u8");
	}
	constructor(value) {
		super(Number(checkInteger("u8", value)));
	}
	get kind() {
		return "u8";
	}
};
/** A SurrealDB `i16`: an integer from -32768 to 32767. */
var I16 = class extends SizedNumber {
	static [Symbol.hasInstance](instance) {
		return isKind(instance, "i16");
	}
	constructor(value) {
		super(Number(checkInteger("i16", value)));
	}
	get kind() {
		return "i16";
	}
};
/** A SurrealDB `u16`: an integer from 0 to 65535. */
var U16 = class extends SizedNumber {
	static [Symbol.hasInstance](instance) {
		return isKind(instance, "u16");
	}
	constructor(value) {
		super(Number(checkInteger("u16", value)));
	}
	get kind() {
		return "u16";
	}
};
/** A SurrealDB `i32`: an integer from -2147483648 to 2147483647. */
var I32 = class extends SizedNumber {
	static [Symbol.hasInstance](instance) {
		return isKind(instance, "i32");
	}
	constructor(value) {
		super(Number(checkInteger("i32", value)));
	}
	get kind() {
		return "i32";
	}
};
/** A SurrealDB `u32`: an integer from 0 to 4294967295. */
var U32 = class extends SizedNumber {
	static [Symbol.hasInstance](instance) {
		return isKind(instance, "u32");
	}
	constructor(value) {
		super(Number(checkInteger("u32", value)));
	}
	get kind() {
		return "u32";
	}
};
/**
* A SurrealDB `u64`: an integer from 0 to 18446744073709551615, held as a `bigint`. It is the
* only integer kind which goes past the signed 64-bit range of a plain SurrealDB `int`.
*/
var U64 = class extends SizedNumber {
	static [Symbol.hasInstance](instance) {
		return isKind(instance, "u64");
	}
	constructor(value) {
		super(checkInteger("u64", value));
	}
	get kind() {
		return "u64";
	}
};
/**
* A SurrealDB `f16`: an IEEE 754 half-precision float. The value is rounded to the nearest
* half when the instance is made, as a cast does, so `new F16(0.1).value` is `0.0999755859375`.
*/
var F16 = class extends SizedNumber {
	static [Symbol.hasInstance](instance) {
		return isKind(instance, "f16");
	}
	constructor(value) {
		if (typeof value !== "number") throw new InvalidNumberError("An f16 is made from a number");
		super(f16round(value));
	}
	get kind() {
		return "f16";
	}
};
/**
* A SurrealDB `f32`: an IEEE 754 single-precision float. The value is rounded to the nearest
* single when the instance is made, as a cast does, so `new F32(0.1).value` is
* `0.10000000149011612`.
*/
var F32 = class extends SizedNumber {
	static [Symbol.hasInstance](instance) {
		return isKind(instance, "f32");
	}
	constructor(value) {
		if (typeof value !== "number") throw new InvalidNumberError("An f32 is made from a number");
		super(Math.fround(value));
	}
	get kind() {
		return "f32";
	}
};
/**
* A SurrealQL string-represented record ID value.
*/
var StringRecordId = class StringRecordId$1 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, STRING_RECORD_ID_SYMBOL);
	}
	_rid;
	constructor(rid) {
		super();
		if (rid instanceof StringRecordId$1) this._rid = rid._rid;
		else if (rid instanceof _RecordId) this._rid = rid.toString();
		else if (typeof rid === "string") this._rid = rid;
		else throw new InvalidRecordIdError("String Record ID must be a string");
		markSymbol(this, STRING_RECORD_ID_SYMBOL);
	}
	equals(other) {
		if (!(other instanceof StringRecordId$1)) return false;
		return this._rid === other._rid;
	}
	toJSON() {
		if (Value._useExperimentalToJson) return JsonCodec.DEFAULT.encode(this);
		return this._rid;
	}
	/**
	* @returns The string representation of the record ID
	*/
	toString() {
		return this._rid;
	}
	/** The form `util.inspect` gives this value, as 2.2.2 did: its text. */
	[INSPECT](_depth, options) {
		return paint(this.toString(), Colour.blue, options);
	}
};
const MIN_SECONDS = MIN_DAYS * SECONDS_PER_DAY;
const MAX_SECONDS = MAX_DAYS * SECONDS_PER_DAY + SECONDS_PER_DAY - 1;
const MAX_NANOS = NANOS_PER_SECOND - 1;
/**
* A SurrealDB 4.0 `timestamp`: a date and time of day without a time zone, a wall-clock time
* with nanosecond resolution. Unlike a {@link DateTime}, it is not an instant: it names the
* same reading of a clock wherever it is read.
*
* The earliest and latest timestamps the server holds stand for `-infinity` and `infinity`,
* which {@link Timestamp.NEG_INFINITY} and {@link Timestamp.INFINITY} are.
*
* A `cbor.2` connection reads a `timestamp` as a `Timestamp` and sends one as tag 190. Plain
* `cbor` has no timestamp: the server sends one as the datetime of its reading in UTC, and the
* SDK sends a `Timestamp` the same way.
*/
var Timestamp = class Timestamp$1 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, TIMESTAMP_SYMBOL);
	}
	/** `infinity`, the latest timestamp */
	static INFINITY = new Timestamp$1([MAX_SECONDS, MAX_NANOS]);
	/** `-infinity`, the earliest timestamp */
	static NEG_INFINITY = new Timestamp$1([MIN_SECONDS, 0]);
	/** The whole seconds since 1970-01-01T00:00:00 */
	seconds;
	/** The nanoseconds within the second. A leap second holds one billion or more. */
	nanoseconds;
	/**
	* A timestamp from its `[seconds, nanoseconds]` since 1970-01-01T00:00:00, from
	* `YYYY-MM-DDTHH:MM[:SS[.fraction]]` (a space may stand for the `T`), from `infinity` or
	* `-infinity`, or from the UTC reading of a `Date`.
	*/
	constructor(input) {
		super();
		let seconds;
		let nanos;
		if (input instanceof Timestamp$1) {
			seconds = input.seconds;
			nanos = input.nanoseconds;
		} else if (input instanceof Date) {
			const ms = input.getTime();
			if (Number.isNaN(ms)) throw new InvalidDateError(input);
			seconds = Math.floor(ms / 1e3);
			nanos = (ms - seconds * 1e3) * 1e6;
		} else if (typeof input === "string") [seconds, nanos] = Timestamp$1.#parse(input);
		else {
			seconds = Number(input[0]);
			nanos = Number(input[1]);
		}
		if (!Number.isSafeInteger(seconds) || !Number.isSafeInteger(nanos) || seconds < MIN_SECONDS || seconds > MAX_SECONDS || nanos < 0 || nanos >= 2 * NANOS_PER_SECOND) throw new InvalidDateError(`A timestamp cannot be [${seconds}, ${nanos}]`);
		this.seconds = seconds;
		this.nanoseconds = nanos;
		markSymbol(this, TIMESTAMP_SYMBOL);
	}
	static #parse(input) {
		const text$3 = input.trim();
		const lower = text$3.toLowerCase();
		if (lower === "infinity" || lower === "+infinity") return [MAX_SECONDS, MAX_NANOS];
		if (lower === "-infinity") return [MIN_SECONDS, 0];
		if (lower === "epoch") return [0, 0];
		const at = text$3.search(/[T ]/);
		if (at < 0) throw new InvalidDateError(`Invalid timestamp: ${JSON.stringify(input)}`);
		const days = parseDate(text$3.slice(0, at));
		const nanos = parseTime(text$3.slice(at + 1));
		if (nanos >= NANOS_PER_DAY) throw new InvalidDateError(`Invalid timestamp: ${JSON.stringify(input)}`);
		const seconds = days * SECONDS_PER_DAY + Math.floor(nanos / NANOS_PER_SECOND);
		return [seconds, nanos % NANOS_PER_SECOND];
	}
	/** Whether this is `infinity` or `-infinity` */
	get isInfinite() {
		return this.equals(Timestamp$1.INFINITY) || this.equals(Timestamp$1.NEG_INFINITY);
	}
	/**
	* The `[seconds, nanoseconds]` since 1970-01-01T00:00:00, as `cbor.2` carries a timestamp
	*/
	toCompact() {
		return [this.seconds, this.nanoseconds];
	}
	/**
	* This reading taken as UTC, as a `Date`. The `Date` drops what is below a millisecond.
	*/
	toDate() {
		return new Date(this.seconds * 1e3 + Math.floor(this.nanoseconds / 1e6));
	}
	equals(other) {
		return other instanceof Timestamp$1 && other.seconds === this.seconds && other.nanoseconds === this.nanoseconds;
	}
	toJSON() {
		if (Value._useExperimentalToJson) return JsonCodec.DEFAULT.encode(this);
		return this.toString();
	}
	/**
	* The timestamp as the server displays it: `YYYY-MM-DDTHH:MM:SS`, with a fraction when it
	* has one, or `infinity` or `-infinity`
	*/
	toString() {
		if (this.seconds === MAX_SECONDS && this.nanoseconds === MAX_NANOS) return "infinity";
		if (this.seconds === MIN_SECONDS && this.nanoseconds === 0) return "-infinity";
		const days = Math.floor(this.seconds / SECONDS_PER_DAY);
		const secs = this.seconds - days * SECONDS_PER_DAY;
		const nanos = secs * NANOS_PER_SECOND + this.nanoseconds;
		const time = this.nanoseconds >= NANOS_PER_SECOND ? formatTime(nanos - NANOS_PER_SECOND).replace(/:59(\.|$)/, ":60$1") : formatTime(nanos);
		return `${formatDate(days)}T${time}`;
	}
};
/**
* uuidv7: A JavaScript implementation of UUID version 7
*
* @license Apache-2.0
* @copyright 2021-2024 LiosK
* @packageDocumentation
*/
const DIGITS = "0123456789abcdef";
/** Represents a UUID as a 16-byte byte array. */
var UUID = class UUID$1 {
	/** @param bytes - The 16-byte byte array representation. */
	constructor(bytes) {
		this.bytes = bytes;
	}
	/**
	* Creates an object from the internal representation, a 16-byte byte array
	* containing the binary UUID representation in the big-endian byte order.
	*
	* This method does NOT shallow-copy the argument, and thus the created object
	* holds the reference to the underlying buffer.
	*
	* @throws TypeError if the length of the argument is not 16.
	*/
	static ofInner(bytes) {
		if (bytes.length !== 16) throw new TypeError("not 128-bit length");
		else return new UUID$1(bytes);
	}
	/**
	* Builds a byte array from UUIDv7 field values.
	*
	* @param unixTsMs - A 48-bit `unix_ts_ms` field value.
	* @param randA - A 12-bit `rand_a` field value.
	* @param randBHi - The higher 30 bits of 62-bit `rand_b` field value.
	* @param randBLo - The lower 32 bits of 62-bit `rand_b` field value.
	* @throws RangeError if any field value is out of the specified range.
	*/
	static fromFieldsV7(unixTsMs, randA, randBHi, randBLo) {
		if (!Number.isInteger(unixTsMs) || !Number.isInteger(randA) || !Number.isInteger(randBHi) || !Number.isInteger(randBLo) || unixTsMs < 0 || randA < 0 || randBHi < 0 || randBLo < 0 || unixTsMs > 0xffffffffffff || randA > 4095 || randBHi > 1073741823 || randBLo > 4294967295) throw new RangeError("invalid field value");
		const bytes = new Uint8Array(16);
		bytes[0] = unixTsMs / 2 ** 40;
		bytes[1] = unixTsMs / 2 ** 32;
		bytes[2] = unixTsMs / 2 ** 24;
		bytes[3] = unixTsMs / 2 ** 16;
		bytes[4] = unixTsMs / 2 ** 8;
		bytes[5] = unixTsMs;
		bytes[6] = 112 | randA >>> 8;
		bytes[7] = randA;
		bytes[8] = 128 | randBHi >>> 24;
		bytes[9] = randBHi >>> 16;
		bytes[10] = randBHi >>> 8;
		bytes[11] = randBHi;
		bytes[12] = randBLo >>> 24;
		bytes[13] = randBLo >>> 16;
		bytes[14] = randBLo >>> 8;
		bytes[15] = randBLo;
		return new UUID$1(bytes);
	}
	/**
	* Builds a byte array from a string representation.
	*
	* This method accepts the following formats:
	*
	* - 32-digit hexadecimal format without hyphens: `0189dcd553117d408db09496a2eef37b`
	* - 8-4-4-4-12 hyphenated format: `0189dcd5-5311-7d40-8db0-9496a2eef37b`
	* - Hyphenated format with surrounding braces: `{0189dcd5-5311-7d40-8db0-9496a2eef37b}`
	* - RFC 9562 URN format: `urn:uuid:0189dcd5-5311-7d40-8db0-9496a2eef37b`
	*
	* Leading and trailing whitespaces represents an error.
	*
	* @throws SyntaxError if the argument could not parse as a valid UUID string.
	*/
	static parse(uuid) {
		var _a, _b, _c, _d;
		let hex = void 0;
		switch (uuid.length) {
			case 32:
				hex = (_a = /^[0-9a-f]{32}$/i.exec(uuid)) === null || _a === void 0 ? void 0 : _a[0];
				break;
			case 36:
				hex = (_b = /^([0-9a-f]{8})-([0-9a-f]{4})-([0-9a-f]{4})-([0-9a-f]{4})-([0-9a-f]{12})$/i.exec(uuid)) === null || _b === void 0 ? void 0 : _b.slice(1, 6).join("");
				break;
			case 38:
				hex = (_c = /^\{([0-9a-f]{8})-([0-9a-f]{4})-([0-9a-f]{4})-([0-9a-f]{4})-([0-9a-f]{12})\}$/i.exec(uuid)) === null || _c === void 0 ? void 0 : _c.slice(1, 6).join("");
				break;
			case 45:
				hex = (_d = /^urn:uuid:([0-9a-f]{8})-([0-9a-f]{4})-([0-9a-f]{4})-([0-9a-f]{4})-([0-9a-f]{12})$/i.exec(uuid)) === null || _d === void 0 ? void 0 : _d.slice(1, 6).join("");
				break;
			default: break;
		}
		if (hex) {
			const inner = new Uint8Array(16);
			for (let i = 0; i < 16; i += 4) {
				const n = parseInt(hex.substring(2 * i, 2 * i + 8), 16);
				inner[i + 0] = n >>> 24;
				inner[i + 1] = n >>> 16;
				inner[i + 2] = n >>> 8;
				inner[i + 3] = n;
			}
			return new UUID$1(inner);
		} else throw new SyntaxError("could not parse UUID string");
	}
	/**
	* @returns The 8-4-4-4-12 canonical hexadecimal string representation
	* (`0189dcd5-5311-7d40-8db0-9496a2eef37b`).
	*/
	toString() {
		let text$3 = "";
		for (let i = 0; i < this.bytes.length; i++) {
			text$3 += DIGITS.charAt(this.bytes[i] >>> 4);
			text$3 += DIGITS.charAt(this.bytes[i] & 15);
			if (i === 3 || i === 5 || i === 7 || i === 9) text$3 += "-";
		}
		return text$3;
	}
	/**
	* @returns The 32-digit hexadecimal representation without hyphens
	* (`0189dcd553117d408db09496a2eef37b`).
	*/
	toHex() {
		let text$3 = "";
		for (let i = 0; i < this.bytes.length; i++) {
			text$3 += DIGITS.charAt(this.bytes[i] >>> 4);
			text$3 += DIGITS.charAt(this.bytes[i] & 15);
		}
		return text$3;
	}
	/** @returns The 8-4-4-4-12 canonical hexadecimal string representation. */
	toJSON() {
		return this.toString();
	}
	/**
	* Reports the variant field value of the UUID or, if appropriate, "NIL" or
	* "MAX".
	*
	* For convenience, this method reports "NIL" or "MAX" if `this` represents
	* the Nil or Max UUID, although the Nil and Max UUIDs are technically
	* subsumed under the variants `0b0` and `0b111`, respectively.
	*/
	getVariant() {
		const n = this.bytes[8] >>> 4;
		if (n < 0) throw new Error("unreachable");
		else if (n <= 7) return this.bytes.every((e) => e === 0) ? "NIL" : "VAR_0";
		else if (n <= 11) return "VAR_10";
		else if (n <= 13) return "VAR_110";
		else if (n <= 15) return this.bytes.every((e) => e === 255) ? "MAX" : "VAR_RESERVED";
		else throw new Error("unreachable");
	}
	/**
	* Returns the version field value of the UUID or `undefined` if the UUID does
	* not have the variant field value of `0b10`.
	*/
	getVersion() {
		return this.getVariant() === "VAR_10" ? this.bytes[6] >>> 4 : void 0;
	}
	/** Creates an object from `this`. */
	clone() {
		return new UUID$1(this.bytes.slice(0));
	}
	/** Returns true if `this` is equivalent to `other`. */
	equals(other) {
		return this.compareTo(other) === 0;
	}
	/**
	* Returns a negative integer, zero, or positive integer if `this` is less
	* than, equal to, or greater than `other`, respectively.
	*/
	compareTo(other) {
		for (let i = 0; i < 16; i++) {
			const diff = this.bytes[i] - other.bytes[i];
			if (diff !== 0) return Math.sign(diff);
		}
		return 0;
	}
};
/**
* Encapsulates the monotonic counter state.
*
* This class provides APIs to utilize a separate counter state from that of the
* global generator used by {@link uuidv7} and {@link uuidv7obj}. In addition to
* the default {@link generate} method, this class has {@link generateOrAbort}
* that is useful to absolutely guarantee the monotonically increasing order of
* generated UUIDs. See their respective documentation for details.
*/
var V7Generator = class {
	/**
	* Creates a generator object with the default random number generator, or
	* with the specified one if passed as an argument. The specified random
	* number generator should be cryptographically strong and securely seeded.
	*/
	constructor(randomNumberGenerator) {
		this.timestamp = 0;
		this.counter = 0;
		this.random = randomNumberGenerator !== null && randomNumberGenerator !== void 0 ? randomNumberGenerator : getDefaultRandom();
	}
	/**
	* Generates a new UUIDv7 object from the current timestamp, or resets the
	* generator upon significant timestamp rollback.
	*
	* This method returns a monotonically increasing UUID by reusing the previous
	* timestamp even if the up-to-date timestamp is smaller than the immediately
	* preceding UUID's. However, when such a clock rollback is considered
	* significant (i.e., by more than ten seconds), this method resets the
	* generator and returns a new UUID based on the given timestamp, breaking the
	* increasing order of UUIDs.
	*
	* See {@link generateOrAbort} for the other mode of generation and
	* {@link generateOrResetCore} for the low-level primitive.
	*/
	generate() {
		return this.generateOrResetCore(Date.now(), 1e4);
	}
	/**
	* Generates a new UUIDv7 object from the current timestamp, or returns
	* `undefined` upon significant timestamp rollback.
	*
	* This method returns a monotonically increasing UUID by reusing the previous
	* timestamp even if the up-to-date timestamp is smaller than the immediately
	* preceding UUID's. However, when such a clock rollback is considered
	* significant (i.e., by more than ten seconds), this method aborts and
	* returns `undefined` immediately.
	*
	* See {@link generate} for the other mode of generation and
	* {@link generateOrAbortCore} for the low-level primitive.
	*/
	generateOrAbort() {
		return this.generateOrAbortCore(Date.now(), 1e4);
	}
	/**
	* Generates a new UUIDv7 object from the `unixTsMs` passed, or resets the
	* generator upon significant timestamp rollback.
	*
	* This method is equivalent to {@link generate} except that it takes a custom
	* timestamp and clock rollback allowance.
	*
	* @param rollbackAllowance - The amount of `unixTsMs` rollback that is
	* considered significant. A suggested value is `10_000` (milliseconds).
	* @throws RangeError if `unixTsMs` is not a 48-bit positive integer.
	*/
	generateOrResetCore(unixTsMs, rollbackAllowance) {
		let value = this.generateOrAbortCore(unixTsMs, rollbackAllowance);
		if (value === void 0) {
			this.timestamp = 0;
			value = this.generateOrAbortCore(unixTsMs, rollbackAllowance);
		}
		return value;
	}
	/**
	* Generates a new UUIDv7 object from the `unixTsMs` passed, or returns
	* `undefined` upon significant timestamp rollback.
	*
	* This method is equivalent to {@link generateOrAbort} except that it takes a
	* custom timestamp and clock rollback allowance.
	*
	* @param rollbackAllowance - The amount of `unixTsMs` rollback that is
	* considered significant. A suggested value is `10_000` (milliseconds).
	* @throws RangeError if `unixTsMs` is not a 48-bit positive integer.
	*/
	generateOrAbortCore(unixTsMs, rollbackAllowance) {
		const MAX_COUNTER = 4398046511103;
		if (!Number.isInteger(unixTsMs) || unixTsMs < 1 || unixTsMs > 0xffffffffffff) throw new RangeError("`unixTsMs` must be a 48-bit positive integer");
		else if (rollbackAllowance < 0 || rollbackAllowance > 0xffffffffffff) throw new RangeError("`rollbackAllowance` out of reasonable range");
		if (unixTsMs > this.timestamp) {
			this.timestamp = unixTsMs;
			this.resetCounter();
		} else if (unixTsMs + rollbackAllowance >= this.timestamp) {
			this.counter++;
			if (this.counter > MAX_COUNTER) {
				this.timestamp++;
				this.resetCounter();
			}
		} else return void 0;
		return UUID.fromFieldsV7(this.timestamp, Math.trunc(this.counter / 2 ** 30), this.counter & 2 ** 30 - 1, this.random.nextUint32());
	}
	/** Initializes the counter at a 42-bit random integer. */
	resetCounter() {
		this.counter = this.random.nextUint32() * 1024 + (this.random.nextUint32() & 1023);
	}
	/**
	* Generates a new UUIDv4 object utilizing the random number generator inside.
	*
	* @internal
	*/
	generateV4() {
		const bytes = new Uint8Array(Uint32Array.of(this.random.nextUint32(), this.random.nextUint32(), this.random.nextUint32(), this.random.nextUint32()).buffer);
		bytes[6] = 64 | bytes[6] >>> 4;
		bytes[8] = 128 | bytes[8] >>> 2;
		return UUID.ofInner(bytes);
	}
};
/** Returns the default random number generator available in the environment. */
const getDefaultRandom = () => {
	if (typeof crypto !== "undefined" && typeof crypto.getRandomValues !== "undefined") return new BufferedCryptoRandom();
	else {
		if (typeof UUIDV7_DENY_WEAK_RNG !== "undefined" && UUIDV7_DENY_WEAK_RNG) throw new Error("no cryptographically strong RNG available");
		return { nextUint32: () => Math.trunc(Math.random() * 65536) * 65536 + Math.trunc(Math.random() * 65536) };
	}
};
/**
* Wraps `crypto.getRandomValues()` to enable buffering; this uses a small
* buffer by default to avoid both unbearable throughput decline in some
* environments and the waste of time and space for unused values.
*/
var BufferedCryptoRandom = class {
	constructor() {
		this.buffer = new Uint32Array(8);
		this.cursor = 65535;
	}
	nextUint32() {
		if (this.cursor >= this.buffer.length) {
			crypto.getRandomValues(this.buffer);
			this.cursor = 0;
		}
		return this.buffer[this.cursor++];
	}
};
let defaultGenerator;
/** Generates a UUIDv7 object. */
const uuidv7obj = () => (defaultGenerator || (defaultGenerator = new V7Generator())).generate();
/** Generates a UUIDv4 object. */
const uuidv4obj = () => (defaultGenerator || (defaultGenerator = new V7Generator())).generateV4();
/**
* Checks whether a value is a `SharedArrayBuffer`.
*
* `SharedArrayBuffer` is not defined in every runtime SQON supports - it is absent on
* Hermes / React Native, and in browsers which are not cross-origin-isolated - so a bare
* `instanceof` throws a `ReferenceError` instead of evaluating to `false`.
*/
function isSharedArrayBuffer(value) {
	return typeof SharedArrayBuffer !== "undefined" && value instanceof SharedArrayBuffer;
}
/**
* A SurrealQL UUID value.
*/
var Uuid$1 = class Uuid$2 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, UUID_SYMBOL);
	}
	_inner;
	constructor(uuid) {
		super();
		if (uuid instanceof ArrayBuffer || isSharedArrayBuffer(uuid)) this._inner = UUID.ofInner(new Uint8Array(uuid));
		else if (uuid instanceof Uint8Array) this._inner = UUID.ofInner(uuid);
		else if (uuid instanceof Uuid$2) this._inner = uuid._inner;
		else if (uuid instanceof UUID) this._inner = uuid;
		else this._inner = UUID.parse(uuid);
		markSymbol(this, UUID_SYMBOL);
	}
	equals(other) {
		if (!(other instanceof Uuid$2)) return false;
		return this._inner.equals(other._inner);
	}
	toJSON() {
		if (Value._useExperimentalToJson) return JsonCodec.DEFAULT.encode(this);
		return this._inner.toString();
	}
	/**
	* @returns The string representation of the UUID
	*/
	toString() {
		return this._inner.toString();
	}
	/** The form `util.inspect` gives this value, as 2.2.2 did: its text in `u"…"`. */
	[INSPECT](_depth, options) {
		return paint(`u"${this.toString()}"`, Colour.green, options);
	}
	/**
	* Converts the UUID to a Uint8Array
	*/
	toUint8Array() {
		return this._inner.bytes;
	}
	/**
	* Converts the UUID to a ArrayBuffer
	*/
	toBuffer() {
		return this._inner.bytes.buffer;
	}
	/**
	* Generate a new UUID v4
	*/
	static v4() {
		return new Uuid$2(uuidv4obj());
	}
	/**
	* Generate a new UUID v7
	*/
	static v7() {
		return new Uuid$2(uuidv7obj());
	}
};
const MIN_I64$1 = -(2n ** 63n);
const MAX_I64$1 = 2n ** 63n - 1n;
/**
* Whether `num` can be a record id key: the server's number keys are integers of `i64`. Its
* text reads digits past them as a string key, and it refuses a fraction, `NaN` and the
* infinities.
*/
function isRecordIdNumber(num) {
	if (typeof num === "bigint") return num >= MIN_I64$1 && num <= MAX_I64$1;
	if (Number.isSafeInteger(num)) return true;
	if (!Number.isInteger(num)) return false;
	const whole = BigInt(num);
	return whole >= MIN_I64$1 && whole <= MAX_I64$1;
}
/** Whether `v` can be the key of a record id: a number only when `isRecordIdNumber` says so */
function isValidIdPart(v) {
	if (v instanceof Uuid$1) return true;
	switch (typeof v) {
		case "string": return true;
		case "number":
		case "bigint": return isRecordIdNumber(v);
		case "object":
			if (v === null) return false;
			if (Array.isArray(v)) return true;
			return isPlainObject$1(v);
		default: return false;
	}
}
function isPlainObject$1(v) {
	if (v === null || typeof v !== "object") return false;
	const proto = Object.getPrototypeOf(v);
	return proto === null || proto === Object.prototype;
}
function isValidIdBound(bound) {
	return bound instanceof BoundIncluded || bound instanceof BoundExcluded ? isValidIdPart(bound.value) : true;
}
function isValidTable(tb) {
	return tb instanceof _Table || typeof tb === "string";
}
/**
* Set of reserved keywords in SurrealQL that cannot be used as bare identifiers.
* Sourced from `surrealdb/core/src/syn/lexer/keywords.rs` (RESERVED_KEYWORD + EXPLAIN).
*/
const SURREAL_RESERVED_KEYWORDS = new Set([
	"alter",
	"begin",
	"break",
	"cancel",
	"commit",
	"continue",
	"create",
	"define",
	"delete",
	"for",
	"if",
	"info",
	"insert",
	"kill",
	"live",
	"option",
	"rebuild",
	"return",
	"relate",
	"remove",
	"select",
	"let",
	"show",
	"sleep",
	"throw",
	"update",
	"upsert",
	"use",
	"diff",
	"rand",
	"none",
	"null",
	"after",
	"before",
	"value",
	"by",
	"all",
	"true",
	"false",
	"where",
	"table",
	"tb",
	"sequence",
	"function",
	"explain"
]);
/**
* Escape a given string to be used as a valid SurrealQL ident
*
* @param str - The string to escape
* @returns Optionally escaped string
*/
function escapeIdent(str) {
	if (str === "") return "⟨⟩";
	const first = str.charCodeAt(0);
	if (first > 47 && first < 58) return delimitIdent(str);
	if (str === "NaN" || str === "Infinity") return `⟨${str}⟩`;
	if (SURREAL_RESERVED_KEYWORDS.has(str.toLowerCase())) return delimitIdent(str);
	let code;
	let i;
	let len;
	for (i = 0, len = str.length; i < len; i++) {
		code = str.charCodeAt(i);
		if (!(code > 47 && code < 58) && !(code > 64 && code < 91) && !(code > 96 && code < 123) && !(code === 95)) return delimitIdent(str);
	}
	return str;
}
/**
* Surround an ident with delimiters, escaping the backslashes and delimiters inside it.
*
* Every supported SurrealDB version reads `\\` and `` \` `` inside a backtick ident, but
* escapes inside `⟨⟩` differ: 2.1.0 to 2.1.3 read none, later 2.x versions read `\⟩`, and
* 3.x rejects `\⟩`. An ident containing `\` or `⟩` is therefore surrounded with backticks.
*
* @param str - The ident to surround
* @returns Surrounded ident
*/
function delimitIdent(str) {
	if (!str.includes("\\") && !str.includes("⟩")) return `⟨${str}⟩`;
	return `\`${str.replaceAll("\\", "\\\\").replaceAll("`", "\\`")}\``;
}
/**
* Write a number as a record id key: an integer of `i64`, in digits, as the server reads it.
*
* No other number has a key's text. The server reads digits past `i64` as a string key, so they
* would name a different record, and it refuses a fraction, `NaN` and the infinities; a number
* of 1e21 or more would be written in exponent form, which it reads as an expression.
*
* @param num - The number to write
* @returns The number's digits
* @throws {InvalidRecordIdError} When the number is not an integer of `i64`
*/
function escapeNumber(num) {
	if (!isRecordIdNumber(num)) throw new InvalidRecordIdError(`${num} cannot be a record id key: a number key is an integer from -2^63 to 2^63-1`);
	return BigInt(num).toString();
}
/**
* Whether the server writes a string record id key without delimiters, as SurrealDB 3.3.4 does:
* ASCII letters, digits and underscores with at least one letter, and not `NaN` or `Infinity`,
* which it would read as numbers. A key of digits and underscores alone is delimited, as `1_000`
* reads as a number.
*/
const SERVER_BARE_KEY = /^[0-9_]*[A-Za-z][A-Za-z0-9_]*$/;
/**
* Write a string record id key. It is left bare only where both the server and `escapeIdent`
* leave it bare, so its text reads as this string key on every supported version. A keyword or a
* key that begins with a digit is still delimited, as 2.x servers may read those otherwise.
*
* @param key - The key to write
*/
function escapeStringKey(key) {
	const ident = escapeIdent(key);
	return ident === key && !SERVER_BARE_KEY.test(key) ? delimitIdent(key) : ident;
}
/**
* Escape a record id value part, by the server's rule for a record id key
*
* @param id The record id value part
* @returns The escaped record id value part
* @throws {InvalidRecordIdError} When the part is a number that cannot be a key
*/
function escapeIdPart(id) {
	return id instanceof Uuid$1 ? `u"${id.toString()}"` : typeof id === "string" ? escapeStringKey(id) : typeof id === "bigint" || typeof id === "number" ? escapeNumber(id) : toSurqlString(id);
}
/**
* Escape a range bound value
*
* @param bound The range bound containing a value
* @returns The escaped range bound
*/
function escapeRangeBound(bound) {
	if (bound === void 0) return "";
	const value = bound.value;
	if (isValidIdPart(value)) return escapeIdPart(value);
	if (value instanceof Range) return `(${toSurqlString(value)})`;
	return toSurqlString(value);
}
/** Where an integer past the signed 64-bit range may stand, as a u64 */
const Wide = {
	No: 0,
	Item: 1,
	First: 2
};
/** The tags whose content holds a u64, and where in it */
const WIDE_TAGS = new Map([[186, Wide.Item], [14, Wide.First]]);
const I64_MAX$3 = 2n ** 63n - 1n;
const BREAK = 255;
/** UTF-8 that refuses a malformed sequence instead of replacing it with U+FFFD */
const UTF8$3 = new TextDecoder("utf-8", { fatal: true });
/** The one item `reader` holds, read by the protocol's rules */
function decodeStrict(reader, tags) {
	const value = item(reader, tags, Wide.No);
	if (!reader.atEnd) throw new UnsupportedValueError("CBOR bytes follow the item");
	return value;
}
function item(r, tags, wide$1) {
	const [major, info] = r.readMajor();
	switch (major) {
		case 0: {
			const value = r.readMajorLength(info);
			if (typeof value === "bigint" && value > I64_MAX$3 && wide$1 !== Wide.Item) throw new InvalidNumberError(`The integer ${value} is outside the signed 64-bit range, and is not a u64`);
			return value;
		}
		case 1: {
			const length = r.readMajorLength(info);
			if (typeof length === "bigint") {
				if (length > I64_MAX$3) throw new InvalidNumberError(`The integer ${-(length + 1n)} is outside the signed 64-bit range`);
				return -(length + 1n);
			}
			return -(length + 1);
		}
		case 2: {
			const bytes = info === 31 ? chunks(r, 2) : r.readBytes(Number(r.readMajorLength(info)));
			return new Uint8Array(bytes).buffer;
		}
		case 3: return info === 31 ? text$1(r) : decodeText(r.readBytes(Number(r.readMajorLength(info))));
		case 4: {
			const out = [];
			if (info === 31) {
				while (r.peekUint8() !== BREAK) out.push(item(r, tags, out.length === 0 && wide$1 === Wide.First ? Wide.Item : Wide.No));
				r.skip();
				return out;
			}
			const length = Number(r.readMajorLength(info));
			for (let i = 0; i < length; i++) out.push(item(r, tags, i === 0 && wide$1 === Wide.First ? Wide.Item : Wide.No));
			return out;
		}
		case 5: {
			const out = {};
			if (info === 31) {
				while (r.peekUint8() !== BREAK) entry(r, tags, out);
				r.skip();
				return out;
			}
			const length = Number(r.readMajorLength(info));
			for (let i = 0; i < length; i++) entry(r, tags, out);
			return out;
		}
		case 6: {
			const tag = Number(r.readMajorLength(info));
			const read = tags[tag];
			if (read === void 0) throw new UnsupportedValueError(`CBOR tag ${tag} is not a tag of the protocol`);
			return read(item(r, tags, WIDE_TAGS.get(tag) ?? Wide.No));
		}
		case 7: return simple(r, info);
	}
	return major;
}
/** One key and its value, into `out` */
function entry(r, tags, out) {
	const [major, info] = r.readMajor();
	if (major !== 3) throw new UnsupportedValueError(`A CBOR map key must be text, not major type ${major}`);
	const key = info === 31 ? text$1(r) : decodeText(r.readBytes(Number(r.readMajorLength(info))));
	if (Object.hasOwn(out, key)) throw new UnsupportedValueError(`The CBOR map repeats the key ${JSON.stringify(key)}`);
	const value = item(r, tags, Wide.No);
	if (key === "__proto__") Object.defineProperty(out, key, {
		value,
		enumerable: true,
		writable: true,
		configurable: true
	});
	else out[key] = value;
}
/** A simple value or a float */
function simple(r, info) {
	switch (info) {
		case 20: return false;
		case 21: return true;
		case 22: return null;
		case 23: return void 0;
		case 25: return r.readFloat16();
		case 26: return r.readFloat32();
		case 27: return r.readFloat64();
		case 31: throw new CborBreak();
	}
	throw new UnsupportedValueError(`CBOR simple value ${info} is not a value of the protocol`);
}
function decodeText(bytes) {
	try {
		return UTF8$3.decode(bytes);
	} catch {
		throw new UnsupportedValueError("CBOR text that is not UTF-8");
	}
}
/** An indefinite text, each of whose chunks must be UTF-8 on its own */
function text$1(r) {
	return definite(r, 3).map(decodeText).join("");
}
/** An indefinite byte string, joined */
function chunks(r, major) {
	const parts = definite(r, major);
	const out = new Uint8Array(parts.reduce((length, part) => length + part.length, 0));
	let at = 0;
	for (const part of parts) {
		out.set(part, at);
		at += part.length;
	}
	return out;
}
/** The definite chunks of an indefinite string of `major`, up to its break */
function definite(r, major) {
	const parts = [];
	for (;;) {
		const [chunkMajor, info] = r.readMajor();
		if (chunkMajor === 7 && info === 31) return parts;
		if (chunkMajor !== major || info === 31) throw new UnsupportedValueError("An indefinite CBOR string holds a chunk of another kind");
		parts.push(r.readBytes(Number(r.readMajorLength(info))));
	}
}
/**
* A reader which remembers the head of the item it read last, so that a tag can check what
* kind of item it holds: the decoder hands it a JavaScript value, in which the integer 1 and
* the float 1.0 are the same.
*/
var StrictReader = class extends Reader {
	/** The major type of the item read last */
	major = 0;
	/** The additional information of the item read last: 25, 26 or 27 for a float */
	info = 0;
	#length;
	constructor(buffer) {
		super(buffer);
		this.#length = buffer.length;
	}
	/**
	* Whether every byte has been read. The base reader keeps its place in `_pos`, which its
	* declarations mark private; it is read here, at run time, rather than by provoking the
	* exception a read past the end throws, which would cost every decode.
	*/
	get atEnd() {
		const position = Reflect.get(this, "_pos");
		return typeof position === "number" && position >= this.#length;
	}
	readMajor() {
		const head = super.readMajor();
		[this.major, this.info] = head;
		return head;
	}
	/** Whether the item read last is an integer */
	get isInteger() {
		return this.major === 0 || this.major === 1;
	}
	/** Whether the item read last is a float */
	get isFloat() {
		return this.major === 7 && this.info >= 25 && this.info <= 27;
	}
};
function rangeToCbor([beg, end]) {
	function encodeBound(bound) {
		if (!bound) return null;
		if (hasSymbol(bound, BOUND_INCLUDED_SYMBOL)) return new Tagged(TAG_BOUND_INCLUDED, bound.value);
		if (hasSymbol(bound, BOUND_EXCLUDED_SYMBOL)) return new Tagged(TAG_BOUND_EXCLUDED, bound.value);
		return null;
	}
	return [encodeBound(beg), encodeBound(end)];
}
function cborToRange(range$1) {
	function decodeBound(bound) {
		if (bound === null) return void 0;
		if (hasSymbol(bound, BOUND_INCLUDED_SYMBOL)) return bound;
		if (hasSymbol(bound, BOUND_EXCLUDED_SYMBOL)) return bound;
		throw new SqonError("Expected the bounds to be decoded already");
	}
	return [decodeBound(range$1[0]), decodeBound(range$1[1])];
}
const TAG_SPEC_UUID = 37;
const TAG_NONE = 6;
const TAG_TABLE = 7;
const TAG_RECORDID = 8;
const TAG_STRING_DECIMAL = 10;
const TAG_CUSTOM_DATETIME = 12;
const TAG_CUSTOM_DURATION = 14;
const TAG_FUTURE = 15;
const TAG_RANGE = 49;
const TAG_BOUND_INCLUDED = 50;
const TAG_BOUND_EXCLUDED = 51;
const TAG_FILE_POINTER = 55;
const TAG_SET = 56;
const TAG_SHAPED_BLOCK = 57;
const TAG_GEOMETRY_POINT = 88;
const TAG_GEOMETRY_LINE = 89;
const TAG_GEOMETRY_POLYGON = 90;
const TAG_GEOMETRY_MULTIPOINT = 91;
const TAG_GEOMETRY_MULTILINE = 92;
const TAG_GEOMETRY_MULTIPOLYGON = 93;
const TAG_GEOMETRY_COLLECTION = 94;
const TAG_DATE = 100;
const TAG_TIME = 189;
const TAG_TIMESTAMP = 190;
const TAG_INTERVAL = 191;
const TAG_BIGDECIMAL = 192;
const TAG_REGEX = 193;
const TAG_SIZED = {
	i8: 180,
	u8: 181,
	i16: 182,
	u16: 183,
	i32: 184,
	u32: 185,
	u64: 186,
	f16: 187,
	f32: 188
};
const SIZED_CLASSES = {
	i8: I8,
	u8: U8,
	i16: I16,
	u16: U16,
	i32: I32,
	u32: U32,
	u64: U64,
	f16: F16,
	f32: F32
};
const I64_MIN$2 = -(2n ** 63n);
const I64_MAX$2 = 2n ** 63n - 1n;
/**
* An integer which may be past the signed 64-bit range, where the protocol allows a u64. It is
* written directly, as the codec refuses such an integer anywhere else.
*/
function uint64(value) {
	if (typeof value !== "bigint" || value <= I64_MAX$2) return value;
	const buf = new Uint8Array(9);
	buf[0] = 27;
	new DataView(buf.buffer).setBigUint64(1, value, false);
	return new Encoded(buf);
}
/** A datetime as tag 12, when the server can hold it */
function datetime$1(value) {
	const compact = value.toCompact();
	if (!datetimeInRange(compact[0])) throw new WireValueError("out-of-range", [], value.toISOString());
	return new Tagged(TAG_CUSTOM_DATETIME, compact);
}
/**
* A record id key as the server holds it. A key is never a float, so an integral number past
* 2^53, which is written as a float anywhere else, goes as the integer it is, and so does -0,
* which is written as the float -0.0 anywhere else and would make the server refuse the request.
*/
function recordKey(key) {
	if (typeof key !== "number") return key;
	if (Object.is(key, -0)) return 0;
	return Number.isInteger(key) && !Number.isSafeInteger(key) ? BigInt(key) : key;
}
/**
* A float in the narrowest IEEE 754 width which holds it exactly, as the server writes them.
*/
function encodeFloat(value) {
	if (Number.isNaN(value) || Object.is(f16round(value), value)) {
		const bits = f16Bits$1(value);
		return new Encoded(new Uint8Array([
			249,
			bits >> 8,
			bits & 255
		]));
	}
	const width = Math.fround(value) === value ? 4 : 8;
	const buf = new Uint8Array(width + 1);
	const view = new DataView(buf.buffer);
	if (width === 4) {
		buf[0] = 250;
		view.setFloat32(1, value, false);
	} else {
		buf[0] = 251;
		view.setFloat64(1, value, false);
	}
	return new Encoded(buf);
}
/**
* A codec for encoding and decoding SurrealQL values using the SQON Binary (cbor) format.
*/
var CborCodec = class CborCodec$1 {
	/**
	* The default CborCodec instance.
	*/
	static DEFAULT = new CborCodec$1({});
	#options;
	#reader;
	constructor(options) {
		this.#options = options;
	}
	/**
	* The CBOR dialect this codec speaks: 1 for `cbor`, 2 for `cbor.2`
	*/
	get version() {
		return this.#options.version ?? 1;
	}
	/**
	* `data` as CBOR. What the wire cannot carry is refused before anything is returned, with
	* a `WireValueError` that gives the path to it.
	*/
	encode(data) {
		return this.guard(data, () => encode$1(data, {
			replacer: this.replacer,
			partial: false
		}));
	}
	/**
	* The result of `run`, which encodes `root`, with a failure of the strict wire check given
	* the path to the value that failed it. Only a failure pays for finding the path.
	*/
	guard(root, run) {
		return guarded(root, this.replacer, run);
	}
	decode(data) {
		const reader = new StrictReader(data);
		const outer = this.#reader;
		this.#reader = reader;
		try {
			return decodeStrict(reader, this.tagged);
		} finally {
			this.#reader = outer;
		}
	}
	replacer = (input) => {
		const value = this.#encodeValue(input);
		if (typeof value === "bigint" && (value < I64_MIN$2 || value > I64_MAX$2)) throw new InvalidNumberError(`The integer ${value} is outside the signed 64-bit range of a SurrealDB int: send it as a Decimal, or as a U64 when it fits one`);
		if (value && hasSymbol(value, SIZED_NUMBER_SYMBOL)) return this.#encodeSized(value);
		if (Object.is(value, -0)) return encodeFloat(-0);
		if (typeof value === "number" && Number.isInteger(value) && (value > POW_2_53$1 || value < -POW_2_53$1)) {
			const buf = new Uint8Array(9);
			buf[0] = 251;
			new DataView(buf.buffer, buf.byteOffset, 9).setFloat64(1, value, false);
			return new Encoded(buf);
		}
		if (value && hasSymbol(value, PLAIN_DATE_SYMBOL)) return this.#encodeDate(value);
		if (value && hasSymbol(value, PLAIN_TIME_SYMBOL)) return this.#encodeTime(value);
		if (value && hasSymbol(value, TIMESTAMP_SYMBOL)) return this.#encodeTimestamp(value);
		if (value && hasSymbol(value, INTERVAL_SYMBOL)) return this.#encodeInterval(value);
		if (value && hasSymbol(value, BIG_DECIMAL_SYMBOL)) return this.#encodeBigDecimal(value);
		if (value && hasSymbol(value, REGEX_SYMBOL)) return this.#encodeRegex(value);
		if (value instanceof Date) return datetime$1(new DateTime(value));
		if (value && hasSymbol(value, DATETIME_SYMBOL)) return datetime$1(value);
		if (value === void 0) return new Tagged(TAG_NONE, null);
		if (value && hasSymbol(value, UUID_SYMBOL)) return new Tagged(TAG_SPEC_UUID, value.toBuffer());
		if (value && hasSymbol(value, DECIMAL_SYMBOL)) return new Tagged(TAG_STRING_DECIMAL, value.toString());
		if (value && hasSymbol(value, DURATION_SYMBOL)) return new Tagged(TAG_CUSTOM_DURATION, value.toCompact().map(uint64));
		if (value && hasSymbol(value, RECORD_ID_SYMBOL)) return new Tagged(TAG_RECORDID, [value.table.name, recordKey(value.id)]);
		if (value && hasSymbol(value, STRING_RECORD_ID_SYMBOL)) return new Tagged(TAG_RECORDID, value.toString());
		if (value && hasSymbol(value, RECORD_ID_RANGE_SYMBOL)) return new Tagged(TAG_RECORDID, [value.table.name, new Tagged(TAG_RANGE, rangeToCbor([value.begin, value.end]))]);
		if (value && hasSymbol(value, TABLE_SYMBOL)) return new Tagged(TAG_TABLE, value.name);
		if (value && hasSymbol(value, FUTURE_SYMBOL)) {
			if (this.version === 2) throw new UnsupportedValueError("SurrealDB 4.0 has no futures to send one to");
			return new Tagged(TAG_FUTURE, value.body);
		}
		if (value && hasSymbol(value, RANGE_SYMBOL)) return new Tagged(TAG_RANGE, rangeToCbor([value.begin, value.end]));
		if (value && hasSymbol(value, FILE_REF_SYMBOL)) return new Tagged(TAG_FILE_POINTER, [value.bucket, value.key]);
		if (value instanceof Set) return new Tagged(TAG_SET, [...value]);
		if (value && hasSymbol(value, GEOMETRY_POINT_SYMBOL)) return new Tagged(TAG_GEOMETRY_POINT, value.point);
		if (value && hasSymbol(value, GEOMETRY_LINE_SYMBOL)) return new Tagged(TAG_GEOMETRY_LINE, value.line);
		if (value && hasSymbol(value, GEOMETRY_POLYGON_SYMBOL)) return new Tagged(TAG_GEOMETRY_POLYGON, value.polygon);
		if (value && hasSymbol(value, GEOMETRY_MULTI_POINT_SYMBOL)) return new Tagged(TAG_GEOMETRY_MULTIPOINT, value.points);
		if (value && hasSymbol(value, GEOMETRY_MULTI_LINE_SYMBOL)) return new Tagged(TAG_GEOMETRY_MULTILINE, value.lines);
		if (value && hasSymbol(value, GEOMETRY_MULTI_POLYGON_SYMBOL)) return new Tagged(TAG_GEOMETRY_MULTIPOLYGON, value.polygons);
		if (value && hasSymbol(value, GEOMETRY_COLLECTION_SYMBOL)) return new Tagged(TAG_GEOMETRY_COLLECTION, value.collection);
		return strict(value);
	};
	/**
	* What reads each tag the protocol has. A tag that is not here is refused. The text forms
	* of a datetime, a uuid and a duration, tags 0, 9 and 13, are not here: no server this SDK
	* supports writes them, and 4.0 refuses them.
	*/
	tagged = {
		[TAG_CUSTOM_DATETIME]: (v) => this.#decodeValue(this.#resolveCustomDate(compactDatetime(v))),
		[TAG_SPEC_UUID]: (v) => this.#decodeValue(new Uuid$1(v)),
		[TAG_NONE]: (v) => {
			if (v !== null) throw new UnsupportedValueError("CBOR tag 6 (NONE) must hold null");
			return this.#decodeValue(void 0);
		},
		[TAG_STRING_DECIMAL]: (v) => this.#decodeValue(new Decimal(wireDecimal(v))),
		[TAG_CUSTOM_DURATION]: (v) => this.#decodeValue(new Duration$1(compactDuration(v))),
		[TAG_TABLE]: (v) => this.#decodeValue(new _Table(v)),
		[TAG_FUTURE]: (v) => {
			if (this.version === 2) throw new UnsupportedValueError("CBOR tag 15 (future) is not a tag of cbor.2");
			return this.#decodeValue(new Future(v));
		},
		[TAG_RANGE]: (v) => this.#decodeValue(new Range(...cborToRange(pair(TAG_RANGE, v) && v))),
		[TAG_BOUND_INCLUDED]: (v) => this.#decodeValue(new BoundIncluded(v)),
		[TAG_BOUND_EXCLUDED]: (v) => this.#decodeValue(new BoundExcluded(v)),
		[TAG_RECORDID]: (v) => {
			if (typeof v === "string") return this.#decodeValue(new StringRecordId(v));
			pair(TAG_RECORDID, v);
			if (hasSymbol(v[1], RANGE_SYMBOL)) return this.#decodeValue(new _RecordIdRange(v[0], v[1].begin, v[1].end));
			if (typeof v[1] === "number" && this.#reader?.isFloat) throw new InvalidNumberError("A record id key cannot be a float");
			return this.#decodeValue(new _RecordId(v[0], this.#recordIdKey(v[1])));
		},
		[TAG_FILE_POINTER]: (v) => this.#decodeValue(new FileRef(v[0], v[1])),
		[TAG_SET]: (v) => this.#decodeValue(new Set(v)),
		[TAG_SHAPED_BLOCK]: () => {
			throw new ShapedFrameError("a shaped block outside the shaped format");
		},
		[TAG_GEOMETRY_POINT]: (v) => this.#decodeValue(new GeometryPoint(point(v))),
		[TAG_GEOMETRY_LINE]: (v) => this.#decodeValue(new GeometryLine(v)),
		[TAG_GEOMETRY_POLYGON]: (v) => {
			if (!Array.isArray(v) || v.length === 0) throw new UnsupportedValueError("A polygon must hold at least one ring");
			return this.#decodeValue(new GeometryPolygon(v));
		},
		[TAG_GEOMETRY_MULTIPOINT]: (v) => this.#decodeValue(new GeometryMultiPoint(v)),
		[TAG_GEOMETRY_MULTILINE]: (v) => this.#decodeValue(new GeometryMultiLine(v)),
		[TAG_GEOMETRY_MULTIPOLYGON]: (v) => this.#decodeValue(new GeometryMultiPolygon(v)),
		[TAG_GEOMETRY_COLLECTION]: (v) => this.#decodeValue(new GeometryCollection(v)),
		[TAG_DATE]: (v) => this.#decodeValue(new PlainDate(Number(this.#v2Integer(TAG_DATE, v)))),
		[TAG_TIME]: (v) => this.#decodeValue(new PlainTime(this.#v2Integer(TAG_TIME, v))),
		[TAG_TIMESTAMP]: (v) => {
			const [seconds, nanos] = this.#v2Tuple(TAG_TIMESTAMP, v, 2);
			return this.#decodeValue(new Timestamp([seconds, nanos]));
		},
		[TAG_INTERVAL]: (v) => {
			const [months, days, micros] = this.#v2Tuple(TAG_INTERVAL, v, 3);
			return this.#decodeValue(new Interval([
				Number(months),
				Number(days),
				micros
			]));
		},
		[TAG_BIGDECIMAL]: (v) => this.#decodeValue(new BigDecimal(this.#v2Text(TAG_BIGDECIMAL, v))),
		[TAG_REGEX]: (v) => this.#decodeValue(new Regex(this.#v2Text(TAG_REGEX, v))),
		...Object.fromEntries(Object.entries(TAG_SIZED).map(([kind, tag]) => [tag, (v) => this.#decodeValue(this.#decodeSized(kind, v))]))
	};
	#encodeSized(value) {
		const float = value.kind === "f16" || value.kind === "f32";
		if (this.version === 2) {
			const tag = TAG_SIZED[value.kind];
			if (float) return new Tagged(tag, encodeFloat(value.value));
			return new Tagged(tag, uint64(value.value));
		}
		if (float) return encodeFloat(value.value);
		if (typeof value.value === "bigint") {
			if (value.value > I64_MAX$2) return new Tagged(TAG_STRING_DECIMAL, value.value.toString());
			return value.value <= POW_2_53$1 ? Number(value.value) : value.value;
		}
		return value.value;
	}
	#encodeDate(value) {
		if (this.version === 2) return new Tagged(TAG_DATE, value.days);
		return new Tagged(TAG_CUSTOM_DATETIME, [value.days * SECONDS_PER_DAY, 0]);
	}
	#encodeTime(value) {
		if (this.version === 2) return new Tagged(TAG_TIME, value.nanos);
		const secs = Math.floor(value.nanos / NANOS_PER_SECOND);
		const nanos = value.nanos % NANOS_PER_SECOND;
		return new Tagged(TAG_CUSTOM_DURATION, nanos ? [secs, nanos] : secs ? [secs] : []);
	}
	#encodeTimestamp(value) {
		return new Tagged(this.version === 2 ? TAG_TIMESTAMP : TAG_CUSTOM_DATETIME, value.toCompact());
	}
	#encodeInterval(value) {
		if (this.version === 2) return new Tagged(TAG_INTERVAL, value.toCompact());
		return value.toString();
	}
	#encodeBigDecimal(value) {
		if (this.version === 2) return new Tagged(TAG_BIGDECIMAL, value.toString());
		if (value.fitsDecimal()) return new Tagged(TAG_STRING_DECIMAL, value.toString());
		return value.toString();
	}
	#encodeRegex(value) {
		if (this.version === 2) return new Tagged(TAG_REGEX, value.pattern);
		throw new UnsupportedValueError("A regex can only be sent over cbor.2");
	}
	/** The content of a cbor.2-only tag, which must be an integer */
	#v2Integer(tag, value) {
		this.#requireV2(tag);
		if (!this.#reader?.isInteger || typeof value !== "number" && typeof value !== "bigint") throw new InvalidNumberError(`CBOR tag ${tag} must hold an integer`);
		return value;
	}
	/** The content of a cbor.2-only tag, which must be an array of `length` integers */
	#v2Tuple(tag, value, length) {
		this.#requireV2(tag);
		if (!Array.isArray(value) || value.length !== length || !value.every((v) => typeof v === "number" || typeof v === "bigint")) throw new InvalidNumberError(`CBOR tag ${tag} must hold an array of ${length} integers`);
		return value;
	}
	/** The content of a cbor.2-only tag, which must be text */
	#v2Text(tag, value) {
		this.#requireV2(tag);
		if (typeof value !== "string") throw new UnsupportedValueError(`CBOR tag ${tag} must hold text`);
		return value;
	}
	#requireV2(tag) {
		if (this.version !== 2) throw new UnsupportedValueError(`CBOR tag ${tag} is only valid in cbor.2`);
	}
	#decodeSized(kind, value) {
		if (this.version !== 2) throw new InvalidNumberError(`CBOR tag ${TAG_SIZED[kind]} (${kind}) is only valid in cbor.2`);
		const float = kind === "f16" || kind === "f32";
		const reader = this.#reader;
		const shaped = float ? reader?.isFloat : reader?.isInteger;
		if (!shaped || typeof value !== "number" && typeof value !== "bigint") throw new InvalidNumberError(`CBOR tag ${TAG_SIZED[kind]} (${kind}) must hold ${float ? "a float" : "an integer"}`);
		const sized$1 = new SIZED_CLASSES[kind](value);
		if (float && !Object.is(sized$1.value, value) && !Number.isNaN(value)) throw new InvalidNumberError(`The float ${value} cannot be held exactly by ${kind}`);
		return sized$1;
	}
	/**
	* A record id key holds an i64, so a sized integer key is read as a plain integer.
	*/
	#recordIdKey(key) {
		if (!(key instanceof SizedNumber)) return key;
		if (key.kind === "f16" || key.kind === "f32") throw new InvalidNumberError(`A record id key cannot be a ${key.kind}`);
		if (typeof key.value === "bigint") {
			if (key.value > I64_MAX$2) throw new InvalidNumberError(`The record id key ${key.value} is outside the signed 64-bit range`);
			return key.value <= POW_2_53$1 ? Number(key.value) : key.value;
		}
		return key.value;
	}
	#resolveCustomDate(v) {
		return this.#options.useNativeDates ? /* @__PURE__ */ new Date(Number(v[0]) * 1e3 + Number(v[1]) / 1e6) : new DateTime(v);
	}
	#encodeValue(v) {
		return this.#options.valueEncodeVisitor ? this.#options.valueEncodeVisitor(v) : v;
	}
	#decodeValue(v) {
		return this.#options.valueDecodeVisitor ? this.#options.valueDecodeVisitor(v) : v;
	}
};
/**
* A codec for encoding and decoding SurrealQL values using the SQON Binary (flatbuffer) format.
*
* *Note*: This codec is not implemented in this version.
*/
var FlatBufferCodec = class FlatBufferCodec$1 {
	/**
	* The default FlatBufferCodec instance.
	*/
	static DEFAULT = new FlatBufferCodec$1({});
	#options;
	constructor(options) {
		this.#options = options;
	}
	encode(_data) {
		throw new SqonError("FlatBuffer encoding is not supported in this version");
	}
	decode(_data) {
		throw new SqonError("FlatBuffer decoding is not supported in this version");
	}
};
/** The largest fixed region of a row */
const MAX_FIXED = 1 << 20;
const TEXT = new TextDecoder("utf-8", { fatal: true });
const UTF8$2 = new TextEncoder();
/** Integers at or below this are read as numbers; larger ones stay `bigint`, as CBOR reads them */
const POW_2_53 = 2n ** 53n;
/**
* How a column holds its values. A fixed kind takes a slot of a known width in the row's fixed
* region, a variable kind a slot in the row's var region, and `object` takes neither: its value
* is built from the columns which follow it.
*/
let Kind = /* @__PURE__ */ function(Kind$1) {
	Kind$1[Kind$1["Bool"] = 1] = "Bool";
	Kind$1[Kind$1["Int"] = 2] = "Int";
	Kind$1[Kind$1["Float"] = 3] = "Float";
	Kind$1[Kind$1["Datetime"] = 4] = "Datetime";
	Kind$1[Kind$1["Duration"] = 5] = "Duration";
	Kind$1[Kind$1["Uuid"] = 6] = "Uuid";
	Kind$1[Kind$1["Bit"] = 7] = "Bit";
	Kind$1[Kind$1["I8"] = 8] = "I8";
	Kind$1[Kind$1["I16"] = 9] = "I16";
	Kind$1[Kind$1["I32"] = 10] = "I32";
	Kind$1[Kind$1["U8"] = 11] = "U8";
	Kind$1[Kind$1["U16"] = 12] = "U16";
	Kind$1[Kind$1["U32"] = 13] = "U32";
	Kind$1[Kind$1["U64"] = 14] = "U64";
	Kind$1[Kind$1["F32"] = 15] = "F32";
	Kind$1[Kind$1["String"] = 16] = "String";
	Kind$1[Kind$1["Bytes"] = 17] = "Bytes";
	Kind$1[Kind$1["Decimal"] = 18] = "Decimal";
	Kind$1[Kind$1["Record"] = 19] = "Record";
	Kind$1[Kind$1["Dynamic"] = 20] = "Dynamic";
	Kind$1[Kind$1["Array"] = 22] = "Array";
	Kind$1[Kind$1["F16"] = 23] = "F16";
	Kind$1[Kind$1["DatetimeNs"] = 24] = "DatetimeNs";
	Kind$1[Kind$1["DurationNs"] = 25] = "DurationNs";
	Kind$1[Kind$1["Object"] = 32] = "Object";
	return Kind$1;
}({});
const KINDS = new Set(Object.values(Kind).filter((k) => typeof k === "number"));
const MIN_I64 = -(2n ** 63n);
const MAX_I64 = 2n ** 63n - 1n;
const MAX_U64 = 2n ** 64n - 1n;
/** The bounds of a SurrealDB `int`, which is an i64 */
const I64_MIN$1 = -(2n ** 63n);
const I64_MAX$1 = 2n ** 63n - 1n;
const SIZED = new Map([
	[I8, Kind.I8],
	[I16, Kind.I16],
	[I32, Kind.I32],
	[U8, Kind.U8],
	[U16, Kind.U16],
	[U32, Kind.U32],
	[U64, Kind.U64],
	[F16, Kind.F16],
	[F32, Kind.F32]
]);
const EMPTY = new Uint8Array(0);
const UTF8$1 = new TextEncoder();
const I64_MIN = -(2n ** 63n);
const I64_MAX = 2n ** 63n - 1n;
const UTF8 = new TextEncoder();
const DURATION_UNIT_STARTS = new Set([
	"n",
	"u",
	"m",
	"s",
	"h",
	"d",
	"w",
	"y",
	"µ",
	"μ"
]);
const VALUE_TERMINATORS = new Set([
	"]",
	"}",
	")",
	","
]);
const ANGLE_OPEN = "⟨";
const ANGLE_CLOSE = "⟩";
/**
* A recursive-descent parser for the textual SQON (SurrealQL value) format.
*
* It parses a single SurrealQL value from a string and produces native
* JavaScript values where possible, falling back to the SQON `Value`
* derivatives for SurrealDB-specific types. The output shape matches what the
* CBOR and JSON codecs produce when decoding.
*/
var TextParser = class TextParser$1 {
	#src;
	#opts;
	#pos = 0;
	constructor(src, opts = {}) {
		this.#src = src;
		this.#opts = opts;
	}
	/**
	* Parse a single SQON value and ensure the entire input was consumed.
	*/
	parse() {
		this.#skipWs();
		const value = this.#parseValue();
		this.#skipWs();
		if (!this.#eof()) this.#error(`Unexpected trailing input '${this.#peek()}'`);
		return value;
	}
	#eof() {
		return this.#pos >= this.#src.length;
	}
	#peek(offset = 0) {
		return this.#src[this.#pos + offset];
	}
	#next() {
		const char = this.#src[this.#pos];
		if (char === void 0) this.#error("Unexpected end of input");
		this.#pos += 1;
		return char;
	}
	#skipWs() {
		while (this.#pos < this.#src.length) {
			const code = this.#src.charCodeAt(this.#pos);
			if (code === 32 || code === 9 || code === 10 || code === 13 || code === 12 || code === 11) this.#pos += 1;
			else break;
		}
	}
	#error(message) {
		throw new TextParseError(message, this.#pos);
	}
	#parseValue() {
		this.#skipWs();
		if (this.#peek() === "." && this.#peek(1) === ".") {
			this.#pos += 2;
			const end = this.#parseRangeEnd(this.#parsePrimeBound.bind(this));
			return new Range(void 0, end);
		}
		const left = this.#parsePrime();
		if (left instanceof _RecordId || left instanceof _RecordIdRange) return left;
		const mark = this.#pos;
		this.#skipWs();
		let exclusive = false;
		if (this.#peek() === ">" && this.#peek(1) === "." && this.#peek(2) === ".") {
			this.#pos += 1;
			exclusive = true;
		}
		if (this.#peek() === "." && this.#peek(1) === ".") {
			this.#pos += 2;
			const begin = exclusive ? new BoundExcluded(left) : new BoundIncluded(left);
			const end = this.#parseRangeEnd(this.#parsePrimeBound.bind(this));
			return new Range(begin, end);
		}
		this.#pos = mark;
		return left;
	}
	#parsePrimeBound() {
		return this.#parsePrime();
	}
	#parseRangeEnd(parseInner) {
		let inclusive = false;
		if (this.#peek() === "=") {
			this.#pos += 1;
			inclusive = true;
		}
		this.#skipWs();
		if (this.#canStartValue()) {
			const value = parseInner();
			return inclusive ? new BoundIncluded(value) : new BoundExcluded(value);
		}
		if (inclusive) this.#error("Expected a value after inclusive range operator '..='");
		return void 0;
	}
	#canStartValue() {
		const char = this.#peek();
		if (char === void 0) return false;
		if (VALUE_TERMINATORS.has(char)) return false;
		if (char === "." && this.#peek(1) === ".") return false;
		return true;
	}
	#parsePrime() {
		this.#skipWs();
		const char = this.#peek();
		if (char === void 0) this.#error("Unexpected end of input, expected a value");
		switch (char) {
			case "\"":
			case "'": return this.#readQuoted(char);
			case "[": return this.#parseArray();
			case "{": return this.#parseObjectOrSet();
			case "(": return this.#parseGeometryOrGroup();
			case "`":
			case ANGLE_OPEN: return this.#parseIdentValue();
		}
		const code = char.charCodeAt(0);
		if (code >= 48 && code <= 57 || char === "+" || char === "-") return this.#parseNumberLike();
		if (this.#isIdentStart(code)) {
			const next = this.#peek(1);
			if ((next === "\"" || next === "'") && "sdubfr".includes(char)) return this.#parsePrefixedLiteral(char, next);
			return this.#parseIdentValue();
		}
		this.#error(`Unexpected character '${char}', expected a value`);
	}
	#isIdentStart(code) {
		return code >= 65 && code <= 90 || code >= 97 && code <= 122 || code === 95;
	}
	#isIdentContinue(code) {
		return code >= 48 && code <= 57 || code >= 65 && code <= 90 || code >= 97 && code <= 122 || code === 95;
	}
	#parseIdentValue() {
		const { name, quoted } = this.#parseIdentRaw();
		if (!quoted) {
			switch (name.toLowerCase()) {
				case "none": return void 0;
				case "null": return null;
				case "true": return true;
				case "false": return false;
			}
			if (name === "Infinity") return Number.POSITIVE_INFINITY;
			if (name === "NaN") return NaN;
		}
		if (this.#peek() === ":") return this.#parseRecordIdOrRange(name);
		return new _Table(name);
	}
	#parseIdentRaw() {
		const char = this.#peek();
		if (char === "`") {
			this.#pos += 1;
			return {
				name: this.#readDelimitedIdent("`"),
				quoted: true
			};
		}
		if (char === ANGLE_OPEN) {
			this.#pos += 1;
			return {
				name: this.#readDelimitedIdent(ANGLE_CLOSE),
				quoted: true
			};
		}
		const start = this.#pos;
		const startCode = char === void 0 ? -1 : char.charCodeAt(0);
		if (!this.#isIdentStart(startCode)) this.#error("Expected an identifier");
		this.#pos += 1;
		while (!this.#eof() && this.#isIdentContinue(this.#src.charCodeAt(this.#pos))) this.#pos += 1;
		return {
			name: this.#src.slice(start, this.#pos),
			quoted: false
		};
	}
	#readDelimitedIdent(close) {
		let result = "";
		while (true) {
			const char = this.#peek();
			if (char === void 0) this.#error(`Unterminated identifier, expected '${close}'`);
			this.#pos += 1;
			if (char === close) break;
			if (char === "\\") result += this.#readEscape();
			else result += char;
		}
		return result;
	}
	#parseRecordIdOrRange(table) {
		this.#pos += 1;
		if (this.#peek() === "." && this.#peek(1) === ".") {
			this.#pos += 2;
			const end = this.#parseRangeEnd(this.#parseRecordIdKey.bind(this));
			return new _RecordIdRange(table, void 0, end);
		}
		const begin = this.#parseRecordIdKey();
		let exclusive = false;
		if (this.#peek() === ">" && this.#peek(1) === "." && this.#peek(2) === ".") {
			this.#pos += 1;
			exclusive = true;
		}
		if (this.#peek() === "." && this.#peek(1) === ".") {
			this.#pos += 2;
			const beginBound = exclusive ? new BoundExcluded(begin) : new BoundIncluded(begin);
			const end = this.#parseRangeEnd(this.#parseRecordIdKey.bind(this));
			return new _RecordIdRange(table, beginBound, end);
		}
		if (exclusive) this.#error("Expected the range operator '..' after '>'");
		return new _RecordId(table, begin);
	}
	#parseRecordIdKey() {
		this.#skipWs();
		const char = this.#peek();
		if (char === void 0) this.#error("Expected a record id key");
		if (char === "\"" || char === "'") return this.#readQuoted(char);
		if (char === "u" && (this.#peek(1) === "\"" || this.#peek(1) === "'")) return this.#parsePrefixedLiteral("u", this.#peek(1));
		if (char === "{") return this.#parseObjectOrSet();
		if (char === "[") return this.#parseArray();
		const code = char.charCodeAt(0);
		if (char === "+" || char === "-" || code >= 48 && code <= 57) return this.#parseIntegerKey();
		return this.#parseIdentRaw().name;
	}
	#parseIntegerKey() {
		const start = this.#pos;
		if (this.#peek() === "+" || this.#peek() === "-") this.#pos += 1;
		const digitsStart = this.#pos;
		while (!this.#eof() && this.#isDigit(this.#src.charCodeAt(this.#pos))) this.#pos += 1;
		if (this.#pos === digitsStart) this.#error("Expected an integer record id key");
		return this.#finishInteger(this.#src.slice(start, this.#pos));
	}
	#isDigit(code) {
		return code >= 48 && code <= 57;
	}
	#parseNumberLike() {
		const start = this.#pos;
		if (this.#peek() === "+" || this.#peek() === "-") this.#pos += 1;
		this.#eatDigits();
		if (this.#pos === start || this.#pos === start + 1 && !this.#isDigit(this.#src.charCodeAt(start))) {
			this.#pos = start;
			this.#error("Expected a number");
		}
		const letters = this.#peekLetterRun();
		if (letters !== "dec" && letters !== "f" && DURATION_UNIT_STARTS.has(this.#peek() ?? "")) return this.#finishDuration(start);
		let isFloat = false;
		if (this.#peek() === "." && this.#isDigit(this.#src.charCodeAt(this.#pos + 1))) {
			this.#pos += 1;
			this.#eatDigits();
			isFloat = true;
		}
		if (this.#peek() === "e" || this.#peek() === "E") {
			const afterE = this.#peek(1);
			const afterSign = afterE === "+" || afterE === "-" ? this.#peek(2) : afterE;
			if (afterSign !== void 0 && this.#isDigit(afterSign.charCodeAt(0))) {
				this.#pos += 1;
				if (this.#peek() === "+" || this.#peek() === "-") this.#pos += 1;
				this.#eatDigits();
				isFloat = true;
			}
		}
		const numeric = this.#src.slice(start, this.#pos).replace(/_/g, "");
		const suffix = this.#peekLetterRun();
		if (suffix === "dec") {
			this.#pos += 3;
			return new Decimal(numeric);
		}
		if (suffix === "f") {
			this.#pos += 1;
			return Number.parseFloat(numeric);
		}
		if (isFloat) return Number.parseFloat(numeric);
		return this.#finishInteger(numeric);
	}
	#finishInteger(numeric) {
		let value;
		try {
			value = BigInt(numeric);
		} catch {
			this.#error(`Invalid integer '${numeric}'`);
		}
		if (value >= BigInt(Number.MIN_SAFE_INTEGER) && value <= BigInt(Number.MAX_SAFE_INTEGER)) return Number(value);
		return value;
	}
	#finishDuration(start) {
		while (!this.#eof()) {
			const char = this.#src[this.#pos];
			const code = char.charCodeAt(0);
			if (this.#isDigit(code) || DURATION_UNIT_STARTS.has(char)) this.#pos += 1;
			else break;
		}
		return new Duration$1(this.#src.slice(start, this.#pos));
	}
	#eatDigits() {
		while (!this.#eof()) {
			const code = this.#src.charCodeAt(this.#pos);
			if (this.#isDigit(code) || code === 95) this.#pos += 1;
			else break;
		}
	}
	#peekLetterRun() {
		let index = this.#pos;
		while (index < this.#src.length) {
			const char = this.#src[index];
			const code = char.charCodeAt(0);
			if (code >= 65 && code <= 90 || code >= 97 && code <= 122 || char === "µ" || char === "μ") index += 1;
			else break;
		}
		return this.#src.slice(this.#pos, index);
	}
	#readQuoted(quote) {
		this.#pos += 1;
		let result = "";
		while (true) {
			const char = this.#peek();
			if (char === void 0) this.#error("Unterminated string literal");
			this.#pos += 1;
			if (char === quote) break;
			if (char === "\\") result += this.#readEscape();
			else result += char;
		}
		return result;
	}
	#readEscape() {
		const char = this.#next();
		switch (char) {
			case "n": return "\n";
			case "t": return "	";
			case "r": return "\r";
			case "b": return "\b";
			case "f": return "\f";
			case "0": return "\0";
			case "\\": return "\\";
			case "/": return "/";
			case "\"": return "\"";
			case "'": return "'";
			case "`": return "`";
			case "u": return this.#readUnicodeEscape();
			default: return char;
		}
	}
	#readUnicodeEscape() {
		if (this.#peek() === "{") {
			this.#pos += 1;
			const start = this.#pos;
			while (!this.#eof() && this.#peek() !== "}") this.#pos += 1;
			const hex$1 = this.#src.slice(start, this.#pos);
			if (this.#peek() !== "}") this.#error("Unterminated unicode escape");
			this.#pos += 1;
			const code = Number.parseInt(hex$1, 16);
			if (Number.isNaN(code)) this.#error(`Invalid unicode escape '\\u{${hex$1}}'`);
			return String.fromCodePoint(code);
		}
		const hex = this.#src.slice(this.#pos, this.#pos + 4);
		if (hex.length !== 4 || Number.isNaN(Number.parseInt(hex, 16))) this.#error(`Invalid unicode escape '\\u${hex}'`);
		this.#pos += 4;
		return String.fromCharCode(Number.parseInt(hex, 16));
	}
	#parsePrefixedLiteral(prefix, quote) {
		this.#pos += 1;
		const inner = this.#readQuoted(quote);
		switch (prefix) {
			case "s": return inner;
			case "d": return this.#opts.useNativeDates ? new DateTime(inner).toDate() : new DateTime(inner);
			case "u": return new Uuid$1(inner);
			case "b": return this.#decodeBytes(inner);
			case "f": return this.#parseFileRef(inner);
			case "r": return this.#parseInnerRecordId(inner);
			default: this.#error(`Unknown literal prefix '${prefix}'`);
		}
	}
	#decodeBytes(inner) {
		const clean = inner.replace(/\s+/g, "");
		if (clean.length % 2 !== 0 || /[^0-9a-fA-F]/.test(clean)) try {
			return fromBase64Url(inner);
		} catch {
			this.#error("Invalid bytes literal, expected a hex string");
		}
		const bytes = new Uint8Array(clean.length / 2);
		for (let i = 0; i < bytes.length; i++) bytes[i] = Number.parseInt(clean.slice(i * 2, i * 2 + 2), 16);
		return bytes;
	}
	#parseFileRef(inner) {
		const separator = inner.indexOf(":");
		if (separator === -1) this.#error("Invalid file reference, expected 'bucket:/key'");
		return new FileRef(inner.slice(0, separator), inner.slice(separator + 1));
	}
	#parseInnerRecordId(inner) {
		const parser = new TextParser$1(inner, this.#opts);
		parser.#skipWs();
		const { name } = parser.#parseIdentRaw();
		if (parser.#peek() !== ":") parser.#error("Expected a record id");
		const record$1 = parser.#parseRecordIdOrRange(name);
		parser.#skipWs();
		if (!parser.#eof()) parser.#error("Unexpected trailing input in record id literal");
		return record$1;
	}
	#parseArray() {
		this.#pos += 1;
		const result = [];
		this.#skipWs();
		if (this.#peek() === "]") {
			this.#pos += 1;
			return result;
		}
		while (true) {
			result.push(this.#parseValue());
			this.#skipWs();
			const char = this.#peek();
			if (char === ",") {
				this.#pos += 1;
				this.#skipWs();
				if (this.#peek() === "]") {
					this.#pos += 1;
					break;
				}
				continue;
			}
			if (char === "]") {
				this.#pos += 1;
				break;
			}
			this.#error("Expected ',' or ']' in array");
		}
		return result;
	}
	#parseObjectOrSet() {
		this.#pos += 1;
		this.#skipWs();
		if (this.#peek() === "}") {
			this.#pos += 1;
			return {};
		}
		const mark = this.#pos;
		const key = this.#tryParseObjectKey();
		if (key !== null) {
			this.#skipWs();
			if (this.#peek() === ":") {
				this.#pos += 1;
				return this.#parseObjectRest(key);
			}
		}
		this.#pos = mark;
		return this.#parseSet();
	}
	#tryParseObjectKey() {
		const char = this.#peek();
		if (char === void 0) return null;
		if (char === "\"" || char === "'") return this.#readQuoted(char);
		const code = char.charCodeAt(0);
		if (this.#isIdentStart(code)) return this.#parseIdentRaw().name;
		if (char === "`" || char === ANGLE_OPEN) return this.#parseIdentRaw().name;
		if (this.#isDigit(code)) {
			const start = this.#pos;
			while (!this.#eof() && this.#isDigit(this.#src.charCodeAt(this.#pos))) this.#pos += 1;
			return this.#src.slice(start, this.#pos);
		}
		return null;
	}
	#parseObjectRest(firstKey) {
		const result = {};
		result[firstKey] = this.#parseValue();
		while (true) {
			this.#skipWs();
			const char = this.#peek();
			if (char === "}") {
				this.#pos += 1;
				break;
			}
			if (char !== ",") this.#error("Expected ',' or '}' in object");
			this.#pos += 1;
			this.#skipWs();
			if (this.#peek() === "}") {
				this.#pos += 1;
				break;
			}
			const key = this.#tryParseObjectKey();
			if (key === null) this.#error("Expected an object key");
			this.#skipWs();
			if (this.#peek() !== ":") this.#error("Expected ':' after object key");
			this.#pos += 1;
			result[key] = this.#parseValue();
		}
		return result;
	}
	#parseSet() {
		const result = /* @__PURE__ */ new Set();
		while (true) {
			result.add(this.#parseValue());
			this.#skipWs();
			const char = this.#peek();
			if (char === ",") {
				this.#pos += 1;
				this.#skipWs();
				if (this.#peek() === "}") {
					this.#pos += 1;
					break;
				}
				continue;
			}
			if (char === "}") {
				this.#pos += 1;
				break;
			}
			this.#error("Expected ',' or '}' in set");
		}
		return result;
	}
	#parseGeometryOrGroup() {
		this.#pos += 1;
		this.#skipWs();
		const mark = this.#pos;
		const point$1 = this.#tryParsePoint();
		if (point$1 !== null) return point$1;
		this.#pos = mark;
		const value = this.#parseValue();
		this.#skipWs();
		if (this.#peek() !== ")") this.#error("Expected ')'");
		this.#pos += 1;
		return value;
	}
	#tryParsePoint() {
		const char = this.#peek();
		if (char === void 0) return null;
		const code = char.charCodeAt(0);
		if (!(this.#isDigit(code) || char === "+" || char === "-")) return null;
		try {
			const x = this.#parseNumberLike();
			if (!this.#isNumeric(x)) return null;
			this.#skipWs();
			if (this.#peek() !== ",") return null;
			this.#pos += 1;
			this.#skipWs();
			const y = this.#parseNumberLike();
			if (!this.#isNumeric(y)) return null;
			this.#skipWs();
			if (this.#peek() !== ")") return null;
			this.#pos += 1;
			return new GeometryPoint([this.#toCoordinate(x), this.#toCoordinate(y)]);
		} catch {
			return null;
		}
	}
	#isNumeric(value) {
		return typeof value === "number" || typeof value === "bigint" || value instanceof Decimal;
	}
	#toCoordinate(value) {
		if (typeof value === "bigint") return Number(value);
		return value;
	}
};
/**
* A codec for encoding and decoding SurrealQL values using the SQON text format.
*
* Encoding produces a SurrealQL value string; decoding parses a single
* SurrealQL value back into native JavaScript values and SQON `Value`
* derivatives, matching the output of the CBOR and JSON codecs.
*/
var TextCodec = class TextCodec$1 {
	/**
	* The default TextCodec instance.
	*/
	static DEFAULT = new TextCodec$1({});
	#options;
	constructor(options = {}) {
		this.#options = options;
	}
	/**
	* Encode a value into its SurrealQL text representation.
	*/
	encode(data) {
		return toSurqlString(data);
	}
	/**
	* Decode a SurrealQL value string into value instances.
	*/
	decode(data) {
		return new TextParser(data, this.#options).parse();
	}
	static #expect(input, options, expected, check) {
		const value = new TextParser(input, options).parse();
		if (!check(value)) throw new TextParseError(`Expected a ${expected} value`, 0);
		return value;
	}
	/** Parse any single SQON value. */
	static parseValue(input, options) {
		return new TextParser(input, options).parse();
	}
	/** Parse a string value. */
	static parseString(input, options) {
		return TextCodec$1.#expect(input, options, "string", (v) => typeof v === "string");
	}
	/** Parse a numeric value (`int` as `number`/`bigint`, `float` as `number`). */
	static parseNumber(input, options) {
		return TextCodec$1.#expect(input, options, "number", (v) => typeof v === "number" || typeof v === "bigint");
	}
	/** Parse a boolean value. */
	static parseBool(input, options) {
		return TextCodec$1.#expect(input, options, "boolean", (v) => typeof v === "boolean");
	}
	/** Parse a decimal value. */
	static parseDecimal(input, options) {
		return TextCodec$1.#expect(input, options, "decimal", (v) => v instanceof Decimal);
	}
	/** Parse a duration value. */
	static parseDuration(input, options) {
		return TextCodec$1.#expect(input, options, "duration", (v) => v instanceof Duration$1);
	}
	/** Parse a datetime value (a `Date` when `useNativeDates` is set). */
	static parseDatetime(input, options) {
		return TextCodec$1.#expect(input, options, "datetime", (v) => v instanceof DateTime || v instanceof Date);
	}
	/** Parse a UUID value. */
	static parseUuid(input, options) {
		return TextCodec$1.#expect(input, options, "uuid", (v) => v instanceof Uuid$1);
	}
	/** Parse a bytes value. */
	static parseBytes(input, options) {
		return TextCodec$1.#expect(input, options, "bytes", (v) => v instanceof Uint8Array);
	}
	/** Parse a file reference value. */
	static parseFile(input, options) {
		return TextCodec$1.#expect(input, options, "file", (v) => v instanceof FileRef);
	}
	/** Parse a table value. */
	static parseTable(input, options) {
		return TextCodec$1.#expect(input, options, "table", (v) => v instanceof _Table);
	}
	/** Parse a record id value. */
	static parseRecordId(input, options) {
		return TextCodec$1.#expect(input, options, "record id", (v) => v instanceof _RecordId);
	}
	/** Parse a record id range value. */
	static parseRecordIdRange(input, options) {
		return TextCodec$1.#expect(input, options, "record id range", (v) => v instanceof _RecordIdRange);
	}
	/** Parse a range value. */
	static parseRange(input, options) {
		return TextCodec$1.#expect(input, options, "range", (v) => v instanceof Range);
	}
	/** Parse a geometry point value. */
	static parseGeometryPoint(input, options) {
		return TextCodec$1.#expect(input, options, "geometry point", (v) => v instanceof GeometryPoint);
	}
	/** Parse an array value. */
	static parseArray(input, options) {
		return TextCodec$1.#expect(input, options, "array", (v) => Array.isArray(v));
	}
	/** Parse a set value. */
	static parseSet(input, options) {
		return TextCodec$1.#expect(input, options, "set", (v) => v instanceof Set);
	}
	/** Parse a plain object value. */
	static parseObject(input, options) {
		return TextCodec$1.#expect(input, options, "object", (v) => typeof v === "object" && v !== null && !Array.isArray(v) && Object.getPrototypeOf(v) === Object.prototype);
	}
};

//#endregion
//#region src-ts/embedded/engine.ts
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
* The codec of the engines' wire, `cbor` as 2.2.2 sends it to them. The value classes are
* recognised across copies of `@surrealdb/sqon`, so a `RecordId` of the core is encoded as one.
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
	const open$1 = /* @__PURE__ */ new Map();
	const entryOf = (index) => {
		const found = open$1.get(index);
		if (found !== void 0) return found;
		const made = { batch: 0 };
		open$1.set(index, made);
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
				const entry$1 = entryOf(index);
				const rows = Array.isArray(frame.values) ? frame.values : [];
				const traces = frame.trace === void 0 ? [] : [frame.trace];
				return Stream.make({
					kind: "rows",
					statement: index,
					batch: entry$1.batch++,
					rows,
					traces
				});
			}
			case "value": {
				const entry$1 = entryOf(index);
				entry$1.value = frame.value;
				if (frame.trace !== void 0) entry$1.valueTrace = frame.trace;
				return Stream.empty;
			}
			case "finished": {
				const entry$1 = open$1.get(index);
				open$1.delete(index);
				const batch = entry$1?.batch ?? 0;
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
				const traces = [entry$1?.valueTrace, frame.trace].filter((trace) => trace !== void 0);
				return frame.single === true ? Stream.make({
					kind: "single",
					statement: index,
					batch,
					value: entry$1?.value,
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
	let open$1 = true;
	let calls = 0;
	let waiting = 0;
	const closing = yield* Deferred.make();
	yield* Effect.addFinalizer(() => Effect.andThen(Effect.sync(() => {
		open$1 = false;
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
		reason: open$1 ? "disconnected" : "closed"
	})));
	const unavailable = new SurrealConnectionUnavailableError({ reason: "closed" });
	/**
	* The bytes of a call, made only while the engine is open, and only when the check the
	* call carries lets it go: the engine is handed the call in this same turn, so this is
	* the moment it is written (decision 33). A call the check refuses is never handed over.
	*/
	const payloadOf = (call, recheck) => Effect.suspend(() => {
		if (!open$1) return Effect.fail(unavailable);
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
			if (!open$1) return Effect.fail(unavailable);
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
const layer = (open$1) => Layer.unwrap(Effect.suspend(() => {
	const left = running();
	return Effect.map(Effect.flatMap(open$1(left), (native) => shapesOf(native, left)), (shapes) => Layer.mergeAll(Layer.succeed(SurrealTransport, shapes.transport), Layer.succeed(Capability.Live, shapes.live), Layer.succeed(Capability.Sessions, shapes.sessions), Layer.succeed(Capability.Transactions, shapes.transactions), Layer.succeed(Capability.Streaming, shapes.streaming), Layer.succeed(Capability.Transfer, shapes.transfer)));
}));

//#endregion
//#region src-ts/index.ts
/** The address the addon opens. `memory` is its `mem://`. */
const endpointOf = (storage) => storage === "memory" ? "mem://" : storage;
const rejected = (cause) => new NativeRejection({ cause });
/** A streamed query of the addon. Each `next` is one frame; the addon holds no more than one. */
const framesOf = (stream) => ({
	next: Effect.tryPromise({
		try: () => stream.next(),
		catch: rejected
	}),
	close: Effect.ignore(Effect.tryPromise({
		try: () => stream.close(),
		catch: rejected
	}))
});
/** How long a close waits for the addon to close its storage, when it left no call running. */
const releaseLimit = Duration.seconds(5);
/**
* Opens the addon in the current scope, and frees it when the scope closes. A call the close
* ended still runs in the addon, which closes the storage only once it ends: the close does not
* wait for that (`release`).
*/
const open = (options, left) => Effect.gen(function* () {
	const failed = (cause) => new SurrealConnectError({
		attempts: 1,
		cause
	});
	const engine = yield* Effect.acquireRelease(Effect.tryPromise({
		try: () => SurrealNodeEngine.connect(endpointOf(options.storage), options.engine),
		catch: failed
	}), (opened) => release(left, Effect.tryPromise({
		try: () => opened.free(),
		catch: rejected
	}), releaseLimit));
	const receiver = yield* Effect.tryPromise({
		try: () => engine.notifications(),
		catch: failed
	});
	const native = {
		version: SurrealNodeEngine.version(),
		execute: (payload) => Effect.tryPromise({
			try: () => engine.execute(payload),
			catch: rejected
		}),
		queryStream: (payload) => Effect.map(Effect.tryPromise({
			try: () => engine.queryStream(payload),
			catch: rejected
		}), framesOf),
		notification: Effect.tryPromise({
			try: () => receiver.recv(),
			catch: rejected
		}),
		import: (text) => Effect.tryPromise({
			try: () => engine.import(text),
			catch: rejected
		}),
		export: (options$1) => Effect.tryPromise({
			try: () => engine.export(options$1),
			catch: rejected
		})
	};
	return native;
});
const NodeEngine = Object.freeze({
	layer: (options) => layer((left) => open(options, left)),
	version: Effect.sync(() => SurrealNodeEngine.version())
});

//#endregion
export { NodeEngine };