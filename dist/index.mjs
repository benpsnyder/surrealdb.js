import * as Effect from "effect/Effect";
import * as Data from "effect/Data";
import * as Context from "effect/Context";
import * as Exit from "effect/Exit";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";
import * as Redacted from "effect/Redacted";
import * as Layer from "effect/Layer";
import * as Clock from "effect/Clock";
import * as Deferred from "effect/Deferred";
import * as Duration$1 from "effect/Duration";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as FiberHandle from "effect/FiberHandle";
import * as Schedule from "effect/Schedule";
import * as Queue from "effect/Queue";
import * as Cause from "effect/Cause";
import * as Random from "effect/Random";
import * as Scope from "effect/Scope";

//#region rolldown:runtime
var __defProp = Object.defineProperty;
var __export = (target, all) => {
	for (var name in all) __defProp(target, name, {
		get: all[name],
		enumerable: true
	});
};

//#endregion
//#region ../sqon/dist/sqon.mjs
var sqon_exports = {};
__export(sqon_exports, {
	BLOCK_THRESHOLD: () => BLOCK_THRESHOLD,
	BigDecimal: () => BigDecimal,
	BlockReader: () => BlockReader,
	BoundExcluded: () => BoundExcluded,
	BoundIncluded: () => BoundIncluded,
	ByteReader: () => ByteReader,
	CborCodec: () => CborCodec,
	Columns: () => Columns,
	DateTime: () => DateTime,
	Decimal: () => Decimal,
	Duration: () => Duration,
	F16: () => F16,
	F32: () => F32,
	FileRef: () => FileRef,
	FlatBufferCodec: () => FlatBufferCodec,
	Float: () => Float,
	Future: () => Future,
	Geometry: () => Geometry,
	GeometryCollection: () => GeometryCollection,
	GeometryLine: () => GeometryLine,
	GeometryMultiLine: () => GeometryMultiLine,
	GeometryMultiPoint: () => GeometryMultiPoint,
	GeometryMultiPolygon: () => GeometryMultiPolygon,
	GeometryPoint: () => GeometryPoint,
	GeometryPolygon: () => GeometryPolygon,
	I16: () => I16,
	I32: () => I32,
	I8: () => I8,
	Interval: () => Interval,
	InvalidDateError: () => InvalidDateError,
	InvalidDecimalError: () => InvalidDecimalError,
	InvalidDurationError: () => InvalidDurationError,
	InvalidNumberError: () => InvalidNumberError,
	InvalidRecordIdError: () => InvalidRecordIdError,
	InvalidRegexError: () => InvalidRegexError,
	InvalidTableError: () => InvalidTableError,
	JsonCodec: () => JsonCodec,
	Kind: () => Kind,
	MAX_COLUMNS: () => MAX_COLUMNS,
	MAX_DEPTH: () => MAX_DEPTH,
	MAX_FIXED: () => MAX_FIXED,
	MAX_SHAPES: () => MAX_SHAPES,
	MAY_BE_ABSENT: () => MAY_BE_ABSENT,
	MAY_BE_NULL: () => MAY_BE_NULL,
	NO_SLOT: () => NO_SLOT,
	PlainDate: () => PlainDate,
	PlainTime: () => PlainTime,
	Range: () => Range,
	RecordId: () => _RecordId,
	RecordIdRange: () => _RecordIdRange,
	Regex: () => Regex,
	SHAPED_TAG: () => SHAPED_TAG,
	SHAPED_VERSION: () => VERSION,
	Shape: () => Shape,
	ShapedBlock: () => ShapedBlock,
	ShapedCodec: () => ShapedCodec,
	ShapedFrameError: () => ShapedFrameError,
	SizedNumber: () => SizedNumber,
	Slices: () => Slices,
	SqonError: () => SqonError,
	StringRecordId: () => StringRecordId,
	Table: () => _Table,
	TextCodec: () => TextCodec,
	TextParseError: () => TextParseError,
	Timestamp: () => Timestamp,
	U16: () => U16,
	U32: () => U32,
	U64: () => U64,
	U8: () => U8,
	UnsupportedValueError: () => UnsupportedValueError,
	Uuid: () => Uuid,
	Value: () => Value,
	WireValueError: () => WireValueError,
	decodeRow: () => decodeRow,
	deriveShape: () => deriveShape,
	equals: () => equals,
	escapeIdPart: () => escapeIdPart,
	escapeIdent: () => escapeIdent,
	escapeNumber: () => escapeNumber,
	escapeRangeBound: () => escapeRangeBound,
	jsonOnlyWireRejections: () => jsonOnlyWireRejections,
	jsonify: () => jsonify,
	kindOf: () => kindOf,
	toSurqlString: () => toSurqlString,
	toSurrealqlString: () => toSurqlString,
	wireRejections: () => wireRejections,
	writeBlock: () => writeBlock,
	writeRow: () => writeRow
});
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
/**
* The rules of the strict wire check, one name for each kind of value the wire cannot carry.
* The list is the one source: the type, the messages and the tests are all read from it.
*/
const wireRejections = [
	"map",
	"instance",
	"symbol",
	"function",
	"symbol-key",
	"cycle",
	"lone-surrogate",
	"out-of-range",
	"non-finite"
];
/**
* The rules that only the JSON codec has: CBOR carries these values, and JSON text has no form
* for them. Every other rule holds for every codec.
*/
const jsonOnlyWireRejections = ["non-finite"];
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
	chunk(gap$1) {
		this._chunks.push([this._byte.subarray(0, this._pos), gap$1]), this._buf = new ArrayBuffer(this.byteLength), this._view = new DataView(this._buf), this._byte = new Uint8Array(this._buf), this._pos = 0;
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
		for (let [buf, gap$1] of data.chunks) this.writeUint8Array(buf), this.chunk(gap$1);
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
		for (let [buffer, gap$1] of this.chunks) {
			let hasValue = map.has(gap$1) || gap$1.hasDefault();
			if (!partial && !hasValue) throw new CborFillMissing();
			if (writer.writeUint8Array(buffer), hasValue) {
				let data = map.get(gap$1) ?? gap$1.default;
				encode(data, {
					writer,
					replacer: this.replacer
				});
			} else writer.chunk(gap$1);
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
function encode(input, options = {}) {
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
const isWellFormed = typeof String.prototype.isWellFormed === "function" ? (text$3$1) => text$3$1.isWellFormed() : (text$3$1) => !LONE_SURROGATE.test(text$3$1);
/** Whether `value` is an object the encoder writes as a map of its own string keys */
function isPlain$2(value) {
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
			if (isPlain$2(value)) {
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
		else if (typeof shaped === "object" && shaped !== null && isPlain$2(shaped)) {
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
		if (value instanceof Duration) return createDuration(value.toString());
		if (value instanceof Uuid) return createUuid(value.toString());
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
		if (isDuration(obj)) return this.#decodeValue(new Duration(obj.$duration));
		if (isUuid(obj)) return this.#decodeValue(new Uuid(obj.$uuid));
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
const INSPECT$1 = Symbol.for("nodejs.util.inspect.custom");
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
const RESET$1 = "\x1B[0m";
/**
* Wrap `text` in `colour` when the options ask for colours.
*/
function paint(text$3$1, colour, options) {
	return options?.colors ? `${colour}${text$3$1}${RESET$1}` : text$3$1;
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
			const text$3$1 = typeof input === "number" ? String(input) : input;
			const parts = DECIMAL_TEXT.exec(text$3$1);
			if (!parts) throw new InvalidDecimalError(`Invalid decimal: ${JSON.stringify(text$3$1)}`);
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
	[INSPECT$1](_depth, options) {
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
		const raw$1 = (intPart + fracPart).replace(/^0+/, "");
		const firstSig = raw$1.search(/[1-9]/);
		if (firstSig === -1) return "0e0";
		let exponent;
		if (intPart !== "0") exponent = intPart.length - 1;
		else {
			let leading = 0;
			while (leading < fracPart.length && fracPart.charCodeAt(leading) === 48) leading++;
			exponent = -leading - 1;
		}
		let end = raw$1.length;
		while (end > 0 && raw$1.charCodeAt(end - 1) === 48) end--;
		const digits = raw$1.slice(0, end);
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
		const raw$1 = intPart + fracPart;
		let start = 0;
		while (start < raw$1.length && raw$1.charCodeAt(start) === 48) start++;
		const digits = raw$1.slice(start) || "0";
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
const NUMBER$1 = /^-?\d+(\.\d+)?([eE][+-]?\d+)?$/;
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
			const text$3$1 = input.trim();
			if (!NUMBER$1.test(text$3$1)) throw new InvalidDecimalError(`Invalid bigdecimal: ${JSON.stringify(input)}`);
			this.#text = /e/i.test(text$3$1) ? new Decimal(text$3$1).toString() : text$3$1;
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
	const floorDiv = (n, d$1) => n % d$1 < 0n ? n / d$1 - 1n : n / d$1;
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
function parseDate(text$3$1) {
	const match = /^([+-]?\d{4,})-(\d{2})-(\d{2})$/.exec(text$3$1.trim());
	if (!match) throw new InvalidDateError(`Invalid date: ${JSON.stringify(text$3$1)}`);
	const year = Number(match[1]);
	const month = Number(match[2]);
	const day = Number(match[3]);
	const days = daysFromCivil(year, month, day);
	const [y, m, d$1] = civilFromDays(days);
	if (y !== year || m !== month || d$1 !== day) throw new InvalidDateError(`Invalid date: ${JSON.stringify(text$3$1)}`);
	if (days < MIN_DAYS || days > MAX_DAYS) throw new InvalidDateError(`Date out of range: ${JSON.stringify(text$3$1)}`);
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
function parseDateTime(text$3$1) {
	const match = DATETIME_TEXT.exec(text$3$1);
	if (!match) return void 0;
	const [, sign, digits, mm, dd, hh, mi, ss, fraction, utc, offsetSign, oh, om] = match;
	const year = sign === "-" ? -Number(digits) : Number(digits);
	const month = Number(mm);
	const day = Number(dd);
	if (month < 1 || month > 12 || day < 1 || day > 31) return void 0;
	const days = daysFromCivil(year, month, day);
	const [y, m, d$1] = civilFromDays(days);
	if (y !== year || m !== month || d$1 !== day) return void 0;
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
function parseTime(text$3$1) {
	const invalid = () => new InvalidDateError(`Invalid time: ${JSON.stringify(text$3$1)}`);
	const match = /^(\d{1,2}):(\d{1,2})(?::(\d{1,2})(?:\.(\d{1,9}))?)?$/.exec(text$3$1.trim());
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
var Duration = class Duration$2 extends Value {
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
			const s$1 = typeof input[0] === "bigint" ? input[0] : BigInt(Math.floor(input[0] ?? 0));
			const ns = typeof input[1] === "bigint" ? input[1] : BigInt(Math.floor(input[1] ?? 0));
			[this._seconds, this._nanoseconds] = Duration$2.#unsigned(s$1, ns);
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
	[INSPECT$1](_depth, options) {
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
	static seconds(s$1) {
		const n = typeof s$1 === "bigint" ? s$1 : BigInt(Math.floor(s$1));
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
	static days(d$1) {
		const n = typeof d$1 === "bigint" ? d$1 : BigInt(Math.floor(d$1));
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
			const [s$1, ns] = DateTime$1.parseString(input);
			[this._seconds, this._nanoseconds] = split(s$1, ns);
		} else if (typeof input === "number") [this._seconds, this._nanoseconds] = split(BigInt(Math.floor(input)), 0n);
		else if (typeof input === "bigint") [this._seconds, this._nanoseconds] = split(input, 0n);
		else {
			const s$1 = typeof input[0] === "bigint" ? input[0] : BigInt(Math.floor(input[0] ?? 0));
			const ns = typeof input[1] === "bigint" ? input[1] : BigInt(Math.floor(input[1] ?? 0));
			[this._seconds, this._nanoseconds] = split(s$1, ns);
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
	[INSPECT$1](_depth, options) {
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
		const s$1 = this._seconds;
		const isoString = s$1 >= -DATE_SECONDS_LIMIT && s$1 <= DATE_SECONDS_LIMIT ? (/* @__PURE__ */ new Date(Number(s$1) * 1e3)).toISOString() : formatIsoSeconds(s$1);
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
		return Duration.nanoseconds(diff);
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
	static fromEpochSeconds(s$1) {
		const n = typeof s$1 === "bigint" ? s$1 : BigInt(Math.floor(s$1));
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
	[INSPECT$1](_depth, options) {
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
const FLOAT = Symbol.for("surrealdb.Float");
/**
* A SurrealDB float even when its value is integral. Unlike F16 and F32 this does not
* narrow the input or request a sized number. JSON.stringify retains only the number.
*/
var Float = class Float$1 extends Value {
	static [Symbol.hasInstance] = function(value) {
		if (typeof value !== "object" || value === null || !hasSymbol(value, FLOAT)) return false;
		if (this !== Float$1) return #value in value && Function.prototype[Symbol.hasInstance].call(this, value);
		if (#value in value) return true;
		const prototype = Object.getPrototypeOf(value);
		if (prototype === null || prototype === Object.prototype) return false;
		try {
			return "value" in value && typeof value.value === "number" && "equals" in value && typeof value.equals === "function" && "toJSON" in value && typeof value.toJSON === "function";
		} catch {
			return false;
		}
	};
	#value;
	constructor(value) {
		super();
		if (typeof value !== "number") throw new InvalidNumberError("A float needs a number");
		this.#value = value;
		markSymbol(this, FLOAT);
	}
	get value() {
		return this.#value;
	}
	equals(other) {
		return other instanceof Float$1 && Object.is(this.value, other.value);
	}
	valueOf() {
		return this.value;
	}
	toJSON() {
		return this.value;
	}
	toString() {
		return Object.is(this.value, -0) ? "-0" : String(this.value);
	}
};
/** Text and plain JSON would otherwise discard the copied symbols or call a missing method. */
function checkFloat(value) {
	if (hasSymbol(value, FLOAT) && !(value instanceof Float)) throw new InvalidNumberError("A copied Float marker has no float value");
}
/** Fixed columns must use the same number as CBOR, even when a subclass overrides valueOf. */
function floatValue(input) {
	const value = input instanceof Float ? input.value : input;
	if (typeof value !== "number") throw new InvalidNumberError("A float needs a number");
	return value;
}
/** JS sets turn -0 into +0, so preserve its sign along with the other integral floats. */
function readFloat(value, visit) {
	if (!Number.isInteger(value)) return value;
	const decoded = new Float(value);
	return visit ? visit(decoded) : decoded;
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
	[INSPECT$1](_depth, options) {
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
	[INSPECT$1](_depth, options) {
		const depth = options.depth ?? 0;
		const text$3$1 = depth < 2 ? `Line(${plural(this.line.length, "point", "pts")})` : formatArray(options, {
			items: this.line,
			formatter: fmtPoint,
			...options.compact ? { chunking: chunkFour } : {},
			prefix: "Line[",
			separator: " → ",
			suffix: "]"
		});
		return paint(text$3$1, Colour.yellow, options);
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
	[INSPECT$1](_depth, options, inspect) {
		const depth = options.depth ?? 0;
		const text$3$1 = depth < 2 ? `Polygon(${plural(this.polygon.length, "ring")})` : formatArray(options, {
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
		return paint(text$3$1, Colour.yellow, options);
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
	[INSPECT$1](_depth, options) {
		const depth = options.depth ?? 0;
		const text$3$1 = depth < 2 ? `MultiPoint(${plural(this.points.length, "point")})` : formatArray(options, {
			items: this.points,
			formatter: fmtPoint,
			prefix: "MultiPoint[",
			separator: ", ",
			suffix: "]"
		});
		return paint(text$3$1, Colour.yellow, options);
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
	[INSPECT$1](_depth, options, inspect) {
		const depth = options.depth ?? 0;
		const text$3$1 = depth < 2 ? `MultiLine(${plural(this.lines.length, "line")})` : formatArray(options, {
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
		return paint(text$3$1, Colour.yellow, options);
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
	[INSPECT$1](_depth, options, inspect) {
		const depth = options.depth ?? 0;
		const text$3$1 = depth < 2 ? `MultiPolygon(${plural(this.polygons.length, "polygon")})` : formatArray(options, {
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
		return paint(text$3$1, Colour.yellow, options);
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
	[INSPECT$1](_depth, options, inspect) {
		const depth = options.depth ?? 0;
		const text$3$1 = depth < 2 ? `Collection(${plural(this.collection.length, "geometry", "geometries")})` : formatArray(options, {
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
		return paint(text$3$1, Colour.yellow, options);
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
			const text$3$1 = input.trim().toLowerCase();
			if (text$3$1 === "infinity" || text$3$1 === "+infinity") this.days = MAX_DAYS;
			else if (text$3$1 === "-infinity") this.days = MIN_DAYS;
			else if (text$3$1 === "epoch") this.days = 0;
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
	return write$1(input, toSurqlString);
}
/** The record key parser reads a nested native record as table:key, not as an r-string. */
function keyComponent(input) {
	return input instanceof _RecordId ? input.toString() : write$1(input, keyComponent);
}
function write$1(input, component) {
	if (typeof input === "string") return `s${JSON.stringify(input)}`;
	if (input === null) return "NULL";
	if (input === void 0) return "NONE";
	if (typeof input === "object") {
		checkFloat(input);
		if (input instanceof Uuid) return `u${JSON.stringify(input.toString())}`;
		if (input instanceof Date || input instanceof DateTime) return `d${JSON.stringify(input.toISOString())}`;
		if (input instanceof _RecordId) {
			const key = input.id;
			const text$3$1 = input.toString();
			return Array.isArray(key) || isPlainObject$1(key) ? text$3$1 : `r${JSON.stringify(text$3$1)}`;
		}
		if (input instanceof StringRecordId) return `r${JSON.stringify(input.toString())}`;
		if (input instanceof FileRef) return `f${JSON.stringify(input.toString())}`;
		if (input instanceof Geometry) return toSurqlString(input.toJSON());
		if (input instanceof Float) {
			const value = floatValue(input);
			if (Object.is(value, -0)) return "-0f";
			return Number.isFinite(value) ? `${value}f` : String(value);
		}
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
		if (input instanceof Duration || input instanceof Future || input instanceof Range || input instanceof _Table) return input.toString();
		switch (Object.getPrototypeOf(input)) {
			case null:
			case Object.prototype: {
				let output = "{ ";
				const entries = Object.entries(input);
				for (const [i, [k, v]] of entries.entries()) {
					output += `${JSON.stringify(k)}: ${component(v)}`;
					if (i < entries.length - 1) output += ", ";
				}
				output += " }";
				return output;
			}
			case Map.prototype: {
				let output = "{ ";
				const entries = Array.from(input.entries());
				for (const [i, [k, v]] of entries.entries()) {
					output += `${JSON.stringify(k)}: ${component(v)}`;
					if (i < entries.length - 1) output += ", ";
				}
				output += " }";
				return output;
			}
			case Array.prototype: {
				const array$1 = input.map(component);
				return `[ ${array$1.join(", ")} ]`;
			}
			case Set.prototype: {
				const set = [...input].map(component);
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
	const text$3$1 = toSurqlString(bound.value);
	return hasSymbol(bound.value, RANGE_SYMBOL) ? `(${text$3$1})` : text$3$1;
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
	[INSPECT$1](_depth, options) {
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
	[INSPECT$1](_depth, options) {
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
	[INSPECT$1](_depth, options) {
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
	[INSPECT$1](_depth, options) {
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
function isKind$1(instance, kind) {
	return hasSymbol(instance, SIZED_NUMBER_SYMBOL) && instance.kind === kind;
}
/** A SurrealDB `i8`: an integer from -128 to 127. */
var I8 = class extends SizedNumber {
	static [Symbol.hasInstance](instance) {
		return isKind$1(instance, "i8");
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
		return isKind$1(instance, "u8");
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
		return isKind$1(instance, "i16");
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
		return isKind$1(instance, "u16");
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
		return isKind$1(instance, "i32");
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
		return isKind$1(instance, "u32");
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
		return isKind$1(instance, "u64");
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
		return isKind$1(instance, "f16");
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
		return isKind$1(instance, "f32");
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
	[INSPECT$1](_depth, options) {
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
		const text$3$1 = input.trim();
		const lower = text$3$1.toLowerCase();
		if (lower === "infinity" || lower === "+infinity") return [MAX_SECONDS, MAX_NANOS];
		if (lower === "-infinity") return [MIN_SECONDS, 0];
		if (lower === "epoch") return [0, 0];
		const at = text$3$1.search(/[T ]/);
		if (at < 0) throw new InvalidDateError(`Invalid timestamp: ${JSON.stringify(input)}`);
		const days = parseDate(text$3$1.slice(0, at));
		const nanos = parseTime(text$3$1.slice(at + 1));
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
* Copyright 2021-2026 LiosK
*
* @license Apache-2.0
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
		let text$3$1 = "";
		for (let i = 0; i < this.bytes.length; i++) {
			text$3$1 += DIGITS.charAt(this.bytes[i] >>> 4);
			text$3$1 += DIGITS.charAt(this.bytes[i] & 15);
			if (i === 3 || i === 5 || i === 7 || i === 9) text$3$1 += "-";
		}
		return text$3$1;
	}
	/**
	* @returns The 32-digit hexadecimal representation without hyphens
	* (`0189dcd553117d408db09496a2eef37b`).
	*/
	toHex() {
		let text$3$1 = "";
		for (let i = 0; i < this.bytes.length; i++) {
			text$3$1 += DIGITS.charAt(this.bytes[i] >>> 4);
			text$3$1 += DIGITS.charAt(this.bytes[i] & 15);
		}
		return text$3$1;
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
		else if (n <= 7) return this.isNil() ? "NIL" : "VAR_0";
		else if (n <= 11) return "VAR_10";
		else if (n <= 13) return "VAR_110";
		else if (n <= 15) return this.isMax() ? "MAX" : "VAR_RESERVED";
		else throw new Error("unreachable");
	}
	/**
	* Returns the version field value of the UUID or `undefined` if the UUID does
	* not have the variant field value of `0b10`.
	*/
	getVersion() {
		return this.getVariant() === "VAR_10" ? this.bytes[6] >>> 4 : void 0;
	}
	/** Returns `true` if `this` is the Nil UUID. */
	isNil() {
		return this.bytes.every((e) => e === 0);
	}
	/** Returns `true` if `this` is the Max UUID. */
	isMax() {
		return this.bytes.every((e) => e === 255);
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
		/**
		* Biased by one to distinguish zero (uninitialized) and zero (UNIX epoch).
		*/
		this.timestampBiased = 0;
		this.counter = 0;
		this.rollbackAllowance = 1e4;
		this.random = randomNumberGenerator !== null && randomNumberGenerator !== void 0 ? randomNumberGenerator : getDefaultRandom();
	}
	/**
	* Sets the `rollbackAllowance` parameter of the generator.
	*
	* The `rollbackAllowance` parameter specifies the amount of `unixTsMs`
	* rollback that is considered significant. The default value is `10_000`
	* (milliseconds). See the {@link generate} or {@link generateOrAbort}
	* documentation for the treatment of the significant rollback.
	*
	*/
	setRollbackAllowance(rollbackAllowance) {
		if (rollbackAllowance < 0 || rollbackAllowance > 0xffffffffffff) throw new RangeError("`rollbackAllowance` out of reasonable range");
		this.rollbackAllowance = rollbackAllowance;
	}
	/**
	* Generates a new UUIDv7 object from the current timestamp, or resets the
	* generator upon significant timestamp rollback.
	*
	* This method returns a monotonically increasing UUID by reusing the previous
	* timestamp even if the up-to-date timestamp is smaller than the immediately
	* preceding UUID's. However, when such a clock rollback is considered
	* significant (by default, more than ten seconds), this method resets the
	* generator and returns a new UUID based on the given timestamp, breaking the
	* increasing order of UUIDs.
	*
	* See {@link generateOrAbort} for the other mode of generation and
	* {@link generateOrResetWithTs} for the variant accepting a custom timestamp.
	*/
	generate() {
		return this.generateOrResetWithTs(Date.now());
	}
	/**
	* Generates a new UUIDv7 object from the current timestamp, or returns
	* `undefined` upon significant timestamp rollback.
	*
	* This method returns a monotonically increasing UUID by reusing the previous
	* timestamp even if the up-to-date timestamp is smaller than the immediately
	* preceding UUID's. However, when such a clock rollback is considered
	* significant (by default, more than ten seconds), this method aborts and
	* returns `undefined` immediately.
	*
	* See {@link generate} for the other mode of generation and
	* {@link generateOrAbortWithTs} for the variant accepting a custom timestamp.
	*/
	generateOrAbort() {
		return this.generateOrAbortWithTs(Date.now());
	}
	/**
	* Generates a new UUIDv7 object from the `unixTsMs` passed, or resets the
	* generator upon significant timestamp rollback.
	*
	* This method is equivalent to {@link generate} except that it takes a custom
	* timestamp.
	*
	* @throws RangeError if `unixTsMs` is not a 48-bit unsigned integer.
	*/
	generateOrResetWithTs(unixTsMs) {
		let value = this.generateOrAbortWithTs(unixTsMs);
		if (value === void 0) {
			this.timestampBiased = 0;
			value = this.generateOrAbortWithTs(unixTsMs);
		}
		return value;
	}
	/**
	* Generates a new UUIDv7 object from the `unixTsMs` passed, or returns
	* `undefined` upon significant timestamp rollback.
	*
	* This method is equivalent to {@link generateOrAbort} except that it takes a
	* custom timestamp.
	*
	* @throws RangeError if `unixTsMs` is not a 48-bit unsigned integer.
	*/
	generateOrAbortWithTs(unixTsMs) {
		const MAX_COUNTER = 4398046511103;
		if (!Number.isInteger(unixTsMs) || unixTsMs < 0 || unixTsMs > 0xffffffffffff) throw new RangeError("`unixTsMs` must be a 48-bit unsigned integer");
		unixTsMs++;
		if (unixTsMs > this.timestampBiased) {
			this.timestampBiased = unixTsMs;
			this.resetCounter();
		} else if (unixTsMs + this.rollbackAllowance >= this.timestampBiased) {
			this.counter++;
			if (this.counter > MAX_COUNTER) {
				this.timestampBiased++;
				this.resetCounter();
			}
		} else return void 0;
		return UUID.fromFieldsV7(this.timestampBiased - 1, Math.trunc(this.counter / 2 ** 30), this.counter & 2 ** 30 - 1, this.random.nextUint32());
	}
	/**
	* Generates a new UUIDv7 object from the `unixTsMs` passed, or resets the
	* generator upon significant timestamp rollback.
	*
	* This method is a deprecated version of {@link generateOrResetWithTs} that
	* accepts the `rollbackAllowance` parameter as an argument, rather than using
	* the generator-level parameter.
	*
	* @param rollbackAllowance - The amount of `unixTsMs` rollback that is
	* considered significant. A suggested value is `10_000` (milliseconds).
	* @throws RangeError if `unixTsMs` is not a 48-bit unsigned integer.
	* @deprecated Since v1.2.0. Use {@link generateOrResetWithTs} instead.
	*/
	generateOrResetCore(unixTsMs, rollbackAllowance) {
		const origRollbackAllowance = this.rollbackAllowance;
		try {
			this.setRollbackAllowance(rollbackAllowance);
			return this.generateOrResetWithTs(unixTsMs);
		} catch (e) {
			throw e;
		} finally {
			this.rollbackAllowance = origRollbackAllowance;
		}
	}
	/**
	* Generates a new UUIDv7 object from the `unixTsMs` passed, or returns
	* `undefined` upon significant timestamp rollback.
	*
	* This method is a deprecated version of {@link generateOrAbortWithTs} that
	* accepts the `rollbackAllowance` parameter as an argument, rather than using
	* the generator-level parameter.
	*
	* @param rollbackAllowance - The amount of `unixTsMs` rollback that is
	* considered significant. A suggested value is `10_000` (milliseconds).
	* @throws RangeError if `unixTsMs` is not a 48-bit unsigned integer.
	* @deprecated Since v1.2.0. Use {@link generateOrAbortWithTs} instead.
	*/
	generateOrAbortCore(unixTsMs, rollbackAllowance) {
		const origRollbackAllowance = this.rollbackAllowance;
		try {
			this.setRollbackAllowance(rollbackAllowance);
			return this.generateOrAbortWithTs(unixTsMs);
		} catch (e) {
			throw e;
		} finally {
			this.rollbackAllowance = origRollbackAllowance;
		}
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
var Uuid = class Uuid$1 extends Value {
	static [Symbol.hasInstance](instance) {
		return hasSymbol(instance, UUID_SYMBOL);
	}
	_inner;
	constructor(uuid) {
		super();
		if (uuid instanceof ArrayBuffer || isSharedArrayBuffer(uuid)) this._inner = UUID.ofInner(new Uint8Array(uuid));
		else if (uuid instanceof Uint8Array) this._inner = UUID.ofInner(uuid);
		else if (uuid instanceof Uuid$1) this._inner = uuid._inner;
		else if (uuid instanceof UUID) this._inner = uuid;
		else this._inner = UUID.parse(uuid);
		markSymbol(this, UUID_SYMBOL);
	}
	equals(other) {
		if (!(other instanceof Uuid$1)) return false;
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
	[INSPECT$1](_depth, options) {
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
		return new Uuid$1(uuidv4obj());
	}
	/**
	* Generate a new UUID v7
	*/
	static v7() {
		return new Uuid$1(uuidv7obj());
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
	if (v instanceof Uuid) return true;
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
* A key that 2.x servers misread inside `r"…"`: one lower-case `d`, `s`, `u` or `r`, alone or
* after a run of digits and underscores that begins with a digit. SurrealDB 2.2.7, 2.3.7 and
* 2.7.0 lex the text of `r"t:1d"` with the rest of the query, and take the letter and the closing
* quote for the prefix of a datetime, a string, a UUID or a record id: `r"t:d"` and `r"t:1d"` are
* refused, and `r"t:1s"` reads as `t:1`. `toSurqlString` writes a record id as `r"…"`, so such a
* key stays delimited. Bare, outside a string, every supported version reads it as the string key.
*/
const MISREAD_IN_R_STRING = /^(?:[0-9][0-9_]*)?[dsur]$/;
/**
* Escape a string record id key, the part after the `:`.
*
* A key follows the server's `EscapeRidKey` rule, which is looser than the table name rule in
* {@link escapeIdent}. A key may start with a digit or be a reserved keyword: the server reads
* `t:8pkgf59qqokxbqjtured`, `t:1e10` and `t:select` as string keys, and shows them bare. About a
* quarter of the ids the server generates start with a digit.
*
* A key is delimited only when it is empty, has a character outside `[A-Za-z0-9_]`, has only
* digits and underscores (`123` reads as a number), or is exactly `NaN` or `Infinity` (these read
* as float constants); and, beyond the server's rule, when it is one of the keys of
* {@link MISREAD_IN_R_STRING}, which 2.x servers misread inside `r"…"`.
*
* @param str - The key to escape
* @returns Optionally escaped key
*/
function escapeRidKey(str) {
	if (str === "" || str === "NaN" || str === "Infinity") return delimitIdent(str);
	let hasLetter = false;
	for (let i = 0; i < str.length; i++) {
		const code = str.charCodeAt(i);
		if (code > 64 && code < 91 || code > 96 && code < 123) hasLetter = true;
		else if (!(code > 47 && code < 58) && code !== 95) return delimitIdent(str);
	}
	return hasLetter && !MISREAD_IN_R_STRING.test(str) ? str : delimitIdent(str);
}
/**
* Escape a record id value part, by the server's rule for a record id key
*
* A string key follows the server's record id key rule, not the table name rule of
* {@link escapeIdent}, so `8pkgf59qqokxbqjtured` and `select` stay bare and `_1` is delimited.
*
* @param id The record id value part
* @returns The escaped record id value part
* @throws {InvalidRecordIdError} When the part is a number that cannot be a key
*/
function escapeIdPart(id) {
	return id instanceof Uuid ? `u"${id.toString()}"` : typeof id === "string" ? escapeRidKey(id) : typeof id === "bigint" || typeof id === "number" ? escapeNumber(id) : keyComponent(id);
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
/**
* Recursively convert any supported SurrealQL value into a serializable JSON representation.
*
* @param input The input value
* @returns JSON-safe representation
*/
function jsonify(input) {
	if (typeof input === "object") {
		if (input === null) return null;
		checkFloat(input);
		if (input instanceof Date || input instanceof Value) return input.toJSON();
		switch (Object.getPrototypeOf(input)) {
			case Object.prototype: {
				const entries = Object.entries(input);
				const mapped = entries.map(([k, v]) => [k, jsonify(v)]).filter(([_, v]) => v !== void 0);
				return Object.fromEntries(mapped);
			}
			case Map.prototype: {
				const entries = Array.from(input);
				const mapped = entries.map(([k, v]) => [k, jsonify(v)]).filter(([_, v]) => v !== void 0);
				return new Map(mapped);
			}
			case Array.prototype: return input.map(jsonify);
			case Set.prototype: return new Set([...input].map(jsonify));
		}
	}
	return input;
}
/** Where an integer past the signed 64-bit range may stand, as a u64 */
const Wide = {
	No: 0,
	Item: 1,
	First: 2
};
/** The tags whose content holds a u64, and where in it */
const WIDE_TAGS = new Map([[186, Wide.Item], [14, Wide.First]]);
/**
* The tags whose content is an array of integers, read where a float in it would read as the
* same number: a timestamp, `[seconds, nanoseconds]`, and an interval, `[months, days,
* microseconds]`, of cbor.2. The server refuses a float in either.
*/
const INTEGER_ARRAY_TAGS = new Set([190, 191]);
const VALUE_TAGS = new Set([
	8,
	49,
	50,
	51,
	56
]);
const I64_MAX$3 = 2n ** 63n - 1n;
const BREAK = 255;
/** UTF-8 that refuses a malformed sequence instead of replacing it with U+FFFD */
const UTF8$3 = new TextDecoder("utf-8", { fatal: true });
/** The one item `reader` holds, read by the protocol's rules */
function decodeStrict(reader$1, tags, floats) {
	const value = item(reader$1, tags, Wide.No, floats);
	if (!reader$1.atEnd) throw new UnsupportedValueError("CBOR bytes follow the item");
	return value;
}
function item(r$1, tags, wide$1, floats, parentTag) {
	const [major, info] = r$1.readMajor();
	switch (major) {
		case 0: {
			const value = r$1.readMajorLength(info);
			if (typeof value === "bigint" && value > I64_MAX$3 && wide$1 !== Wide.Item) throw new InvalidNumberError(`The integer ${value} is outside the signed 64-bit range, and is not a u64`);
			return value;
		}
		case 1: {
			const length = r$1.readMajorLength(info);
			if (typeof length === "bigint") {
				if (length > I64_MAX$3) throw new InvalidNumberError(`The integer ${-(length + 1n)} is outside the signed 64-bit range`);
				return -(length + 1n);
			}
			return -(length + 1);
		}
		case 2: {
			const bytes = info === 31 ? chunks(r$1, 2) : r$1.readBytes(Number(r$1.readMajorLength(info)));
			return new Uint8Array(bytes).buffer;
		}
		case 3: return info === 31 ? text$1(r$1) : decodeText(r$1.readBytes(Number(r$1.readMajorLength(info))));
		case 4: {
			const out = [];
			const integers = parentTag !== void 0 && INTEGER_ARRAY_TAGS.has(parentTag);
			const element = () => {
				if (parentTag === 8 && out.length === 1) {
					const head = r$1.peekUint8();
					if (head >= 249 && head <= 251) throw new InvalidNumberError("A record id key cannot be a float");
				}
				const value = item(r$1, tags, out.length === 0 && wide$1 === Wide.First ? Wide.Item : Wide.No, floats);
				if (integers && r$1.isFloat) throw new InvalidNumberError("A float where the CBOR tag holds integers");
				out.push(value);
			};
			if (info === 31) {
				while (r$1.peekUint8() !== BREAK) element();
				r$1.skip();
				return out;
			}
			const length = Number(r$1.readMajorLength(info));
			for (let i = 0; i < length; i++) element();
			return out;
		}
		case 5: {
			const out = {};
			if (info === 31) {
				while (r$1.peekUint8() !== BREAK) entry$1(r$1, tags, out, floats);
				r$1.skip();
				return out;
			}
			const length = Number(r$1.readMajorLength(info));
			for (let i = 0; i < length; i++) entry$1(r$1, tags, out, floats);
			return out;
		}
		case 6: {
			const tag = Number(r$1.readMajorLength(info));
			const read = tags[tag];
			if (read === void 0) throw new UnsupportedValueError(`CBOR tag ${tag} is not a tag of the protocol`);
			return read(item(r$1, tags, WIDE_TAGS.get(tag) ?? Wide.No, floats && VALUE_TAGS.has(tag) ? floats : void 0, tag));
		}
		case 7: {
			const value = simple(r$1, info);
			return floats && typeof value === "number" ? floats(value) : value;
		}
	}
	return major;
}
/** One key and its value, into `out` */
function entry$1(r$1, tags, out, floats) {
	const [major, info] = r$1.readMajor();
	if (major !== 3) throw new UnsupportedValueError(`A CBOR map key must be text, not major type ${major}`);
	const key = info === 31 ? text$1(r$1) : decodeText(r$1.readBytes(Number(r$1.readMajorLength(info))));
	if (Object.hasOwn(out, key)) throw new UnsupportedValueError(`The CBOR map repeats the key ${JSON.stringify(key)}`);
	const value = item(r$1, tags, Wide.No, floats);
	if (key === "__proto__") Object.defineProperty(out, key, {
		value,
		enumerable: true,
		writable: true,
		configurable: true
	});
	else out[key] = value;
}
/** A simple value or a float */
function simple(r$1, info) {
	switch (info) {
		case 20: return false;
		case 21: return true;
		case 22: return null;
		case 23: return void 0;
		case 25: return r$1.readFloat16();
		case 26: return r$1.readFloat32();
		case 27: return r$1.readFloat64();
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
function text$1(r$1) {
	return definite(r$1, 3).map(decodeText).join("");
}
/** An indefinite byte string, joined */
function chunks(r$1, major) {
	const parts = definite(r$1, major);
	const out = new Uint8Array(parts.reduce((length, part) => length + part.length, 0));
	let at = 0;
	for (const part of parts) {
		out.set(part, at);
		at += part.length;
	}
	return out;
}
/** The definite chunks of an indefinite string of `major`, up to its break */
function definite(r$1, major) {
	const parts = [];
	for (;;) {
		const [chunkMajor, info] = r$1.readMajor();
		if (chunkMajor === 7 && info === 31) return parts;
		if (chunkMajor !== major || info === 31) throw new UnsupportedValueError("An indefinite CBOR string holds a chunk of another kind");
		parts.push(r$1.readBytes(Number(r$1.readMajorLength(info))));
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
	#float;
	constructor(options) {
		this.#options = options;
		if (options.preserveIntegralFloats === true) this.#float = (value) => readFloat(value, options.valueDecodeVisitor);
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
		return this.guard(data, () => encode(data, {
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
		const reader$1 = new StrictReader(data);
		const outer = this.#reader;
		this.#reader = reader$1;
		try {
			return decodeStrict(reader$1, this.tagged, this.#float);
		} finally {
			this.#reader = outer;
		}
	}
	replacer = (input) => {
		const value = this.#encodeValue(input);
		if (typeof value === "bigint" && (value < I64_MIN$2 || value > I64_MAX$2)) throw new InvalidNumberError(`The integer ${value} is outside the signed 64-bit range of a SurrealDB int: send it as a Decimal, or as a U64 when it fits one`);
		if (typeof value === "number") {
			if (Object.is(value, -0)) return encodeFloat(-0);
			if (Number.isInteger(value) && (value > POW_2_53$1 || value < -POW_2_53$1)) {
				const buf = new Uint8Array(9);
				buf[0] = 251;
				new DataView(buf.buffer, buf.byteOffset, 9).setFloat64(1, value, false);
				return new Encoded(buf);
			}
			return strict(value);
		}
		if (value && hasSymbol(value, SIZED_NUMBER_SYMBOL)) return this.#encodeSized(value);
		if (value instanceof Float) return encodeFloat(floatValue(value));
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
		[TAG_SPEC_UUID]: (v) => this.#decodeValue(new Uuid(v)),
		[TAG_NONE]: (v) => {
			if (v !== null) throw new UnsupportedValueError("CBOR tag 6 (NONE) must hold null");
			return this.#decodeValue(void 0);
		},
		[TAG_STRING_DECIMAL]: (v) => this.#decodeValue(new Decimal(wireDecimal(v))),
		[TAG_CUSTOM_DURATION]: (v) => this.#decodeValue(new Duration(compactDuration(v))),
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
			if (v[1] instanceof Float || typeof v[1] === "number" && this.#reader?.isFloat) throw new InvalidNumberError("A record id key cannot be a float");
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
			if (Number(nanos) >= NANOS_PER_SECOND) throw new InvalidDateError(`A timestamp's nanoseconds must be below a billion`);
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
		[TAG_BIGDECIMAL]: (v) => {
			const text$3$1 = this.#v2Text(TAG_BIGDECIMAL, v);
			if (text$3$1.trim() !== text$3$1) throw new InvalidDecimalError(`Invalid bigdecimal: ${JSON.stringify(text$3$1)}`);
			return this.#decodeValue(new BigDecimal(text$3$1));
		},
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
		const reader$1 = this.#reader;
		const shaped = float ? reader$1?.isFloat : reader$1?.isInteger;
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
/**
* The constants of the shaped block format, version 1.
*
* A block is a CBOR tag 57 around a byte string. Its contents are a version byte and then a
* run of messages, each of which announces a shape or carries a batch of rows written in a
* shape announced earlier. The format is specified in the server's
* `doc/design/shaped-frames.md`; these names follow the ones it uses.
*/
/** The CBOR tag which wraps a block's byte string */
const SHAPED_TAG = 57;
/** The only block version this decoder reads */
const VERSION = 1;
/** A message which announces a shape under an id */
const MESSAGE_SHAPE = 1;
/** A message which carries rows of a shape announced earlier */
const MESSAGE_BATCH = 2;
/** The presence index, slot or remainder of a column which has none */
const NO_SLOT = 4294967295;
/** A column flag: the column may be absent, or hold `NONE` */
const MAY_BE_ABSENT = 1;
/** A column flag: the column may be `NULL` */
const MAY_BE_NULL = 2;
/** Presence state: the row does not hold the key */
const STATE_ABSENT = 0;
/** Presence state: the column holds a value */
const STATE_VALUE = 1;
/** Presence state: the column is `NULL` */
const STATE_NULL = 2;
/** Presence state: the row holds the key and its value is `NONE` */
const STATE_NONE = 3;
/** The most columns a shape holds, at every depth */
const MAX_COLUMNS = 4096;
/** The deepest object nesting a shape holds */
const MAX_DEPTH = 32;
/** The most shapes one scope announces */
const MAX_SHAPES = 65536;
/** The most rows one batch holds of a shape whose rows take no bytes */
const MAX_EMPTY_ROWS = 65536;
/** The largest fixed region of a row */
const MAX_FIXED = 1 << 20;
/** The root of a shape whose every row is an object built from the columns */
const ROOT_OBJECT = 0;
/** The root of a shape whose every row is one value, held in a dynamic slot */
const ROOT_VALUE = 1;
/** The presence bits a column of these flags takes: none, one, or two for a column which may be both */
function presenceWidth(flags) {
	const set = flags & (MAY_BE_ABSENT | MAY_BE_NULL);
	if (set === 0) return 0;
	return set === (MAY_BE_ABSENT | MAY_BE_NULL) ? 2 : 1;
}
/** The bytes a presence region of `bits` bits takes */
function presenceBytes(bits) {
	return Math.ceil(bits / 8);
}
const TEXT = new TextDecoder("utf-8", { fatal: true });
/** Refuses the bytes, naming what was wrong with them */
function refuse(what) {
	throw new ShapedFrameError(what);
}
/**
* A cursor over a block's bytes.
*
* Every number in the format is little-endian and unaligned, and every one is read through
* here, so the rest of the decoder names the kind it wants rather than its width and byte
* order. A read past the end refuses the bytes instead of returning a short result.
*/
var ByteReader = class {
	#bytes;
	#view;
	#at = 0;
	constructor(bytes) {
		this.#bytes = bytes;
		this.#view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
	}
	/** Whether every byte has been read */
	get done() {
		return this.#at >= this.#bytes.length;
	}
	/** The bytes which remain unread */
	get rest() {
		return this.#bytes.subarray(this.#at);
	}
	/** Moves the cursor to `at`, counted from the start */
	seek(at) {
		if (at < 0 || at > this.#bytes.length) refuse("a slot out of range");
		this.#at = at;
		return this;
	}
	/** Takes `n` bytes, as a view over the same buffer */
	bytes(n) {
		const at = this.#take(n);
		return this.#bytes.subarray(at, at + n);
	}
	/** Takes `n` bytes as UTF-8, or refuses them naming `what` they were */
	text(n, what) {
		return text$3(this.bytes(n), what);
	}
	u8() {
		return this.#view.getUint8(this.#take(1));
	}
	i8() {
		return this.#view.getInt8(this.#take(1));
	}
	u16() {
		return this.#view.getUint16(this.#take(2), true);
	}
	i16() {
		return this.#view.getInt16(this.#take(2), true);
	}
	u32() {
		return this.#view.getUint32(this.#take(4), true);
	}
	i32() {
		return this.#view.getInt32(this.#take(4), true);
	}
	u64() {
		return this.#view.getBigUint64(this.#take(8), true);
	}
	i64() {
		return this.#view.getBigInt64(this.#take(8), true);
	}
	/** The `int` in the next eight bytes, as {@link readInt} reads one */
	int() {
		const at = this.#take(8);
		return readInt(this.#view, at);
	}
	f32() {
		return this.#view.getFloat32(this.#take(4), true);
	}
	f64() {
		return this.#view.getFloat64(this.#take(8), true);
	}
	/** An IEEE 754 binary16, which `DataView` does not read everywhere this SDK runs */
	f16() {
		return f16Value(this.u16());
	}
	/** Bit `at` of the bytes, counted least significant first within each byte */
	bit(at) {
		const byte = this.#bytes[at >>> 3];
		if (byte === void 0) refuse("a bit out of range");
		return (byte & 1 << at % 8) !== 0;
	}
	#take(n) {
		const at = this.#at;
		if (n < 0 || at + n > this.#bytes.length) refuse("bytes which run past the end");
		this.#at = at + n;
		return at;
	}
};
/**
* A run of slices addressed by a table of where each one ends.
*
* `ends[i]` is where slice `i` stops, counted from the start of the slices, so slice `i` runs
* from `ends[i - 1]` to `ends[i]` with nothing before the first. A row's var region is built
* this way, and so are the elements of an array of a variable kind.
*/
var Slices = class {
	#ends;
	#bytes;
	/** Reads a table of `count` ends where the reader stands, then takes the slices after it */
	constructor(r$1, count) {
		if (count * 4 > r$1.rest.length) refuse("more slices than the bytes could hold");
		this.#ends = new Uint32Array(count);
		let last = 0;
		for (let i = 0; i < count; i++) {
			const end = r$1.u32();
			if (end < last) refuse("slice ends out of order");
			last = end;
			this.#ends[i] = end;
		}
		this.#bytes = r$1.bytes(last);
	}
	/** How many bytes the slices take in all */
	get length() {
		return this.#bytes.length;
	}
	/** How many slices there are */
	get count() {
		return this.#ends.length;
	}
	/** Slice `index` */
	at(index) {
		if (index >= this.#ends.length) refuse("a slot out of range");
		const end = this.#ends[index];
		const start = index === 0 ? 0 : this.#ends[index - 1];
		return this.#bytes.subarray(start, end);
	}
};
/**
* The UTF-8 text of `bytes`, or a refusal naming `what` they were.
*
* Building a short ASCII string character by character rather than through the `TextDecoder`
* was measured and was slower, so every string goes through the decoder.
*/
function text$3(bytes, what) {
	try {
		return TEXT.decode(bytes);
	} catch {
		return refuse(`${what} that is not UTF-8`);
	}
}
/**
* A growable buffer with one method per kind of number, the writing counterpart of
* {@link ByteReader}. Everything this SDK writes goes through here, so the code above it names
* what it is writing rather than its width and byte order.
*/
var ByteWriter = class {
	#bytes;
	#view;
	#at = 0;
	/**
	* `capacity` is how many bytes to start with. A caller which knows the size it is about to
	* write passes it, which matters for a large one: growing from the default doubles its way
	* there, copying everything written so far each time.
	*/
	constructor(capacity = 256) {
		this.#bytes = new Uint8Array(capacity);
		this.#view = new DataView(this.#bytes.buffer);
	}
	/** The bytes written so far */
	get bytes() {
		return this.#bytes.subarray(0, this.#at);
	}
	/** How many bytes have been written */
	get length() {
		return this.#at;
	}
	#room(n) {
		const at = this.#at;
		if (at + n > this.#bytes.length) {
			let size = this.#bytes.length * 2;
			while (size < at + n) size *= 2;
			const grown = new Uint8Array(size);
			grown.set(this.#bytes);
			this.#bytes = grown;
			this.#view = new DataView(grown.buffer);
		}
		this.#at = at + n;
		return at;
	}
	u8(v) {
		const at = this.#room(1);
		this.#view.setUint8(at, v);
		return this;
	}
	i8(v) {
		const at = this.#room(1);
		this.#view.setInt8(at, v);
		return this;
	}
	u16(v) {
		const at = this.#room(2);
		this.#view.setUint16(at, v, true);
		return this;
	}
	i16(v) {
		const at = this.#room(2);
		this.#view.setInt16(at, v, true);
		return this;
	}
	u32(v) {
		const at = this.#room(4);
		this.#view.setUint32(at, v, true);
		return this;
	}
	i32(v) {
		const at = this.#room(4);
		this.#view.setInt32(at, v, true);
		return this;
	}
	u64(v) {
		const at = this.#room(8);
		this.#view.setBigUint64(at, v, true);
		return this;
	}
	i64(v) {
		const at = this.#room(8);
		this.#view.setBigInt64(at, v, true);
		return this;
	}
	f32(v) {
		const at = this.#room(4);
		this.#view.setFloat32(at, v, true);
		return this;
	}
	f64(v) {
		const at = this.#room(8);
		this.#view.setFloat64(at, v, true);
		return this;
	}
	/** An IEEE 754 binary16, which `DataView` does not write everywhere this SDK runs */
	f16(v) {
		return this.u16(f16Bits(v));
	}
	raw(bytes) {
		const at = this.#room(bytes.length);
		this.#bytes.set(bytes, at);
		return this;
	}
	/** UTF-8 text behind its length as a `u16`, as a shape writes a name or a table */
	u16Text(value) {
		const bytes = UTF8$2.encode(value);
		return this.u16(bytes.length).raw(bytes);
	}
	/** Overwrites the `u32` at `at`, for a length which is only known once its body is written */
	patchU32(at, v) {
		this.#view.setUint32(at, v, true);
		return this;
	}
};
const UTF8$2 = new TextEncoder();
/**
* Orders two names by the bytes of their UTF-8, which is the order a shape lists siblings in.
*
* JavaScript's `<` compares UTF-16 code units, which is a different order: a character outside
* the basic plane is a surrogate pair beginning `0xD800`, so `<` puts it before `U+E000`, while
* its UTF-8 begins `0xF0` and belongs after. Comparing the encoded bytes is what the format
* means, and keeps a shape this SDK writes readable by the one it reads.
*/
function byUtf8(a, b) {
	const x = UTF8$2.encode(a);
	const y = UTF8$2.encode(b);
	const shared = Math.min(x.length, y.length);
	for (let i = 0; i < shared; i++) {
		const diff = x[i] - y[i];
		if (diff !== 0) return diff;
	}
	return x.length - y.length;
}
/** Integers at or below this are read as numbers; larger ones stay `bigint`, as CBOR reads them */
const POW_2_53 = 2n ** 53n;
/** An `int` as the CBOR path reads the same value: a number while it is exact, else a `bigint` */
function int(value) {
	return value <= POW_2_53 && value >= -POW_2_53 ? Number(value) : value;
}
/**
* The `int` in the eight bytes at `at`.
*
* Reading it as a `bigint` and converting allocates one for every value, and almost every value
* a row holds is an ordinary integer. So the two halves are read as plain numbers whenever the
* high word shows the value cannot need more than 53 bits — it is the sign extension of one
* which does — and only the rest go the long way, where {@link int} settles the boundary
* exactly as it does on the CBOR path.
*/
function readInt(view, at) {
	const high = view.getInt32(at + 4, true);
	if (high >= -2097152 && high <= 2097151) return high * 4294967296 + view.getUint32(at, true);
	return int(view.getBigInt64(at, true));
}
/** The number an IEEE 754 binary16 bit pattern holds */
function f16Value(bits) {
	const sign = bits & 32768 ? -1 : 1;
	const exponent = bits >> 10 & 31;
	const fraction = bits & 1023;
	if (exponent === 0) return sign * 2 ** -24 * fraction;
	if (exponent === 31) return fraction ? NaN : sign * Number.POSITIVE_INFINITY;
	return sign * 2 ** (exponent - 25) * (1024 + fraction);
}
/** The bit pattern of `value` as an IEEE 754 binary16, rounding to nearest, ties to even */
function f16Bits(value) {
	if (Number.isNaN(value)) return 32256;
	const sign = value < 0 || Object.is(value, -0) ? 32768 : 0;
	const v = Math.abs(value);
	if (v === Number.POSITIVE_INFINITY) return sign | 31744;
	if (v === 0) return sign;
	const exponent = Math.floor(Math.log2(v));
	if (exponent < -14) return sign | Math.round(v / 2 ** -24);
	if (exponent > 15) return sign | 31744;
	const fraction = Math.round(v / 2 ** exponent / 2 ** -10) - 1024;
	if (fraction >= 1024) return sign | exponent + 16 << 10;
	return sign | exponent + 15 << 10 | fraction;
}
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
/** The kind a wire code names */
function kindOf$1$1(code) {
	if (!KINDS.has(code)) refuse("an unknown column kind");
	return code;
}
/**
* The width of a fixed kind's slot in bytes, or `undefined` for a variable kind, for `object`,
* and for `bit`, which takes one bit rather than a whole byte.
*/
function fixedWidth(kind) {
	switch (kind) {
		case Kind.Bool:
		case Kind.I8:
		case Kind.U8: return 1;
		case Kind.I16:
		case Kind.U16:
		case Kind.F16: return 2;
		case Kind.I32:
		case Kind.U32:
		case Kind.F32: return 4;
		case Kind.Int:
		case Kind.Float:
		case Kind.U64:
		case Kind.DatetimeNs:
		case Kind.DurationNs: return 8;
		case Kind.Datetime:
		case Kind.Duration: return 12;
		case Kind.Uuid: return 16;
		default: return void 0;
	}
}
/** Whether the kind is held in a var slot */
function isVar(kind) {
	return kind === Kind.String || kind === Kind.Bytes || kind === Kind.Decimal || kind === Kind.Record || kind === Kind.Dynamic || kind === Kind.Array;
}
/** Whether the kind may be the element kind of an array */
function isElement(kind) {
	switch (kind) {
		case Kind.String:
		case Kind.Bytes:
		case Kind.Decimal:
		case Kind.Int:
		case Kind.Float:
		case Kind.I8:
		case Kind.I16:
		case Kind.I32:
		case Kind.U8:
		case Kind.U16:
		case Kind.U32:
		case Kind.U64:
		case Kind.F16:
		case Kind.F32:
		case Kind.Bool:
		case Kind.Uuid:
		case Kind.Datetime:
		case Kind.Duration: return true;
		default: return false;
	}
}
/** Whether the kind keeps an overflow slot for the values its fixed slot cannot hold */
function hasOverflow(kind) {
	return kind === Kind.DatetimeNs || kind === Kind.DurationNs;
}
/**
* One value of a fixed kind, read where `r` stands.
*
* Both a column's slot in the fixed region and an element of an array of a fixed kind are a
* value of that kind at an offset, so both read through here.
*/
function fixedValue(kind, view, at, ctx) {
	switch (kind) {
		case Kind.Bool: return bool(view.getUint8(at));
		case Kind.Int: return readInt(view, at);
		case Kind.Float: {
			const value = view.getFloat64(at, true);
			return ctx.preserveIntegralFloats ? readFloat(value, ctx.visit) : value;
		}
		case Kind.I8: return ctx.visit(new I8(view.getInt8(at)));
		case Kind.I16: return ctx.visit(new I16(view.getInt16(at, true)));
		case Kind.I32: return ctx.visit(new I32(view.getInt32(at, true)));
		case Kind.U8: return ctx.visit(new U8(view.getUint8(at)));
		case Kind.U16: return ctx.visit(new U16(view.getUint16(at, true)));
		case Kind.U32: return ctx.visit(new U32(view.getUint32(at, true)));
		case Kind.U64: return ctx.visit(new U64(view.getBigUint64(at, true)));
		case Kind.F16: return ctx.visit(new F16(f16Value(view.getUint16(at, true))));
		case Kind.F32: return ctx.visit(new F32(view.getFloat32(at, true)));
		case Kind.Uuid: return ctx.visit(new Uuid(new Uint8Array(view.buffer, view.byteOffset + at, 16).slice()));
		case Kind.Datetime: return datetime(view.getBigInt64(at, true), view.getUint32(at + 8, true), ctx);
		case Kind.Duration: return duration(view.getBigUint64(at, true), view.getUint32(at + 8, true), ctx);
		default: return refuse("a value of a kind which has no fixed slot");
	}
}
/**
* One value of a variable kind, held in `slice`. `table` is the one its column names for every
* record it holds, and `element` the kind of every element when it is an array.
*/
function varValue(kind, slice, ctx, table = "", element) {
	switch (kind) {
		case Kind.String: return text$3(slice, "a string");
		case Kind.Bytes: return copy(slice);
		case Kind.Decimal: return ctx.visit(new Decimal(text$3(slice, "a decimal")));
		case Kind.Dynamic: return dynamic(slice, ctx);
		case Kind.Record: return record(slice, table, ctx);
		case Kind.Array: return array(slice, element, ctx);
		default: return refuse("a value of a kind which has no var slot");
	}
}
/** The one CBOR item a dynamic slice holds */
function dynamic(slice, ctx) {
	if (slice.length === 0) refuse("an empty dynamic slice");
	return ctx.dynamic(slice);
}
/**
* The 8-byte nanosecond form of a datetime, which escapes to a 12-byte overflow slice at the
* ends of its range.
*/
function datetimeNs(view, at, overflow, ctx) {
	const ns = view.getBigInt64(at, true);
	if (ns === MIN_I64 || ns === MAX_I64) {
		const [secs$1, nanos$1] = wide(overflow(), "a datetime");
		return datetime(secs$1, nanos$1, ctx);
	}
	const billion = 1000000000n;
	let secs = ns / billion;
	let nanos = ns % billion;
	if (nanos < 0n) {
		secs -= 1n;
		nanos += billion;
	}
	return datetime(secs, Number(nanos), ctx);
}
/** The 8-byte nanosecond form of a duration, which escapes the same way */
function durationNs(view, at, overflow, ctx) {
	const ns = view.getBigUint64(at, true);
	if (ns === MAX_U64) {
		const [secs, nanos] = wide(overflow(), "a duration");
		return duration(BigInt.asUintN(64, secs), nanos, ctx);
	}
	return duration(ns / 1000000000n, Number(ns % 1000000000n), ctx);
}
const MIN_I64 = -(2n ** 63n);
const MAX_I64 = 2n ** 63n - 1n;
const MAX_U64 = 2n ** 64n - 1n;
/** The seconds and nanoseconds of a 12-byte overflow slice */
function wide(slice, what) {
	if (slice.length !== 12) refuse(`${what} overflow that is not 12 bytes`);
	const view = new DataView(slice.buffer, slice.byteOffset, 12);
	return [view.getBigInt64(0, true), view.getUint32(8, true)];
}
function bool(byte) {
	if (byte > 1) refuse("a bool that is neither 0 nor 1");
	return byte === 1;
}
/** A byte string decodes to an ArrayBuffer, as it does on the CBOR path */
function copy(slice) {
	return slice.slice().buffer;
}
/** A datetime of whole seconds and nanoseconds, which a leap second may carry past a billion */
function datetime(secs, nanos, ctx) {
	if (nanos >= 2e9) refuse("a datetime's nanoseconds out of range");
	if (ctx.nativeDates) return ctx.visit(/* @__PURE__ */ new Date(Number(secs) * 1e3 + nanos / 1e6));
	return ctx.visit(new DateTime([secs, BigInt(nanos)]));
}
/** A duration of whole seconds and nanoseconds */
function duration(secs, nanos, ctx) {
	if (nanos >= 1e9) refuse("a duration's nanoseconds out of range");
	return ctx.visit(new Duration([secs, BigInt(nanos)]));
}
/**
* A record slice: a key kind byte, the table when the column does not name one for every value,
* and then the id in the form that key kind gives it.
*/
function record(slice, columnTable, ctx) {
	const r$1 = new ByteReader(slice);
	const code = r$1.u8();
	if (code === 3) {
		const value = dynamic(r$1.rest, ctx);
		if (!(value instanceof _RecordId)) refuse("a record held as CBOR that is not a record id");
		if (columnTable !== "" && value.table.name !== columnTable) refuse("a record held as CBOR that names another table than its column");
		return value;
	}
	const table = ctx.table(columnTable === "" ? r$1.text(r$1.u16(), "a table") : columnTable);
	switch (code) {
		case 0: {
			const id = r$1.int();
			if (!r$1.done) refuse("bytes past a record's number id");
			return ctx.visit(new _RecordId(table, id));
		}
		case 1: return ctx.visit(new _RecordId(table, text$3(r$1.rest, "a record id")));
		case 2: {
			const id = r$1.bytes(16).slice();
			if (!r$1.done) refuse("bytes past a record's uuid id");
			return ctx.visit(new _RecordId(table, new Uuid(id)));
		}
		default: return refuse("an unknown record key kind");
	}
}
/** An array slice: its count, then its elements, all of one kind */
function array(slice, element, ctx) {
	const r$1 = new ByteReader(slice);
	const count = r$1.u32();
	if (isVar(element)) {
		const slices = new Slices(r$1, count);
		if (!r$1.done) refuse("bytes past an array's elements");
		const out$1 = [];
		for (let i = 0; i < count; i++) out$1.push(varValue(element, slices.at(i), ctx));
		return out$1;
	}
	const width = fixedWidth(element);
	if (width === void 0) refuse("an invalid array element kind");
	const elements = r$1.rest;
	if (elements.length !== count * width) refuse("an array of the wrong length");
	const view = new DataView(elements.buffer, elements.byteOffset, elements.byteLength);
	const out = new Array(count);
	for (let i = 0; i < count; i++) out[i] = fixedValue(element, view, i * width, ctx);
	return out;
}
/**
* A cursor over the rows of one batch:
*
* ```
* row = presence[ceil(presence_bits / 8)]  fixed[fixed_size]  ends[var_count]:u32  var[L]
* ```
*
* The presence region says, for each column which may be missing, whether it holds a value, is
* absent, is `NULL`, or is present and `NONE`. The fixed region holds the slots of the fixed
* kinds at the offsets the shape gave them, and the var region holds the slices of the variable
* ones, addressed through the ends table.
*
* One cursor reads every row of a batch. A row is read where it lies rather than being cut out
* of the batch first, so reading a row allocates what the row's values need and nothing else:
* the regions are offsets into the batch's own bytes, and the ends table is read into a buffer
* the cursor keeps.
*/
var Row = class {
	#shape;
	#ctx;
	#bytes;
	#view;
	/** The ends of this row's var slices, reused from row to row */
	#ends;
	/** Where this row's regions begin, counted from the start of the batch */
	#presenceAt = 0;
	#fixedAt = 0;
	#varAt = 0;
	constructor(shape, bytes, ctx) {
		this.#shape = shape;
		this.#ctx = ctx;
		this.#bytes = bytes;
		this.#view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
		this.#ends = new Uint32Array(shape.varCount);
	}
	/**
	* Points the cursor at the row which begins at `at`, and returns how many bytes it takes.
	*
	* Everything a value reads afterwards lies inside those bytes: the shape has already been
	* checked, so every slot it names is inside the region it belongs to, and this bounds the
	* regions themselves against the batch.
	*/
	seek(at) {
		const shape = this.#shape;
		const header = shape.headerLength;
		if (at + header > this.#bytes.length) refuse("a truncated row");
		this.#presenceAt = at;
		this.#fixedAt = at + shape.presenceLength;
		const endsAt = this.#fixedAt + shape.fixedSize;
		this.#varAt = at + header;
		const mask = shape.paddingMask;
		if (mask !== 0) {
			const last$1 = this.#view.getUint8(this.#fixedAt - 1);
			if ((last$1 & mask) !== 0) refuse("presence padding bits set");
		}
		let last = 0;
		for (let i = 0; i < shape.varCount; i++) {
			const end = this.#view.getUint32(endsAt + 4 * i, true);
			if (end < last) refuse("var ends out of order");
			last = end;
			this.#ends[i] = end;
		}
		const total = header + last;
		if (at + total > this.#bytes.length) refuse("a truncated row");
		return total;
	}
	/** The row the cursor points at */
	read() {
		return this.#shape.root === ROOT_VALUE ? dynamic(this.slice(this.#shape.rootRest), this.#ctx) : this.node(void 0);
	}
	/** The object a node builds: the entries of its remainder, then its columns */
	node(node) {
		const open$4 = this.#shape.rest(node) !== NO_SLOT;
		const object = open$4 ? this.#remainder(node) : {};
		const columns = this.#shape.columns;
		const children = this.#shape.children(node);
		for (let i = 0; i < children.length; i++) {
			const at = children[i];
			const column = columns[at];
			const state = this.#state(column);
			if (state === STATE_ABSENT && (column.flags & MAY_BE_ABSENT) !== 0) continue;
			if (open$4 && Object.hasOwn(object, column.name)) refuse("a remainder key that has a column");
			const value = this.#stated(at, column, state);
			if (column.name === "__proto__") Object.defineProperty(object, column.name, {
				value,
				enumerable: true,
				writable: true,
				configurable: true
			});
			else object[column.name] = value;
		}
		return object;
	}
	/** What a column holds, given the state its presence bits put it in */
	#stated(at, column, state) {
		switch (state) {
			case STATE_VALUE: return this.#value(at, column);
			case STATE_NULL:
				if ((column.flags & MAY_BE_NULL) !== 0) return null;
				break;
			case STATE_NONE:
				if ((column.flags & MAY_BE_ABSENT) !== 0) return void 0;
				break;
		}
		return refuse("a presence state the column does not allow");
	}
	/** The value of a column whose presence says it holds one */
	#value(at, column) {
		const slot = column.slot;
		switch (column.kind) {
			case Kind.Object: return this.node(at);
			case Kind.Bit: return this.#bit(this.#fixedAt, slot);
			case Kind.DatetimeNs: return datetimeNs(this.#view, this.#fixedAt + slot, () => this.slice(column.rest), this.#ctx);
			case Kind.DurationNs: return durationNs(this.#view, this.#fixedAt + slot, () => this.slice(column.rest), this.#ctx);
			default: return isVar(column.kind) ? varValue(column.kind, this.slice(slot), this.#ctx, column.table, column.element) : fixedValue(column.kind, this.#view, this.#fixedAt + slot, this.#ctx);
		}
	}
	/** The bytes of var slot `slot` of this row */
	slice(slot) {
		if (slot >= this.#ends.length) refuse("a var slot out of range");
		const end = this.#ends[slot];
		const start = slot === 0 ? 0 : this.#ends[slot - 1];
		return this.#bytes.subarray(this.#varAt + start, this.#varAt + end);
	}
	/** The entries of `node`'s remainder: the keys it holds which have no column */
	#remainder(node) {
		const rest = this.#shape.rest(node);
		if (rest === NO_SLOT) return {};
		const slice = this.slice(rest);
		if (slice.length === 0) return {};
		const entries = dynamic(slice, this.#ctx);
		const proto = typeof entries === "object" && entries !== null ? Object.getPrototypeOf(entries) : false;
		if (proto !== Object.prototype && proto !== null) refuse("a remainder that is not an object");
		return entries;
	}
	/** `column`'s presence state, read from the bits its flags give it */
	#state(column) {
		const at = column.presence;
		switch (presenceWidth(column.flags)) {
			case 0: return STATE_VALUE;
			case 1:
				if (this.#bit(this.#presenceAt, at)) return STATE_VALUE;
				return (column.flags & MAY_BE_ABSENT) !== 0 ? STATE_ABSENT : STATE_NULL;
			default: return (this.#bit(this.#presenceAt, at) ? 1 : 0) | (this.#bit(this.#presenceAt, at + 1) ? 1 : 0) << 1;
		}
	}
	/** Bit `at` of the region which begins at `base`, least significant first within a byte */
	#bit(base, at) {
		return (this.#view.getUint8(base + (at >>> 3)) & 1 << at % 8) !== 0;
	}
};
/** One row of `shape` at the start of `bytes`: its value, and the bytes it took */
function readRow(shape, bytes, ctx) {
	const row = new Row(shape, bytes, ctx);
	const used = row.seek(0);
	return [row.read(), used];
}
/** The children of a node which has none */
const EMPTY$1 = [];
/**
* A validated shape: the row layout its columns imply, and the columns themselves depth-first.
*
* A shape is checked once, when the SHAPE message which announces it is read, so that the rows
* which follow can be read without re-checking their layout. Every slot a column names is known
* to lie inside the region it belongs to, so reading a row only has to bound its own bytes.
*/
var Shape = class Shape$1 {
	/** What each row is: `ROOT_OBJECT` or `ROOT_VALUE` */
	root;
	/** The bits of a row's presence region */
	presenceBits;
	/** The bytes of a row's fixed region */
	fixedSize;
	/** The number of var slots in a row */
	varCount;
	/** The root's remainder slot, `NO_SLOT` when closed; or a value root's value slot */
	rootRest;
	/** The columns, depth-first */
	columns;
	/** For column `i`, the index past its subtree */
	#ends;
	/** The bytes of a row before its var region */
	#header;
	/** The deepest nesting of object columns */
	#depth;
	/** The bits of a row's last presence byte which must be zero */
	#paddingMask;
	/** The root's direct children, and each object column's, worked out once */
	#rootChildren;
	#childrenOf;
	constructor(root, presenceBits, fixedSize, varCount, rootRest, columns) {
		if (columns.length > MAX_COLUMNS) refuse("too many columns");
		if (fixedSize > MAX_FIXED) refuse("a fixed region too large");
		if (presenceBits > 2 * MAX_COLUMNS) refuse("too many presence states");
		if (varCount > 2 * MAX_COLUMNS + 1) refuse("too many var slots");
		if (root === ROOT_VALUE) {
			if (columns.length > 0 || rootRest >= varCount) refuse("a value root with columns or no value slot");
		} else if (rootRest !== NO_SLOT && rootRest >= varCount) refuse("a remainder slot out of range");
		this.root = root;
		this.presenceBits = presenceBits;
		this.fixedSize = fixedSize;
		this.varCount = varCount;
		this.rootRest = rootRest;
		this.columns = columns;
		this.#ends = new Uint32Array(columns.length);
		this.#depth = this.#checkNode(0, columns.length, 0);
		this.#header = presenceBytes(presenceBits) + fixedSize + 4 * varCount;
		const spare = presenceBits % 8;
		this.#paddingMask = spare === 0 ? 0 : 255 << spare & 255;
		this.#rootChildren = this.#childrenBetween(0, columns.length);
		this.#childrenOf = new Array(columns.length);
		for (let at = 0; at < columns.length; at++) if (columns[at].kind === Kind.Object) this.#childrenOf[at] = this.#childrenBetween(at + 1, this.#ends[at]);
	}
	/** The columns which are direct children of the node spanning `start` to `end` */
	#childrenBetween(start, end) {
		const out = [];
		for (let i = start; i < end; i = this.#ends[i]) out.push(i);
		return out;
	}
	/**
	* Checks the columns of one node, which run from `start` to `end`, filling in where each
	* column's subtree stops. Returns how deeply objects nest below it.
	*/
	#checkNode(start, end, depth) {
		if (depth >= MAX_DEPTH) refuse("objects nested too deep");
		let deepest = 0;
		let at = start;
		let previous;
		while (at < end) {
			const column = this.columns[at];
			this.#checkName(column, previous);
			this.#checkFlags(column);
			this.#checkKind(column);
			this.#checkSlot(column);
			previous = column.name;
			const stop = at + 1 + column.children;
			if (stop > end) refuse("children past their parent");
			if (column.kind === Kind.Object) {
				if (column.rest !== NO_SLOT && column.rest >= this.varCount) refuse("a remainder slot out of range");
				deepest = Math.max(deepest, 1 + this.#checkNode(at + 1, stop, depth + 1));
			}
			this.#ends[at] = stop;
			at = stop;
		}
		return deepest;
	}
	/** A name is non-empty, and siblings are in the byte order of their UTF-8, so all distinct */
	#checkName(column, previous) {
		if (column.name === "") refuse("an empty column name");
		if (previous !== void 0 && byUtf8(previous, column.name) >= 0) refuse("column names out of order");
	}
	/** The flags are the two the format has, and the presence bits they imply are in range */
	#checkFlags(column) {
		if ((column.flags & ~(MAY_BE_ABSENT | MAY_BE_NULL)) !== 0) refuse("unknown column flags");
		const width = presenceWidth(column.flags);
		const inRange = width === 0 ? column.presence === NO_SLOT : column.presence + width <= this.presenceBits;
		if (!inRange) refuse("a presence index out of range");
	}
	/** What a column carries beyond its kind belongs to that kind: a table, an element, children */
	#checkKind(column) {
		if (column.kind !== Kind.Record && column.table !== "") refuse("a table on a column that is not a record");
		if (column.kind === Kind.Array) {
			if (column.element === void 0 || !isElement(column.element)) refuse("an array of no element kind");
		} else if (column.element !== void 0) refuse("an element kind on a column that is not an array");
		if (column.kind !== Kind.Object && column.children !== 0) refuse("children on a column that is not an object");
		if (hasOverflow(column.kind)) {
			if (column.rest >= this.varCount) refuse("an overflow slot out of range");
		} else if (column.kind !== Kind.Object && column.rest !== NO_SLOT) refuse("a remainder on a column that is not an object");
	}
	/**
	* The column's slot lies inside the region its kind is held in, so reading a row only has
	* to bound its own bytes rather than re-check the layout for every row.
	*/
	#checkSlot(column) {
		const fixed = fixedWidth(column.kind);
		if (column.kind === Kind.Bit) {
			if (column.slot >= this.fixedSize * 8) refuse("a bit slot out of range");
		} else if (fixed !== void 0) {
			if (column.slot + fixed > this.fixedSize) refuse("a fixed slot out of range");
		} else if (isVar(column.kind)) {
			if (column.slot >= this.varCount) refuse("a var slot out of range");
		} else if (column.slot !== NO_SLOT) refuse("a slot on an object column");
	}
	/** The bytes of a row before its var region */
	get headerLength() {
		return this.#header;
	}
	/** The bytes of a row's presence region */
	get presenceLength() {
		return presenceBytes(this.presenceBits);
	}
	/** Where a row's ends table starts */
	get endsAt() {
		return this.presenceLength + this.fixedSize;
	}
	/** The deepest nesting of object columns */
	get depth() {
		return this.#depth;
	}
	/** The bits of a row's last presence byte which must be zero, or `0` when it is full */
	get paddingMask() {
		return this.#paddingMask;
	}
	/**
	* The indices of the child columns of `node`, or of the root when it is `undefined`.
	*
	* Worked out once per shape rather than once per node per row: a shape is announced before
	* the rows which name it, so everything about its layout is settled before any row is read.
	*/
	children(node) {
		return (node === void 0 ? this.#rootChildren : this.#childrenOf[node]) ?? EMPTY$1;
	}
	/** The remainder slot of `node`, or of the root when it is `undefined` */
	rest(node) {
		return node === void 0 ? this.rootRest : this.columns[node].rest;
	}
	/**
	* A shape built from its parts, checked by the same rules a shape read off the wire is.
	* A shape derived from values to send goes through here, so a shape this SDK writes can
	* never be one it would refuse to read.
	*/
	static of(def) {
		return new Shape$1(def.root ?? ROOT_OBJECT, def.presenceBits ?? 0, def.fixedSize ?? 0, def.varCount ?? 0, def.rootRest ?? NO_SLOT, def.columns ?? []);
	}
	/** The SHAPE payload of this shape, past its shape id */
	encode() {
		const out = new ByteWriter().u8(this.root).u32(this.presenceBits).u32(this.fixedSize).u32(this.varCount).u32(this.rootRest).u32(this.columns.length);
		for (const column of this.columns) out.u16Text(column.name).u8(column.kind).u8(column.element ?? 0).u8(column.flags).u32(column.presence).u32(column.slot).u16Text(column.table).u32(column.children).u32(column.rest);
		return out.bytes;
	}
	/** Reads a shape from a SHAPE payload past its shape id, which it must fill exactly */
	static decode(bytes) {
		const r$1 = new ByteReader(bytes);
		const root = r$1.u8();
		if (root !== ROOT_OBJECT && root !== ROOT_VALUE) refuse("an unknown shape root");
		const presenceBits = r$1.u32();
		const fixedSize = r$1.u32();
		const varCount = r$1.u32();
		const rootRest = r$1.u32();
		const count = r$1.u32();
		if (count > MAX_COLUMNS) refuse("too many columns");
		const columns = [];
		for (let i = 0; i < count; i++) {
			const name = r$1.text(r$1.u16(), "a column name");
			const kind = kindOf$1$1(r$1.u8());
			const elementCode = r$1.u8();
			const element = elementCode === 0 ? void 0 : kindOf$1$1(elementCode);
			const flags = r$1.u8();
			const presence = r$1.u32();
			const slot = r$1.u32();
			const table = r$1.text(r$1.u16(), "a table name");
			const children = r$1.u32();
			const rest = r$1.u32();
			columns.push({
				name,
				kind,
				element,
				flags,
				presence,
				slot,
				table,
				children,
				rest
			});
		}
		if (!r$1.done) refuse("bytes past a shape's columns");
		return new Shape$1(root, presenceBits, fixedSize, varCount, rootRest, columns);
	}
};
/** The visitor a codec without one uses: every value is already what it should be */
const identity = (value) => value;
/**
* A block of rows, still in its bytes.
*
* Tag 57 decodes to this rather than to the rows themselves, because the shape ids a block
* names live in a scope which is wider than the one CBOR item: the frames of one `query_stream`
* share a scope, and so do the notifications of one live query. The envelope is decoded first,
* which says which scope a block belongs to, and the block is read against it afterwards.
*/
var ShapedBlock = class {
	/** The block's contents: its version byte and messages, past the CBOR byte string head */
	contents;
	constructor(contents) {
		this.contents = contents;
	}
};
/**
* The shapes announced in one scope, and the reader which turns that scope's blocks into rows.
*
* ```
* block    = version:u8  message*
* message  = type:u8  length:u32  payload[length]
* SHAPE    = shape_id:u32  shape
* BATCH    = shape_id:u32  row_count:u32  row[row_count]
* ```
*
* A SHAPE announces a shape under an id; the batches after it name the shape by that id, in the
* same block or in a later one of the same scope. Announcing an id again replaces it for the
* batches which follow.
*/
var BlockReader = class {
	#shapes = /* @__PURE__ */ new Map();
	/** Forgets every shape, ending the scope */
	reset() {
		this.#shapes.clear();
	}
	/** The rows of `block`, read against the shapes this scope has announced so far */
	read(block, dynamic$1, options = {}) {
		const r$1 = new ByteReader(block.contents);
		if (r$1.u8() !== VERSION) refuse("an unknown block version");
		const rows = [];
		const tables = /* @__PURE__ */ new Map();
		const ctx = {
			dynamic: dynamic$1,
			nativeDates: options.nativeDates === true,
			preserveIntegralFloats: options.preserveIntegralFloats === true,
			visit: options.visit ?? identity,
			table(name) {
				let table = tables.get(name);
				if (!table) {
					table = new _Table(name);
					tables.set(name, table);
				}
				return table;
			}
		};
		while (!r$1.done) {
			const type = r$1.u8();
			const payload = new ByteReader(r$1.bytes(r$1.u32()));
			switch (type) {
				case MESSAGE_SHAPE:
					this.#announce(payload);
					break;
				case MESSAGE_BATCH:
					this.#batch(payload, rows, ctx);
					break;
				default: break;
			}
		}
		return rows;
	}
	/** SHAPE: the shape is checked once here, so the rows which name it need not be */
	#announce(payload) {
		const id = payload.u32();
		const shape = Shape.decode(payload.rest);
		if (!this.#shapes.has(id) && this.#shapes.size >= MAX_SHAPES) refuse("too many shapes in one scope");
		this.#shapes.set(id, shape);
	}
	/** BATCH: rows of one announced shape, back to back, each one as long as its own bytes say */
	#batch(payload, rows, ctx) {
		const id = payload.u32();
		const count = payload.u32();
		const shape = this.#shapes.get(id);
		if (!shape) refuse("a batch of an unannounced shape");
		if (shape.headerLength === 0 && count > MAX_EMPTY_ROWS) refuse("a batch of too many empty rows");
		const bytes = payload.rest;
		const row = new Row(shape, bytes, ctx);
		let at = 0;
		for (let i = 0; i < count; i++) {
			const used = row.seek(at);
			rows.push(row.read());
			at += used;
		}
		if (at !== bytes.length) refuse("bytes past a batch's rows");
	}
};
/** One row of `shape` at the start of `bytes`: its value, and the bytes it took */
function decodeRow(shape, bytes, dynamic$1, options = {}) {
	return readRow(shape, bytes, {
		dynamic: dynamic$1,
		nativeDates: options.nativeDates === true,
		preserveIntegralFloats: options.preserveIntegralFloats === true,
		visit: options.visit ?? identity,
		table: (name) => new _Table(name)
	});
}
/**
* Working out which kind holds a JavaScript value.
*
* This is the one place a value is classified, so that the shape a batch is measured against
* and the bytes it is written as can never disagree about what something is.
*/
/** Stands for "the rows did not agree", which is not a kind a column can be given */
const MIXED = -1;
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
/** The kind which holds `value`, which is never `null` or `undefined` — those are states */
function kindOf(value) {
	switch (typeof value) {
		case "boolean": return Kind.Bool;
		case "string": return isWellFormed(value) ? Kind.String : Kind.Dynamic;
		case "bigint": return value >= I64_MIN$1 && value <= I64_MAX$1 ? Kind.Int : Kind.Dynamic;
		case "number":
			if (!Number.isInteger(value) || Object.is(value, -0)) return Kind.Float;
			return value >= -(2 ** 63) && value < 2 ** 63 ? Kind.Int : Kind.Float;
	}
	if (value instanceof Float) return Kind.Float;
	if (value instanceof SizedNumber) return SIZED.get(value.constructor) ?? Kind.Dynamic;
	if (value instanceof DateTime) return Kind.Datetime;
	if (value instanceof Duration) return Kind.Duration;
	if (value instanceof Uuid) return Kind.Uuid;
	if (value instanceof Decimal) return Kind.Decimal;
	if (value instanceof _RecordId) {
		const key = value.id;
		return isWellFormed(value.table.name) && (typeof key !== "string" || isWellFormed(key)) ? Kind.Record : Kind.Dynamic;
	}
	if (value instanceof Uint8Array || value instanceof ArrayBuffer) return Kind.Bytes;
	if (Array.isArray(value)) return Kind.Array;
	if (isPlainObject$2(value)) return Kind.Object;
	return Kind.Dynamic;
}
/**
* The element kind of an array: one kind, `"empty"` when the array says nothing about what it
* holds, or `"mixed"` when its elements cannot share a column.
*/
function elementOf(value) {
	if (value.length === 0) return "empty";
	let element;
	for (const item$1 of value) {
		if (item$1 === null || item$1 === void 0) return "mixed";
		const kind = kindOf(item$1);
		if (!isElement(kind)) return "mixed";
		if (element === void 0) element = kind;
		else if (element !== kind) return "mixed";
	}
	return element;
}
/**
* Whether every row is a plain object, which is the only thing an OBJECT root can hold. One
* with a symbol key is not: a shape names string keys only, and the key would be dropped. As one
* CBOR item it is refused by the strict wire check instead.
*/
function isPlainObject$2(value) {
	if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
	const proto = Object.getPrototypeOf(value);
	return (proto === Object.prototype || proto === null) && Object.getOwnPropertySymbols(value).length === 0;
}
/**
* Writing rows into a block.
*
* Only a request ever carries a block this SDK wrote: the server reads one wherever a CBOR
* request holds a value, and answers are read, never written. A row is written in the shape
* {@link deriveShape} found for the whole array, so every row fits by construction and a write
* which does not fit is a bug rather than something to recover from.
*/
/** One block: a SHAPE message announcing `shape` under id 1, then a BATCH of every row */
function writeBlock(shape, rows, dynamic$1) {
	const out = new ByteWriter().u8(VERSION);
	const payload = shape.encode();
	out.u8(MESSAGE_SHAPE).u32(payload.length + 4).u32(1).raw(payload);
	out.u8(MESSAGE_BATCH);
	const lengthAt = out.length;
	out.u32(0).u32(1).u32(rows.length);
	const body = out.length;
	for (const row of rows) writeRow(out, shape, row, dynamic$1);
	out.patchU32(lengthAt, out.length - body + 8);
	return out.bytes;
}
/**
* One row:
*
* ```
* row = presence[ceil(presence_bits / 8)]  fixed[fixed_size]  ends[var_count]:u32  var[L]
* ```
*
* The presence and fixed regions are a fixed size, so they are built in place and copied in;
* the var slices are gathered as they are produced, which is what gives the ends table.
*/
function writeRow(out, shape, row, dynamic$1) {
	const object = row;
	const presence = new Uint8Array(presenceBytes(shape.presenceBits));
	const fixed = new Uint8Array(shape.fixedSize);
	const fixedView = new DataView(fixed.buffer);
	const slices = new Array(shape.varCount).fill(EMPTY);
	writeNode(shape, void 0, object, presence, fixed, fixedView, slices, dynamic$1);
	out.raw(presence).raw(fixed);
	let end = 0;
	for (const slice of slices) {
		end += slice.length;
		out.u32(end);
	}
	for (const slice of slices) out.raw(slice);
}
const EMPTY = new Uint8Array(0);
/**
* Writes the columns of one node — the root, or an `object` column's subtree — from the object
* which holds them.
*
* An object column has no slot of its own: its value is its children, which are the columns
* which follow it. A node which is not present leaves every slot beneath it zero and every var
* slice beneath it empty, which is the same bytes a row without those keys writes, so nothing
* has to be written for it at all.
*/
function writeNode(shape, node, object, presence, fixed, fixedView, slices, dynamic$1) {
	for (const at of shape.children(node)) {
		const column = shape.columns[at];
		const held = Object.hasOwn(object, column.name);
		const value = object[column.name];
		const state = !held || value === void 0 ? held ? STATE_NONE : STATE_ABSENT : value === null ? STATE_NULL : STATE_VALUE;
		setState(presence, column, state);
		if (state !== STATE_VALUE) continue;
		if (column.kind === Kind.Object) writeNode(shape, at, value, presence, fixed, fixedView, slices, dynamic$1);
		else if (isVar(column.kind)) slices[column.slot] = varBytes(column, value, dynamic$1);
		else writeFixed(fixedView, fixed, column.slot, column.kind, value);
	}
}
/** Puts `column` into `state`, in the bits its flags give it */
function setState(presence, column, state) {
	const width = presenceWidth(column.flags);
	if (width === 0) {
		if (state !== STATE_VALUE) refuse("a required column which holds no value");
		return;
	}
	if (width === 1) {
		const clear = (column.flags & MAY_BE_ABSENT) !== 0 ? STATE_ABSENT : STATE_NULL;
		if (state !== STATE_VALUE && state !== clear) refuse("a column in a state its flags do not allow");
		if (state === STATE_VALUE) setBit(presence, column.presence);
		return;
	}
	if (state & 1) setBit(presence, column.presence);
	if (state & 2) setBit(presence, column.presence + 1);
}
function setBit(bytes, at) {
	bytes[at >>> 3] = bytes[at >>> 3] | 1 << at % 8;
}
/** Writes a value of a fixed kind into its slot */
function writeFixed(view, bytes, at, kind, value) {
	switch (kind) {
		case Kind.Bool:
			view.setUint8(at, value === true ? 1 : 0);
			return;
		case Kind.Int:
			view.setBigInt64(at, BigInt(value), true);
			return;
		case Kind.Float:
			view.setFloat64(at, floatValue(value), true);
			return;
		case Kind.I8:
			view.setInt8(at, sized(value));
			return;
		case Kind.I16:
			view.setInt16(at, sized(value), true);
			return;
		case Kind.I32:
			view.setInt32(at, sized(value), true);
			return;
		case Kind.U8:
			view.setUint8(at, sized(value));
			return;
		case Kind.U16:
			view.setUint16(at, sized(value), true);
			return;
		case Kind.U32:
			view.setUint32(at, sized(value), true);
			return;
		case Kind.U64:
			view.setBigUint64(at, BigInt(value.value), true);
			return;
		case Kind.F16:
			view.setUint16(at, f16Bits(sized(value)), true);
			return;
		case Kind.F32:
			view.setFloat32(at, sized(value), true);
			return;
		case Kind.Uuid:
			bytes.set(new Uuid(value).toUint8Array(), at);
			return;
		case Kind.Datetime: {
			const [secs, nanos] = value.toCompact();
			view.setBigInt64(at, secs, true);
			view.setUint32(at + 8, Number(nanos), true);
			return;
		}
		case Kind.Duration: {
			const [secs = 0n, nanos = 0n] = value.toCompact();
			view.setBigUint64(at, BigInt(secs), true);
			view.setUint32(at + 8, Number(nanos), true);
			return;
		}
		default: refuse("a value of a kind which has no fixed slot");
	}
}
function sized(value) {
	return Number(value.value);
}
/** The bytes of a value of a variable kind */
function varBytes(column, value, dynamic$1) {
	switch (column.kind) {
		case Kind.String: return UTF8$1.encode(value);
		case Kind.Bytes: return value instanceof Uint8Array ? new Uint8Array(value) : new Uint8Array(value);
		case Kind.Decimal: return UTF8$1.encode(value.toString());
		case Kind.Dynamic: return dynamic$1(value);
		case Kind.Record: return recordBytes(value, column.table, dynamic$1);
		case Kind.Array: return arrayBytes(value, column.element, dynamic$1);
		default: return refuse("a value of a kind which has no var slot");
	}
}
/** A record slice: its key kind, the table when the column does not name one, then the id */
function recordBytes(id, columnTable, dynamic$1) {
	const key = id.id;
	const out = new ByteWriter();
	if (typeof key === "object" && !(key instanceof Uuid) || beyondSlot(key)) return out.u8(3).raw(dynamic$1(id)).bytes;
	const kind = typeof key === "string" ? 1 : key instanceof Uuid ? 2 : 0;
	out.u8(kind);
	if (columnTable === "") out.u16Text(id.table.name);
	switch (kind) {
		case 0: return out.i64(BigInt(key)).bytes;
		case 1: return out.raw(UTF8$1.encode(key)).bytes;
		default: return out.raw(key.toUint8Array()).bytes;
	}
}
/** An array slice: its count, then its elements, all of one kind */
function arrayBytes(value, element, dynamic$1) {
	const out = new ByteWriter().u32(value.length);
	if (isVar(element)) {
		const slices = value.map((item$1) => varBytes({
			kind: element,
			table: "",
			element: void 0
		}, item$1, dynamic$1));
		let end = 0;
		for (const slice of slices) {
			end += slice.length;
			out.u32(end);
		}
		for (const slice of slices) out.raw(slice);
		return out.bytes;
	}
	const width = fixedWidth(element);
	if (width === void 0) refuse("an invalid array element kind");
	const bytes = new Uint8Array(width * value.length);
	const view = new DataView(bytes.buffer);
	for (let i = 0; i < value.length; i++) writeFixed(view, bytes, i * width, element, value[i]);
	return out.raw(bytes).bytes;
}
const UTF8$1 = new TextEncoder();
const I64_MIN = -(2n ** 63n);
const I64_MAX = 2n ** 63n - 1n;
/**
* Whether a record id's numeric key has to go as one CBOR item rather than in the slot.
*
* A `bigint` past the i64 range would be wrapped into it. A `number` past 2^53 is written by
* the CBOR codec as a float, because that is what it is — so writing it into the integer slot
* would change both the kind the server stores and the type it reads back as.
*/
function beyondSlot(key) {
	if (typeof key === "bigint") return key < I64_MIN || key > I64_MAX;
	if (typeof key === "number") return !Number.isInteger(key) || Math.abs(key) > 2 ** 53;
	return false;
}
/**
* A batch of rows read into per-column form, and the shape they share.
*
* {@link collect} reads every row once. The shape is settled from what that saw, so it can be
* measured before anything is written, and {@link write} then builds the block from the values
* already in hand.
*/
var Columns = class Columns$1 {
	shape;
	#columns;
	#rows;
	constructor(shape, columns, rows) {
		this.shape = shape;
		this.#columns = columns;
		this.#rows = rows;
	}
	/**
	* Reads `rows` into columns and settles their shape, or gives up when they are not rows a
	* block can carry: an empty array, entries which are not plain objects, or no keys at all.
	*/
	static collect(rows) {
		if (rows.length === 0) return void 0;
		const n = rows.length;
		const root = {
			children: [],
			byName: Object.create(null)
		};
		const budget = { left: MAX_COLUMNS };
		for (let at = 0; at < n; at++) {
			const row = rows[at];
			if (!isPlainObject$2(row)) return void 0;
			if (!observeNode(root, row, at, n, 0, budget)) return void 0;
		}
		if (root.children.length === 0) return void 0;
		const order = [];
		const columns = [];
		const layout = {
			fixedSize: 0,
			varCount: 0,
			presenceBits: 0
		};
		if (!flatten(root, order, columns, layout)) return void 0;
		try {
			const shape = Shape.of({
				presenceBits: layout.presenceBits,
				fixedSize: layout.fixedSize,
				varCount: layout.varCount,
				columns
			});
			return new Columns$1(shape, order, n);
		} catch {
			return void 0;
		}
	}
	/** The block these rows make: a SHAPE message announcing their shape, then one BATCH */
	write(dynamic$1) {
		const shape = this.shape;
		const n = this.#rows;
		const presenceLen = presenceBytes(shape.presenceBits);
		const endsAt = presenceLen + shape.fixedSize;
		const stride = shape.headerLength;
		const headers = new Uint8Array(n * stride);
		const view = new DataView(headers.buffer);
		const slices = new Array(shape.varCount);
		const columns = shape.columns;
		for (let c = 0; c < columns.length; c++) {
			const column = columns[c];
			const accumulated = this.#columns[c];
			writePresence(headers, stride, column, accumulated.states, n);
			if (column.kind === Kind.Object) continue;
			if (fixedWidth(column.kind) === void 0) slices[column.slot] = writeVar(column, accumulated, n, dynamic$1);
			else writeColumn(view, headers, stride, presenceLen, column, accumulated, n);
		}
		let total = 0;
		for (let i = 0; i < n; i++) {
			let end = 0;
			for (let v = 0; v < shape.varCount; v++) {
				const slice = slices[v][i];
				if (slice !== void 0) end += slice.length;
				view.setUint32(i * stride + endsAt + 4 * v, end, true);
			}
			total += stride + end;
		}
		return frame(shape, headers, slices, stride, n, total);
	}
};
/**
* Folds one object's keys into `node`, which is the root or an object column's subtree.
*
* Returns false when the rows cannot be shaped: too many columns over every depth, or objects
* nested deeper than a shape may hold.
*/
function observeNode(node, object, at, rows, depth, budget) {
	if (depth >= MAX_DEPTH) return false;
	for (const name of Object.keys(object)) {
		if (!isWellFormed(name)) return false;
		let column = node.byName[name];
		if (column === void 0) {
			if (budget.left === 0) return false;
			budget.left -= 1;
			column = {
				name,
				kind: MIXED,
				seenAny: false,
				element: void 0,
				table: void 0,
				absent: at > 0,
				null: false,
				none: false,
				states: new Uint8Array(rows),
				values: new Array(rows),
				children: [],
				byName: Object.create(null)
			};
			node.byName[name] = column;
			node.children.push(column);
		}
		const value = object[name];
		observe(column, at, value);
		if (column.states[at] === STATE_VALUE && column.kind === Kind.Object) {
			if (!observeNode(column, value, at, rows, depth + 1, budget)) return false;
		}
	}
	for (let i = 0; i < node.children.length; i++) {
		const column = node.children[i];
		if (column.states[at] === STATE_ABSENT && !Object.hasOwn(object, column.name)) column.absent = true;
	}
	return true;
}
/** Folds one value into what its column has seen, and keeps it for the write */
function observe(column, at, value) {
	if (value === null) {
		column.states[at] = STATE_NULL;
		column.null = true;
		return;
	}
	if (value === void 0) {
		column.states[at] = STATE_NONE;
		column.none = true;
		return;
	}
	column.states[at] = STATE_VALUE;
	column.values[at] = value;
	const kind = kindOf(value);
	if (!column.seenAny) {
		column.kind = kind;
		column.seenAny = true;
	} else if (column.kind !== kind) column.kind = MIXED;
	if (kind === Kind.Array) {
		const element = elementOf(value);
		if (element === "mixed") column.element = MIXED;
		else if (element !== "empty" && column.element !== MIXED) column.element = column.element === void 0 || column.element === element ? element : MIXED;
	}
	if (kind === Kind.Record) {
		const table = value.table.name;
		column.table = column.table === void 0 ? table : column.table === table ? table : null;
	}
}
/**
* Lays one node's columns out, depth first: a column, then the subtree of an object column.
*
* The accumulators come out in the same order as the columns, so the writer can pair them by
* index. Returns false when a column's kind could not be settled into a shape.
*/
function flatten(node, order, columns, layout) {
	node.children.sort(byName_);
	for (const accumulated of node.children) {
		const kind = kindFor(accumulated);
		const flags = (accumulated.absent || accumulated.none ? MAY_BE_ABSENT : 0) | (accumulated.null || accumulated.none ? MAY_BE_NULL : 0);
		const width = presenceWidth(flags);
		const presence = width === 0 ? NO_SLOT : layout.presenceBits;
		layout.presenceBits += width;
		let slot;
		const fixed = fixedWidth(kind);
		if (kind === Kind.Object) slot = NO_SLOT;
		else if (fixed !== void 0) {
			slot = layout.fixedSize;
			layout.fixedSize += fixed;
		} else {
			slot = layout.varCount;
			layout.varCount += 1;
		}
		const column = {
			name: accumulated.name,
			kind,
			element: kind === Kind.Array ? accumulated.element === MIXED ? void 0 : accumulated.element : void 0,
			flags,
			presence,
			slot,
			table: kind === Kind.Record && typeof accumulated.table === "string" ? accumulated.table : "",
			children: 0,
			rest: NO_SLOT
		};
		const at = columns.length;
		columns.push(column);
		order.push(accumulated);
		if (kind === Kind.Object) {
			if (!flatten(accumulated, order, columns, layout)) return false;
			column.children = columns.length - at - 1;
		}
	}
	return true;
}
/** Orders two columns by the bytes of their names, which is the order a shape lists them in */
function byName_(a, b) {
	return byUtf8(a.name, b.name);
}
/** The one kind a column holds, or `dynamic` when its rows did not settle on one */
function kindFor(accumulated) {
	if (accumulated.kind === MIXED) return Kind.Dynamic;
	const kind = accumulated.kind;
	if (kind === Kind.Array && (accumulated.element === MIXED || accumulated.element === void 0)) return Kind.Dynamic;
	return kind;
}
/** Sets each row's presence bits for one column, which are the same two bits every time */
function writePresence(headers, stride, column, states, n) {
	const width = presenceWidth(column.flags);
	if (width === 0) return;
	const low = column.presence;
	const lowByte = low >>> 3;
	const lowMask = 1 << low % 8;
	if (width === 1) {
		for (let i = 0; i < n; i++) if (states[i] === STATE_VALUE) {
			const at = i * stride + lowByte;
			headers[at] = headers[at] | lowMask;
		}
		return;
	}
	const high = low + 1;
	const highByte = high >>> 3;
	const highMask = 1 << high % 8;
	for (let i = 0; i < n; i++) {
		const state = states[i];
		if (state & 1) {
			const at = i * stride + lowByte;
			headers[at] = headers[at] | lowMask;
		}
		if (state & 2) {
			const at = i * stride + highByte;
			headers[at] = headers[at] | highMask;
		}
	}
}
/**
* Writes one fixed column into every row's header.
*
* The kind is read once, before the loop, so each case below runs over values which are all of
* that kind. A row writer asks the same question again for every field of every row.
*/
function writeColumn(view, headers, stride, presenceLen, column, accumulated, n) {
	const states = accumulated.states;
	const values = accumulated.values;
	const base = presenceLen + column.slot;
	switch (column.kind) {
		case Kind.Bool:
			for (let i = 0; i < n; i++) if (states[i] === STATE_VALUE) headers[i * stride + base] = values[i] ? 1 : 0;
			return;
		case Kind.Int:
			for (let i = 0; i < n; i++) if (states[i] === STATE_VALUE) view.setBigInt64(i * stride + base, BigInt(values[i]), true);
			return;
		case Kind.Float:
			for (let i = 0; i < n; i++) if (states[i] === STATE_VALUE) view.setFloat64(i * stride + base, floatValue(values[i]), true);
			return;
		case Kind.Datetime:
			for (let i = 0; i < n; i++) {
				if (states[i] !== STATE_VALUE) continue;
				const [secs, nanos] = values[i].toCompact();
				view.setBigInt64(i * stride + base, secs, true);
				view.setUint32(i * stride + base + 8, Number(nanos), true);
			}
			return;
		case Kind.Duration:
			for (let i = 0; i < n; i++) {
				if (states[i] !== STATE_VALUE) continue;
				const [secs = 0n, nanos = 0n] = values[i].toCompact();
				view.setBigUint64(i * stride + base, BigInt(secs), true);
				view.setUint32(i * stride + base + 8, Number(nanos), true);
			}
			return;
		case Kind.Uuid:
			for (let i = 0; i < n; i++) if (states[i] === STATE_VALUE) headers.set(new Uuid(values[i]).toUint8Array(), i * stride + base);
			return;
		case Kind.U8:
			for (let i = 0; i < n; i++) if (states[i] === STATE_VALUE) headers[i * stride + base] = Number(values[i].value);
			return;
		case Kind.I8:
			for (let i = 0; i < n; i++) if (states[i] === STATE_VALUE) view.setInt8(i * stride + base, Number(values[i].value));
			return;
		case Kind.U16:
			for (let i = 0; i < n; i++) if (states[i] === STATE_VALUE) view.setUint16(i * stride + base, Number(values[i].value), true);
			return;
		case Kind.I16:
			for (let i = 0; i < n; i++) if (states[i] === STATE_VALUE) view.setInt16(i * stride + base, Number(values[i].value), true);
			return;
		case Kind.U32:
			for (let i = 0; i < n; i++) if (states[i] === STATE_VALUE) view.setUint32(i * stride + base, Number(values[i].value), true);
			return;
		case Kind.I32:
			for (let i = 0; i < n; i++) if (states[i] === STATE_VALUE) view.setInt32(i * stride + base, Number(values[i].value), true);
			return;
		case Kind.U64:
			for (let i = 0; i < n; i++) if (states[i] === STATE_VALUE) view.setBigUint64(i * stride + base, BigInt(values[i].value), true);
			return;
		case Kind.F32:
			for (let i = 0; i < n; i++) if (states[i] === STATE_VALUE) view.setFloat32(i * stride + base, Number(values[i].value), true);
			return;
		default:
			for (let i = 0; i < n; i++) if (states[i] === STATE_VALUE) writeFixed(view, headers, i * stride + base, column.kind, values[i]);
			return;
	}
}
/** Converts one variable column's values into the slices the rows will carry */
function writeVar(column, accumulated, n, dynamic$1) {
	const states = accumulated.states;
	const values = accumulated.values;
	const out = new Array(n);
	switch (column.kind) {
		case Kind.String:
			for (let i = 0; i < n; i++) if (states[i] === STATE_VALUE) out[i] = UTF8.encode(values[i]);
			return out;
		case Kind.Dynamic:
			for (let i = 0; i < n; i++) if (states[i] === STATE_VALUE) out[i] = dynamic$1(values[i]);
			return out;
		case Kind.Record:
			for (let i = 0; i < n; i++) if (states[i] === STATE_VALUE) out[i] = recordBytes(values[i], column.table, dynamic$1);
			return out;
		default:
			for (let i = 0; i < n; i++) if (states[i] === STATE_VALUE) out[i] = varBytes(column, values[i], dynamic$1);
			return out;
	}
}
/** Threads the headers back together with their variable regions, and frames the block */
function frame(shape, headers, slices, stride, n, total) {
	const payload = new Uint8Array(total);
	const varCount = shape.varCount;
	let at = 0;
	for (let i = 0; i < n; i++) {
		payload.set(headers.subarray(i * stride, i * stride + stride), at);
		at += stride;
		for (let v = 0; v < varCount; v++) {
			const slice = slices[v][i];
			if (slice !== void 0 && slice.length !== 0) {
				payload.set(slice, at);
				at += slice.length;
			}
		}
	}
	if (at !== total) refuse("a batch which did not fill its own bytes");
	const announced = shape.encode();
	const out = new ByteWriter(10 + announced.length + 13 + payload.length).u8(VERSION);
	out.u8(MESSAGE_SHAPE).u32(announced.length + 4).u32(1).raw(announced);
	out.u8(MESSAGE_BATCH).u32(payload.length + 8).u32(1).u32(n).raw(payload);
	return out.bytes;
}
const UTF8 = new TextEncoder();
/**
* How many rows an array needs before it is worth sending as a block. Below this the shape
* costs more than the keys it saves, since a shape names every column once however few rows
* follow it.
*/
const BLOCK_THRESHOLD = 32;
/**
* How many rows are measured to decide whether a block is worth writing. Rows which share a
* shape are alike, so a sample spread across the array settles it without encoding all of it.
*/
const SAMPLE = 64;
/**
* The bytes `tagged` puts in front of a block: the tag 57 head and the byte string's
* four-byte length. The block goes on the wire inside them, so a comparison which leaves them
* out can keep a block which is larger than the array it replaced.
*/
const TAG_HEAD = 7;
/**
* The codec of the `shaped` format: `cbor.2`, plus the tag 57 blocks which carry a list of rows.
*
* Everything which is not a row list — the response envelope, `begin`, `value`, `finished` and
* `end` stream frames, a notification's `id`, `action` and `record`, errors — is `cbor.2` as
* the CBOR codec writes it, so this codec is that codec with one tag added.
*
* **Reading.** Tag 57 decodes to a {@link ShapedBlock}, which still holds its bytes. The shape
* ids in a block are resolved against a scope wider than the block itself, so the caller reads
* a block through the {@link BlockReader} of its scope once the envelope says which scope that
* is.
*
* **Writing.** The server reads a block wherever a CBOR request holds a value — an RPC
* parameter, a query variable — so an array of rows long enough to be worth it is sent as one.
* A shape is derived from the rows themselves, since a client is not told the schema of what it
* sends; what no column can describe goes in a `dynamic` column. Only a connection which
* negotiated `shaped` uses this codec, which is also how the SDK knows the server is one that
* reads blocks at all: a server before 4.0 refuses tag 57 as an unknown tag.
*/
var ShapedCodec = class extends CborCodec {
	#threshold;
	#nativeDates;
	#preserveIntegralFloats;
	#visitor;
	#visits;
	constructor(options = {}) {
		super({
			...options,
			version: 2
		});
		this.#threshold = options.blockThreshold ?? BLOCK_THRESHOLD;
		this.#nativeDates = options.useNativeDates === true;
		this.#preserveIntegralFloats = options.preserveIntegralFloats === true;
		this.#visitor = options.valueDecodeVisitor;
		this.#visits = options.valueEncodeVisitor !== void 0;
		this.tagged = {
			...this.tagged,
			[SHAPED_TAG]: (v) => {
				if (v instanceof ArrayBuffer) return new ShapedBlock(new Uint8Array(v));
				if (v instanceof Uint8Array) return new ShapedBlock(v);
				throw new ShapedFrameError("a block that is not a byte string");
			}
		};
	}
	/** A decoder for the one CBOR item a dynamic slice holds */
	get dynamic() {
		return (bytes) => this.decode(bytes);
	}
	/** The rows of `block`, read in `scope` */
	rows(block, scope) {
		return scope.read(block, this.dynamic, {
			nativeDates: this.#nativeDates,
			preserveIntegralFloats: this.#preserveIntegralFloats,
			visit: this.#visitor
		});
	}
	encode(data) {
		return this.guard(data, () => super.encode(this.#shapeRows(data)));
	}
	/**
	* `value` with every array of rows long enough to be worth it replaced by the block which
	* carries it. A block cannot nest — a dynamic slice is read as strict CBOR, which refuses
	* tag 57 — so an array which becomes a block is not descended into.
	*/
	#shapeRows(value) {
		if (Array.isArray(value)) {
			const block = this.block(value);
			if (block) return new Encoded(block);
			return value.map((item$1) => this.#shapeRows(item$1));
		}
		if (typeof value === "object" && value !== null && Object.getPrototypeOf(value) === Object.prototype && Object.getOwnPropertySymbols(value).length === 0) {
			const out = {};
			for (const [key, item$1] of Object.entries(value)) out[key] = this.#shapeRows(item$1);
			return out;
		}
		return value;
	}
	/**
	* `rows` as the bytes of a tag 57 block, or `undefined` when they are not worth sending as
	* one: too few, not an array of objects, or a block which would be no smaller than the
	* CBOR array it replaces.
	*
	* That last case is real rather than theoretical. A shape gives every column a fixed width,
	* so a column of small integers takes eight bytes a row where CBOR takes one or two, and a
	* block of them is larger than the array. The server does not meet this because its shapes
	* come from a table's field definitions over rows already stored in that layout; a client
	* deriving a shape from the values in hand does. So the block is written and measured, and
	* kept only if it actually won.
	*/
	block(rows) {
		if (rows.length < this.#threshold || this.#visits) return void 0;
		const columns = Columns.collect(rows);
		if (!columns) return void 0;
		const shape = columns.shape;
		if (shape.columns.every((column) => column.kind === Kind.Dynamic)) return void 0;
		if (!this.#worthIt(shape, rows)) return void 0;
		return tagged(columns.write((item$1) => super.encode(item$1)));
	}
	/**
	* Whether writing `rows` in `shape` comes out smaller than the CBOR array would.
	*
	* Deciding it by encoding the whole array both ways is exact but costs a full CBOR encode
	* on top of the write, which made sending a block slower than not sending one. Rows which
	* share a shape are alike by construction, so the question is settled on a sample spread
	* across the array instead, and only short arrays are measured whole.
	*/
	#worthIt(shape, rows) {
		if (rows.length <= SAMPLE) {
			const asBlock$1 = writeBlock(shape, rows, (item$1) => super.encode(item$1)).length;
			return asBlock$1 + TAG_HEAD < super.encode(rows).length;
		}
		const sample = [];
		const n = rows.length;
		for (let i = 0; i < SAMPLE; i++) sample.push(rows[(i * 2654435761 >>> 0) % n]);
		const asBlock = writeBlock(shape, sample, (item$1) => super.encode(item$1)).length;
		const asArray = super.encode(sample).length;
		const shapeBytes = shape.encode().length;
		const perBlockRow = (asBlock - shapeBytes) / sample.length;
		const perArrayRow = asArray / sample.length;
		return shapeBytes + TAG_HEAD + perBlockRow * rows.length < perArrayRow * rows.length;
	}
};
/** `contents` as CBOR tag 57 around a definite-length byte string, as the server writes one */
function tagged(contents) {
	return new ByteWriter(7 + contents.length).u8(216).u8(57).u8(90).u8(contents.length >>> 24).u8(contents.length >>> 16 & 255).u8(contents.length >>> 8 & 255).u8(contents.length & 255).raw(contents).bytes;
}
/**
* The shape which holds every row of `rows`, or `undefined` when they are not rows a block can
* carry: an empty array, or one whose entries are not all plain objects.
*
* The server shapes rows it has not seen yet, so it fits each row to the shape in hand and
* widens or re-announces when one does not fit. A client already holds the whole array, so it
* reads every row once to learn the union of what they hold — which keys appear, which are ever
* missing, `NULL` or `NONE`, and whether their kinds agree — and writes them all in one shape.
* One SHAPE, one BATCH, no joining and no re-announcement.
*
* What no column can describe — a nested object, a ragged array, keys whose kinds disagree —
* becomes a `dynamic` column holding one CBOR item. So a shape is always possible for an array
* of objects; it just stops being worth sending when most of it is dynamic.
*
* That read is also what writing the rows needs, so the two share one pass: this hands back the
* shape alone, for callers which only want to know what the rows look like.
*/
function deriveShape(rows) {
	return Columns.collect(rows)?.shape;
}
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
		if (this.#isDigit(code)) {
			const start = this.#pos;
			let end = start;
			let digitsOnly = true;
			while (end < this.#src.length && this.#isIdentContinue(this.#src.charCodeAt(end))) {
				if (!this.#isDigit(this.#src.charCodeAt(end))) digitsOnly = false;
				end += 1;
			}
			if (!digitsOnly) {
				this.#pos = end;
				return this.#src.slice(start, end);
			}
		}
		if (char === "+" || char === "-" || this.#isDigit(code)) return this.#parseIntegerKey();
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
		return new Duration(this.#src.slice(start, this.#pos));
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
			case "u": return new Uuid(inner);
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
		return TextCodec$1.#expect(input, options, "duration", (v) => v instanceof Duration);
	}
	/** Parse a datetime value (a `Date` when `useNativeDates` is set). */
	static parseDatetime(input, options) {
		return TextCodec$1.#expect(input, options, "datetime", (v) => v instanceof DateTime || v instanceof Date);
	}
	/** Parse a UUID value. */
	static parseUuid(input, options) {
		return TextCodec$1.#expect(input, options, "uuid", (v) => v instanceof Uuid);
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
//#region src/errors.ts
/** Dial or protocol negotiation failed. No call was sent. */
var SurrealConnectError = class extends Data.TaggedError("SurrealConnectError") {};
/** The server's version is outside the supported range. Only the version check was sent. */
var SurrealUnsupportedVersionError = class extends Data.TaggedError("SurrealUnsupportedVersionError") {};
/**
* There is no connection to send the call on, and it was not written. Not sent. For
* `startup-failed`, `cause` is the error the layer would have failed with under the default
* start; for the other reasons there is none.
*/
var SurrealConnectionUnavailableError = class extends Data.TaggedError("SurrealConnectionUnavailableError") {};
/** The features that depend on the server's version. The gates are those of 2.2.2. */
const serverFeatures = [
	"sessions",
	"api",
	"refresh-tokens",
	"transactions",
	"surreal-ml",
	"query-streaming",
	"sql-dialects",
	"query-trace",
	"import-failures"
];
/**
* This server's version cannot do this. Not sent. What a transport cannot do is not an error: it
* is a capability the transport's layer does not provide, and the call does not compile.
*/
var SurrealUnsupportedFeatureError = class extends Data.TaggedError("SurrealUnsupportedFeatureError") {};
/**
* Why a call was used where it cannot work.
*
* - `function-in-transaction`: a native function cannot participate in a transaction.
* - `transaction-ended`: a call or a stream of a transaction ran after the transaction ended
*   (decision 33).
* - `other-connection`: a capability in the context belongs to another connection than the
*   client's (decision 30).
* - `session-closed`: a call of a session ran after the session was closed.
*/
const usageReasons = [
	"function-in-transaction",
	"transaction-ended",
	"other-connection",
	"session-closed"
];
/** The call was used where it cannot work, such as a transaction's handle after its end. Not sent. */
var SurrealUsageError = class extends Data.TaggedError("SurrealUsageError") {};
/** A value failed the strict wire check or a request decoder. Not sent. */
var SurrealEncodeError = class extends Data.TaggedError("SurrealEncodeError") {};
/**
* An expression could not be written: `expr` was given one that says it cannot be, or that threw.
* Nothing was sent. 2.2.2 threw `ExpressionError`.
*/
var SurrealExpressionError = class extends Data.TaggedError("SurrealExpressionError") {};
/** The application's own credentials provider failed. Not sent. */
var SurrealAuthResolverError = class extends Data.TaggedError("SurrealAuthResolverError") {};
/**
* The request timeout passed. `sent` says whether the call had been written. It is the answer the
* connection machine gave when the call was withdrawn, so it cannot disagree with what happened.
*
* The parameter is `const`, so `new SurrealTimeoutError({ sent: false })` keeps the literal
* wherever it is written. A timeout built from a boolean that is not known is not a member of
* any failure union: the code that builds one must branch on the machine's answer.
*/
var SurrealTimeoutError = class extends Data.TaggedError("SurrealTimeoutError") {
	constructor(fields) {
		super(fields);
		Object.defineProperty(this, "sent", {
			value: fields.sent,
			writable: false,
			configurable: false,
			enumerable: true
		});
	}
};
/**
* The RPC methods the client sends, as 2.2.2 sends them. A record operation is a `query`, and so
* are `LIVE SELECT` and `KILL`.
*/
const rpcMethods = [
	"ping",
	"version",
	"info",
	"use",
	"signup",
	"signin",
	"authenticate",
	"refresh",
	"revoke",
	"invalidate",
	"reset",
	"let",
	"unset",
	"query",
	"run",
	"query_stream",
	"query_cancel",
	"gql",
	"pgsql",
	"mysql",
	"begin",
	"commit",
	"cancel",
	"attach",
	"detach",
	"sessions"
];
/** The call was written and its connection then ended. Sent. The outcome is unknown. */
var SurrealCallTerminatedError = class extends Data.TaggedError("SurrealCallTerminatedError") {};
/**
* A request to one of the server's HTTP endpoints beside `/rpc`, such as `/import`, was sent and
* then failed below HTTP, or its transport closed. Sent. The outcome is unknown.
*/
var SurrealEndpointTerminatedError = class extends Data.TaggedError("SurrealEndpointTerminatedError") {};
/**
* A commit was written and not acknowledged. Read back before trying again. The cause is the
* failure of a call that was written: a timeout that was never sent cannot be given here.
*/
var SurrealTransactionOutcomeUnknownError = class extends Data.TaggedError("SurrealTransactionOutcomeUnknownError") {};
/**
* Why the client could not read the server's frame.
*
* - `unreadable-frame`: the frame could not be decoded at all.
* - `unexpected-answer`: the frame was read, and its answer is not one the call can have.
* - `broken-stream`: the frames of a streamed query came out of order or did not end, so the
*   answer cannot be trusted.
*/
const protocolReasons = [
	"unreadable-frame",
	"unexpected-answer",
	"broken-stream"
];
/** The server sent a frame the client could not read. Sent. The outcome is unknown. */
var SurrealProtocolError = class extends Data.TaggedError("SurrealProtocolError") {};
/** An HTTP transport failure outside the RPC envelope. Sent. The outcome is unknown. */
var SurrealHttpError = class extends Data.TaggedError("SurrealHttpError") {};
/** The server rejected a sign-in, sign-up or token. Sent. */
var SurrealAuthenticationError = class extends Data.TaggedError("SurrealAuthenticationError") {
	constructor(fields, serverError) {
		super(fields);
		if (serverError !== void 0) Object.defineProperty(this, "serverError", { value: serverError });
	}
};
/** The server's answer did not fit the decoder. Sent, and the statement ran. */
/**
* An import ran, and some of its statements did not apply. An import is not transactional: each
* statement is applied on its own and the import carries on past one that fails, so every
* statement not reported here was applied. SurrealDB 3.1 and later report them, answering 422.
* Answered.
*/
var SurrealImportError = class extends Data.TaggedError("SurrealImportError") {};
var SurrealDecodeError = class extends Data.TaggedError("SurrealDecodeError") {};
/**
* A custom API endpoint answered with a status outside 200 to 299, to a call that asked for its
* body alone (`value: true`). Sent, and answered: the endpoint ran. It carries the whole response.
*/
var SurrealUnsuccessfulApiError = class extends Data.TaggedError("SurrealUnsuccessfulApiError") {};
/**
* A live query ended. Events already buffered are delivered first. Its delivery is that of the
* `LIVE SELECT` that started the query, which the server answered: whatever ended the stream,
* an overflow of the local buffer included, came after.
*/
var SurrealLiveClosedError = class extends Data.TaggedError("SurrealLiveClosedError") {};
var SurrealValidationError = class extends Data.TaggedError("SurrealValidationError") {};
var SurrealConfigurationError = class extends Data.TaggedError("SurrealConfigurationError") {};
var SurrealThrownError = class extends Data.TaggedError("SurrealThrownError") {};
var SurrealQueryError = class extends Data.TaggedError("SurrealQueryError") {};
var SurrealSerializationError = class extends Data.TaggedError("SurrealSerializationError") {};
var SurrealNotAllowedError = class extends Data.TaggedError("SurrealNotAllowedError") {
	constructor(fields) {
		super(fields);
		Object.defineProperty(this, "kind", {
			value: "NotAllowed",
			enumerable: false,
			writable: false
		});
	}
};
var SurrealNotFoundError = class extends Data.TaggedError("SurrealNotFoundError") {
	constructor(fields) {
		super(fields);
		Object.defineProperty(this, "kind", {
			value: "NotFound",
			enumerable: false,
			writable: false
		});
	}
};
var SurrealAlreadyExistsError = class extends Data.TaggedError("SurrealAlreadyExistsError") {};
var SurrealServerConnectionError = class extends Data.TaggedError("SurrealServerConnectionError") {};
/**
* The server's internal error, and the error of any kind this version does not know. `kind` is
* the kind as the server sent it, which is open: a newer server can send one not listed here.
*/
var SurrealServerInternalError = class extends Data.TaggedError("SurrealServerInternalError") {};
/**
* The delivery of every tag. The `satisfies` clause rejects this table unless it has exactly one
* entry for every tag in `SurrealError`, each a delivery, and the timeout alone left to its
* `sent` field. The table is frozen, so a mutable view of it cannot change what `deliveryOf`
* answers.
*/
const delivery = Object.freeze({
	SurrealConnectError: "never-sent",
	SurrealUnsupportedVersionError: "never-sent",
	SurrealConnectionUnavailableError: "never-sent",
	SurrealUnsupportedFeatureError: "never-sent",
	SurrealUsageError: "never-sent",
	SurrealEncodeError: "never-sent",
	SurrealAuthResolverError: "never-sent",
	SurrealExpressionError: "never-sent",
	SurrealTimeoutError: "by-sent-field",
	SurrealCallTerminatedError: "outcome-unknown",
	SurrealEndpointTerminatedError: "outcome-unknown",
	SurrealTransactionOutcomeUnknownError: "outcome-unknown",
	SurrealProtocolError: "outcome-unknown",
	SurrealHttpError: "outcome-unknown",
	SurrealAuthenticationError: "answered",
	SurrealDecodeError: "answered",
	SurrealImportError: "answered",
	SurrealLiveClosedError: "answered",
	SurrealUnsuccessfulApiError: "answered",
	SurrealValidationError: "answered",
	SurrealConfigurationError: "answered",
	SurrealThrownError: "answered",
	SurrealQueryError: "answered",
	SurrealSerializationError: "answered",
	SurrealNotAllowedError: "answered",
	SurrealNotFoundError: "answered",
	SurrealAlreadyExistsError: "answered",
	SurrealServerConnectionError: "answered",
	SurrealServerInternalError: "answered"
});
/**
* Whether the request behind this error reached the server. It also takes a timeout whose `sent`
* is not known to the compiler, which is a member of no union, and reads the field when it runs.
*/
const deliveryOf = (error) => {
	if (error._tag === "SurrealTimeoutError") return error.sent ? "outcome-unknown" : "never-sent";
	if (error._tag === "SurrealConnectError" && hasDelivery(error.cause)) return deliveryOf(error.cause);
	return delivery[error._tag];
};
/**
* True for a value whose tag is in the delivery table: what `deliveryOf` reads the cause of a
* failed start by. It reads the tag alone, so it is not the guard a caller narrows with, which
* is `isSurrealError` below.
*/
const hasDelivery = (value) => typeof value === "object" && value !== null && "_tag" in value && typeof value._tag === "string" && Object.hasOwn(delivery, value._tag);
/** The class of every tag. The `satisfies` clause rejects the table unless it names each tag once. */
const errorClasses = {
	SurrealConnectError,
	SurrealUnsupportedVersionError,
	SurrealConnectionUnavailableError,
	SurrealUnsupportedFeatureError,
	SurrealUsageError,
	SurrealEncodeError,
	SurrealAuthResolverError,
	SurrealTimeoutError,
	SurrealCallTerminatedError,
	SurrealEndpointTerminatedError,
	SurrealImportError,
	SurrealTransactionOutcomeUnknownError,
	SurrealProtocolError,
	SurrealHttpError,
	SurrealAuthenticationError,
	SurrealDecodeError,
	SurrealLiveClosedError,
	SurrealUnsuccessfulApiError,
	SurrealValidationError,
	SurrealConfigurationError,
	SurrealThrownError,
	SurrealQueryError,
	SurrealSerializationError,
	SurrealNotAllowedError,
	SurrealNotFoundError,
	SurrealAlreadyExistsError,
	SurrealServerConnectionError,
	SurrealServerInternalError,
	SurrealExpressionError
};
const classes = Object.values(errorClasses);
/**
* True when a value is one of the client's errors: an instance of a class this entry exports. A
* look-alike object with a `_tag` is not one.
*
* Code that holds a failure as `unknown`, as a library does that wraps the client's failure in an
* error of its own, narrows it here and then reads `deliveryOf`, so it keeps whether the request
* reached the server without naming every class:
*
* ```ts
* const delivery = isSurrealError(cause) ? deliveryOf(cause) : undefined;
* ```
*
* A value that is not the client's has no delivery: nothing says whether a request was sent for
* it, so `deliveryOf` does not take one (decision 32).
*/
const isSurrealError = (value) => classes.some((errorClass) => value instanceof errorClass);
/**
* True when the server reports a transaction conflict: the transaction that failed was not
* applied. Any statement can raise it.
*
* Trying again is safe for a call that is one transaction: the body of `withTransaction`, a
* `transaction([...])` batch, or a query of one statement. It is not for a query of several
* statements that are not one transaction: the statements before the failing one may have been
* applied, and trying again applies them twice. And the database undoes only its own writes: a
* body of `withTransaction` that does anything else, such as call another service, does it again
* when it is tried again.
*/
const isTransactionConflict = (error) => error instanceof SurrealQueryError && error.details?.kind === "TransactionConflict";
/**
* The timeout that passed, of a query error whose detail is `TimedOut`, as 2.2.2's
* `QueryError#timeout`: always a `Duration`, made of the plain `{ secs, nanos }` when the server
* sent that form. `undefined` for any other error or value.
*/
const timeoutOf = (error) => {
	if (!(error instanceof SurrealQueryError) || error.details?.kind !== "TimedOut") return void 0;
	const duration$1 = error.details.details.duration;
	return duration$1 instanceof Duration ? duration$1 : new Duration([duration$1.secs, duration$1.nanos]);
};

//#endregion
//#region src/BoundQuery.ts
/** The prefix of the name of an interpolated value. A name the caller chose is never reused. */
const generatedPrefix = "bind__";
/**
* The keys of the two ways this module makes a query from pieces. They are not exported, so no
* other module can make a query but through the constructor, `append` and `surql`.
*/
const fromPieces = Symbol("surrealdb/BoundQuery/fromPieces");
const fromTemplate = Symbol("surrealdb/BoundQuery/fromTemplate");
/**
* The key under which Node, Bun and Deno look for a value's `util.inspect` form, and call it with
* `(depth, options, inspect)`. It is the global registry's, so nothing is imported from `node:`.
*/
const INSPECT = Symbol.for("nodejs.util.inspect.custom");
const DIM = "\x1B[2m";
const RESET = "\x1B[0m";
const renderPieces = (pieces, named$1) => {
	const bindings = /* @__PURE__ */ new Map();
	const conflicts = [];
	for (const [name, value] of named$1) if (!bindings.has(name)) bindings.set(name, value);
	else if (!Object.is(bindings.get(name), value) && !conflicts.includes(name)) conflicts.push(name);
	let next = 0;
	let query$1 = "";
	for (const piece of pieces) {
		if ("text" in piece) {
			query$1 += piece.text;
			continue;
		}
		let name = `${generatedPrefix}${next++}`;
		while (bindings.has(name)) name = `${generatedPrefix}${next++}`;
		bindings.set(name, piece.value);
		query$1 += `$${name}`;
	}
	return {
		query: query$1,
		bindings: Object.freeze(Object.fromEntries(bindings)),
		conflicts: Object.freeze(conflicts)
	};
};
var BoundQueryValue = class BoundQueryValue {
	#pieces;
	#named;
	#rendered;
	constructor(query$1, bindings) {
		this.#pieces = Object.freeze([{ text: query$1 }]);
		this.#named = Object.freeze(Object.entries(bindings ?? {}));
	}
	static [fromPieces](pieces, named$1) {
		const made = new BoundQueryValue("");
		made.#pieces = Object.freeze(pieces);
		made.#named = Object.freeze(named$1);
		return made;
	}
	/** A template's text, with each value interpolated and each query spliced in whole. */
	static [fromTemplate](strings, values) {
		const pieces = [];
		const named$1 = [];
		strings.forEach((text$4, index) => {
			pieces.push({ text: text$4 });
			if (index >= values.length) return;
			const value = values[index];
			if (value instanceof BoundQueryValue) {
				pieces.push(...value.#pieces);
				named$1.push(...value.#named);
			} else pieces.push({ value });
		});
		return BoundQueryValue[fromPieces](pieces, named$1);
	}
	get #view() {
		this.#rendered ??= renderPieces(this.#pieces, this.#named);
		return this.#rendered;
	}
	/** The SurrealQL text, with each interpolated value written as its binding. */
	get query() {
		return this.#view.query;
	}
	/** The bindings, frozen: each name the text uses, without its `$`, and its value. */
	get bindings() {
		return this.#view.bindings;
	}
	/** The names that two bindings gave different values. A query with any is not sent. */
	get conflicts() {
		return this.#view.conflicts;
	}
	/** This query followed by another, or by more text. Neither is changed. */
	append(other) {
		if (typeof other === "string") return BoundQueryValue[fromPieces]([...this.#pieces, { text: other }], this.#named);
		return BoundQueryValue[fromPieces]([...this.#pieces, ...other.#pieces], [...this.#named, ...other.#named]);
	}
	/**
	* The form `util.inspect` gives the query, as 2.2.2 rendered it: the text, then each binding
	* under `--- Variables ---`, dimmed when the options say `colors`.
	*/
	[INSPECT](_depth, options, inspect) {
		const dim = options.colors === true ? DIM : "";
		const reset = options.colors === true ? RESET : "";
		const lines = [this.query];
		const bindings = Object.entries(this.bindings);
		if (bindings.length > 0) lines.push(`${dim}--- Variables ---${reset}`);
		for (const [name, value] of bindings) {
			const shown = inspect(value, { ...options }).replace(/\n/g, `\n${dim}-- `);
			lines.push(`${dim}-- $${name} = ${shown}${reset}`);
		}
		return lines.join("\n");
	}
};
const BoundQuery = BoundQueryValue;
/**
* A query from a template. Each value is sent as a binding, never as text, so it cannot change the
* query. A `BoundQuery` in the template is spliced in whole, with its bindings, and its names never
* collide with the template's.
*
* @example surql`SELECT * FROM person WHERE age > ${minimum} LIMIT ${10}`
*/
const surql = (strings, ...values) => BoundQueryValue[fromTemplate](strings, values);
const noBindings = Object.freeze({});
/**
* The text and the bindings an operation sends, from a text or a query and the bindings of its
* options. A name that two bindings give different values is refused, and nothing is sent.
*/
const render = (query$1, bindings) => {
	if (typeof query$1 !== "string" && !(query$1 instanceof BoundQueryValue)) {
		const cause = { reason: "not-a-query" };
		return Effect.fail(new SurrealEncodeError({
			path: "query",
			cause
		}));
	}
	const whole = bindings === void 0 ? query$1 : typeof query$1 === "string" ? new BoundQueryValue(query$1, bindings) : query$1.append(new BoundQueryValue("", bindings));
	if (typeof whole === "string") return Effect.succeed({
		query: whole,
		bindings: noBindings
	});
	const [conflict] = whole.conflicts;
	if (conflict !== void 0) {
		const cause = {
			reason: "binding-conflict",
			name: conflict
		};
		return Effect.fail(new SurrealEncodeError({
			path: `bindings.${conflict}`,
			cause
		}));
	}
	return Effect.succeed({
		query: whole.query,
		bindings: whole.bindings
	});
};

//#endregion
//#region src/Brand.ts
/**
* Makes the constructor of a brand. A brand is a type only, so making one is a type assertion,
* and this is the one place in the client where a brand is made.
*
* `Brand.nominal` in Effect does the same. It is not used because importing `effect/Brand` as a
* value loads Effect's schema modules, which the core entry must not load.
*/
const brand = () => (value) => value;
const Namespace = brand();
const Database = brand();
const AccessName = brand();
const AccessToken = brand();
const RefreshToken = brand();
const LiveQueryId = brand();

//#endregion
//#region src/internal/tokens.ts
/** The text of a JWT's payload, or nothing when the text is not a JWT. */
const payloadOf$1 = (jwt) => {
	const parts = jwt.split(".");
	if (parts.length !== 3) return void 0;
	const body = (parts[1] ?? "").replaceAll("-", "+").replaceAll("_", "/");
	const padded = body.padEnd(body.length + (4 - body.length % 4) % 4, "=");
	try {
		return atob(padded);
	} catch {
		return void 0;
	}
};
/** A JSON number at `at`, and where it ends. */
const NUMBER = /-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/y;
/**
* The number a top-level key of a JSON object holds, or nothing: when the text is not an object,
* when the key is not at its top level, or when its value is not a number. A key that appears
* inside a string or a nested value is not the key.
*/
const topLevelNumber = (json, key) => {
	let at = json.indexOf("{");
	if (at === -1 || json.slice(0, at).trim() !== "") return void 0;
	let depth = 0;
	/** The text of the last string read at depth 1, while it may still be a key. */
	let lastKey;
	while (at < json.length) {
		const char = json[at];
		if (char === "\"") {
			let end = at + 1;
			let text$4 = "";
			while (end < json.length && json[end] !== "\"") if (json[end] === "\\") {
				text$4 += json.slice(end, end + 2);
				end += 2;
			} else {
				text$4 += json[end];
				end += 1;
			}
			if (end >= json.length) return void 0;
			lastKey = depth === 1 ? text$4 : void 0;
			at = end + 1;
			continue;
		}
		if (char === "{" || char === "[") depth += 1;
		else if (char === "}" || char === "]") depth -= 1;
		else if (char === ":" && depth === 1 && lastKey === key) {
			let value = at + 1;
			while (json[value] === " " || json[value] === "\n" || json[value] === "	") value += 1;
			NUMBER.lastIndex = value;
			const found = NUMBER.exec(json);
			return found === null ? void 0 : Number(found[0]);
		}
		if (char !== " " && char !== "\n" && char !== "	" && char !== "\r" && char !== ":") {
			if (char !== "\"") lastKey = void 0;
		}
		at += 1;
	}
	return void 0;
};
/** The expiry of a JWT, in seconds since the epoch, or nothing when it has no usable `exp`. */
const expiryOf = (access) => {
	const payload = payloadOf$1(Redacted.value(access));
	if (payload === void 0) return void 0;
	const exp = topLevelNumber(payload, "exp");
	return exp !== void 0 && Number.isFinite(exp) ? exp : void 0;
};
/** How many seconds before its expiry a token is no longer reused. 2.2.2's `expiryMargin`. */
const EXPIRY_MARGIN = 60;
/**
* How long, in seconds, until a credential with `remaining` seconds left should be renewed
* (`tokens.ts` of 2.2.2): `margin` before it expires, unless it does not live much longer than
* the margin, when the expiry itself is used.
*/
const renewalDelay = (remaining, margin) => Math.min(remaining, Math.max(remaining - margin, margin));

//#endregion
//#region src/internal/sessions.ts
/**
* The call that authenticates a session with what its provider gave: a sign-in with credentials,
* an `authenticate` with a token, or none for no authentication (2.2.2's `ProvidedAuth`).
*/
const providedCall = (provided) => {
	if (provided === void 0) return void 0;
	if (Redacted.isRedacted(provided)) return {
		method: "authenticate",
		params: authenticateParams(provided),
		token: provided
	};
	return {
		method: "signin",
		params: [signinParams(provided)]
	};
};
/**
* A refresh token taken out of the ledger to be sent. Made only by `spend`, which takes the
* token out as it makes one, so a refresh token is spent once: a `refresh` call of the restore
* needs one, and a second `spend` of the same session finds nothing to give.
*/
var SpentRecord = class {
	#spent = true;
	access;
	refresh;
	constructor(access, refresh) {
		this.access = access;
		this.refresh = refresh;
		Object.freeze(this);
	}
	/** True for every record `spend` made. It reads a private field. */
	get genuine() {
		return this.#spent;
	}
};
/** Whether a token is still worth giving the server at `nowMillis`, by `margin` seconds. */
const reusable = (access, nowMillis, margin) => {
	const exp = expiryOf(access);
	if (exp === void 0) return false;
	const remaining = Math.max(exp - Math.floor(nowMillis / 1e3), 0);
	return remaining > renewalDelay(remaining, margin);
};
const entry = () => ({
	namespace: void 0,
	database: void 0,
	variables: /* @__PURE__ */ new Map(),
	access: void 0,
	refresh: void 0,
	provider: void 0,
	own: false
});
const isFields$5 = (value) => typeof value === "object" && value !== null && !Array.isArray(value);
const text = (value) => typeof value === "string" ? value : void 0;
/**
* The tokens of a sign-in, a sign-up or a refresh. A server of 2.x answers the access token as
* text; a later one answers `{ access, refresh }` (`engine/rpc.ts:607-620`). Anything else holds
* no token the transport can keep.
*/
const tokensOf = (value) => {
	const plain = text(value);
	if (plain !== void 0) return {
		access: AccessToken(Redacted.make(plain)),
		refresh: void 0
	};
	if (!isFields$5(value)) return void 0;
	const access = text(value.access) ?? text(value.token);
	if (access === void 0) return void 0;
	const refresh = text(value.refresh);
	return {
		access: AccessToken(Redacted.make(access)),
		refresh: refresh === void 0 ? void 0 : RefreshToken(Redacted.make(refresh))
	};
};
/**
* The parameter of a `signin` for credentials (`internal/build-rpc-auth.ts` of 2.2.2): a bearer
* key by access method, a record user by access method, with the method's variables, or a system
* user by name and password, through an access method when one is named. The password and the
* key are exposed here, into the request, and nowhere else.
*/
const signinParams = (credentials) => {
	if ("key" in credentials) {
		const params$1 = {
			ac: credentials.access,
			key: Redacted.value(credentials.key)
		};
		if (credentials.namespace !== void 0) params$1.ns = credentials.namespace;
		if (credentials.database !== void 0) params$1.db = credentials.database;
		return params$1;
	}
	if ("variables" in credentials) return {
		...credentials.variables,
		ac: credentials.access,
		ns: credentials.namespace,
		db: credentials.database
	};
	const params = {
		user: credentials.username,
		pass: Redacted.value(credentials.password)
	};
	if (credentials.access !== void 0) params.ac = credentials.access;
	if (credentials.namespace !== void 0) params.ns = credentials.namespace;
	if (credentials.database !== void 0) params.db = credentials.database;
	return params;
};
/** The parameter of a `refresh`: the pair of tokens, exposed into the request. */
const refreshParams = (spent) => ({
	access: Redacted.value(spent.access),
	refresh: Redacted.value(spent.refresh)
});
/** The parameter of an `authenticate`: the token, exposed into the request. */
const authenticateParams = (token) => [Redacted.value(token)];
/** A name for a namespace or a database from a call: text, `null` to clear, else unchanged. */
const selection = (value, make$3, current) => {
	if (value === null) return void 0;
	const name = text(value);
	return name === void 0 ? current : make$3(name);
};
/**
* The calls by which a caller authenticates a session as someone of its own choosing. A call the
* ledger is told of is the caller's: a restore's and a renewal's own calls are not observed.
*/
const callerAuthenticates = (method) => method === "signin" || method === "signup" || method === "authenticate" || method === "refresh";
/** The provider a restore may use: none once the caller authenticated the session itself. */
const providerOf = (state) => state.own ? void 0 : state.provider;
/** A round trip through a codec: what the server would receive. */
const copyThrough = (codec) => (value) => codec.decode(codec.encode(value));
/**
* A new ledger. `changed` is called after each change of what it holds, so that a watcher of a
* session's view reads it again (ruling 4: the `auth` and `using` views). Plain synchronous code
* that does not throw.
*/
const makeLedger = (copy$1, changed = () => void 0) => {
	/** The connection's own session is the key `undefined`; it always exists. */
	const entries = new Map([[void 0, entry()]]);
	const clearAuth = (state) => {
		state.access = void 0;
		state.refresh = void 0;
	};
	const keep$2 = (state, tokens) => {
		if (tokens === void 0) return;
		state.access = tokens.access;
		state.refresh = tokens.refresh;
	};
	const observe$1 = (call, delivered) => {
		if (call.method === "attach") {
			if (delivered.kind === "answered" && call.session !== void 0) entries.set(call.session, entries.get(call.session) ?? entry());
			return;
		}
		const state = entries.get(call.session);
		if (state === void 0) return;
		if (delivered.kind !== "refused" && callerAuthenticates(call.method)) state.own = true;
		if (delivered.kind === "unknown" && call.method !== "refresh" && callerAuthenticates(call.method)) {
			clearAuth(state);
			return;
		}
		if (call.method === "refresh") {
			if (delivered.kind !== "refused") state.refresh = void 0;
			if (delivered.kind === "answered") keep$2(state, tokensOf(delivered.value));
			return;
		}
		if (delivered.kind === "refused") return;
		const params = call.params ?? [];
		switch (call.method) {
			case "detach":
				if (call.session !== void 0) entries.delete(call.session);
				return;
			case "use": {
				const chosen = delivered.kind === "answered" && isFields$5(delivered.value) ? delivered.value : void 0;
				state.namespace = selection(chosen?.namespace ?? params[0], Namespace, state.namespace);
				state.database = selection(chosen?.database ?? params[1], Database, state.database);
				return;
			}
			case "let": {
				const name = text(params[0]);
				if (name !== void 0) state.variables.set(name, copy$1(params[1]));
				return;
			}
			case "unset": {
				const name = text(params[0]);
				if (name !== void 0) state.variables.delete(name);
				return;
			}
			case "signin":
			case "signup":
				if (delivered.kind === "answered") keep$2(state, tokensOf(delivered.value));
				return;
			case "authenticate": {
				if (delivered.kind !== "answered") return;
				const token = text(params[0]);
				if (token !== void 0) keep$2(state, tokensOf(token));
				return;
			}
			case "invalidate":
				clearAuth(state);
				return;
			case "reset":
				state.namespace = void 0;
				state.database = void 0;
				state.variables.clear();
				clearAuth(state);
				return;
			case "revoke": {
				const revoked = isFields$5(params[0]) ? text(params[0].refresh) : void 0;
				if (delivered.kind === "answered" && revoked !== void 0 && state.refresh !== void 0 && Redacted.value(state.refresh) === revoked) state.refresh = void 0;
				return;
			}
		}
	};
	const view = (session$1) => {
		const state = entries.get(session$1);
		if (state === void 0) return void 0;
		return {
			namespace: state.namespace,
			database: state.database,
			variables: Object.fromEntries([...state.variables].map(([name, value]) => [name, copy$1(value)])),
			access: state.access,
			refresh: state.refresh,
			own: state.own,
			provider: providerOf(state)
		};
	};
	const plan = (session$1, nowMillis, renewal$1 = {
		margin: EXPIRY_MARGIN,
		invalidate: false
	}) => {
		const state = entries.get(session$1);
		if (state === void 0) return void 0;
		const calls = [];
		if (session$1 !== void 0) calls.push({
			method: "attach",
			session: session$1
		});
		if (state.namespace !== void 0 || state.database !== void 0) calls.push({
			method: "use",
			params: [state.namespace, state.database],
			...session$1 === void 0 ? {} : { session: session$1 }
		});
		for (const [name, value] of state.variables) calls.push({
			method: "let",
			params: [name, copy$1(value)],
			...session$1 === void 0 ? {} : { session: session$1 }
		});
		const access = state.access;
		return {
			session: session$1,
			calls,
			auth: renewal$1.invalidate ? {
				token: void 0,
				credentials: void 0,
				refresh: false
			} : {
				token: access !== void 0 && reusable(access, nowMillis, renewal$1.margin) ? access : void 0,
				credentials: providerOf(state),
				refresh: access !== void 0 && state.refresh !== void 0
			}
		};
	};
	const spend = (session$1) => {
		const state = entries.get(session$1);
		if (state?.access === void 0 || state.refresh === void 0) return void 0;
		const spent = new SpentRecord(state.access, state.refresh);
		state.refresh = void 0;
		return spent;
	};
	/** The ledger's operations, each followed by `changed`. */
	const told = (operation$1) => (...args) => {
		const result = operation$1(...args);
		changed();
		return result;
	};
	return {
		observe: told(observe$1),
		view,
		sessions: () => [...entries.keys()],
		provide: told((session$1, provider) => {
			const state = entries.get(session$1);
			if (state === void 0) return;
			state.provider = provider;
			state.own = false;
		}),
		providerOf: (session$1) => {
			const state = entries.get(session$1);
			return state === void 0 ? void 0 : providerOf(state);
		},
		plan,
		spend,
		authenticated: told((session$1, tokens) => {
			const state = entries.get(session$1);
			if (state !== void 0) keep$2(state, tokens);
		}),
		unauthenticated: told((session$1) => {
			const state = entries.get(session$1);
			if (state !== void 0) clearAuth(state);
		}),
		refusedRestore: told((call) => {
			const state = entries.get(call.session);
			if (state === void 0) return;
			switch (call.method) {
				case "attach":
					if (call.session !== void 0) entries.delete(call.session);
					return;
				case "use":
					state.namespace = void 0;
					state.database = void 0;
					return;
				case "let": {
					const name = text(call.params?.[0]);
					if (name !== void 0) state.variables.delete(name);
					return;
				}
			}
		})
	};
};

//#endregion
//#region src/internal/session-view.ts
/** How a call ended, as far as its effect on its session goes. */
const deliveredOf$2 = (exit) => {
	if (Exit.isSuccess(exit)) return {
		kind: "answered",
		value: exit.value
	};
	const found = Exit.findErrorOption(exit);
	if (found._tag === "None") return { kind: "unknown" };
	switch (deliveryOf(found.value)) {
		case "outcome-unknown": return { kind: "unknown" };
		case "answered":
		case "never-sent": return { kind: "refused" };
	}
};
/**
* A ledger whose views can be watched. Each change of the ledger publishes a revision; a watcher
* reads the view again at each, the latest first, so it misses no change made after it began.
*/
const watchedLedger = (copy$1) => Effect.map(PubSub.unbounded({ replay: 1 }), (revisions) => {
	let revision = 0;
	PubSub.publishUnsafe(revisions, revision);
	const ledger = makeLedger(copy$1, () => {
		revision += 1;
		PubSub.publishUnsafe(revisions, revision);
	});
	const session$1 = (key) => {
		const current = Effect.sync(() => ledger.view(key));
		return Object.freeze({
			current,
			changes: Stream.mapEffect(Stream.fromPubSub(revisions), () => current)
		});
	};
	return {
		ledger,
		session: session$1
	};
});
/** A new ledger, whose variables are copied with `copy`, the transport's own `copy`. */
const sessionLedger = (copy$1) => Effect.map(watchedLedger(copy$1), ({ ledger, session: session$1 }) => Object.freeze({
	observe: (call, request) => Effect.onExit(request, (exit) => Effect.sync(() => ledger.observe({
		method: call.method,
		params: call.params,
		...call.session === void 0 ? {} : { session: call.session }
	}, deliveredOf$2(exit)))),
	session: session$1,
	credentials: (key, provider) => Effect.sync(() => ledger.provide(key, provider))
}));

//#endregion
//#region src/transport/Transport.ts
var Transport_exports = {};
__export(Transport_exports, {
	SurrealTransport: () => SurrealTransport,
	capabilityNames: () => capabilityNames,
	connection: () => connection,
	sessionLedger: () => sessionLedger
});
/** The identity of one transport's connection. An instance of a class this file does not export. */
var ConnectionRecord = class {
	#connection = true;
	constructor() {
		Object.freeze(this);
	}
	/** True for every identity `connection` made. It reads a private field. */
	get genuine() {
		return this.#connection;
	}
};
/**
* Makes the identity of a new connection. A transport calls it once, when its layer is built, and
* puts it in its own shape and in every capability it grants. It takes nothing, so it can make a
* new identity and never one that exists.
*/
const connection = () => new ConnectionRecord();
var SurrealTransport = class extends Context.Service()("surrealdb/Transport") {};
/** The one list of capability names. */
const capabilityNames = [
	"live",
	"sessions",
	"transactions",
	"streaming",
	"endpoints",
	"transfer"
];

//#endregion
//#region src/Capability.ts
var Capability_exports = {};
__export(Capability_exports, {
	Endpoints: () => Endpoints,
	Live: () => Live,
	Sessions: () => Sessions,
	Streaming: () => Streaming,
	Transactions: () => Transactions,
	Transfer: () => Transfer,
	byName: () => byName,
	names: () => names
});
/** The one list of capability names. */
const names = capabilityNames;
/** Live queries: `live` and `liveOf`. */
var Live = class extends Context.Service()("surrealdb/Capability/Live") {};
/** More than one session on a connection: `newSession`. */
var Sessions = class extends Context.Service()("surrealdb/Capability/Sessions") {};
/** Interactive transactions: `withTransaction`. */
var Transactions = class extends Context.Service()("surrealdb/Capability/Transactions") {};
/** Rows delivered while the query still runs: `queryRows`. */
var Streaming = class extends Context.Service()("surrealdb/Capability/Streaming") {};
/**
* The server's HTTP endpoints beside `/rpc`, with the session's namespace, database and token:
* `exportModel` and the custom API's endpoint. The WebSocket and HTTP transports grant it.
*/
var Endpoints = class extends Context.Service()("surrealdb/Capability/Endpoints") {};
/** An import and an export of SurrealQL: `import`, `export` and `exportStream`. */
var Transfer = class extends Context.Service()("surrealdb/Capability/Transfer") {};
/**
* The service of each capability, by name. The `satisfies` clause rejects this table unless it
* has an entry for every name, each granting the capability it is filed under.
*/
const byName = {
	live: Live,
	sessions: Sessions,
	transactions: Transactions,
	streaming: Streaming,
	endpoints: Endpoints,
	transfer: Transfer
};

//#endregion
//#region src/Expr.ts
/** Writes an expression that may be nothing. */
const write = (expression, ctx) => expression ? expression.toSQL(ctx) : "";
/** Says an expression cannot be written. */
const failed = (ctx, reason) => ctx.fail ? ctx.fail(reason) : "";
/**
* Makes a `BoundQuery` of an expression. Each value is held apart from the text while it is
* written, by a mark that holds a nonce, and becomes an interpolated value of the query, as
* `surql` makes them.
*/
const expr = (expression) => Effect.suspend(() => {
	const nonce = crypto.randomUUID();
	const values = [];
	const reasons = [];
	const ctx = {
		def: (value) => {
			values.push(value);
			return `\u0000${nonce}:${values.length - 1}\u0000`;
		},
		fail: (reason$1) => {
			reasons.push(reason$1);
			return "";
		}
	};
	let text$4;
	try {
		text$4 = write(expression, ctx);
	} catch (cause) {
		return Effect.fail(new SurrealExpressionError({
			reason: "threw",
			cause
		}));
	}
	const [reason] = reasons;
	if (reason !== void 0) return Effect.fail(new SurrealExpressionError({
		reason,
		cause: void 0
	}));
	const strings = [];
	const ordered = [];
	const mark = new RegExp(`\\u0000${nonce}:(\\d+)\\u0000`, "g");
	let from = 0;
	for (const found of text$4.matchAll(mark)) {
		strings.push(text$4.slice(from, found.index));
		ordered.push(values[Number(found[1])]);
		from = found.index + found[0].length;
	}
	strings.push(text$4.slice(from));
	const template = Object.assign(strings, { raw: strings });
	return Effect.succeed(surql(template, ...ordered));
});
/**
* Raw SurrealQL, written as it is given. Use it only where no other operator fits: text written
* here is not a binding, and text from outside can change the query.
*/
const raw = (text$4) => ({ toSQL: () => text$4 });
/** A comparison of a field with a value: the value a binding, the field written as it is given. */
const compare = (operator) => (field, value) => ({ toSQL: (ctx) => `${field} ${operator} ${ctx.def(value)}` });
/** `field = value` */
const eq = compare("=");
/** `field == value`: exact equality. */
const eeq = compare("==");
/** `field != value` */
const ne = compare("!=");
/** `field > value` */
const gt = compare(">");
/** `field >= value` */
const gte = compare(">=");
/** `field < value` */
const lt = compare("<");
/** `field <= value` */
const lte = compare("<=");
/** `field CONTAINS value` */
const contains = compare("CONTAINS");
/** `field CONTAINSANY value` */
const containsAny = compare("CONTAINSANY");
/** `field CONTAINSALL value` */
const containsAll = compare("CONTAINSALL");
/** `field CONTAINSNONE value` */
const containsNone = compare("CONTAINSNONE");
/** `field INSIDE value` */
const inside = compare("INSIDE");
/** `field OUTSIDE geometry` */
const outside = compare("OUTSIDE");
/** `field INTERSECTS geometry` */
const intersects = compare("INTERSECTS");
/** A full-text match, `field @@ query`, or `field @ref@ query` with a reference number. */
const matches = (field, query$1, ref) => ({ toSQL: (ctx) => `${field} ${Number.isInteger(ref) ? `@${ref}@` : "@@"} ${ctx.def(query$1)}` });
/**
* A nearest-neighbour search, `field <|n|> value`, `field <|n,metric|> value` or
* `field <|n,ef|> value`. A count that is not an integer, or a metric that is not a word, cannot
* be written.
*/
const knn = (field, value, neighbors, metricOrEf) => ({ toSQL: (ctx) => {
	if (!Number.isInteger(neighbors)) return failed(ctx, "neighbors must be an integer");
	if (metricOrEf !== void 0 && !Number.isInteger(metricOrEf) && !/^\w+$/.test(String(metricOrEf))) return failed(ctx, "metric is invalid");
	const extra = metricOrEf === void 0 ? "" : `,${metricOrEf}`;
	return `${field} <|${neighbors}${extra}|> ${ctx.def(value)}`;
} });
/** Joins expressions; nothing is left out but what writes nothing. */
const join = (operator) => (...expressions) => ({ toSQL: (ctx) => {
	const parts = expressions.map((each) => write(each, ctx)).filter((part) => part !== "");
	if (parts.length === 0) return "";
	if (parts.length === 1) return parts[0] ?? "";
	return `(${parts.join(` ${operator} `)})`;
} });
/** Every expression holds. */
const and = join("AND");
/** At least one expression holds. */
const or = join("OR");
/** The expression does not hold. Nothing, when it writes nothing. */
const not = (expression) => ({ toSQL: (ctx) => {
	const text$4 = write(expression, ctx);
	return text$4 === "" ? "" : `NOT(${text$4})`;
} });
/** `low <= field <= high`, as `and(gte(field, low), lte(field, high))`. */
const between = (field, low, high) => ({ toSQL: (ctx) => and(gte(field, low), lte(field, high)).toSQL(ctx) });

//#endregion
//#region src/internal/renewal.ts
const same$1 = (a, b) => a !== void 0 && b !== void 0 && Redacted.value(a) === Redacted.value(b);
/** The margin in seconds. */
const marginOf = (options) => options.expiryMargin === void 0 ? EXPIRY_MARGIN : Duration$1.toMillis(options.expiryMargin) / 1e3;
/**
* One renewal of the session that holds `held`: true when the session was authenticated again,
* false when there was no way to. It fails as the way it tried failed.
*/
const attempt$1 = (target, held) => Effect.gen(function* () {
	const identities = yield* target.renewal.identities;
	const view = yield* target.view.current;
	if (!same$1(view?.access, held)) return true;
	const provider = view?.provider;
	if (provider !== void 0) {
		const provided = yield* provider;
		if (provided === void 0) return false;
		const asked = yield* target.view.current;
		if (!same$1(asked?.access, held) || asked?.provider !== provider) return true;
		const renewed = Redacted.isRedacted(provided) ? Effect.as(target.renewal.authenticate(provided, identities), provided) : Effect.map(target.renewal.signin(provided, identities), (tokens) => tokens.access);
		const token = yield* Effect.catch(renewed, (error) => Effect.flatMap(target.renewal.superseded(identities), (superseded) => superseded ? Effect.succeed(void 0) : Effect.fail(error)));
		if (token === void 0) return true;
		const now = yield* target.view.current;
		if (same$1(now?.access, token)) yield* target.handOver(provider);
		return true;
	}
	const refresh = view?.refresh;
	if (refresh === void 0) return false;
	yield* target.session.refresh({
		access: held,
		refresh
	});
	return true;
});
/** Renews the session that holds `tokens` when its time comes; forked, so a new token waits. */
const renewal = (target, options, scope, tokens) => Effect.gen(function* () {
	if (tokens === void 0) return;
	const exp = expiryOf(tokens.access);
	if (exp === void 0) return;
	const now = yield* Clock.currentTimeMillis;
	const remaining = Math.max(exp - Math.floor(now / 1e3), 0);
	yield* Effect.sleep(Duration$1.seconds(renewalDelay(remaining, marginOf(options))));
	yield* Effect.forkIn(renew(target, options, tokens.access, exp), scope);
});
const renew = (target, options, held, exp) => Effect.gen(function* () {
	const giveUp = Effect.gen(function* () {
		const view = yield* target.view.current;
		if (same$1(view?.access, held)) yield* Effect.ignore(target.session.invalidate);
	});
	if (options.invalidateOnExpiry === true) return yield* giveUp;
	let failure;
	const tried = Effect.tapError(attempt$1(target, held), (error) => Effect.suspend(() => {
		const first = failure === void 0;
		failure = error;
		return first ? target.report(error) : Effect.void;
	}));
	let done = yield* Effect.option(tried);
	if (!Option.isSome(done)) {
		const now = yield* Clock.currentTimeMillis;
		const left = exp * 1e3 - now;
		if (left > 0) {
			const retried = yield* Effect.timeoutOption(Effect.andThen(Effect.sleep("1 second"), Effect.retry(tried, Schedule.exponential("2 seconds"))), Duration$1.millis(left));
			if (Option.isSome(retried)) done = retried;
		}
	}
	if (Option.isSome(done) && done.value) return;
	yield* giveUp;
	if (failure !== void 0) {
		yield* target.report(failure);
		yield* Effect.logWarning("surrealdb: a session could not be renewed before its token expired, and was invalidated", failure);
	}
});
/** Watches a session's tokens for as long as the scope is open, and renews each in time. */
const renewing = (target, options) => Effect.gen(function* () {
	const scope = yield* Effect.scope;
	const waiting = yield* FiberHandle.make();
	yield* Effect.forkIn(Stream.runForEach(target.session.tokens.changes, (tokens) => FiberHandle.run(waiting, renewal(target, options, scope, tokens))), scope, { startImmediately: true });
});

//#endregion
//#region src/internal/server-error.ts
const isFields$4 = (value) => typeof value === "object" && value !== null && !Array.isArray(value);
const kindOf$1 = (raw$1) => isFields$4(raw$1) && typeof raw$1.kind === "string" ? raw$1.kind : void 0;
/** The `details` of a detail, when it has them. */
const innerOf = (raw$1) => isFields$4(raw$1) && isFields$4(raw$1.details) ? raw$1.details : void 0;
/** One text field of a detail's `details`. */
const textOf$3 = (raw$1, field) => {
	const value = innerOf(raw$1)?.[field];
	return typeof value === "string" ? value : void 0;
};
/** A detail whose `details` hold one text field. */
const named = (kind, field, raw$1) => {
	const value = textOf$3(raw$1, field);
	if (value === void 0) return void 0;
	const details = { [field]: value };
	return {
		kind,
		details
	};
};
const auth = (raw$1) => {
	const kind = kindOf$1(raw$1);
	switch (kind) {
		case "TokenExpired":
		case "SessionExpired":
		case "InvalidAuth":
		case "UnexpectedAuth":
		case "MissingUserOrPass":
		case "NoSigninTarget":
		case "InvalidPass":
		case "TokenMakingFailed":
		case "InvalidSignup": return { kind };
		case "InvalidRole": return named(kind, "name", raw$1);
		case "NotAllowed": {
			const actor = textOf$3(raw$1, "actor");
			const action = textOf$3(raw$1, "action");
			const resource = textOf$3(raw$1, "resource");
			if (actor === void 0 || action === void 0 || resource === void 0) return void 0;
			return {
				kind,
				details: {
					actor,
					action,
					resource
				}
			};
		}
	}
	return void 0;
};
const validation = (raw$1) => {
	const kind = kindOf$1(raw$1);
	switch (kind) {
		case "Parse":
		case "InvalidRequest":
		case "InvalidParams":
		case "NamespaceEmpty":
		case "DatabaseEmpty": return { kind };
		case "InvalidParameter": return named(kind, "name", raw$1);
		case "InvalidContent":
		case "InvalidMerge": return named(kind, "value", raw$1);
	}
	return void 0;
};
const configuration = (raw$1) => {
	const kind = kindOf$1(raw$1);
	switch (kind) {
		case "LiveQueryNotSupported":
		case "BadLiveQueryConfig":
		case "BadGraphqlConfig": return { kind };
	}
	return void 0;
};
const query = (raw$1) => {
	const kind = kindOf$1(raw$1);
	switch (kind) {
		case "NotExecuted":
		case "Cancelled":
		case "TransactionConflict": return { kind };
		case "TimedOut": {
			const duration$1 = innerOf(raw$1)?.duration;
			if (duration$1 instanceof Duration) return {
				kind,
				details: { duration: duration$1 }
			};
			if (isFields$4(duration$1) && typeof duration$1.secs === "number" && typeof duration$1.nanos === "number") return {
				kind,
				details: { duration: {
					secs: duration$1.secs,
					nanos: duration$1.nanos
				} }
			};
			return void 0;
		}
	}
	return void 0;
};
const serialization = (raw$1) => {
	const kind = kindOf$1(raw$1);
	switch (kind) {
		case "Serialization":
		case "Deserialization": return { kind };
	}
	return void 0;
};
const notAllowed = (raw$1) => {
	const kind = kindOf$1(raw$1);
	switch (kind) {
		case "Scripting": return { kind };
		case "Auth": {
			const details = auth(innerOf(raw$1));
			return details === void 0 ? void 0 : {
				kind,
				details
			};
		}
		case "Method":
		case "Function":
		case "Target": return named(kind, "name", raw$1);
	}
	return void 0;
};
const notFound = (raw$1) => {
	const kind = kindOf$1(raw$1);
	switch (kind) {
		case "Transaction": return { kind };
		case "Session": {
			const id = innerOf(raw$1)?.id;
			if (id !== null && typeof id !== "string") return void 0;
			return {
				kind,
				details: { id }
			};
		}
		case "Record": return named(kind, "id", raw$1);
		case "Method":
		case "Table":
		case "Namespace":
		case "Database": return named(kind, "name", raw$1);
	}
	return void 0;
};
const alreadyExists = (raw$1) => {
	const kind = kindOf$1(raw$1);
	switch (kind) {
		case "Session":
		case "Record": return named(kind, "id", raw$1);
		case "Table":
		case "Namespace":
		case "Database": return named(kind, "name", raw$1);
	}
	return void 0;
};
const serverConnection = (raw$1) => {
	const kind = kindOf$1(raw$1);
	switch (kind) {
		case "Uninitialised":
		case "AlreadyConnected": return { kind };
	}
	return void 0;
};
/** A detail of a kind for which 2.2.2 has no union, kept in the open shape of the wire. */
const open$3 = (raw$1) => {
	const kind = kindOf$1(raw$1);
	if (kind === void 0) return void 0;
	const details = innerOf(raw$1);
	return details === void 0 ? { kind } : {
		kind,
		details
	};
};
/**
* The wire's `cause`, and its cause in turn, as 2.2.2's `parseCause` read it: a cause with no
* message, or one that is not an object, ends the chain. Its detail is kept as an open one.
*/
const causeOf$2 = (raw$1, depth = 0) => {
	if (depth >= MAX_CAUSE_DEPTH$1) return void 0;
	if (!isFields$4(raw$1) || typeof raw$1.message !== "string") return void 0;
	return Object.freeze({
		kind: typeof raw$1.kind === "string" && raw$1.kind.length > 0 ? raw$1.kind : "Internal",
		message: raw$1.message,
		details: open$3(raw$1.details),
		cause: causeOf$2(raw$1.cause, depth + 1)
	});
};
/** How many causes are read at most: far more than a server nests, few enough for any stack. */
const MAX_CAUSE_DEPTH$1 = 32;
/**
* The legacy JSON-RPC codes, for a server that sends no `kind` (`parse-error.ts:51-70`).
* `Connection` is the kind the server calls a connection error.
*/
const kindByCode = Object.freeze({
	[-32700]: "Validation",
	[-32600]: "Validation",
	[-32601]: "NotFound",
	[-32602]: "NotAllowed",
	[-32603]: "Validation",
	[-32604]: "Configuration",
	[-32605]: "Configuration",
	[-32606]: "Configuration",
	[-32e3]: "Internal",
	[-32001]: "Connection",
	[-32002]: "NotAllowed",
	[-32003]: "Query",
	[-32004]: "Query",
	[-32005]: "Query",
	[-32009]: "Query",
	[-32006]: "Thrown",
	[-32007]: "Serialization",
	[-32008]: "Serialization"
});
/**
* The server's error as a tagged error. `raw` is the error of an RPC answer, `{ code, message,
* kind?, details? }`, or the result of a failed statement, whose message is in `result`. Anything
* else is read as an internal error whose message is empty: the server said it failed, and not
* how.
*/
const readServerError = (raw$1, source = {}) => {
	const fields = isFields$4(raw$1) ? raw$1 : {};
	const code = typeof fields.code === "number" ? fields.code : 0;
	const message = typeof fields.message === "string" ? fields.message : typeof fields.result === "string" ? fields.result : "";
	const sent = typeof fields.kind === "string" && fields.kind.length > 0 ? fields.kind : void 0;
	const kind = sent ?? (code === 0 ? void 0 : kindByCode[code]) ?? "Internal";
	let details = fields.details;
	if (isFields$4(details) && details.kind === kind && isFields$4(details.details)) details = details.details;
	const statement$1 = source.statement;
	const cause = causeOf$2(fields.cause);
	const base = cause === void 0 ? {
		code,
		message,
		statement: statement$1
	} : {
		code,
		message,
		statement: statement$1,
		cause
	};
	switch (kind) {
		case "Validation": return new SurrealValidationError({
			...base,
			details: validation(details)
		});
		case "Configuration": return new SurrealConfigurationError({
			...base,
			details: configuration(details)
		});
		case "Thrown": return new SurrealThrownError({
			...base,
			details: open$3(details)
		});
		case "Query": return new SurrealQueryError({
			...base,
			details: query(details)
		});
		case "Serialization": return new SurrealSerializationError({
			...base,
			details: serialization(details)
		});
		case "NotAllowed": return new SurrealNotAllowedError({
			...base,
			details: notAllowed(details)
		});
		case "NotFound": return new SurrealNotFoundError({
			...base,
			details: notFound(details)
		});
		case "AlreadyExists": return new SurrealAlreadyExistsError({
			...base,
			details: alreadyExists(details)
		});
		case "Connection": return new SurrealServerConnectionError({
			...base,
			details: serverConnection(details)
		});
	}
	return new SurrealServerInternalError({
		...base,
		kind,
		details: open$3(details)
	});
};

//#endregion
//#region src/Trace.ts
/** The kinds of trace, in the order the server takes them. */
const TRACE_KINDS = [
	"relations",
	"references",
	"links",
	"variables",
	"subscriptions"
];
/** The kinds a call asks for, in the server's order and without repeats. None asks for all. */
const traceKindsOf = (kinds) => {
	const asked = kinds.length > 0 ? kinds : TRACE_KINDS;
	return TRACE_KINDS.filter((kind) => asked.includes(kind));
};
const isFields$3 = (value) => typeof value === "object" && value !== null && !Array.isArray(value);
/** The tuples of one part of a wire trace. */
const tuples = (part) => Array.isArray(part) ? part.filter((entry$2) => Array.isArray(entry$2)) : [];
const recordOf = (value) => value instanceof _RecordId ? value : void 0;
const isTraceKind = (value) => TRACE_KINDS.some((kind) => kind === value);
/** Reads the trace of a statement off the wire. Anything that is not one, or is empty, is none. */
const readTrace = (raw$1) => {
	if (!isFields$3(raw$1)) return void 0;
	const relations = tuples(raw$1.relations).flatMap(([from, edge, to]) => {
		const walked = recordOf(edge);
		if (walked === void 0) return [];
		const start = recordOf(from);
		const end = recordOf(to);
		return [{
			...start === void 0 ? {} : { in: start },
			edge: walked,
			...end === void 0 ? {} : { out: end }
		}];
	});
	const references = tuples(raw$1.references).flatMap(([from, to]) => {
		const referrer = recordOf(from);
		const referenced = recordOf(to);
		return referrer === void 0 || referenced === void 0 ? [] : [{
			referrer,
			referenced
		}];
	});
	const links = tuples(raw$1.links).flatMap(([from, field, to]) => {
		const record$1 = recordOf(from);
		const target = recordOf(to);
		return record$1 === void 0 || target === void 0 || typeof field !== "string" ? [] : [{
			record: record$1,
			field,
			target
		}];
	});
	const variables = isFields$3(raw$1.variables) && Object.keys(raw$1.variables).length > 0 ? Object.freeze({ ...raw$1.variables }) : void 0;
	const subscriptions = Array.isArray(raw$1.subscriptions) ? raw$1.subscriptions.filter((id) => id instanceof Uuid) : [];
	const truncated = Array.isArray(raw$1.truncated) ? raw$1.truncated.filter(isTraceKind) : [];
	const trace = {
		...relations.length === 0 ? {} : { relations },
		...references.length === 0 ? {} : { references },
		...links.length === 0 ? {} : { links },
		...variables === void 0 ? {} : { variables },
		...subscriptions.length === 0 ? {} : { subscriptions },
		...raw$1.partial === true ? { partial: true } : {},
		...truncated.length === 0 ? {} : { truncated }
	};
	return Object.keys(trace).length === 0 ? void 0 : Object.freeze(trace);
};
/** The entries of `items`, each kept once, by `key`, in the order they first came. */
const unique = (items, key) => {
	if (items === void 0) return void 0;
	const seen = /* @__PURE__ */ new Set();
	return items.filter((item$1) => {
		const id = key(item$1);
		if (seen.has(id)) return false;
		seen.add(id);
		return true;
	});
};
/** A trace with each repeated entry kept once. The trace given is not changed. */
const dedupeTrace = (trace) => {
	const relations = unique(trace.relations, (r$1) => `${r$1.in?.toString() ?? ""}\u0000${r$1.edge.toString()}\u0000${r$1.out?.toString() ?? ""}`);
	const references = unique(trace.references, (r$1) => `${r$1.referrer.toString()}\u0000${r$1.referenced.toString()}`);
	const links = unique(trace.links, (l) => `${l.record.toString()}\u0000${l.field}\u0000${l.target.toString()}`);
	const subscriptions = unique(trace.subscriptions, (id) => id.toString());
	return Object.freeze({
		...trace,
		...relations === void 0 ? {} : { relations },
		...references === void 0 ? {} : { references },
		...links === void 0 ? {} : { links },
		...subscriptions === void 0 ? {} : { subscriptions }
	});
};
/**
* The traces a statement's chunks reported, read and joined in order into one, as 2.2.2's
* `mergeTraces` joined a stream's frames: lists are put end to end and later variables win.
* Nothing that is not a trace is kept, and no trace at all is `undefined`.
*/
const mergeTraces = (raw$1) => {
	const read = raw$1.flatMap((one) => {
		const trace = readTrace(one);
		return trace === void 0 ? [] : [trace];
	});
	return joinTraces(read);
};
/**
* Traces already read, joined in order into one: lists are put end to end and later variables
* win. None is `undefined`, and one is itself.
*/
const joinTraces = (read) => {
	if (read.length <= 1) return read[0];
	const joined = (pick) => {
		const all = read.flatMap((trace) => pick(trace) ?? []);
		return all.length === 0 ? void 0 : Object.freeze(all);
	};
	const relations = joined((trace) => trace.relations);
	const references = joined((trace) => trace.references);
	const links = joined((trace) => trace.links);
	const subscriptions = joined((trace) => trace.subscriptions);
	const truncated = joined((trace) => trace.truncated);
	const variables = {};
	for (const trace of read) Object.assign(variables, trace.variables);
	return Object.freeze({
		...relations === void 0 ? {} : { relations },
		...references === void 0 ? {} : { references },
		...links === void 0 ? {} : { links },
		...Object.keys(variables).length === 0 ? {} : { variables: Object.freeze(variables) },
		...subscriptions === void 0 ? {} : { subscriptions },
		...read.some((trace) => trace.partial === true) ? { partial: true } : {},
		...truncated === void 0 ? {} : { truncated }
	});
};

//#endregion
//#region src/answers.ts
/**
* The stats of an entry whose only measurement is its `time`, in the wire's text, as 2.2.2's
* `statsFromTime` (`internal/query-stats.ts`). A time that is not text, or that cannot be read
* as a duration, gives none: the answer is still the statement's.
*/
const statsOf = (entry$2) => {
	const time = "time" in entry$2 ? entry$2.time : void 0;
	if (typeof time !== "string") return {};
	let duration$1;
	try {
		duration$1 = Duration.parseFloat(time);
	} catch {
		return {};
	}
	return { stats: Object.freeze({
		recordsReceived: -1,
		bytesReceived: -1,
		recordsScanned: -1,
		bytesScanned: -1,
		duration: duration$1
	}) };
};
const isEntry = (value) => typeof value === "object" && value !== null && "status" in value;
/** Skip the retry observer's second decode on success. The operation still reads every entry. */
const allSucceeded = (raw$1) => Array.isArray(raw$1) && raw$1.every((entry$2) => isEntry(entry$2) && entry$2.status === "OK");
const unexpected = (cause) => new SurrealProtocolError({
	reason: "unexpected-answer",
	cause
});
/** The one pattern 2.2.2 read, in `internal/root-cause.ts`, from a server that sends no kind. */
const LEGACY_CONSEQUENCE = /^The query was not executed due to a (failed|cancelled) transaction/;
/** The failures read from an entry with no kind and no details whose message is a consequence. */
const legacyConsequences = /* @__PURE__ */ new WeakSet();
/**
* True for the failure of an entry that carries no kind and no details, as a 2.x server sends
* every failure, whose message is the one 2.2.2 took for a consequence. The only place the client
* reads a message (decision 25): an entry with a kind or details is never read by its message.
*/
const isLegacyConsequence = (entry$2, error) => !("kind" in entry$2 && typeof entry$2.kind === "string" && entry$2.kind.length > 0) && !("details" in entry$2 && entry$2.details !== void 0 && entry$2.details !== null) && LEGACY_CONSEQUENCE.test(error.message);
/** Reads the answer of a `query` call. Each failed statement keeps its index. */
const readAnswers = (raw$1) => {
	if (!Array.isArray(raw$1)) return Effect.fail(unexpected(raw$1));
	const answers = [];
	for (const [statement$1, entry$2] of raw$1.entries()) {
		if (!isEntry(entry$2)) return Effect.fail(unexpected(raw$1));
		if (entry$2.status === "OK") answers.push(Object.freeze({
			ok: true,
			value: entry$2.result,
			...statsOf(entry$2)
		}));
		else if (entry$2.status === "ERR") {
			const error = readServerError(entry$2, { statement: statement$1 });
			if (isLegacyConsequence(entry$2, error)) legacyConsequences.add(error);
			answers.push(Object.freeze({
				ok: false,
				error,
				...statsOf(entry$2)
			}));
		} else return Effect.fail(unexpected(raw$1));
	}
	return Effect.succeed(Object.freeze(answers));
};
/** The time and the kind of statement a buffered entry reports, as a stream's end carries them. */
const reportOf = (entry$2) => {
	if (typeof entry$2 !== "object" || entry$2 === null) return {};
	const time = "time" in entry$2 && typeof entry$2.time === "string" ? entry$2.time : void 0;
	const type = "type" in entry$2 && typeof entry$2.type === "string" ? entry$2.type : void 0;
	const trace = "trace" in entry$2 ? readTrace(entry$2.trace) : void 0;
	return {
		...time === void 0 ? {} : { time },
		...type === void 0 ? {} : { type },
		...trace === void 0 ? {} : { trace }
	};
};
/**
* A buffered answer of a `query` call as the chunks of a stream, as 2.2.2's buffered protocol
* gave a stream its chunks (`RpcEngine#toChunks`): a statement whose value is a list is one batch
* of its rows and its end, any other is its single value, and a failed one is its failure. What a
* stream asked of a server that refused to stream is answered with.
*/
const chunksOfAnswer = (raw$1) => Effect.map(readAnswers(raw$1), (answers) => {
	const entries = Array.isArray(raw$1) ? raw$1 : [];
	return Object.freeze(answers.flatMap((answer, statement$1) => {
		if (!answer.ok) return [{
			kind: "failed",
			statement: statement$1,
			batch: 0,
			error: answer.error
		}];
		const report = reportOf(entries[statement$1]);
		const value = answer.value;
		if (!Array.isArray(value)) return [{
			kind: "single",
			statement: statement$1,
			batch: 0,
			value,
			...report
		}];
		if (value.length === 0) return [{
			kind: "finished",
			statement: statement$1,
			batch: 0,
			...report
		}];
		return [{
			kind: "rows",
			statement: statement$1,
			batch: 0,
			rows: value
		}, {
			kind: "finished",
			statement: statement$1,
			batch: 1,
			...report
		}];
	}));
});
/**
* True for the failure of a statement that did not run because another statement of its
* transaction failed: the server reports every other statement of a failed transaction as not
* executed or cancelled. Such a failure is a consequence, never the cause. Decided by the kind of
* the server's detail, or, for an entry with no kind and no details, by `isLegacyConsequence`.
*/
const isConsequence = (error) => legacyConsequences.has(error) || error instanceof SurrealQueryError && (error.details?.kind === "NotExecuted" || error.details?.kind === "Cancelled");
/**
* The failure that made a query fail, or `undefined` when no statement failed. In a transaction
* the cause is not always the first failure: a conflict, for one, is reported on the `COMMIT`,
* after a failure for every statement before it. So the first failure that is not a consequence
* of another is the cause, and the first failure when all are.
*/
const causeOf$1 = (answers) => {
	let first;
	for (const answer of answers) {
		if (answer.ok) continue;
		if (!isConsequence(answer.error)) return answer.error;
		first ??= answer.error;
	}
	return first;
};
/**
* The result of every statement of a query's answer, in order, or the failure that made the
* query fail (`causeOf`), which names its statement. Statements before a failed one may have
* been applied, unless the query was one transaction.
*/
const resultsOf = (raw$1) => Effect.flatMap(readAnswers(raw$1), (answers) => {
	const cause = causeOf$1(answers);
	return cause === void 0 ? Effect.succeed(Object.freeze(answers.map((answer) => answer.ok ? answer.value : void 0))) : Effect.fail(cause);
});
/** The result of the only statement of a query the SDK built, or its failure. */
const single = (answers) => {
	const [answer, ...rest] = answers;
	if (answer === void 0 || rest.length > 0) return Effect.fail(unexpected(answers));
	return answer.ok ? Effect.succeed(answer.value) : Effect.fail(answer.error);
};

//#endregion
//#region src/cleanup.ts
/** How long a cleanup waits for the server before it gives up and logs that it did. */
const cleanupLimit = Duration$1.seconds(5);
/**
* How many times a clean-up is sent, at most, while the server refuses it with a transaction
* conflict: the bound the connection machine gives its own clean-ups (`CLEANUP_ATTEMPTS`).
*/
const cleanupAttempts = 3;
/**
* Runs `work` once, within `limit`. A failure and a timeout are each logged as a warning and
* swallowed; a defect stays a defect. Never retried.
*
* A cleanup runs where nothing may interrupt it: in a finalizer, or after a step that could not
* be interrupted half-way. There the limit could not stop a `work` that never answers, so `work`
* alone is made interruptible, and only the limit interrupts it.
*/
const tryOnce = (kind, work, limit = cleanupLimit) => Effect.ignore(Effect.timeoutOrElse(Effect.interruptible(work), {
	duration: limit,
	orElse: () => Effect.logWarning(`surrealdb: ${kind} timed out, and is not tried again`)
}), {
	log: "Warn",
	message: `surrealdb: ${kind} failed, and is not tried again`
});
/**
* Runs `work` as `tryOnce` does, and runs it again while it fails with an error that `again`
* accepts, `cleanupAttempts` times in all. The limit covers every attempt.
*/
const tryBounded = (kind, work, again, limit = cleanupLimit) => tryOnce(kind, Effect.retry(work, {
	while: again,
	times: cleanupAttempts - 1
}), limit);

//#endregion
//#region src/decoder.ts
/**
* True for a Standard Schema. The specification makes `~standard` the mark of one, and an Effect
* Schema does not carry it.
*/
const isStandardSchema = (decoder) => "~standard" in decoder;
/**
* A Standard Schema, ready to run. `validate` may answer at once or later; an answer that comes
* later is awaited inside the Effect, so nothing is left detached. A validator that throws is a defect of
* the validator, not a decode error, and stays a defect.
*/
const fromStandardSchema = (schema) => (input, statement$1) => Effect.flatMap(Effect.sync(() => schema["~standard"].validate(input)), (pending) => Effect.flatMap("value" in pending || "issues" in pending ? Effect.succeed(pending) : Effect.promise(() => pending), (result) => result.issues === void 0 ? Effect.succeed(result.value) : Effect.fail(new SurrealDecodeError({
	statement: statement$1,
	cause: result.issues
}))));
/**
* An Effect Schema, ready to run. The parser is loaded here, by the one dynamic import of the
* core, the first time an operation is given an Effect Schema; the module system holds it after
* that. The schema's decoding services stay in the requirements, and its issue is the cause of
* the decode error.
*/
const fromEffectSchema = (schema) => Effect.map(Effect.promise(() => import("effect/SchemaParser")), (parser) => {
	const run = parser.decodeUnknownEffect(schema);
	return (input, statement$1) => Effect.mapError(run(input), (issue) => new SurrealDecodeError({
		statement: statement$1,
		cause: issue
	}));
});
/**
* Makes a decoder ready to run. An operation calls this once, before it decodes any answer, so a
* stream of rows loads the parser once and decodes each row with the same function.
*
* Making a decoder ready cannot fail. If the parser cannot be loaded, the installation is broken,
* and that is a defect.
*/
const load = (decoder) => isStandardSchema(decoder) ? Effect.succeed(fromStandardSchema(decoder)) : fromEffectSchema(decoder);

//#endregion
//#region src/RequestTimeout.ts
/** The limit the calls of the current fiber carry, or `undefined` for the configured one. */
const CurrentRequestTimeout = Context.Reference("surrealdb/RequestTimeout", { defaultValue: () => void 0 });
/**
* Replaces the client's `requestTimeout` for every call inside `self`, the calls of a
* transaction's body and of a session made inside included. A pipeable:
* `db.query(text).pipe(Surreal.withRequestTimeout("2 minutes"))`. Inside another, the shorter
* of the two limits applies: an inner `"5 seconds"` or `"none"` inside an outer `"200 millis"`
* still fails at 200 milliseconds.
*/
const withRequestTimeout = (limit) => (self) => Effect.flatMap(Effect.service(CurrentRequestTimeout), (outer) => {
	const own = limit === "none" ? Duration$1.infinity : limit;
	const applied = outer === void 0 ? own : Duration$1.min(Duration$1.fromInputUnsafe(outer), Duration$1.fromInputUnsafe(own));
	return Effect.provideService(CurrentRequestTimeout)(applied)(self);
});
/**
* The limit a deadline the client computes is to use: that of `withRequestTimeout` around the
* caller, else the configured one. Read when the call runs, so a call made outside and run inside
* takes the limit it runs under.
*/
const limitOf = (configured) => Effect.map(Effect.service(CurrentRequestTimeout), (override) => override ?? configured);

//#endregion
//#region src/internal/batch.ts
const batchVersion = Symbol("batchVersion");
const batchCheck = Symbol("batchCheck");

//#endregion
//#region src/internal/version.ts
/** The lowest supported version, included. */
const MINIMUM_VERSION = "2.1.0";
/** The first version that is no longer supported. */
const MAXIMUM_VERSION = "5.0.0";
/** A version as the server reports it, `surrealdb-` and all, read as its number. */
const numberOf = (version) => version.replace(/^surrealdb-/, "").trim();
/**
* True when `version` is at least `since` and below `until`. The comparison is the one 2.2.2 makes
* (`is-version-supported.ts:12-26`): a numeric collation of the two texts.
*/
const isVersionSupported = (version, since = MINIMUM_VERSION, until = MAXIMUM_VERSION) => {
	const trimmed = numberOf(version);
	return since.localeCompare(trimmed, void 0, { numeric: true }) <= 0 && until.localeCompare(trimmed, void 0, { numeric: true }) === 1;
};
/**
* The gate of each feature, as 2.2.2 sets it. The `satisfies` clause rejects the table unless it
* has an entry for every feature in `serverFeatures`.
*/
const gates = Object.freeze({
	sessions: { since: "3.0.0" },
	api: { since: "3.0.0" },
	"refresh-tokens": { since: "3.0.0" },
	transactions: { since: "3.0.0" },
	"surreal-ml": { until: "4.0.0" },
	"query-streaming": { since: "3.3.0" },
	"sql-dialects": { since: "4.0.0" },
	"query-trace": { since: "4.0.0" },
	"import-failures": { since: "3.1.0" }
});
/** True when a server of this version can do this. */
const supports = (version, feature) => {
	const gate = gates[feature];
	return isVersionSupported(version, gate.since, gate.until);
};

//#endregion
//#region src/statements.ts
/**
* The leading keyword of each statement of a query, and the refusal of a batch that holds its own
* `BEGIN`, `COMMIT` or `CANCEL` (decision 11, ruled at the first milestone review).
*
* This is the one place the SDK reads SurrealQL text, and it is not a parser. It knows enough of
* the lexical structure to find where a statement starts: strings, quoted identifiers, regex
* literals and comments are skipped, and a `;` ends a statement only outside every `{}`, `()` and
* `[]`. So a `COMMIT` in a string, a comment or a block is not one. It is 2.2.2's scan
* (`sdk/src/internal/scan-statements.ts`), with its rules, and with regex literals, which 2.2.2
* did not know: a bracket inside one counted as nesting, so the statements after it were not
* seen.
*
* A regex literal is lexed as SurrealQL lexes it: from a `/` where a value may start to the next
* `/` that a `\` does not escape. A `/` in a character class ends it too, as it does on the
* server (`/[/]/` is a parse error there). A `/` is a regex where a value may start: at the start
* of a statement, after an operator or an opening bracket, and after a keyword that a value
* follows (`RETURN`, `WHERE`, `AND` and the others of `valueKeywords`). After a name, a number, a
* string or a closing bracket it divides.
*
* Pure: no Effect, no state between calls.
*
* Internal: not exported from the entry.
*/
const whitespace = /\s/;
const wordStart = /[A-Za-z_]/;
const wordPart = /[A-Za-z0-9_]/;
/**
* The words a value may follow, so that a `/` after one starts a regex literal. After any other
* word, a name such as `value` included (the server reads `RETURN value / 2` as a division), a
* `/` divides.
*/
const valueKeywords = new Set([
	"ALLINSIDE",
	"AND",
	"ANYINSIDE",
	"ASSERT",
	"CONTAINS",
	"CONTAINSALL",
	"CONTAINSANY",
	"CONTAINSNONE",
	"CONTAINSNOT",
	"ELSE",
	"IF",
	"IN",
	"INSIDE",
	"INTERSECTS",
	"IS",
	"LIMIT",
	"NONEINSIDE",
	"NOT",
	"NOTINSIDE",
	"OR",
	"OUTSIDE",
	"RETURN",
	"START",
	"THEN",
	"THROW",
	"WHEN",
	"WHERE"
]);
/** The words a value follows wherever they stand: a statement's or a clause's first word. */
const prefixKeywords = new Set([
	"IF",
	"RETURN",
	"THROW"
]);
/** Line feed, carriage return, line separator and paragraph separator. */
const lineBreaks = new Set([
	10,
	13,
	8232,
	8233
]);
/** The index just past a quoted run that starts at `start` and is closed by `close`. */
const skipQuoted = (source, start, close) => {
	let i = start + 1;
	while (i < source.length) {
		const char = source[i];
		if (char === "\\") i += 2;
		else if (char === close) return i + 1;
		else i += 1;
	}
	return source.length;
};
/** The index of the line break that ends a line comment starting at `start`. */
const skipLine = (source, start) => {
	let i = start;
	while (i < source.length && !lineBreaks.has(source.charCodeAt(i))) i += 1;
	return i;
};
/**
* The first keyword of each top-level statement of `source`, upper-cased, in order. A statement
* that does not start with a word, such as `(1 + 2)` or `'text'`, is reported as `""`. An empty
* statement is not reported.
*/
const leadingKeywords = (source) => scan(source, false);
/**
* For batch admission on servers where a statement RETURN can end the transaction.
* Report RETURN in place of the enclosing keyword, keeping one result per top-level
* statement. A branch may run even though the scanner cannot evaluate its condition.
*/
const transactionKeywords = (source) => scan(source, true);
const localResults = new Set([
	"CREATE",
	"DEFINE",
	"DELETE",
	"FUNCTION",
	"INSERT",
	"LET",
	"RELATE",
	"UPDATE",
	"UPSERT",
	"|",
	"|...|"
]);
const scan = (source, batch) => {
	const statements = [];
	let current;
	let depth = 0;
	let i = 0;
	let afterValue = false;
	let afterOperator = false;
	let nameFollows = false;
	const parents = [];
	let possibleKey = false;
	let head;
	let branch = false;
	let pendingReturn = false;
	const begin = (keyword, punctuation) => {
		current ??= keyword;
		if (!batch || depth !== parents.length) return;
		const parent = parents[depth - 1];
		const colon = possibleKey && punctuation === ":" && parent?.open === "{";
		possibleKey = head === void 0 && parent?.open === "{" && punctuation === void 0;
		if (keyword === "RETURN" && (head === void 0 || branch)) pendingReturn = true;
		const local = head !== void 0 && localResults.has(head);
		if (!local && (punctuation === "{" || punctuation === "(" || punctuation === "[")) {
			parents.push({
				head: head ?? "",
				open: punctuation,
				object: false
			});
			head = void 0;
		} else if (colon) {
			parent.object = true;
			head = void 0;
		} else if (punctuation === "," && (!local || head === "|...|") && (parent?.open === "[" || parent?.open === "(" || parent?.object)) head = void 0;
		else if (head === "|" && punctuation === "|") head = "|...|";
		else if (depth === 0 && head === "LET" && punctuation === "=") head = void 0;
		else head ??= punctuation === "|" ? "|" : keyword;
		branch = !local && (keyword === "THEN" || keyword === "ELSE");
	};
	while (i < source.length) {
		const char = source[i] ?? "";
		const next = source[i + 1];
		if (whitespace.test(char)) {
			i += 1;
			continue;
		} else if (char === "#" || char === "-" && next === "-" || char === "/" && next === "/") {
			i = skipLine(source, i);
			continue;
		} else if (char === "/" && next === "*") {
			const end = source.indexOf("*/", i + 2);
			i = end === -1 ? source.length : end + 2;
			continue;
		}
		const name = nameFollows;
		nameFollows = char === "$" || char === ".";
		if (pendingReturn) {
			if (char !== ":") current = "RETURN";
			pendingReturn = false;
		}
		if (char === "/" && !afterValue) {
			begin("");
			i = skipQuoted(source, i, "/");
			afterValue = true;
		} else if (char === "'" || char === "\"" || char === "`") {
			begin("");
			i = skipQuoted(source, i, char);
			afterValue = true;
		} else if (char === "⟨") {
			begin("");
			i = skipQuoted(source, i, "⟩");
			afterValue = true;
		} else if (char === ";" && depth === 0) {
			if (current !== void 0) statements.push(current);
			current = void 0;
			head = void 0;
			possibleKey = false;
			branch = false;
			i += 1;
			afterValue = false;
		} else if (char === "{" || char === "(" || char === "[") {
			begin("", char);
			depth += 1;
			i += 1;
			afterValue = false;
		} else if (char === "}" || char === ")" || char === "]") {
			if (depth > 0 && depth === parents.length) head = parents.pop()?.head;
			possibleKey = false;
			branch = false;
			depth = Math.max(0, depth - 1);
			i += 1;
			afterValue = true;
		} else if (char === ";" && depth === parents.length) {
			head = void 0;
			possibleKey = false;
			branch = false;
			i += 1;
			afterValue = false;
		} else if (wordPart.test(char)) {
			const start = i;
			while (i < source.length && wordPart.test(source[i] ?? "")) i += 1;
			const word = source.slice(start, i).toUpperCase();
			begin(!name && wordStart.test(char) ? word : "");
			const operator = !name && (prefixKeywords.has(word) || valueKeywords.has(word) && (afterValue || afterOperator));
			afterOperator = operator && !prefixKeywords.has(word);
			afterValue = !operator;
			continue;
		} else {
			begin("", char);
			i += 1;
			afterValue = false;
		}
		afterOperator = false;
	}
	if (current !== void 0) statements.push(current);
	return statements;
};
/** The statements that begin or end a transaction. Their long forms start with the same word. */
const transactionControl = [
	"BEGIN",
	"COMMIT",
	"CANCEL"
];
const isControl = (keyword) => transactionControl.some((control) => control === keyword);
/** The first query of `queries` that holds a statement beginning or ending a transaction. */
const controlIn = (queries) => {
	for (const [index, query$1] of queries.entries()) {
		const statement$1 = leadingKeywords(query$1).find(isControl);
		if (statement$1 !== void 0) return Object.freeze({
			reason: "transaction-control",
			index,
			statement: statement$1
		});
	}
	return void 0;
};

//#endregion
//#region src/telemetry.ts
const spanName = (name) => `surrealdb.${name}`;
/**
* Defines a public operation: `Effect.fn` with the operation's span name, the kind `client` and
* the fixed attributes. Use it as `Effect.fn` is used:
*
* ```ts
* const select = operation("select")(function* (what: Table | RecordId) { ... });
* ```
*/
const operation = (name) => {
	const attributes = {
		"db.system.name": "surrealdb",
		"db.operation.name": name
	};
	return Effect.fn(spanName(name), {
		kind: "client",
		attributes
	});
};
/** The attributes of one call, read from its target. Only names and counts are read. */
const attributesOf = (target) => {
	const table = target.target instanceof _RecordId || target.target instanceof _RecordIdRange ? target.target.table.name : target.target instanceof _Table ? target.target.name : void 0;
	return {
		...table === void 0 ? {} : { "db.collection.name": table },
		...target.namespace === void 0 ? {} : { "db.namespace": target.namespace },
		...target.database === void 0 ? {} : { "surrealdb.database": target.database },
		...target.statements === void 0 ? {} : { "db.operation.batch.size": target.statements }
	};
};
/** Adds what one call says about itself to the current span. Does nothing outside a span. */
const annotate = (target) => Effect.annotateCurrentSpan(attributesOf(target));

//#endregion
//#region src/Transaction.ts
/** A status from which the connection will not become ready by waiting: ready, or gone. */
const settled$1 = (status) => status === "connected" || status === "closed";
/**
* Waits, interruptibly, until the transport has a connection or has none to wait for. A call
* that must not be interrupted half-way, a `begin`, a registration of a live query or its
* restart, waits here first, so that only the span from written to answered is uninterruptible
* (decision 21), and a caller's timeout or interruption still ends a wait for a connection that
* never comes. A transport's `changes` gives its current status first, so a change between the
* two reads is not missed. A connection that drops after this wait and before the call is
* written is the transport's to report: its call fails as not sent.
*/
const untilConnected = (transport) => Effect.flatMap(transport.status.current, (status) => settled$1(status) ? Effect.void : Stream.runDrain(Stream.takeUntil(transport.status.changes, settled$1)));
/**
* The session's admission, then the wait for a connection (`untilConnected`), within the
* client's request timeout, as the wait inside a call is (decision 19): a caller's `begin` or
* registration that finds no connection fails as not sent at the limit, `SurrealTimeoutError`
* with `sent: false`, instead of waiting for ever. Nothing has been written when it fails.
*/
const admittedWithin = (route) => {
	const wait = Effect.andThen(route.admit, untilConnected(route.transport));
	return Effect.flatMap(limitOf(route.requestTimeout), (limit) => limit === void 0 ? wait : Effect.timeoutOrElse(wait, {
		duration: limit,
		orElse: () => Effect.fail(new SurrealTimeoutError({ sent: false }))
	}));
};
/** The session of a call, as the transport contract takes it: absent for the default session. */
const sessionOf$1 = (route) => route.session === void 0 ? {} : { session: route.session };
/**
* Runs `attempt` again, by `schedule`, each time it fails with a transaction conflict, and only
* then. Call it only around a unit that is one transaction from end to end, so that a conflict
* means nothing of it was applied: a batch inside `BEGIN` and `COMMIT`, or a whole interactive
* transaction. A commit whose outcome is unknown is not a conflict and is never repeated. When
* the schedule gives up, the last attempt's failure is the failure.
*
* `ours` says which conflicts the unit itself raised. Only those are repeated: a conflict that the
* attempt made up, or that came from a call outside the unit, says nothing about the unit, and is
* the failure as it is. By default every conflict is the unit's, as for a batch, whose one call is
* the only thing that can fail.
*
* `behind` gives the server report behind a failure, if any. A statement's `classify`
* may return another conflict itself. Only a conflict that `ours` claims is looked behind.
* Such a failure is repeated as its conflict is. The schedule is given the conflict, and the
* caller the attempt's own failure, so the error a caller sees is the one it saw without a
* schedule. By default no failure has one.
*
* The schedule takes conflicts, and the attempt can fail with more. So the failures that are not
* repeated are kept aside as values while the schedule runs, and given back after.
*/
const retryingConflicts = (attempt$2, schedule, ours = () => true, behind = () => void 0) => {
	if (schedule === void 0) return attempt$2;
	return Effect.suspend(() => {
		let own;
		const kept = Effect.matchEffect(attempt$2, {
			onFailure: (error) => {
				own = void 0;
				const direct = isTransactionConflict(error);
				if (direct && !ours(error)) return Effect.succeed({
					ok: false,
					error
				});
				const conflict = behind(error) ?? (direct ? error : void 0);
				if (conflict === void 0) return Effect.succeed({
					ok: false,
					error
				});
				own = { error };
				return Effect.fail(conflict);
			},
			onSuccess: (value) => Effect.succeed({
				ok: true,
				value
			})
		});
		const settled$2 = Effect.catch(Effect.retry(kept, schedule), (conflict) => own === void 0 ? Effect.fail(conflict) : Effect.succeed({
			ok: false,
			error: own.error
		}));
		return Effect.flatMap(settled$2, (last) => last.ok ? Effect.succeed(last.value) : Effect.fail(last.error));
	});
};
const none = Object.freeze([]);
/**
* The queries as one, inside `BEGIN` and `COMMIT`. Each query is on lines of its own, so that a
* line comment at the end of one cannot swallow the `;` that ends it (2.2.2,
* `sdk/src/internal/transaction.ts:77-80`). Bindings travel with their query, and a name given
* two values is refused by `render` before anything is sent.
*/
const wrapped = (queries) => queries.reduce((whole, query$1) => whole.append(query$1).append("\n;\n"), new BoundQuery("BEGIN;\n")).append("COMMIT;");
const returnMode = (transport) => {
	if (!transport.supports("transactions")) return "replace";
	const version = transport[batchVersion]?.();
	return version !== void 0 && isVersionSupported(version, "4.0.0") ? "value" : "early";
};
const refusal$1 = (texts$1, mode) => {
	const cause = returnIn(texts$1, mode);
	return cause === void 0 ? void 0 : new SurrealEncodeError({
		path: `queries[${cause.index}]`,
		cause
	});
};
/** The first `RETURN` of `queries` that the batch cannot run as the caller wrote it. */
const returnIn = (queries, mode) => {
	let returned;
	for (const [index, query$1] of queries.entries()) for (const keyword of (mode === "value" ? leadingKeywords : transactionKeywords)(query$1)) {
		if (keyword === "RETURN" && mode === "replace") return Object.freeze({
			reason: "return-replaces-results",
			index
		});
		if (returned !== void 0) return Object.freeze({
			reason: "return-before-end",
			index: returned
		});
		if (keyword === "RETURN") returned = index;
	}
	return void 0;
};
/**
* Builds a session's `transaction`. It sends one `query` call: the queries joined and wrapped in
* `BEGIN` and `COMMIT`, so the server applies all of them or none, and it works over every
* transport, HTTP included. Its answer is the result of each statement of the queries, without
* the `BEGIN` and the `COMMIT`.
*
* A failure is the server's failure that caused it, not the failure the server reports for
* every other statement of a failed transaction. With `retryConflicts`, a conflict sends the
* whole batch again: it was one transaction, and the server applied none of it.
*
* A query that holds its own `BEGIN`, `COMMIT` or `CANCEL`, or a long form of one, is refused
* before anything is sent, with `SurrealEncodeError` whose cause is a `TransactionControl`: a
* `COMMIT` among the queries would apply what came before it, and a failure or a repeat after it
* would not undo that. This is the one reading of SurrealQL text the SDK makes, as 2.2.2 made it
* (decision 11): statement heads, including block returns that can end the batch
* (`statements.ts`).
*/
const transactionOn = (route) => (queries, options) => operation("transaction")(function* () {
	yield* annotate({ statements: queries.length });
	if (queries.length === 0) return none;
	const texts$1 = queries.map((query$2) => typeof query$2 === "string" ? query$2 : query$2.query);
	const control = controlIn(texts$1);
	if (control !== void 0) return yield* Effect.fail(new SurrealEncodeError({
		path: `queries[${control.index}]`,
		cause: control
	}));
	yield* route.admit;
	const admitted$1 = returnMode(route.transport);
	const returned = refusal$1(texts$1, admitted$1);
	if (returned !== void 0) return yield* Effect.fail(returned);
	const check = () => {
		const current = returnMode(route.transport);
		return current === admitted$1 ? void 0 : refusal$1(texts$1, current);
	};
	const { query: query$1, bindings } = yield* render(wrapped(queries));
	const once$1 = Effect.gen(function* () {
		yield* route.admit;
		const changed = check();
		if (changed !== void 0) return yield* Effect.fail(changed);
		const call = {
			[batchCheck]: check,
			method: "query",
			params: [query$1, bindings],
			...sessionOf$1(route)
		};
		const recheck = route.recheck;
		const override = yield* Effect.service(CurrentRequestTimeout);
		const timed = override === void 0 ? call : {
			...call,
			timeout: override
		};
		const raw$1 = yield* recheck === void 0 ? route.transport.request(timed) : route.transport.request({
			...timed,
			recheck
		});
		const answers = yield* resultsOf(raw$1);
		const ends = route.transport.supports("transactions") ? 1 : 0;
		if (answers.length < ends * 2) return yield* Effect.fail(new SurrealProtocolError({
			reason: "unexpected-answer",
			cause: raw$1
		}));
		return Object.freeze(answers.slice(ends, answers.length - ends));
	});
	return yield* retryingConflicts(once$1, options?.retryConflicts);
})();
/**
* The lease of one interactive transaction: an identity, and nothing else. A call of the
* transaction checks, when it runs, that its own lease is among those its context holds, by
* reference, and that the lease is still open. Whether it is open is kept where only the
* transaction can change it, beside the lease, not on it.
*/
var LeaseRecord = class {
	#lease = true;
	constructor() {
		Object.freeze(this);
	}
	/** True for every lease this module made. It reads a private field. */
	get genuine() {
		return this.#lease;
	}
};
/**
* Every list of leases this module made, and nothing else. The key of the service is a string,
* so a service of the caller's under the same key is met by the same requirement; a call checks
* that what it is given is one of these before it reads it (review finding F28).
*/
const issued = /* @__PURE__ */ new WeakSet();
/**
* The service behind `Transaction<Region>`. Its string key is one for every transaction: the
* leases it holds tell transactions apart. Keyed at the region's bound, so that providing it
* removes from a body's requirements exactly what `WithTransaction` removes.
*/
const TransactionService = Context.Service("surrealdb/Transaction");
const handles = /* @__PURE__ */ new WeakSet();
/**
* Whether the Effect SDK issued this exact handle to a transaction body. An
* adapter taking an untyped argument can refuse a session or a copy before
* calling it. This observation does not narrow the region or establish that
* the lease is still open. Every handle operation checks its own lease.
*/
const isTransactionHandle = (value) => typeof value === "object" && value !== null && handles.has(value);
/**
* Whether this Effect runs with the SDK context of an interactive transaction body.
* A library can use this to refuse opening a second transaction. A captured context
* can still contain a revoked lease. Only a call on the handle can check admission.
* This observation supplies no transaction, session or right to issue a call.
*/
const inTransactionScope = Effect.map(Effect.serviceOption(TransactionService), (held) => Option.isSome(held) && issued.has(held.value));
/** A new error for each failure, so that no two failures share one value (review finding F39). */
const transactionEnded = () => new SurrealUsageError({ reason: "transaction-ended" });
const otherConnection = () => new SurrealUsageError({ reason: "other-connection" });
/**
* The handle, with every failure of a call made through it shown to `observe` first, unchanged.
* Each member that is a function is called as it is; when it gives an Effect or a Stream, its
* failure is observed, so a conflict in a streamed query of the handle is repeated as a call's is.
*
* A `Proxy` keeps the handle's type exactly: the members are generic and overloaded, and only
* their failures are tapped, which changes neither what they take nor what they give. Its target
* is a copy of the handle, as a proxy of a frozen object must give each member unchanged, and
* every write to it is refused, so the caller is given nothing it could change (decision 35).
*/
const observed = (handle, observe$1, observeStream) => new Proxy({ ...handle }, {
	set: () => false,
	defineProperty: () => false,
	deleteProperty: () => false,
	setPrototypeOf: () => false,
	get: (target, key) => {
		const member = Reflect.get(target, key);
		if (typeof member !== "function") return member;
		return (...args) => {
			const result = Reflect.apply(member, target, args);
			if (Effect.isEffect(result)) return observe$1(result);
			return Stream.isStream(result) ? Stream.tapError(result, observeStream) : result;
		};
	}
});
/**
* A commit that was written and not acknowledged, by its delivery (`deliveryOf`): the connection
* ended under it, its timeout passed after it was sent, or its answer could not be read, as a
* frame or as an HTTP response (review finding F16). Whether the transaction was applied is not
* known. The failure is given back narrowed to what such a commit can have as its cause, by the
* compiler's reading of each tag, and only when the delivery table says it is unknown too.
*/
const unacknowledged = (error) => {
	if (deliveryOf(error) !== "outcome-unknown") return void 0;
	switch (error._tag) {
		case "SurrealCallTerminatedError":
		case "SurrealProtocolError":
		case "SurrealHttpError": return error;
		case "SurrealTimeoutError": return error.sent ? error : void 0;
		default: return void 0;
	}
};
/** Each execution of a handle call has its own report key, including parallel executions. */
const CurrentCall = Context.Reference("surrealdb/TransactionCall", { defaultValue: () => void 0 });
/**
* Builds a session's `withTransaction`, given the route of the session's calls and how the
* session builds a handle.
*
* `begin` and `commit` run uninterruptibly (decision 21). The body runs interruptibly, with the
* requirement of its transaction met. When the body ends, its lease ends first, before `commit`
* or `cancel` is sent, so a call that the body left behind and that runs later fails with
* `SurrealUsageError` before anything is sent (decision 33). A body that succeeds is committed.
* One that fails or is interrupted is cancelled, and so is one whose caller was interrupted
* while `begin` was waiting: the transaction began, and is cancelled when the answer comes. The
* `cancel` is tried once, with a time limit, and a failure is logged: the body's own failure is
* what the caller gets.
*
* A commit that was written and not acknowledged fails with
* `SurrealTransactionOutcomeUnknownError`, which is never repeated: read back before trying
* again. A commit that was never sent tries the `cancel` too. With `retryConflicts`, a conflict
* that a call on the handle or the commit raised runs the whole of it again, body and all: a
* conflict of the transaction means the server applied none of it (decision 37). A conflict the
* body made itself, one of a call on the session rather than the handle, and one that the
* caller's decoder or hook made after the server answered success, are not repeated. A call on
* the handle that fails with another error while the server reports a conflict for it, as a
* statement's does when its `classify` gives the conflict an error of its own, is the
* transaction's conflict too: the body runs again, and if the schedule gives up the failure is
* that call's own.
*
* An operation refuses a `Capability.Transactions` of another connection than its client's, with
* `SurrealUsageError` of reason `other-connection`, before anything is sent (decision 30).
*/
const withTransactionOn = (route, handleOf$1) => (body, options) => operation("withTransaction")(function* () {
	const transactions = yield* Transactions;
	if (transactions.connection !== route.transport.connection) return yield* Effect.fail(otherConnection());
	const cancel = (transaction) => tryOnce("cancel", transactions.cancel(transaction, route.session));
	const schedule = options?.retryConflicts;
	let evidence = {};
	const record$1 = (seen, error, conflict) => {
		if (typeof error !== "object" || error === null) return;
		seen.failures ??= /* @__PURE__ */ new WeakMap();
		const failures = seen.failures;
		if (failures.get(error) !== null) failures.set(error, conflict ?? null);
	};
	const reportedFor = (failure) => typeof failure === "object" && failure !== null ? evidence.failures?.get(failure) ?? void 0 : void 0;
	let reports;
	const report = (error) => isTransactionConflict(error) ? Effect.map(Effect.service(CurrentCall), (key) => {
		if (key === void 0) return;
		reports ??= /* @__PURE__ */ new WeakMap();
		reports.set(key, error);
	}) : Effect.void;
	const observe$1 = (call) => Effect.suspend(() => {
		const key = {};
		const seen = evidence;
		return Effect.tapError(Effect.provideService(CurrentCall)(key)(call), (error) => Effect.sync(() => record$1(seen, error, reports?.get(key))));
	});
	const observeReported = (seen) => (error) => Effect.sync(() => record$1(seen, error, isTransactionConflict(error) ? error : void 0));
	const answered$1 = (call, raw$1) => (call.method === "query" || call.method === "gql") && !allSucceeded(raw$1) ? Effect.catch(Effect.asVoid(resultsOf(raw$1)), report) : Effect.void;
	function request(call) {
		const sent = "recheck" in call ? route.transport.request(call) : route.transport.request(call);
		return Effect.tap(Effect.tapError(sent, report), (raw$1) => answered$1(call, raw$1));
	}
	const reporting = schedule === void 0 ? route.transport : Object.freeze({
		...route.transport,
		request
	});
	const commit = (transaction) => Effect.catch(Effect.tapError(transactions.commit(transaction, route.session), observeReported(evidence)), (error) => {
		const cause = unacknowledged(error);
		return cause !== void 0 ? Effect.fail(new SurrealTransactionOutcomeUnknownError({ cause })) : deliveryOf(error) === "never-sent" ? Effect.andThen(cancel(transaction), Effect.fail(error)) : Effect.fail(error);
	});
	const once$1 = Effect.uninterruptibleMask((restore$1) => Effect.gen(function* () {
		evidence = {};
		const began = yield* Clock.currentTimeMillis;
		yield* restore$1(admittedWithin(route));
		const recheck = route.recheck;
		const configured = yield* limitOf(route.requestTimeout);
		const limit = configured === void 0 ? void 0 : Option.getOrUndefined(Option.map(Duration$1.fromInput(configured), Duration$1.toMillis));
		const waited = (yield* Clock.currentTimeMillis) - began;
		const deadline = limit === void 0 ? {} : { timeout: Duration$1.millis(Math.max(0, limit - waited)) };
		const transaction = yield* recheck === void 0 ? transactions.begin(route.session, deadline) : transactions.begin(route.session, {
			...deadline,
			recheck
		});
		const lease = new LeaseRecord();
		let open$4 = true;
		const around = yield* Effect.serviceOption(TransactionService);
		const leases = Object.freeze([lease, ...Option.isSome(around) && issued.has(around.value) ? around.value : []]);
		issued.add(leases);
		const admit$1 = Effect.andThen(route.admit, Effect.flatMap(Effect.serviceOption(TransactionService), (held) => open$4 && Option.isSome(held) && issued.has(held.value) && held.value.includes(lease) ? Effect.void : Effect.fail(transactionEnded())));
		const calls = handleOf$1(Object.freeze({
			transport: reporting,
			...schedule === void 0 ? {} : { observeInvocation: observe$1 },
			session: route.session,
			transaction,
			admit: admit$1,
			recheck: () => route.recheck?.() ?? (open$4 ? void 0 : transactionEnded())
		}));
		const handle = schedule === void 0 ? Object.freeze(calls) : observed(calls, observe$1, observeReported(evidence));
		handles.add(handle);
		const exit = yield* Effect.exit(restore$1(Effect.provideService(TransactionService)(leases)(Effect.suspend(() => body(handle)))));
		open$4 = false;
		if (Exit.isFailure(exit)) {
			yield* cancel(transaction);
			return yield* exit;
		}
		yield* commit(transaction);
		return exit.value;
	}));
	return yield* retryingConflicts(once$1, schedule, (conflict) => reportedFor(conflict) !== void 0, reportedFor);
})();

//#endregion
//#region src/Live.ts
/** The buffer a live query has unless the caller chooses another (decision 13). */
const defaultCapacity = 1024;
const gap = Object.freeze({ action: "GAP" });
/** What a `LIVE SELECT` selects. */
const projection = (select) => {
	if (select === void 0) return new BoundQuery("*");
	if (select === "diff") return new BoundQuery("DIFF");
	return select.fields !== void 0 ? surql`type::fields(${select.fields})` : surql`VALUE type::field(${select.value})`;
};
/**
* The `LIVE SELECT` the SDK builds, as 2.2.2's `ManagedLivePromise` built it
* (`sdk/src/query/live.ts`). Each value is a binding, never text, but for the paths of `fetch`
* (`fetchPaths`). A server refuses
* `LIVE SELECT * FROM` a record id, so a record is watched through its table, for the one id.
*/
const liveSelect = (what, fields = {}) => {
	const head = surql`LIVE SELECT ${projection(fields.select)} FROM`;
	const from = what instanceof _RecordId ? fields.where === void 0 ? surql`${head} ${what.table} WHERE id = ${what}` : surql`${head} ${what.table} WHERE id = ${what} AND (${fields.where})` : fields.where === void 0 ? surql`${head} ${what}` : surql`${head} ${what} WHERE (${fields.where})`;
	if (fields.fetch === void 0) return Effect.succeed(from);
	const paths = [];
	for (const [index, name] of fields.fetch.entries()) {
		const path = fieldPath(name);
		if (path === void 0) {
			const cause = {
				reason: "not-a-field-path",
				name
			};
			return Effect.fail(new SurrealEncodeError({
				path: `fetch[${index}]`,
				cause
			}));
		}
		paths.push(path);
	}
	return Effect.succeed(surql`${from} FETCH ${new BoundQuery(paths.join(", "))}`);
};
/**
* A name of `fetch` as the text of a field path, or nothing when it reads as none. 2.2.2 wrote
* `FETCH type::fields($names)`, which a server from 4.0 refuses: it resolves a `FETCH` path when
* the query is compiled, before any binding is read. So each name is written out, read as a
* path: parts separated by `.`, each a name, a name already delimited with backticks or `⟨⟩`,
* or `*`, and after a part any number of indexes, `[n]`, `[*]` or `[$]`. A plain name is written
* as an identifier escaped by the codec's own rule; the rest are written as they are, once read
* whole. Anything else is no path, and is refused: no name can end the path or begin another
* clause, however it is spelt.
*/
const fieldPath = (name) => {
	const out = [];
	let at = 0;
	for (;;) {
		const char = name[at];
		if (char === "`") {
			let end = at + 1;
			while (end < name.length && name[end] !== "`") end += name[end] === "\\" ? 2 : 1;
			if (end >= name.length || end === at + 1) return void 0;
			out.push(name.slice(at, end + 1));
			at = end + 1;
		} else if (char === "⟨") {
			const end = name.indexOf("⟩", at + 1);
			if (end < 0 || end === at + 1 || name.slice(at + 1, end).includes("\\")) return void 0;
			out.push(name.slice(at, end + 1));
			at = end + 1;
		} else if (char === "*") {
			out.push("*");
			at += 1;
		} else {
			let end = at;
			while (end < name.length && !".[`⟨⟩]".includes(name[end] ?? "")) end += 1;
			if (end === at) return void 0;
			out.push(escapeIdent(name.slice(at, end)));
			at = end;
		}
		while (name[at] === "[") {
			const end = name.indexOf("]", at);
			if (end < 0 || !/^(?:\d+|\*|\$)$/.test(name.slice(at + 1, end))) return void 0;
			out.push(name.slice(at, end + 1));
			at = end + 1;
		}
		if (at === name.length) return out.join("");
		if (name[at] !== ".") return void 0;
		out.push(".");
		at += 1;
	}
};
/**
* The `KILL` of the query a late answer to a `LIVE SELECT` registered: the one statement's
* result, a UUID. Any other answer registered nothing.
*/
const killLate = (session$1) => (raw$1) => {
	const first = Array.isArray(raw$1) && raw$1.length === 1 ? raw$1[0] : void 0;
	if (typeof first !== "object" || first === null) return void 0;
	if (Reflect.get(first, "status") !== "OK") return void 0;
	const uuid = Reflect.get(first, "result");
	if (!(uuid instanceof Uuid)) return void 0;
	return {
		method: "query",
		params: ["KILL $uuid", { uuid }],
		...session$1 === void 0 ? {} : { session: session$1 }
	};
};
/**
* Sends one query the SDK built, on the route's session, and reads the result of its one
* statement.
*/
const sendOne = (route, query$1, checked$1, timeout) => Effect.flatMap(render(query$1), (rendered) => {
	const plain = {
		method: "query",
		params: [rendered.query, rendered.bindings],
		...route.session === void 0 ? {} : { session: route.session },
		...timeout === void 0 ? {} : { timeout }
	};
	const recheck = checked$1 ? route.recheck : void 0;
	const call = checked$1 ? {
		...plain,
		compensate: killLate(route.session)
	} : plain;
	return Effect.flatMap(recheck === void 0 ? route.transport.request(call) : route.transport.request({
		...call,
		recheck
	}), (raw$1) => Effect.flatMap(readAnswers(raw$1), single));
});
/**
* Registers the query, once the session admits it and the transport has a connection. The
* server answers a `LIVE SELECT` with the query's id, a UUID. The caller's registration waits
* for the connection within the request timeout (`admittedWithin`), and what the wait left of
* it is the registration's own `timeout`, as for `begin`: one deadline covers both (decision
* 19). A restart, which no caller waits on, waits for as long as the reconnect takes.
*/
const register = (route, what, fields, caller) => {
	let left;
	return {
		before: caller ? Effect.gen(function* () {
			const limit = yield* limitOf(route.requestTimeout);
			const began = yield* Clock.currentTimeMillis;
			yield* admittedWithin(route);
			if (limit === void 0) return;
			const waited = (yield* Clock.currentTimeMillis) - began;
			left = Duration$1.millis(Math.max(0, Duration$1.toMillis(limit) - waited));
		}) : Effect.andThen(route.admit, untilConnected(route.transport)),
		send: Effect.suspend(() => Effect.flatMap(Effect.flatMap(liveSelect(what, fields), (query$1) => sendOne(route, query$1, true, left)), (answer) => answer instanceof Uuid ? Effect.succeed({
			id: LiveQueryId(answer.toString()),
			uuid: answer
		}) : Effect.fail(new SurrealProtocolError({
			reason: "unexpected-answer",
			cause: answer
		}))))
	};
};
/**
* Attaches to an id the caller gave, once the session admits it: nothing is sent. The UUID is
* the value `KILL` is sent with; text that is no UUID names no query.
*/
const attached = (route, id) => ({
	before: route.admit,
	send: Effect.try({
		try: () => ({
			id,
			uuid: new Uuid(id)
		}),
		catch: (cause) => new SurrealEncodeError({
			path: "id",
			cause
		})
	})
});
/**
* Kills the query within the cleanup's limit. A failure is logged. A `KILL` the server refused
* with a transaction conflict did nothing, and is sent again, a bounded number of times. It is
* not admitted: a cleanup is tried whatever the session's state, and a session that was detached
* took its queries with it, which the server says.
*/
const kill = (route, registered) => tryBounded("kill", sendOne(route, surql`KILL ${registered.uuid}`, false), isTransactionConflict);
/** A notification as the caller sees it, its value decoded. */
const eventOf = (decode, item$1) => {
	if (item$1.action === "GAP") return Effect.succeed({ action: "GAP" });
	const { action, record: record$1, value } = item$1;
	if (!(record$1 instanceof _RecordId)) return Effect.die(new SurrealProtocolError({
		reason: "unexpected-answer",
		cause: record$1
	}));
	return Effect.map(decode(value, 0), (decoded) => ({
		action,
		id: record$1,
		value: decoded
	}));
};
/**
* The capacity of the buffer the caller chose. Only a positive whole number can hold events: any
* other is a mistake in the program, and a defect.
*/
const capacityOf$1 = (options) => {
	const capacity = options?.buffer?.capacity ?? defaultCapacity;
	return Number.isSafeInteger(capacity) && capacity > 0 ? Effect.succeed(capacity) : Effect.die(`surrealdb: a live query's buffer holds a positive whole number of events, not ${capacity}`);
};
/**
* Opens a live query: registers it with `registration`, or attaches to what it gives without
* registering, buffers its notifications in the scope, and kills it when the scope closes.
*/
const open$2 = (route, registering, again, options) => Effect.gen(function* () {
	const live = yield* Live;
	if (live.connection !== route.transport.connection) return yield* Effect.fail(new SurrealUsageError({ reason: "other-connection" }));
	const decode = options?.decoder === void 0 ? (input) => Effect.succeed(input) : yield* load(options.decoder);
	const capacity = yield* capacityOf$1(options);
	const strategy = options?.buffer?.strategy ?? "fail";
	const transportBuffer = Object.freeze({
		capacity,
		strategy
	});
	const bufferOf = () => strategy === "sliding" ? Queue.sliding(capacity) : Queue.dropping(capacity);
	const first = yield* bufferOf();
	let firstTaken = false;
	const buffers = new Set([first]);
	let ended;
	let restarts = 0;
	const end = (error) => Effect.suspend(() => {
		if (ended !== void 0) return Effect.void;
		ended = error;
		return Effect.forEach([...buffers], (held$1) => Queue.fail(held$1, error), { discard: true });
	});
	yield* Effect.addFinalizer(() => end(new SurrealLiveClosedError({
		reason: "killed",
		cause: void 0
	})));
	let held = true;
	let current;
	yield* registering.before;
	const registered = yield* Effect.acquireRelease(Effect.tap(registering.send, (query$1) => Effect.sync(() => {
		current = query$1;
	})), () => held && current !== void 0 ? kill(route, current) : Effect.void);
	const id = yield* SubscriptionRef.make(registered.id);
	const overflowed = new SurrealLiveClosedError({
		reason: "overflow",
		cause: void 0
	});
	/**
	* Buffers one notification for every reader. Under `fail`, a full buffer ends the query
	* for every reader, after what each holds.
	*/
	const buffer = (notification) => Effect.suspend(() => {
		const item$1 = {
			restarts,
			notification
		};
		let full = false;
		for (const held$1 of buffers) if (!Queue.offerUnsafe(held$1, item$1)) full = true;
		return full && strategy === "fail" ? Effect.fail(overflowed) : Effect.void;
	});
	/** Reads one registration's notifications, then decides what the end of them means. */
	const read = (query$1) => Effect.matchEffect(Stream.runForEach(live.notifications(query$1.id, transportBuffer), buffer), {
		onSuccess: () => {
			held = false;
			return end(new SurrealLiveClosedError({
				reason: "killed",
				cause: void 0
			}));
		},
		onFailure: (error) => {
			if (error.reason !== "killed" && error.reason !== "disconnected") return end(error);
			held = false;
			return error.reason === "disconnected" && again !== void 0 ? restart(again) : end(error);
		}
	});
	/**
	* Registers the query again, after its connection ended. The wait for a new connection
	* can be interrupted, so a scope closed while there is none closes at once. Registration
	* cannot be interrupted half-way, and the new id is taken in the same step, so a scope
	* that closes meanwhile kills the new query.
	*/
	const restart = (registration) => Effect.matchEffect(Effect.andThen(registration.before, Effect.uninterruptible(Effect.tap(registration.send, (query$1) => Effect.andThen(Effect.sync(() => {
		current = query$1;
		held = true;
		restarts += 1;
		const restarted = {
			restarts,
			notification: void 0
		};
		for (const buffer$1 of buffers) Queue.offerUnsafe(buffer$1, restarted);
	}), SubscriptionRef.set(id, query$1.id))))), {
		onFailure: (cause) => end(new SurrealLiveClosedError({
			reason: "restart-failed",
			cause
		})),
		onSuccess: read
	});
	yield* Effect.forkScoped(read(registered), { startImmediately: true });
	/** One reader's buffer: the first, or a new one that holds what comes from now on. */
	const take = Effect.gen(function* () {
		if (!firstTaken) {
			firstTaken = true;
			return {
				held: first,
				since: 0
			};
		}
		const held$1 = yield* bufferOf();
		if (ended === void 0) buffers.add(held$1);
		else yield* Queue.fail(held$1, ended);
		return {
			held: held$1,
			since: restarts
		};
	});
	/**
	* What one reader is given: its buffer, with a `GAP` before each later registration, and
	* one owed to it before the end when the query restarted since its last item.
	*/
	const events = Stream.unwrap(Effect.map(take, ({ held: held$1, since }) => {
		let last = since;
		const owed = () => {
			if (restarts <= last) return Stream.empty;
			last = restarts;
			return Stream.make(gap);
		};
		const given = Stream.flatMap(Stream.fromQueue(held$1), (item$1) => {
			const notification = item$1.notification === void 0 ? Stream.empty : Stream.make(item$1.notification);
			if (item$1.restarts <= last) return notification;
			last = item$1.restarts;
			return Stream.concat(Stream.make(gap), notification);
		});
		return Stream.ensuring(Stream.catchTag(given, "SurrealLiveClosedError", (error) => Stream.concat(Stream.suspend(owed), Stream.fail(error))), Effect.sync(() => {
			buffers.delete(held$1);
		}));
	}));
	return {
		id: {
			current: SubscriptionRef.get(id),
			changes: SubscriptionRef.changes(id)
		},
		events: Stream.mapEffect(events, (item$1) => eventOf(decode, item$1))
	};
});
/**
* Builds a session's `live` and `liveOf`, given the route of the session's calls.
*
* `live` registers a `LIVE SELECT * FROM` the table, or of the one record, and `liveOf` attaches
* to the id of a query the caller registered itself, which must be a UUID: other text fails with
* `SurrealEncodeError` before anything is sent. Both refuse a `Capability.Live` of another
* connection than the client's with `SurrealUsageError` of reason `other-connection`.
*/
const liveOn = (route) => {
	function live(what, options) {
		return operation("live")(function* () {
			yield* annotate({ target: what });
			return yield* open$2(route, register(route, what, options, true), options?.restart === true ? register(route, what, options, false) : void 0, options);
		})();
	}
	function liveOf(id, options) {
		return operation("liveOf")(function* () {
			return yield* open$2(route, attached(route, id), void 0, {
				...options?.buffer === void 0 ? {} : { buffer: options.buffer },
				...options?.decoder === void 0 ? {} : { decoder: options.decoder }
			});
		})();
	}
	return Object.freeze({
		live,
		liveOf
	});
};

//#endregion
//#region src/Clauses.ts
/** The SurrealQL of each output. A table, so an output that is not one does not compile. */
const outputs = Object.freeze({
	none: "NONE",
	null: "NULL",
	diff: "DIFF",
	before: "BEFORE",
	after: "AFTER"
});
/** `ONLY` for a record, so that its answer is the record and not a list of one. */
const only = (what) => what instanceof _RecordId || what instanceof StringRecordId ? surql`ONLY ${what}` : surql`${what}`;
/** Appends `piece` when `when` holds. */
const also = (query$1, when, piece) => when ? surql`${query$1} ${piece()}` : query$1;
/**
* `TIMEOUT` and its duration, as SurrealQL words: a duration cannot be bound there. Only a
* `Duration` the codec made is written, so its text is the codec's; anything else is refused.
*/
const timeoutOf$1 = (query$1, timeout) => {
	if (timeout === void 0) return Effect.succeed(query$1);
	if (!(timeout instanceof Duration)) return Effect.fail(new SurrealEncodeError({
		path: "serverTimeout",
		cause: { reason: "not-a-duration" }
	}));
	const text$4 = Duration.prototype.toString.call(timeout);
	return Effect.succeed(surql`${query$1} ${new BoundQuery(`TIMEOUT ${text$4}`)}`);
};
/** `RETURN` and its output, from the table. An output not in it is refused. */
const outputOf = (query$1, output) => {
	if (output === void 0) return Effect.succeed(query$1);
	if (!Object.hasOwn(outputs, output)) return Effect.fail(new SurrealEncodeError({
		path: "output",
		cause: {
			reason: "unknown-output",
			output
		}
	}));
	return Effect.succeed(surql`${query$1} ${new BoundQuery(`RETURN ${outputs[output]}`)}`);
};
/** The way of writing the options hold, and its value: the first present, in a fixed order. */
const writingOf = (clauses) => {
	if (clauses === void 0) return void 0;
	if (clauses.content !== void 0) return {
		word: "CONTENT",
		value: clauses.content
	};
	if (clauses.merge !== void 0) return {
		word: "MERGE",
		value: clauses.merge
	};
	if (clauses.replace !== void 0) return {
		word: "REPLACE",
		value: clauses.replace
	};
	if (clauses.patch !== void 0) return {
		word: "PATCH",
		value: clauses.patch
	};
	return void 0;
};
/** `SELECT` with its clauses, in the order SurrealQL takes them. */
const selectOf = (what, clauses) => {
	const c = clauses ?? {};
	const projection$1 = c.value !== void 0 ? surql`VALUE type::field(${c.value})` : c.fields !== void 0 ? surql`type::fields(${c.fields})` : new BoundQuery("*");
	let query$1 = surql`SELECT ${projection$1} FROM ${only(what)}`;
	query$1 = also(query$1, c.where !== void 0, () => surql`WHERE ${c.where}`);
	query$1 = also(query$1, c.start !== void 0, () => surql`START ${c.start}`);
	query$1 = also(query$1, c.limit !== void 0, () => surql`LIMIT ${c.limit}`);
	query$1 = also(query$1, c.fetch !== void 0, () => surql`FETCH type::fields(${c.fetch})`);
	query$1 = also(query$1, c.version !== void 0, () => surql`VERSION ${c.version}`);
	return timeoutOf$1(query$1, c.serverTimeout);
};
/** `CREATE`, `UPSERT` or `UPDATE` with the way of writing and the clauses. */
const writeOf = (verb, what, clauses) => {
	const c = clauses ?? {};
	const writing = writingOf(clauses);
	let query$1 = surql`${new BoundQuery(verb)} ${only(what)}`;
	if (writing !== void 0) query$1 = surql`${query$1} ${new BoundQuery(writing.word)} ${writing.value}`;
	query$1 = also(query$1, verb !== "CREATE" && c.where !== void 0, () => surql`WHERE ${c.where}`);
	return Effect.flatMap(outputOf(query$1, c.output), (returned) => timeoutOf$1(also(returned, verb === "CREATE" && c.version !== void 0, () => surql`VERSION ${c.version}`), c.serverTimeout));
};
/** `INSERT` with its clauses. */
const insertOf = (into, clauses) => {
	let query$1 = new BoundQuery("INSERT");
	query$1 = also(query$1, clauses.relation === true, () => new BoundQuery("RELATION"));
	query$1 = also(query$1, clauses.ignore === true, () => new BoundQuery("IGNORE"));
	query$1 = surql`${query$1} INTO ${into} ${clauses.content}`;
	return Effect.flatMap(outputOf(query$1, clauses.output), (returned) => timeoutOf$1(also(returned, clauses.version !== void 0, () => surql`VERSION ${clauses.version}`), clauses.serverTimeout));
};
/**
* `DELETE` with its clauses. Unless another output is asked for, it answers with what it deleted,
* `RETURN BEFORE`, as 2.2.2's `delete` did (`sdk/src/api/queryable.ts:655-658`): the server's own
* default for `DELETE` answers nothing.
*/
const deleteOf = (what, clauses) => Effect.flatMap(outputOf(surql`DELETE ${only(what)}`, clauses?.output ?? "before"), (returned) => timeoutOf$1(returned, clauses?.serverTimeout));
/** `RELATE` with its content and clauses. */
const relateOf = (from, edge, to, clauses) => {
	let query$1 = Array.isArray(from) || Array.isArray(to) ? surql`RELATE ${from}->${edge}->${to}` : surql`RELATE ONLY ${from}->${edge}->${to}`;
	query$1 = also(query$1, clauses?.content !== void 0, () => surql`CONTENT ${clauses?.content}`);
	return Effect.flatMap(outputOf(query$1, clauses?.output), (returned) => timeoutOf$1(returned, clauses?.serverTimeout));
};

//#endregion
//#region src/Route.ts
/** The call's wait for the client's start, and then its admission. */
const admitted = (route) => route.started === void 0 ? route.admit : Effect.andThen(route.started, route.admit);
/** The call of one RPC method on a route. */
const callOf = (route, method, params) => ({
	method,
	params,
	...route.session === void 0 ? {} : { session: route.session },
	...route.transaction === void 0 ? {} : { transaction: route.transaction }
});
/** Sends one call on a route, once it is admitted. Its answer is not decoded. */
const send = (route, method, params = []) => {
	const made = callOf(route, method, params);
	const write$2 = (call) => route.recheck === void 0 ? route.transport.request(call) : route.transport.request({
		...call,
		recheck: route.recheck
	});
	return Effect.flatMap(Effect.service(CurrentRequestTimeout), (override) => {
		const limit = override ?? route.limit;
		if (route.started === void 0 || limit === void 0) return Effect.andThen(admitted(route), write$2(override === void 0 ? made : {
			...made,
			timeout: override
		}));
		return within(route, made, limit, write$2);
	});
};
/**
* One deadline over the wait for the start and the request: what the wait left of it is the
* call's own timeout.
*/
const within = (route, made, limit, write$2) => Effect.gen(function* () {
	const began = yield* Clock.currentTimeMillis;
	yield* admitted(route);
	const waited = (yield* Clock.currentTimeMillis) - began;
	const left = Math.max(0, Duration$1.toMillis(limit) - waited);
	return yield* write$2({
		...made,
		timeout: Duration$1.millis(left)
	});
});
/**
* Whether a capability was granted by this route's own transport. A context can hold two
* transports, and a capability's key is exported, so the type cannot prove it (`other-connection`
* in `v3/TYPES.md`): the identity is compared by reference before anything is sent.
*/
const sameConnection = (route, granted) => granted.connection === route.transport.connection;
/** The server's ten kinds, by tag: the table does not compile unless it names every one. */
const serverTags = Object.freeze({
	SurrealValidationError: true,
	SurrealConfigurationError: true,
	SurrealThrownError: true,
	SurrealQueryError: true,
	SurrealSerializationError: true,
	SurrealNotAllowedError: true,
	SurrealNotFoundError: true,
	SurrealAlreadyExistsError: true,
	SurrealServerConnectionError: true,
	SurrealServerInternalError: true
});
/** True for one of the server's ten kinds: the request reached the server and it said no. */
const isServerFailure = (error) => Object.hasOwn(serverTags, error._tag);
/** The rows a chunk that is not a failure carries, as `rowsOfChunk` gives them. */
const rowsIn = (chunk) => {
	switch (chunk.kind) {
		case "rows": return chunk.rows;
		case "single":
			if (chunk.value === void 0) return [];
			return Array.isArray(chunk.value) ? chunk.value : [chunk.value];
		case "finished": return [];
	}
};
/**
* The rows of a streamed `query` in statement order, as 2.2.2's `RowStream` gives them
* (`sdk/src/utils/stream-views.ts`). Inside a `BEGIN ... COMMIT` written in the query, the server
* sends the value of a statement after the rows of the statements that follow it: those rows are
* held until every statement ahead of them has finished. Nowhere else is a row held back. Rows
* held for a statement that never finishes, as one does not once a block returns early, are given
* in statement order when the query ends; a failure fails the stream, and gives nothing held.
*/
const rowsInOrder = (chunks$1) => Stream.suspend(() => {
	let front = 0;
	const finished = /* @__PURE__ */ new Set();
	const held = /* @__PURE__ */ new Map();
	const release = (index, out) => {
		for (const row of held.get(index) ?? []) out.push(row);
		held.delete(index);
	};
	const ordered = Stream.flatMap(chunks$1, (chunk) => {
		if (chunk.kind === "failed") return Stream.fail(chunk.error);
		const out = [];
		const rows = rowsIn(chunk);
		if (chunk.statement === front) for (const row of rows) out.push(row);
		else if (rows.length > 0) {
			const waiting = held.get(chunk.statement) ?? [];
			for (const row of rows) waiting.push(row);
			held.set(chunk.statement, waiting);
		}
		if (chunk.kind === "rows") return Stream.fromIterable(out);
		finished.add(chunk.statement);
		while (finished.has(front)) {
			front += 1;
			release(front, out);
		}
		return Stream.fromIterable(out);
	});
	const rest = Stream.suspend(() => {
		const out = [];
		for (const index of [...held.keys()].sort((a, b) => a - b)) release(index, out);
		return Stream.fromIterable(out);
	});
	return Stream.concat(ordered, rest);
});
/**
* Succeeds when this route's server can do `feature`, by its version (decision 30: what depends
* on the version is an error, not a capability). Otherwise fails with
* `SurrealUnsupportedFeatureError`, naming the version the server gives, or `unknown` when it
* gives none. Nothing else is sent, and nothing before the call is admitted.
*/
const requireFeature = (route, feature) => Effect.gen(function* () {
	const override = yield* Effect.service(CurrentRequestTimeout);
	const limit = override ?? route.limit;
	const began = yield* Clock.currentTimeMillis;
	yield* admitted(route);
	if (route.transport.supports(feature)) return;
	const waited = (yield* Clock.currentTimeMillis) - began;
	const timeout = route.started === void 0 || limit === void 0 ? override : Duration$1.millis(Math.max(0, Duration$1.toMillis(limit) - waited));
	const asked = {
		method: "version",
		params: [],
		...timeout === void 0 ? {} : { timeout }
	};
	const version = yield* Effect.orElseSucceed(Effect.map(route.recheck === void 0 ? route.transport.request(asked) : route.transport.request({
		...asked,
		recheck: route.recheck
	}), (answer) => typeof answer === "string" ? answer : "unknown"), () => "unknown");
	return yield* new SurrealUnsupportedFeatureError({
		feature,
		version
	});
});

//#endregion
//#region src/internal/api-endpoint.ts
const methods = [
	"GET",
	"POST",
	"PUT",
	"DELETE",
	"PATCH",
	"HEAD",
	"OPTIONS",
	"TRACE"
];
const isMethod = (method) => methods.some((known) => known === method);
const isDotSegment = (segment) => segment === "." || segment === "..";
/** The media type of a `Content-Type`, without its parameters, in lower case. */
const mediaType = (value) => value?.split(";")[0]?.trim().toLowerCase() || void 0;
const isJson = (type) => type === "application/json" || type.endsWith("+json");
/** A header by its name, whatever its case. */
const headerOf = (headers, name) => Object.entries(headers).find(([key]) => key.toLowerCase() === name)?.[1];
const cbor$1 = new CborCodec({});
const utf8$2 = new TextDecoder();
const refused$1 = (path, reason) => new SurrealEncodeError({
	path,
	cause: { reason }
});
/**
* The body as 2.2.2 sends it: CBOR by default; for another content type, JSON of the value for a
* JSON type, and text or bytes as they are. Anything else cannot be sent with that type.
*/
const payloadOf = (body, type) => Effect.suspend(() => {
	if (body === void 0) return Effect.succeed(void 0);
	if (type === "application/cbor") return Effect.try({
		try: () => cbor$1.encode(body),
		catch: (cause) => new SurrealEncodeError({
			path: "body",
			cause
		})
	});
	if (isJson(type)) return Effect.succeed(JSON.stringify(jsonify(body)));
	if (typeof body === "string" || body instanceof Uint8Array) return Effect.succeed(body);
	return Effect.fail(refused$1("body", "not-text-or-bytes-for-content-type"));
});
/**
* The answer's body, read by its content type as 2.2.2 reads it, but for JSON: CBOR decoded, text
* and JSON as text, anything else as bytes, and nothing as no body.
*/
const bodyOfAnswer = (bytes, type) => {
	if (bytes.length === 0) return Effect.succeed(void 0);
	if (type === "application/cbor") return Effect.try({
		try: () => cbor$1.decode(bytes),
		catch: (cause) => new SurrealProtocolError({
			reason: "unreadable-frame",
			cause
		})
	});
	if (type !== void 0 && (isJson(type) || type.startsWith("text/"))) return Effect.succeed(utf8$2.decode(bytes));
	return Effect.succeed(bytes);
};
/** Sends one call to the endpoint, once it is admitted, and reads its answer. */
const viaEndpoint = (route, at, sent) => Effect.gen(function* () {
	const endpoints = yield* Endpoints;
	if (!sameConnection(route, endpoints)) return yield* new SurrealUsageError({ reason: "other-connection" });
	const namespace = yield* at.namespace;
	const database = yield* at.database;
	if (namespace === void 0 || database === void 0) return yield* refused$1("namespace", "no-namespace-or-database");
	if (isDotSegment(namespace) || isDotSegment(database)) return yield* refused$1("namespace", "dot-segment");
	const method = sent.method.toUpperCase();
	if (!isMethod(method)) return yield* refused$1("method", "unknown-method");
	if ((method === "GET" || method === "HEAD") && sent.body !== void 0) return yield* refused$1("body", "body-with-get-or-head");
	const segments = sent.target.split("/").filter(Boolean);
	if (segments.some(isDotSegment)) return yield* refused$1("path", "dot-segment");
	const path = `/api/${encodeURIComponent(namespace)}/${encodeURIComponent(database)}/${segments.map(encodeURIComponent).join("/")}`;
	const type = mediaType(headerOf(sent.headers, "content-type")) ?? "application/cbor";
	const body = yield* payloadOf(sent.body, type);
	const headers = body !== void 0 && headerOf(sent.headers, "content-type") === void 0 ? {
		...sent.headers,
		"Content-Type": "application/cbor"
	} : sent.headers;
	const limit = (yield* Effect.service(CurrentRequestTimeout)) ?? route.requestTimeout;
	const recheck = route.recheck ?? (() => void 0);
	const request = {
		method,
		path,
		search: Object.entries(sent.parameters),
		headers,
		recheck,
		ownAnswer: true,
		...route.session === void 0 ? {} : { session: route.session },
		...body === void 0 ? {} : { body },
		...limit === void 0 ? {} : { timeout: limit }
	};
	const answer = yield* endpoints.request(request);
	const answered$1 = yield* bodyOfAnswer(answer.body, mediaType(answer.contentType));
	const ok$1 = answer.status >= 200 && answer.status < 300;
	const answeredHeaders = { ...answer.headers };
	if (answer.headers === void 0 && answer.contentType !== null) answeredHeaders["content-type"] = answer.contentType;
	const read = {
		ok: ok$1,
		status: answer.status,
		headers: Object.freeze(answeredHeaders)
	};
	const response = {
		...read,
		body: answered$1
	};
	return Object.freeze(response);
});

//#endregion
//#region src/internal/api.ts
/**
* The body as the request's decoder gives it, or as it is when there is none. A body the decoder
* refuses is not sent: `SurrealEncodeError` at `body`, with the decoder's issue as its cause.
*/
const bodyOf$1 = (request) => {
	const checker = request?.request;
	if (checker === void 0) return Effect.succeed(request?.body);
	return Effect.flatMap(load(checker), (check) => Effect.mapError(check(request?.body, 0), (refused$2) => new SurrealEncodeError({
		path: "body",
		cause: refused$2.cause
	})));
};
const keep$1 = (input) => Effect.succeed(input);
const decoderOf$1 = (options) => options?.decoder === void 0 ? Effect.succeed(keep$1) : load(options.decoder);
/**
* The query parameters of a request, read by name. A request's `query` is its parameters, not the
* text of a query, so it is read here and nowhere else in this file.
*/
const parametersOf = (request) => {
	if (request === void 0) return void 0;
	const { query: parameters } = request;
	return parameters;
};
/** A path under a prefix, as 2.2.2's `normalizePath` joins them: one leading `/`, no empty part. */
const joinPath = (prefix, path) => `/${[...prefix.split("/"), ...path.split("/")].filter(Boolean).join("/")}`;
const isSuccessful = (status) => status >= 200 && status < 300;
const isRecord = (value) => typeof value === "object" && value !== null && !Array.isArray(value);
/**
* The response `api::invoke` answered with, checked field by field: a status that is a number,
* and headers that are text. Anything else is not an answer the call can have.
*/
const responseOf = (answer) => {
	if (!isRecord(answer) || typeof answer.status !== "number") return Effect.fail(new SurrealProtocolError({
		reason: "unexpected-answer",
		cause: answer
	}));
	const headers = {};
	if (isRecord(answer.headers)) {
		for (const [name, value] of Object.entries(answer.headers)) if (typeof value === "string") headers[name] = value;
	}
	const ok$1 = isSuccessful(answer.status);
	const read = {
		ok: ok$1,
		status: answer.status,
		headers: Object.freeze(headers)
	};
	const typed = Object.entries(headers).find(([name]) => name.toLowerCase() === "content-type");
	const bytes = answer.body instanceof ArrayBuffer ? new Uint8Array(answer.body) : answer.body instanceof Uint8Array ? answer.body : void 0;
	const body = bytes !== void 0 && typed !== void 0 ? bodyOfAnswer(bytes, mediaType(typed[1])) : Effect.succeed(answer.body);
	return Effect.map(body, (answered$1) => Object.freeze({
		...read,
		body: answered$1
	}));
};
/** Text values only, copied by name: a header or a parameter is text on the wire. */
const textRecord = (path, record$1) => {
	const copy$1 = {};
	for (const [name, value] of Object.entries(record$1 ?? {})) {
		if (typeof value !== "string") return Effect.fail(new SurrealEncodeError({
			path: `${path}.${name}`,
			cause: { reason: "not-text" }
		}));
		copy$1[name] = value;
	}
	return Effect.succeed(copy$1);
};
/**
* Headers by their name in lower case, a later spelling of a name replacing an earlier one: a
* header's name has no case (RFC 9110, section 5.1), so one name is sent once, and `header(name,
* null)` removes it however it was spelt.
*/
const byLowerName = (record$1) => {
	const keyed = {};
	for (const [name, value] of Object.entries(record$1 ?? {})) keyed[name.toLowerCase()] = value;
	return keyed;
};
/** One call by `api::invoke`, as a query of the route, and its response read. */
const viaQuery = (route, target, invocation) => Effect.gen(function* () {
	const text$4 = yield* render(surql`api::invoke(${target}, ${invocation})`);
	const query$1 = Effect.flatMap(send(route, "query", [text$4.query, text$4.bindings]), resultsOf);
	const results = yield* route.observeInvocation === void 0 ? query$1 : route.observeInvocation(query$1);
	return yield* responseOf(results[0]);
});
/**
* The one body of a call, for a reach: the version gate, the decoders, the headers and the
* parameters, then the reach, then the status and the decoded body. Each form instantiates it with
* its own reach, and checks what it gives against its own channels.
*/
const invokeWith = (route, prefix, headers, reach) => operation("api")(function* (path, request) {
	const override = yield* Effect.service(CurrentRequestTimeout);
	const limit = override ?? route.limit;
	const began = yield* Clock.currentTimeMillis;
	yield* requireFeature(route, "api");
	const waited = (yield* Clock.currentTimeMillis) - began;
	const deadline = route.started === void 0 || limit === void 0 ? override : Duration$1.millis(Math.max(0, Duration$1.toMillis(limit) - waited));
	const decode = yield* decoderOf$1(request);
	const method = request?.method ?? "get";
	const target = joinPath(prefix, path);
	const own = byLowerName(yield* textRecord("headers", request?.headers));
	const sentHeaders = yield* textRecord("headers", {
		...headers,
		...own
	});
	const query$1 = yield* textRecord("query", parametersOf(request));
	const sentBody = yield* bodyOf$1(request);
	const sent = reach({
		target,
		method,
		headers: sentHeaders,
		parameters: query$1,
		body: sentBody
	});
	const response = yield* deadline === void 0 ? sent : Effect.provideService(CurrentRequestTimeout)(deadline)(sent);
	const successful = response.ok;
	if (request?.value === true && !successful) return yield* new SurrealUnsuccessfulApiError({
		path: target,
		method,
		status: response.status,
		headers: response.headers,
		body: response.body
	});
	const body = successful && request?.decoder !== void 0 ? yield* decode(response.body, 0) : response.body;
	if (request?.value === true) return body;
	return Object.freeze({
		...response,
		body
	});
});
/** The reach by `api::invoke`: the body is sent only when there is one, so no `NONE` for it. */
const byInvoke = (route) => (sent) => viaQuery(route, sent.target, sent.body === void 0 ? {
	method: sent.method,
	headers: sent.headers,
	query: sent.parameters
} : {
	method: sent.method,
	headers: sent.headers,
	query: sent.parameters,
	body: sent.body
});
/** The calls of one API on a route by `api::invoke`, with its prefix and its headers. */
const apiOf = (route, options) => {
	const make$3 = (headers) => {
		const invoke = invokeWith(route, options?.prefix ?? "", headers, byInvoke(route));
		const checked$1 = invoke;
		return assemble(checked$1, headers, make$3);
	};
	return make$3(Object.freeze(byLowerName(options?.headers)));
};
/**
* The calls of one API on a session's route through the `/api` endpoint (`api-endpoint.ts`),
* with the session's namespace and database.
*/
const endpointApiOf = (route, at, options) => {
	const make$3 = (headers) => {
		const invoke = invokeWith(route, options?.prefix ?? "", headers, (sent) => viaEndpoint(route, at, sent));
		const checked$1 = invoke;
		return assemble(checked$1, headers, make$3);
	};
	return make$3(Object.freeze(byLowerName(options?.headers)));
};
/**
* A session's `api`: by `api::invoke`, or through the endpoint when the options say
* `endpoint: true`, read by its name.
*/
const sessionApiOf = (route, at) => ((options) => options?.endpoint === true ? endpointApiOf(route, at, options) : apiOf(route, options));
/** The methods of one API value from its checked body, and `header`, which makes another. */
const assemble = (checked$1, headers, make$3) => {
	const by = (method) => (path, request) => checked$1(path, {
		method,
		body: request?.body,
		headers: request?.headers,
		query: parametersOf(request),
		value: request?.value,
		decoder: request?.decoder,
		request: request?.request
	});
	const api = {
		header: (name, value) => {
			const next = { ...headers };
			if (value === null) delete next[name.toLowerCase()];
			else next[name.toLowerCase()] = value;
			return make$3(Object.freeze(next));
		},
		invoke: checked$1,
		get: by("get"),
		post: by("post"),
		put: by("put"),
		delete: by("delete"),
		patch: by("patch"),
		trace: by("trace")
	};
	return Object.freeze(api);
};

//#endregion
//#region src/QueryList.ts
/** What separates two inputs, as 2.2.2's `SEPARATOR`. */
const SEPARATOR = "\n;\n";
const refused = (index, cause) => Effect.fail(new SurrealEncodeError({
	path: `queries.${index}`,
	cause
}));
/** The one query a list stands for, or the input itself. */
const composed = (input) => {
	if (typeof input === "string" || input instanceof BoundQuery) return Effect.succeed(input);
	return Effect.gen(function* () {
		let whole = new BoundQuery("");
		for (const [index, part] of input.entries()) {
			const text$4 = yield* render(part);
			if (text$4.query.trim() === "") return yield* refused(index, { reason: "empty-query" });
			whole = whole.append(index === 0 ? "" : SEPARATOR).append(part);
		}
		return whole;
	});
};

//#endregion
//#region src/Statement.ts
/** A plain success, for a hook. */
const ok = (value) => Object.freeze({
	ok: true,
	value
});
/** A plain failure, for a hook. */
const err = (error) => Object.freeze({
	ok: false,
	error
});
/**
* Makes a statement from its parts, frozen, with the version key. The hooks are typed in context,
* so a classifier's errors and a hook's records keep their literal types.
*/
const statement = (parts) => Object.freeze({
	"~surrealdb/statement": 1,
	...parts
});
const CurrentTarget = Context.Reference("surrealdb/StatementTarget", { defaultValue: () => "unknown" });
/**
* Where the SDK is executing an Effect returned by a statement's `bind` or `decode`.
* A result inside an interactive transaction is provisional until the owner commits.
* A session used inside a transaction body still runs its own calls on the session.
* Outside these hooks the answer is `"unknown"`. This is diagnostic information only.
* It carries neither a transaction handle nor permission to retry a write.
*/
const statementTarget = Effect.service(CurrentTarget);
/** What a hook gave, as an Effect: a plain record becomes its value or its error. */
const worked = (work, route) => {
	if (Effect.isEffect(work)) return Effect.provideService(CurrentTarget)(route.transaction === void 0 ? "session" : "transaction")(work);
	return work.ok ? Effect.succeed(work.value) : Effect.fail(work.error);
};
/**
* `execute` on one session or transaction. It binds, renders the bindings (a name given two
* values is refused before anything is sent), sends the text once, reads the result of every
* statement and hands them all to `decode`. A server failure goes to `classify`; a failure of the
* transport never does. The value's wire check is the transport's, before anything is written.
*
* The public type is generic in the statement's hooks, whose answers are worked out by
* conditional types that a function body cannot be checked against. So the body is written over
* the hooks' widest types, checked to answer, fail and need exactly what `Execute` gives for
* those types (`body.ts`), and given the public type at one commented boundary. The types of
* `typecheck/client/statement.ts` prove what a caller sees, and `unit/client/execute.test.ts`
* that the body does what those types say.
*
* This is the body, exported for its type test only; the index does not export it.
*/
const executeBody = (route) => operation("execute")(function* (statement$1, ...args) {
	if (route.transaction !== void 0) yield* route.admit;
	const bindings = yield* worked(statement$1.bind(...args), route);
	const text$4 = yield* render(statement$1.text, bindings);
	const classify = statement$1.classify;
	const results = yield* Effect.flatMap(send(route, "query", [text$4.query, text$4.bindings]), resultsOf).pipe(Effect.mapError((error) => classify !== false && isServerFailure(error) ? classify(error) : error));
	return yield* worked(statement$1.decode(results), route);
});
/** `execute` on one session or transaction, with its public type. */
const executeOn = (route) => {
	const run = executeBody(route);
	const checked$1 = run;
	return checked$1;
};

//#endregion
//#region src/StatementResult.ts
/** The kind the server named, as 2.2.2 read it (`query.ts`): anything else is `other`. */
const typeOf = (type) => type === "live" ? "live" : type === "kill" ? "kill" : "other";
/** The statement a terminal chunk ends, with the rows held for it. */
const resultOf = (chunk, value, traces) => {
	const trace = joinTraces(chunk.trace === void 0 ? traces : [...traces, chunk.trace]);
	return Object.freeze({
		index: chunk.statement,
		value,
		stats: chunk.time === void 0 ? void 0 : statsOf({ time: chunk.time }).stats,
		type: typeOf(chunk.type),
		single: chunk.kind === "single",
		...trace === void 0 ? {} : { trace }
	});
};
/** Folds a query's chunks into its statements, each once it is final. */
const statementsOf = (chunks$1) => Stream.suspend(() => {
	const held = /* @__PURE__ */ new Map();
	const traced$1 = /* @__PURE__ */ new Map();
	const tracesOf = (statement$1) => {
		const traces = traced$1.get(statement$1) ?? [];
		traced$1.delete(statement$1);
		return traces;
	};
	return Stream.flatMap(chunks$1, (chunk) => {
		switch (chunk.kind) {
			case "rows": {
				const rows = held.get(chunk.statement) ?? [];
				for (const row of chunk.rows) rows.push(row);
				held.set(chunk.statement, rows);
				if (chunk.trace !== void 0) traced$1.set(chunk.statement, [...traced$1.get(chunk.statement) ?? [], chunk.trace]);
				return Stream.empty;
			}
			case "single":
				held.delete(chunk.statement);
				return Stream.make(resultOf(chunk, chunk.value, tracesOf(chunk.statement)));
			case "finished": {
				const rows = held.get(chunk.statement) ?? [];
				held.delete(chunk.statement);
				return Stream.make(resultOf(chunk, Object.freeze(rows), tracesOf(chunk.statement)));
			}
			case "failed":
				traced$1.delete(chunk.statement);
				return Stream.fail(chunk.error);
		}
	});
});

//#endregion
//#region src/Query.ts
/** A chunk with what its frames reported read into one trace, when they reported any. */
const tracedChunk = (chunk) => {
	if (chunk.kind === "failed" || !("traces" in chunk) || !Array.isArray(chunk.traces)) return chunk;
	const trace = mergeTraces(chunk.traces);
	return trace === void 0 ? chunk : Object.freeze({
		...chunk,
		trace
	});
};
/**
* The calls a session and a transaction share. `R` is what every call needs from its
* surroundings: nothing for a session, and the transaction for the handle of one.
*/
const QueryableTypeId = Symbol.for("surrealdb/Queryable");
/** The decoder that keeps an answer as it is. */
const keep = (input) => Effect.succeed(input);
/**
* The decoder of a call, read from its options when it runs: a decoder that is there is used,
* whichever form the compiler chose (decision 36), and the answer is kept as it is otherwise.
*/
const decoderOf = (options) => options?.decoder === void 0 ? Effect.succeed(keep) : load(options.decoder);
/** The name of a function `run` may call: a built-in one, or `fn::` and its path (2.2.2). */
const functionName = /^[a-zA-Z0-9_]+(?:::[a-zA-Z0-9_]+)*$/;
/** What 2.2.2 took for a function's version (`query/run.ts`): digits and dots. */
const functionVersion = /^[0-9]+(?:\.[0-9]+)*$/;
/** A version on an ordinary function would be ignored by the server. */
const validVersion = (name, version) => {
	const model = name.startsWith("ml::");
	const silo = name.startsWith("silo::");
	if (version === void 0) return !model && !silo;
	if (typeof version !== "string" || !functionVersion.test(version)) return false;
	return model || silo && version.split(".").length === 3;
};
/** Native run returns a single value. It has no transaction scope on the server. */
const runOn = (route) => {
	const run = operation("run")(function* (name, args = [], options) {
		const version = options?.functionVersion;
		if (!Array.isArray(args)) return yield* new SurrealEncodeError({
			path: "args",
			cause: {
				reason: "not-a-list",
				args
			}
		});
		if (typeof name !== "string" || !functionName.test(name)) return yield* new SurrealEncodeError({
			path: "name",
			cause: {
				reason: "invalid-function-name",
				name
			}
		});
		if (!validVersion(name, version)) return yield* new SurrealEncodeError({
			path: "version",
			cause: {
				reason: "invalid-function-version",
				version
			}
		});
		if (name.startsWith("ml::")) yield* requireFeature(route, "surreal-ml");
		const decode = yield* decoderOf(options);
		const result = yield* send(route, "run", [
			name,
			version ?? null,
			args
		]);
		return yield* decode(result, 0);
	});
	const checked$1 = run;
	return checked$1;
};
/**
* The calls of one session or transaction. `R` is what each call needs from its surroundings: it
* is a type only, and the route's `admit` is what refuses a call at run time.
*
* The public type of each operation is a set of overloads, which the one function behind it
* cannot be declared with. So each is written once with the options every form can pass, and
* given its public type at one commented boundary, after its body is checked to answer, fail and
* need exactly what the widest form declares (`body.ts`, `typecheck/client/body.ts`). What a
* caller sees is proved by the type tests of `typecheck/client/surface.ts`; that the
* implementation uses a decoder that the compiler did not see is `unit/client/decoder.test.ts`.
*/
const queryable = (route) => {
	/** Runs one statement's text and gives its answer, decoded when the call has a decoder. */
	const one = (query$2, options) => Effect.gen(function* () {
		const decode = yield* decoderOf(options);
		const text$4 = yield* render(query$2);
		const results = yield* Effect.flatMap(send(route, "query", [text$4.query, text$4.bindings]), resultsOf);
		return yield* decode(results[0], 0);
	});
	/** `query` and `gql`: the text sent by its method, and the whole answer decoded at once. */
	const queryBy = (method) => operation(method)(function* (query$2, options) {
		const decode = yield* decoderOf(options);
		const text$4 = yield* render(yield* composed(query$2), options?.bindings);
		const results = yield* Effect.flatMap(send(route, method, [text$4.query, text$4.bindings]), resultsOf);
		return yield* decode(results, 0);
	});
	const query$1 = queryBy("query");
	const gql = queryBy("gql");
	/** `queryAnswers` and `gqlAnswers`: the text sent by its method, each statement's answer. */
	const answersBy = (method) => operation(method === "query" ? "queryAnswers" : "gqlAnswers")(function* (query$2, options) {
		const text$4 = yield* render(query$2, options?.bindings);
		return yield* Effect.flatMap(send(route, method, [text$4.query, text$4.bindings]), readAnswers);
	});
	const queryAnswers = answersBy("query");
	const gqlAnswers = answersBy("gql");
	const queryTraced = operation("queryTraced")(function* (query$2, options) {
		yield* requireFeature(route, "query-trace");
		const text$4 = yield* render(query$2, options?.bindings);
		const trace = traceKindsOf(options?.kinds ?? []);
		const raw$1 = yield* send(route, "query", [
			text$4.query,
			text$4.bindings,
			{ trace }
		]);
		const answers = yield* readAnswers(raw$1);
		const entries = Array.isArray(raw$1) ? raw$1 : [];
		return Object.freeze(answers.map((answer, statement$1) => {
			if (!answer.ok) return answer;
			const entry$2 = entries[statement$1];
			const read = readTrace(typeof entry$2 === "object" && entry$2 !== null && "trace" in entry$2 ? entry$2.trace : void 0);
			return read === void 0 ? answer : Object.freeze({
				...answer,
				trace: read
			});
		}));
	});
	/**
	* The chunks of one streamed `query` call, once the capability is known to be this route's
	* own and the call is admitted. Nothing is sent before.
	*/
	const chunksOf = (query$2, options) => Effect.gen(function* () {
		const streaming = yield* Streaming;
		if (!sameConnection(route, streaming)) return yield* new SurrealUsageError({ reason: "other-connection" });
		const began = yield* Clock.currentTimeMillis;
		yield* admitted(route);
		const text$4 = yield* render(query$2, options?.bindings);
		if (options?.trace !== void 0) yield* requireFeature(route, "query-trace");
		const params = options?.trace === void 0 ? [text$4.query, text$4.bindings] : [
			text$4.query,
			text$4.bindings,
			{ trace: traceKindsOf(options.trace) }
		];
		const made = callOf(route, "query", params);
		const streamed = (call) => route.recheck === void 0 ? streaming.stream(call) : streaming.stream({
			...call,
			recheck: route.recheck
		});
		const write$3 = (call) => Stream.catchTag(streamed(call), "SurrealUnsupportedFeatureError", (refused$2) => route.transport.supports("query-streaming") ? Stream.unwrap(Effect.map(Effect.flatMap(send(route, "query", params), chunksOfAnswer), (chunks$1) => Stream.fromIterable(chunks$1))) : Stream.fail(refused$2));
		const limit = (yield* Effect.service(CurrentRequestTimeout)) ?? route.requestTimeout;
		if (limit === void 0) return write$3(made);
		const waited = (yield* Clock.currentTimeMillis) - began;
		const left = Duration$1.millis(Math.max(0, Duration$1.toMillis(limit) - waited));
		return Stream.merge(write$3({
			...made,
			timeout: left
		}), Stream.drain(Stream.fromEffect(Effect.andThen(Effect.sleep(left), Effect.fail(new SurrealTimeoutError({ sent: true }))))), { haltStrategy: "left" });
	});
	const queryStream = (query$2, options) => Stream.unwrap(Effect.map(chunksOf(query$2, options), (chunks$1) => Stream.mapEffect(chunks$1, (chunk) => Effect.as(route.admit, tracedChunk(chunk))))).pipe(Stream.withSpan("surrealdb.queryStream", { kind: "client" }));
	const queryStatements = (query$2, options) => Stream.unwrap(Effect.map(chunksOf(query$2, options), (chunks$1) => Stream.mapEffect(statementsOf(Stream.map(chunks$1, tracedChunk)), (statement$1) => Effect.as(route.admit, statement$1)))).pipe(Stream.withSpan("surrealdb.queryStatements", { kind: "client" }));
	const queryRows = (query$2, options) => Stream.unwrap(Effect.gen(function* () {
		const chunks$1 = yield* chunksOf(query$2, options);
		const decode = yield* decoderOf(options);
		const rows = rowsInOrder(chunks$1);
		const buffered = options?.bufferRows === void 0 ? rows : Stream.buffer(rows, { capacity: options.bufferRows });
		return Stream.mapEffect(buffered, (row) => Effect.andThen(route.admit, decode(row, 0)));
	})).pipe(Stream.withSpan("surrealdb.queryRows", { kind: "client" }));
	const select = operation("select")(function* (what, options) {
		yield* annotate({ target: what });
		return yield* one(yield* selectOf(what, options), options);
	});
	/** `CREATE`, `UPSERT` and `UPDATE`: the record or table, what is written, and the clauses. */
	const write$2 = (verb, what, options) => Effect.gen(function* () {
		yield* annotate({ target: what });
		return yield* one(yield* writeOf(verb, what, options), options);
	});
	const create = operation("create")(function* (what, options) {
		return yield* write$2("CREATE", what, options);
	});
	const upsert = operation("upsert")(function* (what, options) {
		return yield* write$2("UPSERT", what, options);
	});
	const update = operation("update")(function* (what, options) {
		return yield* write$2("UPDATE", what, options);
	});
	const insert = operation("insert")(function* (into, options) {
		yield* annotate({ target: into });
		return yield* one(yield* insertOf(into, options), options);
	});
	const remove = operation("delete")(function* (what, options) {
		yield* annotate({ target: what });
		return yield* one(yield* deleteOf(what, options), options);
	});
	const relate = operation("relate")(function* (from, edge, to, options) {
		yield* annotate({ target: edge });
		return yield* one(yield* relateOf(from, edge, to, options), options);
	});
	const auth$1 = operation("auth")(function* (options) {
		return yield* one(new BoundQuery("SELECT * FROM ONLY $auth"), options);
	});
	const checked$1 = {
		query: query$1,
		gql,
		queryAnswers,
		gqlAnswers,
		queryTraced,
		queryStream,
		queryStatements,
		queryRows,
		select,
		create,
		upsert,
		update,
		insert,
		delete: remove,
		relate,
		auth: auth$1
	};
	const calls = {
		[QueryableTypeId]: (r$1) => r$1,
		execute: executeOn(route),
		query: checked$1.query,
		gql: checked$1.gql,
		queryAnswers: checked$1.queryAnswers,
		gqlAnswers: checked$1.gqlAnswers,
		queryTraced: checked$1.queryTraced,
		queryStream: checked$1.queryStream,
		queryStatements: checked$1.queryStatements,
		queryRows: checked$1.queryRows,
		select: checked$1.select,
		create: checked$1.create,
		upsert: checked$1.upsert,
		update: checked$1.update,
		insert: checked$1.insert,
		delete: checked$1.delete,
		relate: checked$1.relate,
		auth: checked$1.auth,
		api: (options) => apiOf(route, options)
	};
	return Object.freeze(calls);
};

//#endregion
//#region src/parts.ts
/**
* The handle of a transaction: the session's own calls, on the route of the transaction, so a
* call on the handle is sent the one way every call is, in the transaction and on its session,
* and admitted only while the session admits it and the transaction's lease is open.
*/
const handleOf = (calls) => Object.freeze({
	...queryable(calls),
	run: () => Effect.andThen(calls.admit, Effect.fail(new SurrealUsageError({ reason: "function-in-transaction" })))
});
/**
* A session's `transaction`, `withTransaction`, `live` and `liveOf`, on the session's route. A
* `Route` of `Route.ts` is one; its transport, its session and its check are what is read.
*/
const partsOn = (route) => {
	const { live, liveOf } = liveOn(route);
	return Object.freeze({
		transaction: transactionOn(route),
		withTransaction: withTransactionOn(route, handleOf),
		live,
		liveOf
	});
};

//#endregion
//#region src/Sql.ts
/** The parameters of a call, as 2.2.2 sends them: the variables only when needed. */
const sqlParams = (statements, options) => {
	if (options === void 0) return [statements];
	const { variables,...rest } = options;
	return Object.keys(rest).length === 0 ? variables === void 0 ? [statements] : [statements, variables] : [
		statements,
		variables ?? null,
		rest
	];
};
const isFields$2 = (value) => typeof value === "object" && value !== null && !Array.isArray(value);
const isString = (value) => typeof value === "string";
const isNumber = (value) => typeof value === "number";
const isBoolean = (value) => typeof value === "boolean";
const nullOr = (value, is) => value === null || is(value);
/** Reads each item of a list, or `undefined` when one does not read. */
const listOf = (value, read) => {
	if (!Array.isArray(value)) return void 0;
	const items = [];
	for (const item$1 of value) {
		const read_ = read(item$1);
		if (read_ === void 0) return void 0;
		items.push(read_);
	}
	return Object.freeze(items);
};
const readType = (value) => {
	if (!isFields$2(value) || !(isString(value.name) || value.name === null)) return void 0;
	if (value.oid !== void 0 && !isNumber(value.oid)) return void 0;
	if (value.mysql_type !== void 0 && !isNumber(value.mysql_type)) return void 0;
	return Object.freeze({
		name: value.name,
		...value.oid === void 0 ? {} : { oid: value.oid },
		...value.mysql_type === void 0 ? {} : { mysql_type: value.mysql_type }
	});
};
const readColumn = (value) => {
	if (!isFields$2(value) || !isString(value.name)) return void 0;
	const type = readType(value.type);
	if (type === void 0) return void 0;
	const { nullable, table, column } = value;
	if (!nullOr(nullable, isBoolean) || !nullOr(table, isString) || !nullOr(column, isString)) return void 0;
	return Object.freeze({
		name: value.name,
		type,
		nullable,
		table,
		column
	});
};
const readCommand = (value) => {
	if (!isFields$2(value) || !isString(value.tag) || !isNumber(value.warnings)) return void 0;
	const { rows_affected } = value;
	if (!nullOr(rows_affected, isNumber) || value.last_insert_id !== null) return void 0;
	return Object.freeze({
		tag: value.tag,
		rows_affected,
		last_insert_id: null,
		warnings: value.warnings
	});
};
const readError = (value) => {
	if (!isFields$2(value)) return void 0;
	const { message, severity, sqlstate, errno, position } = value;
	if (!isString(message) || !isString(severity) || !isString(sqlstate)) return void 0;
	if (!nullOr(errno, isNumber)) return void 0;
	if (position !== void 0 && !nullOr(position, isNumber)) return void 0;
	return Object.freeze({
		message,
		severity,
		sqlstate,
		errno,
		...position === void 0 ? {} : { position }
	});
};
const readEntry = (value) => {
	if (!isFields$2(value)) return void 0;
	if (value.status === "ERR") {
		const error = readError(value.error);
		return error === void 0 ? void 0 : Object.freeze({
			status: "ERR",
			error
		});
	}
	if (value.status !== "OK") return void 0;
	const columns = value.columns === null ? null : listOf(value.columns, readColumn);
	if (columns === void 0) return void 0;
	const command = value.command === void 0 ? void 0 : readCommand(value.command);
	if (value.command !== void 0 && command === void 0) return void 0;
	const { time, rows, rolled_back } = value;
	if (time !== void 0 && !isString(time)) return void 0;
	if (rows !== void 0 && !Array.isArray(rows)) return void 0;
	if (rolled_back !== void 0 && !isBoolean(rolled_back)) return void 0;
	return Object.freeze({
		status: "OK",
		columns,
		...time === void 0 ? {} : { time },
		...command === void 0 ? {} : { command },
		...rows === void 0 ? {} : { rows: Object.freeze([...rows]) },
		...rolled_back === void 0 ? {} : { rolled_back }
	});
};
const readParam = (value) => {
	if (!isFields$2(value)) return void 0;
	const type = readType(value.type);
	return type === void 0 ? void 0 : Object.freeze({ type });
};
const readTransaction = (value) => {
	if (!isFields$2(value)) return void 0;
	const { status, committed } = value;
	if (status !== "idle" && status !== "active" && status !== "failed") return void 0;
	if (committed !== void 0 && !isBoolean(committed)) return void 0;
	return Object.freeze({
		status,
		...committed === void 0 ? {} : { committed }
	});
};
const readResult = (answer) => {
	if (!isFields$2(answer)) return void 0;
	const statements = listOf(answer.statements, readEntry);
	const transaction = readTransaction(answer.transaction);
	const params = answer.params === void 0 ? void 0 : listOf(answer.params, readParam);
	if (statements === void 0 || transaction === void 0) return void 0;
	if (answer.params !== void 0 && params === void 0) return void 0;
	return Object.freeze({
		statements,
		transaction,
		...params === void 0 ? {} : { params }
	});
};
/**
* Reads the answer of a `pgsql` or `mysql` call. Every field with a type is checked, and the
* result is built from what was checked: an answer that does not read is a frame the client
* cannot read. A row is not decoded: it is `unknown` (decision 10).
*/
const readSqlResult = (answer) => {
	const result = readResult(answer);
	return result === void 0 ? Effect.fail(new SurrealProtocolError({
		reason: "unexpected-answer",
		cause: answer
	})) : Effect.succeed(result);
};

//#endregion
//#region src/Session.ts
/** The two ways to authenticate a session. */
const Auth = Object.freeze({
	token: (token) => Object.freeze({
		_tag: "Token",
		token
	}),
	provider: (credentials) => Object.freeze({
		_tag: "Provider",
		credentials
	})
});
/** A copy of a value the caller gives: one the codec cannot carry fails, and nothing is sent. */
const accepted = (copy$1, name, value) => Effect.try({
	try: () => copy$1(value),
	catch: (cause) => new SurrealEncodeError({
		path: `variables.${name}`,
		cause
	})
});
/**
* A copy of a value the SDK holds, to hand out. It was carried once already; should the codec
* refuse it now, the value is given as it is held rather than thrown.
*/
const handedOut = (copy$1, value) => {
	try {
		return copy$1(value);
	} catch {
		return value;
	}
};
/** The state of a session that was just made. Nothing is sent. */
const stateOf = (id) => ({
	id,
	closed: false,
	identities: 0
});
/** How a session is started, from its options, each read by its name. Nothing is sent. */
const startOf = (copy$1, id, options = {}) => {
	const auth$1 = options.auth;
	return {
		id,
		namespace: options.namespace,
		database: options.database,
		variables: new Map(Object.entries(options.variables ?? {}).map(([name, value]) => [name, handedOut(copy$1, value)])),
		token: auth$1?._tag === "Token" ? auth$1.token : void 0,
		provider: auth$1?._tag === "Provider" ? auth$1.credentials : void 0
	};
};
/**
* The parameters of a sign-in or sign-up, as 2.2.2 sends them (`build-rpc-auth.ts`): one reader,
* the transport's, so that a restore sends what the caller's sign-in sent. The password and a
* bearer key are exposed there, into the one call that sends them, and nowhere else.
*/
const credentialsOf = (credentials) => signinParams(credentials);
const isFields$1 = (value) => typeof value === "object" && value !== null && !Array.isArray(value);
/**
* The tokens of a sign-in's answer: a token alone (a server before 3.0), or an access token and a
* refresh token. Each is made `Redacted` at once. An answer with no token is a frame the client
* cannot read; the error does not hold the answer, which may hold a secret.
*/
const tokensOf$1 = (answer) => {
	const access = typeof answer === "string" ? answer : isFields$1(answer) ? answer.access : void 0;
	if (typeof access !== "string") return Effect.fail(new SurrealProtocolError({
		reason: "unexpected-answer",
		cause: "a sign-in with no token"
	}));
	const refresh = isFields$1(answer) ? answer.refresh : void 0;
	return Effect.succeed(Object.freeze({
		access: AccessToken(Redacted.make(access)),
		refresh: typeof refresh === "string" ? RefreshToken(Redacted.make(refresh)) : void 0
	}));
};
/**
* A server's refusal of a token, read by its kind: `NotAllowed` with an `Auth` detail. Every
* other failure is kept as it is.
*/
const authenticationOf = (error) => {
	if (!(error instanceof SurrealNotAllowedError) || error.details?.kind !== "Auth") return error;
	return new SurrealAuthenticationError({
		details: error.details.details,
		message: error.message
	}, error);
};
/**
* A server's refusal of a sign-in or a sign-up, read by its kind. Besides a refused token, a
* record access whose `SIGNIN` or `SIGNUP` clause gives no record is answered `NotFound` with no
* detail, or a `Record` one, by SurrealDB 3.3 ("No record was returned"): the credentials matched
* nothing, so the sign-in was refused. A `NotFound` of a namespace, a database or a table is not
* a refusal, and is kept.
*/
const signInRefusalOf = (error) => error instanceof SurrealNotFoundError && (error.details === void 0 || error.details.kind === "Record") ? new SurrealAuthenticationError({
	details: void 0,
	message: error.message
}, error) : authenticationOf(error);
/**
* Starts one session (decision 23): attach it, select its namespace and database, set its
* variables, and authenticate it with its token, or else sign in with its provider. A refused
* token fails the start. The transport learns from these calls what the session is, the tokens of
* the sign-in included, and restores it from that after a reconnect (decision 24).
*/
const restore = (start, call, attached$1 = false) => Effect.gen(function* () {
	if (start.id !== void 0 && !attached$1) yield* call("attach", [], start.id);
	if (start.namespace !== void 0 || start.database !== void 0) yield* call("use", [start.namespace, start.database], start.id);
	for (const [name, value] of start.variables) yield* call("let", [name, value], start.id);
	if (start.token !== void 0) {
		yield* Effect.mapError(call("authenticate", [Redacted.value(start.token)], start.id), authenticationOf);
		return;
	}
	if (start.provider !== void 0) {
		const provided = yield* start.provider;
		if (provided === void 0) return;
		if (Redacted.isRedacted(provided)) {
			yield* Effect.mapError(call("authenticate", [Redacted.value(provided)], start.id), authenticationOf);
			return;
		}
		const answer = yield* Effect.mapError(call("signin", [credentialsOf(provided)], start.id), signInRefusalOf);
		yield* tokensOf$1(answer);
	}
});
/** The options that make a new session like this one is now, as its transport holds it. */
const forkOptions = (view) => {
	if (view === void 0) return {};
	const auth$1 = view.access !== void 0 ? Auth.token(view.access) : view.provider !== void 0 ? Auth.provider(view.provider) : void 0;
	return {
		...view.namespace === void 0 ? {} : { namespace: view.namespace },
		...view.database === void 0 ? {} : { database: view.database },
		variables: view.variables,
		...auth$1 === void 0 ? {} : { auth: auth$1 }
	};
};
/** The tokens a session's view holds. */
const tokensHeld = (view) => view?.access === void 0 ? void 0 : Object.freeze({
	access: view.access,
	refresh: view.refresh
});
const sameSecret = (a, b) => a === void 0 || b === void 0 ? a === b : Redacted.value(a) === Redacted.value(b);
const sameTokens = (a, b) => a === void 0 || b === void 0 ? a === b : sameSecret(a.access, b.access) && sameSecret(a.refresh, b.refresh);
/** The selection a session's view holds. */
const usingHeld = (view) => Object.freeze({
	namespace: view?.namespace,
	database: view?.database
});
const sameUsing = (a, b) => a.namespace === b.namespace && a.database === b.database;
/**
* One part of a session's view, to read and to watch: `changes` gives it now, then each time it
* differs from the last it gave.
*/
const watchedAs = (watched, part, same$2) => Object.freeze({
	current: Effect.map(watched.current, part),
	changes: Stream.changesWith(Stream.map(watched.changes, part), same$2)
});
/** A sign-in or a sign-up: the transport keeps its tokens, and the caller is given them. */
const signWith = (route, method, credentials) => Effect.gen(function* () {
	if (!("variables" in credentials) && credentials.database !== void 0 && credentials.namespace === void 0) return yield* new SurrealEncodeError({
		path: "namespace",
		cause: "a database is named without its namespace"
	});
	const answer = yield* Effect.mapError(send(route, method, [credentialsOf(credentials)]), signInRefusalOf);
	return yield* tokensOf$1(answer);
});
/** An `authenticate` with a token. */
const authenticateWith = (route, token) => Effect.gen(function* () {
	const exposed = yield* Effect.try({
		try: () => Redacted.value(token),
		catch: (cause) => new SurrealEncodeError({
			path: "token",
			cause
		})
	});
	yield* Effect.mapError(send(route, "authenticate", [exposed]), authenticationOf);
});
/**
* How a renewal before expiry authenticates a session with what its provider gave, begun when the
* caller had made `identities` calls that change who the session is. The call is refused at write
* time, unsent, once the caller has made another, so a sign-in of the caller's that came while
* the provider was answering is never replaced by the provider's identity. The refusal is a
* `session-closed` usage error, which the renewal does not report: it reads `superseded` instead.
*/
const renewalSignIn = (route, state) => {
	const since = (identities) => ({
		...route,
		recheck: () => route.recheck?.() ?? (state.identities === identities ? void 0 : new SurrealUsageError({ reason: "session-closed" }))
	});
	return {
		identities: Effect.sync(() => state.identities),
		superseded: (identities) => Effect.sync(() => state.identities !== identities),
		signin: (credentials, identities) => signWith(since(identities), "signin", credentials),
		authenticate: (token, identities) => authenticateWith(since(identities), token)
	};
};
/** The session's own calls: selection, variables and authentication, then every query call. */
const session = (route, state, parts, newSession) => {
	/** What the transport holds of this session: the one source of its state (N03). */
	const watched = route.transport.session(state.id);
	const view = watched.current;
	const use = operation("use")(function* (target) {
		yield* send(route, "use", [target.namespace, target.database]);
	});
	const set = operation("set")(function* (name, value) {
		const copied = yield* accepted(route.transport.copy, name, value);
		yield* send(route, "let", [name, copied]);
	});
	const unset = operation("unset")(function* (name) {
		yield* send(route, "unset", [name]);
	});
	/** A call of the caller's that changes who the session is: counted before it is made. */
	const counted$1 = Effect.sync(() => {
		state.identities += 1;
	});
	const signin = operation("signin")(function* (credentials) {
		yield* counted$1;
		return yield* signWith(route, "signin", credentials);
	});
	const signup = operation("signup")(function* (credentials) {
		yield* counted$1;
		return yield* signWith(route, "signup", credentials);
	});
	const authenticate = operation("authenticate")(function* (token) {
		yield* counted$1;
		yield* authenticateWith(route, token);
	});
	const refresh = operation("refresh")(function* (tokens) {
		yield* counted$1;
		yield* requireFeature(route, "refresh-tokens");
		const answer = yield* Effect.mapError(send(route, "refresh", [{
			access: Redacted.value(tokens.access),
			refresh: Redacted.value(tokens.refresh)
		}]), authenticationOf);
		return yield* tokensOf$1(answer);
	});
	const invalidate = operation("invalidate")(function* () {
		yield* counted$1;
		yield* send(route, "invalidate");
	});
	const reset = operation("reset")(function* () {
		yield* counted$1;
		yield* send(route, "reset");
	});
	const revoke = operation("revoke")(function* (tokens) {
		const held = tokens === void 0 ? yield* view : void 0;
		const access = tokens === void 0 ? held?.access : tokens.access;
		const refresh$1 = tokens === void 0 ? held?.refresh : tokens.refresh;
		if (refresh$1 === void 0) return;
		yield* requireFeature(route, "refresh-tokens");
		yield* send(route, "revoke", [{
			...access === void 0 ? {} : { access: Redacted.value(access) },
			refresh: Redacted.value(refresh$1)
		}]);
	});
	const sqlOf = (dialect) => operation(dialect)(function* (statements, options) {
		yield* requireFeature(route, "sql-dialects");
		const answer = yield* send(route, dialect, sqlParams(statements, options));
		return yield* readSqlResult(answer);
	});
	const fork = operation("fork")(function* () {
		yield* route.admit;
		const held = yield* view;
		const forked = yield* newSession(forkOptions(held));
		const provider = held?.access === void 0 ? void 0 : held.provider;
		const credentials = route.transport.credentials;
		if (provider !== void 0 && credentials !== void 0) yield* credentials(forked.id, provider);
		return forked;
	});
	const calls = {
		...queryable(route),
		run: runOn(route),
		id: state.id,
		namespace: Effect.map(view, (held) => held?.namespace),
		database: Effect.map(view, (held) => held?.database),
		variables: Effect.map(view, (held) => Object.freeze({ ...held?.variables })),
		accessToken: Effect.map(view, (held) => held?.access),
		tokens: watchedAs(watched, tokensHeld, sameTokens),
		using: watchedAs(watched, usingHeld, sameUsing),
		closed: Effect.sync(() => state.closed),
		api: sessionApiOf(route, {
			namespace: Effect.map(view, (held) => held?.namespace),
			database: Effect.map(view, (held) => held?.database)
		}),
		reset: reset(),
		revoke,
		pgsql: sqlOf("pgsql"),
		mysql: sqlOf("mysql"),
		fork: fork(),
		use,
		set,
		unset,
		signin,
		signup,
		authenticate,
		refresh,
		invalidate: invalidate(),
		transaction: parts.transaction,
		withTransaction: parts.withTransaction,
		live: parts.live,
		liveOf: parts.liveOf
	};
	return Object.freeze(calls);
};

//#endregion
//#region src/Transfer.ts
/**
* A progress callback that threw does not fail the transfer, as in 2.2.2; it was not called
* again, and what it threw is logged, where 2.2.2 threw it again on its own.
*/
const warnOfProgress = (answer) => answer.progressThrew === void 0 ? Effect.void : Effect.logWarning("surrealdb: a progress callback threw, and was not called again", answer.progressThrew.error);
/**
* A model's name or version as one segment of the path: encoded, and refused unsent when it is
* empty, `.` or `..`, which a URL reads as no segment or as a step.
*/
const segmentOf = (field, value) => value === "" || value === "." || value === ".." ? Effect.fail(new SurrealEncodeError({
	path: field,
	cause: `a model's ${field} is one path segment: ${JSON.stringify(value)}`
})) : Effect.succeed(encodeURIComponent(value));
/** The status from which the server says, for itself, that statements of an import failed. */
const IMPORT_FAILED = 422;
/** The most failures a `SurrealImportError` carries, beyond which they are only counted. */
const KEPT_FAILURES = 100;
const utf8$1 = new TextDecoder();
/** The import's answer is asked for, and read, as plain CBOR. */
const cbor = new CborCodec({});
const utf8Out = new TextEncoder();
/** An import's input as the text an engine takes, read whole, as 2.2.2 reads it for an engine. */
const textOfInput = (input) => {
	if (typeof input === "string") return Effect.succeed(input);
	if (input instanceof Uint8Array) return Effect.succeed(utf8$1.decode(input));
	return Effect.tryPromise({
		try: () => input instanceof Blob ? input.text() : new Response(input).text(),
		catch: (cause) => new SurrealEncodeError({
			path: "input",
			cause
		})
	});
};
/** The answer's body as text, for an error. */
const textOf$2 = (answer) => utf8$1.decode(answer.body);
/** An answer refused by its status, with its status text, as 2.2.2's `HttpConnectionError`. */
const refusedBy = (answer) => new SurrealHttpError({
	status: answer.status,
	...answer.statusText === void 0 ? {} : { statusText: answer.statusText },
	body: textOf$2(answer)
});
/**
* What `export` asks for, each option read by its name and none copied: a field left out is not
* sent, so the server's default applies, as in 2.2.2.
*/
const exportBody = (options) => {
	const users = options.users;
	const accesses = options.accesses;
	const params = options.params;
	const functions = options.functions;
	const analyzers = options.analyzers;
	const apis = options.apis;
	const buckets = options.buckets;
	const modules = options.modules;
	const configs = options.configs;
	const tables = options.tables;
	const versions = options.versions;
	const records = options.records;
	const sequences = options.sequences;
	const v3 = options.v3;
	return cbor.encode({
		...users === void 0 ? {} : { users },
		...accesses === void 0 ? {} : { accesses },
		...params === void 0 ? {} : { params },
		...functions === void 0 ? {} : { functions },
		...analyzers === void 0 ? {} : { analyzers },
		...apis === void 0 ? {} : { apis },
		...buckets === void 0 ? {} : { buckets },
		...modules === void 0 ? {} : { modules },
		...configs === void 0 ? {} : { configs },
		...tables === void 0 ? {} : { tables: typeof tables === "boolean" ? tables : [...tables] },
		...versions === void 0 ? {} : { versions },
		...records === void 0 ? {} : { records },
		...sequences === void 0 ? {} : { sequences },
		...v3 === void 0 ? {} : { v3 }
	});
};
/**
* The statements an import's answer says failed: the entries of its list whose status is `ERR`,
* each read by the server's kind, never by its message. An answer that is not a list fails with
* `SurrealProtocolError`: it cannot be told apart from a clean import.
*/
const failuresOf = (answer) => {
	let listed;
	try {
		listed = cbor.decode(answer.body);
	} catch (cause) {
		return Effect.fail(new SurrealProtocolError({
			reason: "unexpected-answer",
			cause
		}));
	}
	if (!Array.isArray(listed)) return Effect.fail(new SurrealProtocolError({
		reason: "unexpected-answer",
		cause: listed
	}));
	return Effect.succeed(listed.filter((entry$2) => typeof entry$2 === "object" && entry$2 !== null && "status" in entry$2 && entry$2.status === "ERR"));
};
/** Import, export and model export on the connection's own route. */
const transferOn = (route) => {
	/**
	* One request to an endpoint on the route, once it is admitted, under one deadline with the
	* wait for the start, as `send` puts a call under it.
	*/
	const within$1 = (owner, send$1) => Effect.gen(function* () {
		if (!sameConnection(route, owner)) return yield* new SurrealUsageError({ reason: "other-connection" });
		const limit = yield* Effect.service(CurrentRequestTimeout);
		if (limit === void 0) {
			yield* admitted(route);
			return yield* send$1(Duration$1.infinity);
		}
		if (route.started === void 0) {
			yield* admitted(route);
			return yield* send$1(limit);
		}
		const began = yield* Clock.currentTimeMillis;
		yield* admitted(route);
		const waited = (yield* Clock.currentTimeMillis) - began;
		return yield* send$1(Duration$1.millis(Math.max(0, Duration$1.toMillis(limit) - waited)));
	});
	const ask = (owner, granted, made) => within$1(owner, (timeout) => granted.request({
		...made,
		...route.session === void 0 ? {} : { session: route.session },
		recheck: route.recheck ?? (() => void 0),
		timeout
	})).pipe(Effect.tap(warnOfProgress));
	/** The check an engine's transfer carries, and its deadline. */
	const engineRequest = (timeout) => ({
		recheck: route.recheck ?? (() => void 0),
		timeout
	});
	/** An import handed to an engine: a statement the engine refused is a failed import. */
	const importOnEngine = (owner, via, input) => Effect.flatMap(textOfInput(input), (text$4) => within$1(owner, (timeout) => Effect.mapError(via.import(text$4, engineRequest(timeout)), (failure) => failure._tag === "SurrealConnectionUnavailableError" || failure._tag === "SurrealTimeoutError" || failure._tag === "SurrealUsageError" ? failure : new SurrealImportError({
		failures: Object.freeze([failure]),
		failed: 1
	}))));
	/** An export handed to an engine. */
	const exportOnEngine = (owner, via, options) => within$1(owner, (timeout) => via.export(exportBody(options), engineRequest(timeout)));
	const importing = operation("import")(function* (input, options) {
		const progress = options?.progress;
		const transfer$1 = yield* Transfer;
		if (transfer$1.via.kind === "engine") return yield* importOnEngine(transfer$1, transfer$1.via, input);
		const answer = yield* ask(transfer$1, transfer$1.via.endpoints, {
			method: "POST",
			path: "/import",
			headers: { Accept: "application/cbor" },
			body: input,
			...progress === void 0 ? {} : { uploadProgress: progress }
		});
		const reports = route.transport.supports("import-failures");
		const answered$1 = answer.status === 200 || reports && answer.status === IMPORT_FAILED;
		if (!answered$1) return yield* refusedBy(answer);
		if (!reports) return;
		const failed$1 = yield* failuresOf(answer);
		if (failed$1.length > 0) {
			const failures = Object.freeze(failed$1.slice(0, KEPT_FAILURES).map((entry$2) => readServerError(entry$2)));
			return yield* new SurrealImportError({
				failures,
				failed: failed$1.length
			});
		}
		if (answer.status !== 200) return yield* refusedBy(answer);
	});
	const exporting = operation("export")(function* (options) {
		const progress = options?.progress;
		const transfer$1 = yield* Transfer;
		if (transfer$1.via.kind === "engine") return yield* exportOnEngine(transfer$1, transfer$1.via, options ?? {});
		const answer = yield* ask(transfer$1, transfer$1.via.endpoints, {
			method: "POST",
			path: "/export",
			headers: {
				"Content-Type": "application/cbor",
				Accept: "plain/text"
			},
			body: exportBody(options ?? {}),
			...progress === void 0 ? {} : { downloadProgress: progress }
		});
		if (answer.status !== 200) return yield* refusedBy(answer);
		return textOf$2(answer);
	});
	const exportingModel = operation("exportModel")(function* (options) {
		const name = yield* segmentOf("name", options.name);
		const version = yield* segmentOf("version", options.version);
		const progress = options.progress;
		yield* requireFeature(route, "surreal-ml");
		const endpoints = yield* Endpoints;
		const answer = yield* ask(endpoints, endpoints, {
			method: "GET",
			path: `/ml/export/${name}/${version}`,
			...progress === void 0 ? {} : { downloadProgress: progress }
		});
		if (answer.status !== 200) return yield* refusedBy(answer);
		return answer.body;
	});
	/**
	* A request whose answer's body is streamed, admitted as `ask` admits one. Only a limit of
	* `withRequestTimeout` bounds it, and only up to the answer's head: the body is read for as
	* long as the reader pulls, as 2.2.2 reads a raw export's.
	*/
	const streamed = (owner, granted, made) => Stream.unwrap(Effect.gen(function* () {
		if (!sameConnection(route, owner)) return yield* new SurrealUsageError({ reason: "other-connection" });
		const limit = yield* Effect.service(CurrentRequestTimeout);
		yield* admitted(route);
		return granted.stream({
			...made,
			...route.session === void 0 ? {} : { session: route.session },
			recheck: route.recheck ?? (() => void 0),
			timeout: limit ?? Duration$1.infinity
		});
	}));
	const transfer = {
		import: importing,
		export: exporting,
		exportModel: exportingModel,
		exportStream: (options) => Stream.unwrap(Effect.gen(function* () {
			const transfer$1 = yield* Transfer;
			if (transfer$1.via.kind === "engine") {
				const via = transfer$1.via;
				return Stream.fromEffect(Effect.map(exportOnEngine(transfer$1, via, options ?? {}), (text$4) => utf8Out.encode(text$4)));
			}
			return streamed(transfer$1, transfer$1.via.endpoints, {
				method: "POST",
				path: "/export",
				headers: {
					"Content-Type": "application/cbor",
					Accept: "plain/text"
				},
				body: exportBody(options ?? {})
			});
		})),
		exportModelStream: (options) => Stream.unwrap(Effect.gen(function* () {
			const name = yield* segmentOf("name", options.name);
			const version = yield* segmentOf("version", options.version);
			yield* requireFeature(route, "surreal-ml");
			const endpoints = yield* Endpoints;
			return streamed(endpoints, endpoints, {
				method: "GET",
				path: `/ml/export/${name}/${version}`
			});
		}))
	};
	return transfer;
};

//#endregion
//#region src/internal/bytes.ts
/**
* Bytes as a socket's `send` and a `fetch` body take them: an `ArrayBuffer` of their own.
*
* Written so that it means the same under every compiler the declarations are built with: no
* typed array whose type depends on the version of TypeScript's library appears here.
*/
/**
* The bytes as an `ArrayBuffer` of their own: the buffer itself when the view covers all of it,
* and a copy of the viewed part otherwise, a shared buffer's included.
*/
const exactBuffer = (bytes) => {
	const buffer = bytes.buffer;
	if (buffer instanceof ArrayBuffer && bytes.byteOffset === 0 && bytes.byteLength === buffer.byteLength) return buffer;
	const copy$1 = new ArrayBuffer(bytes.byteLength);
	new Uint8Array(copy$1).set(bytes);
	return copy$1;
};

//#endregion
//#region src/internal/endpoint-renewal.ts
/** Whether the session is still `provider`'s, and still holds the token that was refused. */
const stillFor = (site, session$1, provider, refused$2) => {
	const held = site.ledger.view(session$1)?.access;
	return site.ledger.providerOf(session$1) === provider && held !== void 0 && Redacted.value(held) === Redacted.value(refused$2);
};
/** Authenticates the session with what its provider gives now; answers the token, or nothing. */
const renewOnce = (site, session$1, refused$2) => Effect.gen(function* () {
	const provider = site.ledger.providerOf(session$1);
	if (provider === void 0) return void 0;
	const credentials = yield* Effect.option(provider);
	if (credentials._tag === "None") return void 0;
	if (!stillFor(site, session$1, provider, refused$2)) return void 0;
	const provided = providedCall(credentials.value);
	if (provided === void 0) return void 0;
	const exit = yield* Effect.exit(site.authenticate({
		method: provided.method,
		params: provided.params,
		...session$1 === void 0 ? {} : { session: session$1 }
	}, () => stillFor(site, session$1, provider, refused$2)));
	if (Exit.isFailure(exit)) return void 0;
	const tokens = provided.method === "authenticate" ? {
		access: provided.token,
		refresh: void 0
	} : tokensOf(exit.value);
	if (tokens === void 0 || !stillFor(site, session$1, provider, refused$2)) return void 0;
	if (Redacted.value(tokens.access) === Redacted.value(refused$2)) return void 0;
	site.ledger.authenticated(session$1, tokens);
	site.renewed({
		session: session$1,
		authentication: "credentials",
		refusals: [],
		access: tokens.access,
		refresh: tokens.refresh
	});
	return tokens.access;
});
/**
* One deadline over a request and its renewal (decision 19): what is left of `limit` once the
* time since `began` is taken off, or nothing when there is no limit. A limit that is not a
* length of time is left as it is, for the request to refuse.
*/
const leftOf = (limit, began) => limit === void 0 ? Effect.succeed(void 0) : Effect.map(Clock.currentTimeMillis, (now) => {
	const millis = Duration$1.fromInput(limit);
	return millis._tag === "None" ? limit : Duration$1.millis(Math.max(0, Duration$1.toMillis(millis.value) - (now - began)));
});
/** The transport's endpoint request, renewing a refused token once, all under one deadline. */
const renewingEndpoint = (site) => (request) => Effect.suspend(() => {
	const refused$2 = site.ledger.view(request.session)?.access;
	const limit = request.timeout ?? site.requestTimeout;
	return Effect.flatMap(Clock.currentTimeMillis, (began) => Effect.flatMap(site.ask(request), (answer) => {
		if (answer.status !== 401 || request.ownAnswer === true || refused$2 === void 0 || request.body instanceof ReadableStream) return Effect.succeed(answer);
		const renewal$1 = renewOnce(site, request.session, refused$2);
		return Effect.flatMap(leftOf(limit, began), (left) => Effect.flatMap(left === void 0 ? renewal$1 : Effect.timeoutOrElse(renewal$1, {
			duration: left,
			orElse: () => Effect.succeed(void 0)
		}), (renewed) => renewed === void 0 ? Effect.succeed(answer) : Effect.flatMap(leftOf(limit, began), (rest) => site.ask(rest === void 0 ? request : {
			...request,
			timeout: rest
		}))));
	}));
});
/**
* A streamed request whose head the server refused with 401, sent once more after the token is
* renewed, as 2.2.2's raw export was: the refusal comes before any byte of the answer, so nothing
* was read. A body that is a stream is never sent again.
*/
const renewingStream = (site) => (request) => Stream.suspend(() => {
	const refused$2 = site.view(request.session)?.access;
	if (refused$2 === void 0 || request.body instanceof ReadableStream) return site.stream(request);
	const deadline = request.timeout ?? site.requestTimeout;
	return Stream.catchTag(site.stream(request), "SurrealHttpError", (error) => {
		if (error.status !== 401) return Stream.fail(error);
		const renewal$1 = site.renew(request.session, refused$2);
		return Stream.unwrap(Effect.map(deadline === void 0 ? renewal$1 : Effect.timeoutOrElse(renewal$1, {
			duration: deadline,
			orElse: () => Effect.succeed(false)
		}), (again) => again ? site.stream(request) : Stream.fail(error)));
	});
});

//#endregion
//#region src/internal/http.ts
/** `cbor` as an HTTP media type. */
const CBOR_MEDIA_TYPE = "application/cbor";
/** `cbor.2` as an HTTP media type: the CBOR media type at version 2. */
const CBOR2_MEDIA_TYPE = "application/cbor; v=2";
/**
* Whether a `Content-Type` is `cbor.2`: `application/cbor` with the parameter `v=2`, among any
* others and however it is spaced or cased (`cbor-format.ts:67-73`).
*/
const isCbor2MediaType = (contentType) => contentType !== null && /^application\/cbor\s*;(.*;)?\s*v\s*=\s*2\s*(;|$)/i.test(contentType);
/** `shaped` as an HTTP media type (`cbor-format.ts:44`). */
const SHAPED_MEDIA_TYPE = "application/vnd.surrealdb.shaped";
/** Whether a `Content-Type` is `shaped`, however it is cased (`cbor-format.ts:57-62`). */
const isShapedMediaType = (contentType) => contentType !== null && /^application\/vnd\.surrealdb\.shaped\s*(;|$)/i.test(contentType.trimStart());
const initialNegotiation = Object.freeze({
	cbor2: false,
	shapedConfirmed: false,
	shapedUnavailable: false
});
/**
* The headers of the format of one request (`engine/http.ts:364-377`). Without a `cbor.2` or a
* `shaped` codec both are plain `cbor`. Only a server from 4.0 admits an Accept that differs from
* the Content-Type, so `shaped` is asked for only once a `cbor.2` answer has shown it to be one.
*/
const formatsFor = (offered, negotiation) => offered.cbor2 || offered.shaped ? {
	contentType: negotiation.cbor2 ? CBOR2_MEDIA_TYPE : CBOR_MEDIA_TYPE,
	accept: offered.shaped && negotiation.cbor2 && !negotiation.shapedUnavailable ? SHAPED_MEDIA_TYPE : CBOR2_MEDIA_TYPE
} : {
	contentType: CBOR_MEDIA_TYPE,
	accept: CBOR_MEDIA_TYPE
};
/** The format a request body is written in (`engine/http.ts:352-359`). */
const bodyFormatOf = (offered, negotiation) => negotiation.shapedConfirmed && offered.shaped ? "shaped" : negotiation.cbor2 && offered.cbor2 ? "cbor2" : "cbor";
/** The format an answer is read in, from its `Content-Type` (`engine/http.ts:384-385`). */
const answerFormatOf = (offered, contentType) => offered.shaped && isShapedMediaType(contentType) ? "shaped" : isCbor2MediaType(contentType) ? "cbor2" : "cbor";
/** What an answer teaches the requests after it (`engine/http.ts:384-397`). */
const learn$1 = (offered, negotiation, contentType) => {
	const answer = answerFormatOf(offered, contentType);
	const cbor2 = negotiation.cbor2 || answer !== "cbor" && offered.cbor2;
	const shapedConfirmed = negotiation.shapedConfirmed || answer === "shaped";
	const shapedUnavailable = negotiation.shapedUnavailable || answer === "cbor" && offered.shaped && cbor2;
	return cbor2 === negotiation.cbor2 && shapedConfirmed === negotiation.shapedConfirmed && shapedUnavailable === negotiation.shapedUnavailable ? negotiation : Object.freeze({
		cbor2,
		shapedConfirmed,
		shapedUnavailable
	});
};
/**
* The HTTP address beside a WebSocket address: `ws` becomes `http` and `wss` becomes `https`, as
* 2.2.2's `fetchSurreal` turns it (`internal/http.ts:169`). The rest is kept.
*/
const httpUrlOf = (url) => url.startsWith("wss://") ? `https://${url.slice(6)}` : `http://${url.slice(5)}`;
/**
* An address whose path does not end `/rpc` gets it appended, as 2.2.2's `parseEndpoint` does
* (`internal/http.ts:445-456`; ruling 10 on N05): `http://host:8000` and `http://host:8000/` both
* name `http://host:8000/rpc`, and a mount path is kept.
*/
const withRpc$1 = (at) => {
	if (!at.pathname.endsWith("/rpc")) {
		if (!at.pathname.endsWith("/")) at.pathname += "/";
		at.pathname += "rpc";
	}
	return at;
};
/** A WebSocket address with its `/rpc` path, as `withRpc` gives it; the scheme is kept. */
const webSocketRpcOf = (url) => {
	const at = withRpc$1(new URL(url));
	const rest = at.href.slice(at.protocol.length + 2);
	return url.startsWith("wss://") ? `wss://${rest}` : `ws://${rest}`;
};
/**
* The URL of an endpoint. The address of a connection names its `/rpc` endpoint; the others sit
* beside it, as 2.2.2 finds them (`rpc.ts:214-217`, `424-427`, `493-496`, `522-525`): the path
* with its last four characters cut, and the endpoint's own path added.
*/
const endpointOf = (url, endpoint) => {
	const at = withRpc$1(new URL(url));
	if (endpoint.kind === "rpc") return at;
	const base = at.pathname.slice(0, -4);
	switch (endpoint.kind) {
		case "health":
			at.pathname = `${base}/health`;
			break;
		case "import":
			at.pathname = `${base}/import`;
			break;
		case "export":
			at.pathname = `${base}/export`;
			break;
		case "ml-export":
			at.pathname = `${base}/ml/export/${endpoint.name}/${endpoint.version}`;
			break;
	}
	return at;
};
/**
* The headers of one call (`internal/http.ts:152-170`, `236-238`): the formats, the namespace and
* the database the session selected, and its token.
*/
const headersOf = (formats, session$1) => {
	const headers = {
		"Content-Type": formats.contentType,
		Accept: formats.accept
	};
	if (session$1.namespace !== void 0 && session$1.namespace !== "") headers["Surreal-NS"] = session$1.namespace;
	if (session$1.database !== void 0 && session$1.database !== "") headers["Surreal-DB"] = session$1.database;
	if (session$1.token !== void 0) {
		const bearer = Redacted.value(session$1.token);
		if (bearer !== "") headers.Authorization = `Bearer ${bearer}`;
	}
	return headers;
};
/**
* The methods HTTP does not send, because the server keeps no session for it: the session's state
* is carried with each call instead (`http.ts:280-295`). Each answers `undefined` at once. An empty
* `use`, which asks for the server's default namespace and database, is sent.
*/
const isLocal = (method, params) => {
	switch (method) {
		case "use": return !(params !== void 0 && params[0] === void 0 && params[1] === void 0);
		case "let":
		case "unset":
		case "reset":
		case "invalidate": return true;
	}
	return false;
};
/** A plain object: the bindings of a call, as the server reads them. */
const bindingsOf = (value) => typeof value === "object" && value !== null && !Array.isArray(value) ? Object.fromEntries(Object.entries(value)) : {};
/**
* The parameters of a call with the session's variables merged under its own (`http.ts:303-319`):
* a query is `[text, vars?, options?]`, and its options are carried as they are.
*/
const paramsOf = (method, params, session$1) => {
	if (method !== "query") return params;
	const [text$4, vars, options] = params ?? [];
	const merged = {
		...session$1.variables,
		...bindingsOf(vars)
	};
	return options === void 0 ? [text$4, merged] : [
		text$4,
		merged,
		options
	];
};

//#endregion
//#region src/internal/progress.ts
const reporterOf = (callback) => {
	let thrown;
	return {
		report: (progress) => {
			if (thrown !== void 0) return;
			try {
				callback(progress);
			} catch (error) {
				thrown = { error };
			}
		},
		thrown: () => thrown
	};
};
const utf8 = new TextEncoder();
/** A stream of bytes that reports each chunk as it is read. */
const counted = (source, report, total) => {
	let loaded = 0;
	return source.pipeThrough(new TransformStream({ transform(chunk, controller) {
		loaded += chunk.byteLength;
		controller.enqueue(chunk);
		report(total === void 0 ? { loaded } : {
			loaded,
			total
		});
	} }));
};
/** One chunk of bytes, as a stream. */
const once = (bytes) => new ReadableStream({ start(controller) {
	controller.enqueue(bytes);
	controller.close();
} });
/**
* The body as a stream that reports how much of it was read by `fetch`: against its size for
* text, bytes and a `Blob`, and with no total for a stream, whose size is not known.
*/
const countedBody = (body, report) => {
	if (typeof body === "string") {
		const bytes = utf8.encode(body);
		return counted(once(bytes), report, bytes.byteLength);
	}
	if (body instanceof Uint8Array) return counted(once(body), report, body.byteLength);
	if (body instanceof Blob) return counted(body.stream(), report, body.size);
	return counted(body, report, void 0);
};
/**
* Reads a response's body in full, chunk by chunk, reporting each against its `Content-Length`
* when the server sent one and a callback was given. Interrupting it leaves the stream to the
* request's abort, which errors it.
*/
const readAll = (response, report, lost$2) => Effect.gen(function* () {
	const source = response.body;
	if (source === null) return new Uint8Array();
	const length = response.headers.get("Content-Length");
	const declared = length === null ? NaN : Number(length);
	const total = Number.isFinite(declared) ? declared : void 0;
	const reader$1 = (report === void 0 ? source : counted(source, report, total)).getReader();
	const parts = [];
	let size = 0;
	for (;;) {
		const read = yield* Effect.tryPromise({
			try: () => reader$1.read(),
			catch: lost$2
		});
		if (read.done) break;
		parts.push(read.value);
		size += read.value.byteLength;
	}
	const bytes = new Uint8Array(size);
	let offset = 0;
	for (const part of parts) {
		bytes.set(part, offset);
		offset += part.byteLength;
	}
	return bytes;
});

//#endregion
//#region src/internal/endpoints.ts
/** The URL of an endpoint: its path under the base `/rpc` sits under, and its query. */
const endpointUrl = (url, request) => {
	const at = endpointOf(url, { kind: "rpc" });
	at.pathname = `${at.pathname.slice(0, -4)}${request.path}`;
	for (const [name, value] of request.search ?? []) at.searchParams.append(name, value);
	return at;
};
/**
* The headers of a request: its own, then the session's namespace, database and token, which a
* request's own header of the same name, compared without case, does not replace.
*/
const endpointHeaders = (request, session$1) => {
	const headers = {};
	for (const name of Object.keys(request.headers ?? {})) {
		const value = request.headers?.[name];
		if (value !== void 0) headers[name] = value;
	}
	const set = (name, value) => {
		for (const own of Object.keys(headers)) if (own.toLowerCase() === name.toLowerCase()) delete headers[own];
		headers[name] = value;
	};
	if (session$1.namespace !== void 0 && session$1.namespace !== "") set("Surreal-NS", session$1.namespace);
	if (session$1.database !== void 0 && session$1.database !== "") set("Surreal-DB", session$1.database);
	if (session$1.token !== void 0) {
		const value = Redacted.value(session$1.token);
		if (value !== "") set("Authorization", `Bearer ${value}`);
	}
	return headers;
};
/** The methods the Fetch standard forbids a request to have. */
const forbiddenMethods = new Set([
	"CONNECT",
	"TRACE",
	"TRACK"
]);
/**
* The headers of a request, each checked as `fetch` checks it: one it would refuse, by its name or
* its value, fails the request unsent with `SurrealEncodeError` at `headers.<name>`, and a method
* it would refuse at `method`, rather than as a request lost below HTTP.
*/
const checkedHeaders = (request, session$1) => Effect.suspend(() => {
	if (forbiddenMethods.has(request.method.toUpperCase())) return Effect.fail(new SurrealEncodeError({
		path: "method",
		cause: `fetch does not send a ${request.method} request`
	}));
	const headers = endpointHeaders(request, session$1);
	for (const name of Object.keys(headers)) {
		const value = headers[name] ?? "";
		try {
			new Headers([[name, value]]);
		} catch (cause) {
			return Effect.fail(new SurrealEncodeError({
				path: `headers.${name}`,
				cause
			}));
		}
	}
	return Effect.succeed(headers);
});
/** A body as `fetch` takes it. Bytes are given an `ArrayBuffer` of their own. */
const bodyOf = (body) => body === void 0 ? null : typeof body === "string" || body instanceof Blob || body instanceof ReadableStream ? body : exactBuffer(body);
/** The runtime's `XMLHttpRequest`, where it has one: a browser's. */
const xhrOf = () => typeof XMLHttpRequest === "function" ? XMLHttpRequest : void 0;
/**
* An upload with `XMLHttpRequest`, which reports its progress in a browser (2.2.2's
* `uploadWithXhr`). Interrupting it aborts the request.
*/
const uploadWithXhr = (Xhr, url, request, headers, body, report, lost$2) => Effect.callback((resume) => {
	const xhr = new Xhr();
	xhr.open(request.method, url.href);
	for (const name of Object.keys(headers)) {
		const value = headers[name];
		if (value !== void 0) xhr.setRequestHeader(name, value);
	}
	xhr.responseType = "arraybuffer";
	xhr.upload.onprogress = (event) => report(event.lengthComputable ? {
		loaded: event.loaded,
		total: event.total
	} : { loaded: event.loaded });
	xhr.onload = () => {
		const answer = xhr.response;
		resume(Effect.succeed({
			status: xhr.status,
			...xhr.statusText === "" ? {} : { statusText: xhr.statusText },
			contentType: xhr.getResponseHeader("Content-Type"),
			body: answer instanceof ArrayBuffer ? new Uint8Array(answer) : new Uint8Array()
		}));
	};
	xhr.onerror = () => resume(Effect.fail(lost$2()));
	xhr.send(body instanceof Uint8Array ? exactBuffer(body) : body);
	return Effect.sync(() => xhr.abort());
});
/** Every header of an answer, by its name in lower case, as `Headers` gives them. */
const headersOf$1 = (headers) => {
	const read = {};
	headers.forEach((value, name) => {
		read[name] = value;
	});
	return Object.freeze(read);
};
/** One request to an endpoint, answered with its status and its whole body. */
const askEndpoint = (site, request) => Effect.suspend(() => {
	if (site.closed()) return Effect.fail(new SurrealConnectionUnavailableError({ reason: "closed" }));
	let started = false;
	const upload = request.uploadProgress === void 0 ? void 0 : reporterOf(request.uploadProgress);
	const download = request.downloadProgress === void 0 ? void 0 : reporterOf(request.downloadProgress);
	const lost$2 = () => new SurrealEndpointTerminatedError({
		path: request.path,
		reason: "disconnected"
	});
	const abort = new AbortController();
	const ask = Effect.gen(function* () {
		const refused$2 = request.recheck();
		if (refused$2 !== void 0) return yield* Effect.fail(refused$2);
		const headers = yield* checkedHeaders(request, site.session(request));
		const Xhr = xhrOf();
		const given = request.body;
		if (upload !== void 0 && site.ownFetch && Xhr !== void 0 && given !== void 0 && !(given instanceof ReadableStream)) {
			started = true;
			const answered$1 = yield* uploadWithXhr(Xhr, endpointUrl(site.url, request), request, headers, given, upload.report, lost$2);
			const threw$1 = upload.thrown();
			return threw$1 === void 0 ? answered$1 : {
				...answered$1,
				progressThrew: threw$1
			};
		}
		const response = yield* Effect.tryPromise({
			try: () => {
				const given$1 = upload === void 0 || request.body === void 0 ? bodyOf(request.body) : countedBody(request.body, upload.report);
				const body$1 = given$1 instanceof ReadableStream ? given$1.pipeThrough(new TransformStream(), { signal: abort.signal }) : given$1;
				const init = {
					method: request.method,
					headers,
					body: body$1,
					signal: abort.signal,
					redirect: "manual",
					...body$1 instanceof ReadableStream ? { duplex: "half" } : {}
				};
				started = true;
				return site.fetch(endpointUrl(site.url, request), init);
			},
			catch: lost$2
		});
		const body = yield* readAll(response, download?.report, lost$2);
		const threw = upload?.thrown() ?? download?.thrown();
		return {
			status: response.status,
			...response.statusText === "" ? {} : { statusText: response.statusText },
			contentType: response.headers.get("Content-Type"),
			headers: headersOf$1(response.headers),
			body,
			...threw === void 0 ? {} : { progressThrew: threw }
		};
	});
	const aborted = Effect.onInterrupt(ask, () => Effect.sync(() => abort.abort()));
	const timeout = request.timeout ?? site.requestTimeout;
	const timed = timeout === void 0 ? aborted : Effect.timeoutOrElse(aborted, {
		duration: timeout,
		orElse: () => Effect.fail(started ? new SurrealTimeoutError({ sent: true }) : new SurrealTimeoutError({ sent: false }))
	});
	return Effect.raceFirst(timed, Effect.andThen(site.closing, Effect.suspend(() => Effect.fail(started ? new SurrealEndpointTerminatedError({
		path: request.path,
		reason: "closed"
	}) : new SurrealConnectionUnavailableError({ reason: "closed" })))));
});
/**
* One request to an endpoint whose answer's body is streamed as it arrives. A status other than
* 200 fails it with the server's text. The deadline covers the answer's head; ending the stream,
* by its reader or the transport's closing, aborts the request.
*/
const streamEndpoint = (site, request) => Stream.unwrap(Effect.suspend(() => {
	if (site.closed()) return Effect.fail(new SurrealConnectionUnavailableError({ reason: "closed" }));
	let started = false;
	const lost$2 = () => new SurrealEndpointTerminatedError({
		path: request.path,
		reason: "disconnected"
	});
	const abort = new AbortController();
	const head = Effect.gen(function* () {
		const refused$2 = request.recheck();
		if (refused$2 !== void 0) return yield* Effect.fail(refused$2);
		const headers = yield* checkedHeaders(request, site.session(request));
		const response = yield* Effect.tryPromise({
			try: () => {
				const body = bodyOf(request.body);
				const init = {
					method: request.method,
					headers,
					body,
					signal: abort.signal,
					redirect: "manual",
					...body instanceof ReadableStream ? { duplex: "half" } : {}
				};
				started = true;
				return site.fetch(endpointUrl(site.url, request), init);
			},
			catch: lost$2
		});
		if (response.status !== 200) {
			const text$4 = yield* Effect.tryPromise({
				try: () => response.text(),
				catch: lost$2
			});
			return yield* Effect.fail(new SurrealHttpError({
				status: response.status,
				...response.statusText === "" ? {} : { statusText: response.statusText },
				body: text$4
			}));
		}
		return response;
	}).pipe(Effect.onInterrupt(() => Effect.sync(() => abort.abort())));
	const timeout = request.timeout ?? site.requestTimeout;
	const timed = timeout === void 0 ? head : Effect.timeoutOrElse(head, {
		duration: timeout,
		orElse: () => Effect.fail(started ? new SurrealTimeoutError({ sent: true }) : new SurrealTimeoutError({ sent: false }))
	});
	return Effect.map(timed, (response) => Stream.fromReadableStream({
		evaluate: () => response.body ?? new ReadableStream(),
		onError: lost$2
	}).pipe(Stream.interruptWhen(Effect.andThen(site.closing, Effect.fail(new SurrealEndpointTerminatedError({
		path: request.path,
		reason: "closed"
	})))), Stream.ensuring(Effect.sync(() => abort.abort()))));
}));

//#endregion
//#region src/internal/health.ts
/** The error of a request that failed below HTTP. It may have reached the server. */
const lost$1 = () => new SurrealCallTerminatedError({
	method: "ping",
	reason: "disconnected"
});
/**
* Asks `endpoint` with `GET`. Interrupting it aborts the `fetch`. With a `timeout`, the request and
* the read of its body are under it, as every other call is (N06): a server that never answers
* fails it with `SurrealTimeoutError`, its `fetch` aborted.
*/
const askHealth = (fetch, endpoint, headers, timeout) => {
	let started = false;
	const ask = Effect.gen(function* () {
		const response = yield* Effect.tryPromise({
			try: (signal) => {
				started = true;
				return fetch(endpoint, {
					method: "GET",
					headers,
					signal
				});
			},
			catch: lost$1
		});
		if (response.status !== 200) {
			const body = yield* Effect.tryPromise({
				try: () => response.text(),
				catch: lost$1
			});
			const statusText = response.statusText;
			return yield* Effect.fail(new SurrealHttpError({
				status: response.status,
				...statusText === "" ? {} : { statusText },
				body
			}));
		}
		yield* Effect.ignore(Effect.tryPromise(() => response.arrayBuffer()));
	});
	return timeout === void 0 ? ask : Effect.timeoutOrElse(ask, {
		duration: timeout,
		orElse: () => Effect.fail(started ? new SurrealTimeoutError({ sent: true }) : new SurrealTimeoutError({ sent: false }))
	});
};

//#endregion
//#region src/internal/rpc-span.ts
const rpcSpanName = (method) => `surrealdb.rpc.${method}`;
/** The attributes of the span of one call. */
const rpcSpanAttributes = (protocol, method) => ({
	"db.system.name": "surrealdb",
	"rpc.system": "surrealdb",
	"rpc.method": method,
	"network.protocol.name": protocol
});
/** Runs one call in its span, a client span. */
const traced = (protocol, method, call) => Effect.withSpan(call, rpcSpanName(method), {
	kind: "client",
	attributes: rpcSpanAttributes(protocol, method)
});

//#endregion
//#region src/internal/shaped.ts
const isPlain$1 = (value) => typeof value === "object" && value !== null && Object.getPrototypeOf(value) === Object.prototype;
/** `value` with every block in it read as rows, in one scope of its own. */
const resolveBlocks = (value, codec) => {
	const reader$1 = new BlockReader();
	const walk = (item$1) => {
		if (item$1 instanceof ShapedBlock) return codec.rows(item$1, reader$1);
		if (Array.isArray(item$1)) {
			let changed = false;
			const out = item$1.map((each) => {
				const resolved = walk(each);
				if (resolved !== each) changed = true;
				return resolved;
			});
			return changed ? out : item$1;
		}
		if (isPlain$1(item$1)) {
			let changed = false;
			const out = {};
			for (const [name, each] of Object.entries(item$1)) {
				const resolved = walk(each);
				if (resolved !== each) changed = true;
				out[name] = resolved;
			}
			return changed ? out : item$1;
		}
		return item$1;
	};
	return walk(value);
};

//#endregion
//#region src/transport/Http.ts
const defaultCodecs$1 = {
	cbor: new CborCodec({}),
	cbor2: new CborCodec({ version: 2 })
};
const isPlainObject = (value) => typeof value === "object" && value !== null && Object.getPrototypeOf(value) === Object.prototype;
/** The error of a request that failed below HTTP. It may have reached the server. */
const lost = (method) => () => new SurrealCallTerminatedError({
	method,
	reason: "disconnected"
});
/**
* The wait a `Retry-After` header asks for: a number of seconds, or a date measured from `now`
* (RFC 9110, section 10.2.3). A date already passed asks for no wait. Anything else is no value.
*/
const retryAfterOf = (header, now) => {
	if (header === null) return void 0;
	const text$4 = header.trim();
	if (/^\d+$/.test(text$4)) return Duration$1.seconds(Number(text$4));
	const at = Date.parse(text$4);
	if (Number.isNaN(at)) return void 0;
	return Duration$1.millis(Math.max(0, at - now));
};
/** Reads the body of a failed answer as text, for the error, with the wait it asks for. */
const failedWith = (response, method) => Effect.flatMap(Effect.tryPromise({
	try: () => response.text(),
	catch: lost(method)
}), (body) => Effect.flatMap(Clock.currentTimeMillis, (now) => {
	const retryAfter = retryAfterOf(response.headers.get("retry-after"), now);
	return Effect.fail(new SurrealHttpError({
		status: response.status,
		...response.statusText === "" ? {} : { statusText: response.statusText },
		body,
		...retryAfter === void 0 ? {} : { retryAfter }
	}));
}));
/** Reads an RPC envelope: its result, or the server's error. */
const envelope = (read, bytes) => Effect.suspend(() => {
	let decoded;
	try {
		decoded = read(bytes);
	} catch (cause) {
		return Effect.fail(new SurrealProtocolError({
			reason: "unreadable-frame",
			cause
		}));
	}
	if (!isPlainObject(decoded)) return Effect.fail(new SurrealProtocolError({
		reason: "unreadable-frame",
		cause: decoded
	}));
	if ("error" in decoded && decoded.error !== void 0 && decoded.error !== null) return Effect.fail(readServerError(decoded.error));
	if ("result" in decoded) return Effect.succeed(decoded.result);
	return Effect.fail(new SurrealProtocolError({
		reason: "unexpected-answer",
		cause: decoded
	}));
});
/** Internal: only the paired HTTP service installs this ceiling. */
const scopedQueryBytes = Context.Reference("surrealdb/HttpQueryBytes", { defaultValue: () => void 0 });
/** Makes the HTTP transport of one address. It holds what it learned of the server's formats. */
const make$2 = (url, options = {}) => {
	const fetch = options.fetch ?? ((input, init) => globalThis.fetch(input, init));
	const codecs = options.codecs ?? defaultCodecs$1;
	const shapedCodec = codecs.shaped;
	const offered = {
		cbor2: codecs.cbor2 !== void 0,
		shaped: shapedCodec !== void 0
	};
	const rpc = endpointOf(url, { kind: "rpc" });
	let negotiation = initialNegotiation;
	let calls = 0;
	/**
	* The codec of a format. A shaped codec is a `cbor.2` codec with one tag added, so it reads
	* and writes `cbor.2` as well; it is only ever chosen with a shaped codec given.
	*/
	const codecOf = (format) => format === "shaped" ? shapedCodec ?? codecs.cbor : format === "cbor2" ? codecs.cbor2 ?? codecs.cbor : codecs.cbor;
	/** Reads an answer in its format; a shaped one has its blocks read as rows, in its own scope. */
	const readerOf = (format) => (bytes) => format === "shaped" && shapedCodec !== void 0 ? resolveBlocks(shapedCodec.decode(bytes), shapedCodec) : codecOf(format).decode(bytes);
	const request = (call, session$1 = {}, callOptions = {}) => Effect.withFiber((fiber) => {
		if (isLocal(call.method, call.params)) return Effect.succeed(void 0);
		const formats = formatsFor(offered, negotiation);
		const params = paramsOf(call.method, call.params, session$1);
		calls += 1;
		let body;
		try {
			body = codecOf(bodyFormatOf(offered, negotiation)).encode({
				id: calls,
				method: call.method,
				...params === void 0 ? {} : { params }
			});
		} catch (cause) {
			return Effect.fail(new SurrealEncodeError({
				path: "",
				cause
			}));
		}
		const limit = call.method === "query" ? fiber.getRef(scopedQueryBytes) : void 0;
		if (limit !== void 0 && (limit === 0 || body.byteLength > limit)) return Effect.fail(new SurrealEncodeError({
			path: "request.body",
			cause: {
				reason: "query-body-too-large",
				limit,
				bytes: body.byteLength
			}
		}));
		let started = false;
		const exchange = Effect.gen(function* () {
			const response = yield* Effect.tryPromise({
				try: (signal) => {
					started = true;
					return fetch(rpc, {
						method: "POST",
						headers: headersOf(formats, session$1),
						body: exactBuffer(body),
						signal
					});
				},
				catch: lost(call.method)
			});
			if (response.status !== 200) return yield* failedWith(response, call.method);
			const contentType = response.headers.get("Content-Type");
			negotiation = learn$1(offered, negotiation, contentType);
			const buffer = yield* Effect.tryPromise({
				try: () => response.arrayBuffer(),
				catch: lost(call.method)
			});
			return yield* envelope(readerOf(answerFormatOf(offered, contentType)), new Uint8Array(buffer));
		});
		const timeout = callOptions.timeout;
		return timeout === void 0 ? exchange : Effect.timeoutOrElse(exchange, {
			duration: timeout,
			orElse: () => Effect.fail(started ? new SurrealTimeoutError({ sent: true }) : new SurrealTimeoutError({ sent: false }))
		});
	});
	const healthWithin = (timeout) => Effect.suspend(() => askHealth(fetch, endpointOf(url, { kind: "health" }), headersOf(formatsFor(offered, negotiation), {}), timeout));
	const copy$1 = (value) => copyThrough(codecOf(bodyFormatOf(offered, negotiation)))(value);
	return {
		request,
		copy: copy$1,
		health: healthWithin(options.requestTimeout),
		healthWithin,
		fetch
	};
};
/** What a session holds, as an HTTP call carries it. */
const sessionOf = (view) => view === void 0 ? {} : {
	...view.namespace === void 0 ? {} : { namespace: view.namespace },
	...view.database === void 0 ? {} : { database: view.database },
	...view.access === void 0 ? {} : { token: view.access },
	variables: view.variables
};
/** What a session holds, as a sign-in carries it: its selection, and no token. */
const withoutToken = (view) => view === void 0 ? {} : {
	...view.namespace === void 0 ? {} : { namespace: view.namespace },
	...view.database === void 0 ? {} : { database: view.database }
};
/** The calls that authenticate a session: a 401 is their own answer, never a stale token. */
const authenticates = (method) => method === "signin" || method === "signup" || method === "authenticate" || method === "refresh";
/**
* How a call ended, for what it did to its session. A call that was interrupted may have reached
* the server, so it counts as unknown: a refresh token it carried is spent.
*/
const deliveredOf$1 = (exit) => {
	if (Exit.isSuccess(exit)) return {
		kind: "answered",
		value: exit.value
	};
	const found = Exit.findErrorOption(exit);
	if (found._tag === "None") return { kind: "unknown" };
	switch (deliveryOf(found.value)) {
		case "outcome-unknown": return { kind: "unknown" };
		case "answered":
		case "never-sent": return { kind: "refused" };
	}
};
/**
* The layer of one HTTP address: the transport alone. It is built at once; the server's version
* is asked in a fiber of the layer's scope, and `ready` completes when it has answered, or fails
* when it could not be asked or is out of range (decision 23). It cannot fail and needs nothing.
*/
const layer$2 = (url, options = {}) => Layer.effectContext(Effect.gen(function* () {
	const http = make$2(url, options);
	const watched = yield* watchedLedger(http.copy);
	const ledger = watched.ledger;
	const status = yield* SubscriptionRef.make("connecting");
	const renewals = yield* PubSub.unbounded();
	yield* Effect.addFinalizer(() => PubSub.shutdown(renewals));
	const started = Deferred.makeUnsafe();
	const checkVersion = options.checkVersion ?? true;
	let version;
	const timeout = options.requestTimeout === void 0 ? {} : { timeout: options.requestTimeout };
	/**
	* Whether a renewal begun for `provider` after `refused` was refused may still act:
	* the session is still that provider's, and still holds the refused token.
	*/
	const stillFor$1 = (session$1, provider, refused$2) => {
		const held = ledger.view(session$1)?.access;
		return ledger.providerOf(session$1) === provider && held !== void 0 && Redacted.value(held) === Redacted.value(refused$2);
	};
	/**
	* Asks the session's credentials provider for new credentials after its token was
	* refused, and signs in with them, without the refused token. A provider that fails, or a
	* sign-in that does, leaves the refusal as it was: neither is the call's error. It
	* answers the token it installed, or nothing.
	*/
	const renewOnce$1 = (session$1, refused$2) => Effect.gen(function* () {
		const provider = ledger.providerOf(session$1);
		if (provider === void 0) return void 0;
		const credentials = yield* Effect.option(provider);
		if (credentials._tag === "None") return void 0;
		if (!stillFor$1(session$1, provider, refused$2)) return void 0;
		const provided = providedCall(credentials.value);
		if (provided === void 0) return void 0;
		let tokens;
		if (provided.method === "authenticate") tokens = {
			access: provided.token,
			refresh: void 0
		};
		else {
			const signin = {
				method: "signin",
				params: provided.params,
				...session$1 === void 0 ? {} : { session: session$1 }
			};
			const view = ledger.view(session$1);
			const exit = yield* Effect.exit(http.request(signin, withoutToken(view)));
			tokens = Exit.isSuccess(exit) ? tokensOf(exit.value) : void 0;
		}
		if (tokens === void 0 || !stillFor$1(session$1, provider, refused$2)) return void 0;
		if (Redacted.value(tokens.access) === Redacted.value(refused$2)) return void 0;
		ledger.authenticated(session$1, tokens);
		PubSub.publishUnsafe(renewals, {
			session: session$1,
			authentication: "credentials",
			refusals: [],
			access: tokens.access,
			refresh: tokens.refresh
		});
		return tokens.access;
	});
	/** Whether the session still holds the renewed token, as its provider's. */
	const renewedStill = (session$1, renewed) => {
		const held = ledger.view(session$1)?.access;
		return renewed !== void 0 && held !== void 0 && ledger.providerOf(session$1) !== void 0 && Redacted.value(held) === Redacted.value(renewed);
	};
	/**
	* One renewal for each session and refused token, shared by every call that the same
	* token was refused for: concurrent 401s ask the provider once, as 2.2.2's shared
	* renewal does. A call whose token was already replaced is sent again at once.
	*/
	const renewing$1 = /* @__PURE__ */ new Map();
	const renew$1 = (session$1, refused$2) => Effect.suspend(() => {
		const token = Redacted.value(refused$2);
		const held = ledger.view(session$1)?.access;
		if (held !== void 0 && Redacted.value(held) !== token) return Effect.succeed(ledger.providerOf(session$1) === void 0 ? void 0 : held);
		const running = renewing$1.get(session$1);
		if (running !== void 0 && running.refused === token) return Effect.flatMap(Deferred.await(running.done), (renewal$1) => renewal$1.kind === "interrupted" ? renew$1(session$1, refused$2) : Effect.succeed(renewal$1.token));
		const done = Deferred.makeUnsafe();
		renewing$1.set(session$1, {
			refused: token,
			done
		});
		return Effect.onExit(renewOnce$1(session$1, refused$2), (exit) => Effect.sync(() => {
			if (renewing$1.get(session$1)?.done === done) renewing$1.delete(session$1);
			Deferred.doneUnsafe(done, Exit.succeed(Exit.isSuccess(exit) ? {
				kind: "renewed",
				token: exit.value
			} : { kind: "interrupted" }));
		}));
	});
	/**
	* One call, one `fetch`, told to the ledger as it ends. The server answers 401 to a
	* token it does not accept before it runs anything, so that one refusal is known not
	* to have been applied: a call that carried a token is sent again, once, with a new
	* one from the session's credentials provider (`internal/http.ts:271-288` of 2.2.2).
	* A call that authenticates is its own answer and is never sent again.
	*/
	const send$1 = (call) => {
		if (call.transaction !== void 0) return Effect.fail(new SurrealEncodeError({
			path: "txn",
			cause: "the HTTP transport carries no transaction"
		}));
		const rpc = {
			method: call.method,
			params: call.params,
			...call.session === void 0 ? {} : { session: call.session }
		};
		const deadline = call.timeout ?? options.requestTimeout;
		if (rpc.method === "ping") return http.healthWithin(deadline);
		let mayRun = false;
		const once$1 = () => Effect.suspend(() => {
			mayRun = true;
			const view = ledger.view(call.session);
			return http.request(rpc, authenticates(rpc.method) ? sessionOf(view === void 0 ? view : {
				...view,
				access: void 0
			}) : sessionOf(view));
		});
		const refusedOnce = () => Effect.tapError(once$1(), (error) => Effect.sync(() => {
			if (error._tag === "SurrealHttpError" && error.status === 401) mayRun = false;
		}));
		const within$1 = (exchange) => deadline === void 0 ? exchange : Effect.timeoutOrElse(exchange, {
			duration: deadline,
			orElse: () => Effect.fail(mayRun ? new SurrealTimeoutError({ sent: true }) : new SurrealTimeoutError({ sent: false }))
		});
		return Effect.onExit(within$1(Effect.suspend(() => {
			const refused$2 = ledger.view(call.session)?.access;
			if (refused$2 === void 0 || authenticates(rpc.method)) return once$1();
			return Effect.catch(refusedOnce(), (error) => error._tag === "SurrealHttpError" && error.status === 401 ? Effect.flatMap(renew$1(call.session, refused$2), (renewed) => renewedStill(call.session, renewed) ? once$1() : Effect.fail(error)) : Effect.fail(error));
		})), (exit) => Effect.sync(() => ledger.observe(rpc, deliveredOf$1(exit))));
	};
	/**
	* Closing the layer's scope ends dispatch (decision 22): a call made after it fails at
	* once, unsent, and a call in flight is ended, its `fetch` aborted, with
	* `SurrealCallTerminatedError` `closed`, as the WebSocket transport ends its own.
	*/
	let closed = false;
	const closing = Deferred.makeUnsafe();
	const owned = (method, call) => Effect.suspend(() => closed ? Effect.fail(new SurrealConnectionUnavailableError({ reason: "closed" })) : Effect.raceFirst(call, Effect.andThen(Deferred.await(closing), Effect.fail(new SurrealCallTerminatedError({
		method,
		reason: "closed"
	})))));
	function request(call) {
		if (!("recheck" in call)) return traced("http", call.method, owned(call.method, send$1(call)));
		const recheck = call.recheck;
		return traced("http", call.method, owned(call.method, Effect.suspend(() => {
			const refused$2 = recheck();
			return refused$2 === void 0 ? send$1(call) : Effect.fail(refused$2);
		})));
	}
	const check = Effect.gen(function* () {
		const reported = yield* Effect.mapError(owned("version", http.request({ method: "version" }, {}, timeout)), (cause) => new SurrealConnectError({
			attempts: 1,
			cause
		}));
		if (typeof reported !== "string") return yield* Effect.fail(new SurrealConnectError({
			attempts: 1,
			cause: { version: reported }
		}));
		if (checkVersion && !isVersionSupported(reported)) return yield* Effect.fail(new SurrealUnsupportedVersionError({
			version: reported,
			minimum: MINIMUM_VERSION,
			maximum: MAXIMUM_VERSION
		}));
		version = reported;
	});
	yield* Effect.forkScoped(Effect.matchEffect(check, {
		onFailure: (failure) => Effect.andThen(Effect.sync(() => Deferred.doneUnsafe(started, Exit.fail(failure))), SubscriptionRef.set(status, "closed")),
		onSuccess: () => Effect.andThen(Effect.sync(() => Deferred.doneUnsafe(started, Exit.void)), SubscriptionRef.set(status, "connected"))
	}));
	yield* Effect.addFinalizer(() => Effect.andThen(Effect.sync(() => {
		closed = true;
		Deferred.doneUnsafe(closing, Exit.void);
		Deferred.doneUnsafe(started, Exit.fail(new SurrealConnectError({
			attempts: 1,
			cause: "closed"
		})));
	}), SubscriptionRef.set(status, "closed")));
	const id = connection();
	const site = {
		fetch: http.fetch,
		url,
		requestTimeout: options.requestTimeout,
		session: (made) => sessionOf(ledger.view(made.session)),
		closed: () => closed,
		closing: Deferred.await(closing),
		ownFetch: options.fetch === void 0
	};
	/**
	* A request to an endpoint whose token the server refused with 401 is sent once more
	* with a token renewed through the session's credentials provider, as 2.2.2's
	* `fetchSurreal` sends it (`internal/http.ts:271-288`): a 401 of an import or an export
	* comes before the server runs anything. An API's own 401 (`ownAnswer`) is its answer:
	* its handler ran, so it is never sent again. A body that is a stream is never sent
	* again, since what was read of it cannot be. The request, the renewal and the resend
	* share one deadline, set when the request starts (decision 19).
	*/
	const askRenewing = (endpoint) => Effect.suspend(() => {
		const refused$2 = ledger.view(endpoint.session)?.access;
		const limit = endpoint.timeout ?? options.requestTimeout;
		return Effect.flatMap(Clock.currentTimeMillis, (began) => Effect.flatMap(askEndpoint(site, endpoint), (answer) => {
			if (answer.status !== 401 || endpoint.ownAnswer === true || refused$2 === void 0 || endpoint.body instanceof ReadableStream) return Effect.succeed(answer);
			const renewal$1 = renew$1(endpoint.session, refused$2);
			return Effect.flatMap(leftOf(limit, began), (left) => Effect.flatMap(left === void 0 ? renewal$1 : Effect.timeoutOrElse(renewal$1, {
				duration: left,
				orElse: () => Effect.succeed(void 0)
			}), (renewed) => renewedStill(endpoint.session, renewed) ? Effect.flatMap(leftOf(limit, began), (rest) => askEndpoint(site, rest === void 0 ? endpoint : {
				...endpoint,
				timeout: rest
			})) : Effect.succeed(answer)));
		}));
	});
	const endpoints = {
		capability: "endpoints",
		connection: id,
		request: (endpoint) => askRenewing(endpoint),
		stream: renewingStream({
			stream: (endpoint) => streamEndpoint(site, endpoint),
			renew: (session$1, refused$2) => Effect.map(renew$1(session$1, refused$2), (renewed) => renewedStill(session$1, renewed)),
			view: (session$1) => ledger.view(session$1),
			requestTimeout: options.requestTimeout
		})
	};
	const transport = {
		[batchVersion]: () => version,
		connection: id,
		request,
		copy: http.copy,
		session: watched.session,
		supports: (feature) => version !== void 0 && supports(version, feature),
		status: {
			current: SubscriptionRef.get(status),
			changes: SubscriptionRef.changes(status)
		},
		ready: Deferred.await(started),
		health: owned("ping", Effect.flatMap(limitOf(options.requestTimeout), http.healthWithin)),
		credentials: (session$1, provider) => Effect.sync(() => ledger.provide(session$1, provider)),
		restores: Stream.fromPubSub(renewals)
	};
	return Context.make(SurrealTransport, transport).pipe(Context.add(Endpoints, endpoints), Context.add(Transfer, {
		capability: "transfer",
		connection: id,
		via: {
			kind: "endpoints",
			endpoints
		}
	}));
}));
/** The HTTP transport (decision 15). */
const HttpTransport = Object.freeze({ layer: layer$2 });

//#endregion
//#region ../connection/dist/connection.mjs
/** The server's ten error kinds. The one list from which the kind's type and readers follow. */
const serverErrorKinds = [
	"Validation",
	"Configuration",
	"Thrown",
	"Query",
	"Serialization",
	"NotAllowed",
	"NotFound",
	"AlreadyExists",
	"Connection",
	"Internal"
];
/**
* The kind of an error from a server that sent no kind, by its JSON-RPC code. The table of 2.x,
* `parse-error.ts:53-72`. A code that is not here is `Internal` (`parse-error.ts:82`).
*/
const kindOfLegacyCode = {
	[-32700]: "Validation",
	[-32600]: "Validation",
	[-32601]: "NotFound",
	[-32602]: "NotAllowed",
	[-32603]: "Validation",
	[-32604]: "Configuration",
	[-32605]: "Configuration",
	[-32606]: "Configuration",
	[-32e3]: "Internal",
	[-32001]: "Connection",
	[-32002]: "NotAllowed",
	[-32003]: "Query",
	[-32004]: "Query",
	[-32005]: "Query",
	[-32009]: "Query",
	[-32006]: "Thrown",
	[-32007]: "Serialization",
	[-32008]: "Serialization"
};
/** The code a server gives a method it does not serve. */
const METHOD_NOT_FOUND = -32601;
/** The code a server gives a method it serves but does not allow. */
const METHOD_NOT_ALLOWED = -32602;
const isFields = (value) => typeof value === "object" && value !== null && !Array.isArray(value);
const textOf$1 = (fields, name) => {
	const value = fields[name];
	return typeof value === "string" ? value : void 0;
};
/** A detail that has no fields. */
const bare = (kind) => () => ({ kind });
/** A detail whose fields are text. */
const texts = (kind, names$1) => (details) => {
	if (!isFields(details)) return void 0;
	const out = {};
	for (const name of names$1) {
		const value = textOf$1(details, name);
		if (value === void 0) return void 0;
		out[name] = value;
	}
	return {
		kind,
		details: out
	};
};
/** Reads a detail of one union, by its kind. A kind the union does not have gives `undefined`. */
const reader = (readers) => (raw$1) => {
	if (!isFields(raw$1)) return void 0;
	const kind = textOf$1(raw$1, "kind");
	const table = readers;
	if (kind === void 0 || !Object.hasOwn(table, kind)) return void 0;
	return table[kind]?.(raw$1.details);
};
const readAuth = reader({
	TokenExpired: bare("TokenExpired"),
	SessionExpired: bare("SessionExpired"),
	InvalidAuth: bare("InvalidAuth"),
	UnexpectedAuth: bare("UnexpectedAuth"),
	MissingUserOrPass: bare("MissingUserOrPass"),
	NoSigninTarget: bare("NoSigninTarget"),
	InvalidPass: bare("InvalidPass"),
	TokenMakingFailed: bare("TokenMakingFailed"),
	InvalidSignup: bare("InvalidSignup"),
	InvalidRole: texts("InvalidRole", ["name"]),
	NotAllowed: texts("NotAllowed", [
		"actor",
		"action",
		"resource"
	])
});
const readOpen = (raw$1) => {
	if (!isFields(raw$1)) return void 0;
	const kind = textOf$1(raw$1, "kind");
	if (kind === void 0) return void 0;
	const details = raw$1.details;
	if (details === void 0 || details === null) return { kind };
	return isFields(details) ? {
		kind,
		details
	} : void 0;
};
/** The readers of every kind's detail. It does not compile unless it has one for every kind. */
const detailReaders = (values) => ({
	Validation: reader({
		Parse: bare("Parse"),
		InvalidRequest: bare("InvalidRequest"),
		InvalidParams: bare("InvalidParams"),
		NamespaceEmpty: bare("NamespaceEmpty"),
		DatabaseEmpty: bare("DatabaseEmpty"),
		InvalidParameter: texts("InvalidParameter", ["name"]),
		InvalidContent: texts("InvalidContent", ["value"]),
		InvalidMerge: texts("InvalidMerge", ["value"])
	}),
	Configuration: reader({
		LiveQueryNotSupported: bare("LiveQueryNotSupported"),
		BadLiveQueryConfig: bare("BadLiveQueryConfig"),
		BadGraphqlConfig: bare("BadGraphqlConfig")
	}),
	Thrown: readOpen,
	Query: reader({
		NotExecuted: bare("NotExecuted"),
		TimedOut: (details) => {
			if (!isFields(details)) return void 0;
			const duration$1 = details.duration;
			if (duration$1 instanceof values.Duration) return {
				kind: "TimedOut",
				details: { duration: duration$1 }
			};
			if (isFields(duration$1) && typeof duration$1.secs === "number" && typeof duration$1.nanos === "number") return {
				kind: "TimedOut",
				details: { duration: {
					secs: duration$1.secs,
					nanos: duration$1.nanos
				} }
			};
			return void 0;
		},
		Cancelled: bare("Cancelled"),
		TransactionConflict: bare("TransactionConflict")
	}),
	Serialization: reader({
		Serialization: bare("Serialization"),
		Deserialization: bare("Deserialization")
	}),
	NotAllowed: reader({
		Scripting: bare("Scripting"),
		Auth: (details) => {
			const auth$1 = readAuth(details);
			return auth$1 === void 0 ? void 0 : {
				kind: "Auth",
				details: auth$1
			};
		},
		Method: texts("Method", ["name"]),
		Function: texts("Function", ["name"]),
		Target: texts("Target", ["name"])
	}),
	NotFound: reader({
		Method: texts("Method", ["name"]),
		Session: (details) => {
			if (!isFields(details)) return void 0;
			const id = details.id;
			return typeof id === "string" || id === null ? {
				kind: "Session",
				details: { id }
			} : void 0;
		},
		Table: texts("Table", ["name"]),
		Record: texts("Record", ["id"]),
		Namespace: texts("Namespace", ["name"]),
		Database: texts("Database", ["name"]),
		Transaction: bare("Transaction")
	}),
	AlreadyExists: reader({
		Session: texts("Session", ["id"]),
		Table: texts("Table", ["name"]),
		Record: texts("Record", ["id"]),
		Namespace: texts("Namespace", ["name"]),
		Database: texts("Database", ["name"])
	}),
	Connection: reader({
		Uninitialised: bare("Uninitialised"),
		AlreadyConnected: bare("AlreadyConnected")
	}),
	Internal: readOpen
});
const isKind = (kind) => serverErrorKinds.some((known) => known === kind);
/** The kind of a legacy code, or `Internal`. */
const kindOfCode = (code) => {
	const table = kindOfLegacyCode;
	return table[code] ?? "Internal";
};
/** How deep a chain of causes is read. A longer chain is cut, so a frame cannot exhaust the stack. */
const MAX_CAUSE_DEPTH = 32;
/**
* Builds the report of one kind. A kind that is not known is `Internal`, and keeps what was sent
* (`parse-error.ts:80-84`, `126-128`).
*/
const build = (values, parts, depth) => {
	const sent = parts.kind ?? kindOfCode(parts.code ?? NaN);
	const code = parts.code ?? 0;
	const cause = depth < MAX_CAUSE_DEPTH ? readCause(values, parts.cause, depth + 1) : void 0;
	const readers = detailReaders(values);
	const kind = isKind(sent) ? sent : "Internal";
	const base = {
		source: "server",
		code,
		message: parts.message,
		cause
	};
	switch (kind) {
		case "Validation": return {
			...base,
			kind,
			sentKind: kind,
			details: readers[kind](parts.details)
		};
		case "Configuration": return {
			...base,
			kind,
			sentKind: kind,
			details: readers[kind](parts.details)
		};
		case "Thrown": return {
			...base,
			kind,
			sentKind: kind,
			details: readers[kind](parts.details)
		};
		case "Query": return {
			...base,
			kind,
			sentKind: kind,
			details: readers[kind](parts.details)
		};
		case "Serialization": return {
			...base,
			kind,
			sentKind: kind,
			details: readers[kind](parts.details)
		};
		case "NotAllowed": return {
			...base,
			kind,
			sentKind: kind,
			details: readers[kind](parts.details)
		};
		case "NotFound": return {
			...base,
			kind,
			sentKind: kind,
			details: readers[kind](parts.details)
		};
		case "AlreadyExists": return {
			...base,
			kind,
			sentKind: kind,
			details: readers[kind](parts.details)
		};
		case "Connection": return {
			...base,
			kind,
			sentKind: kind,
			details: readers[kind](parts.details)
		};
		case "Internal": return {
			...base,
			kind,
			sentKind: sent,
			details: readers[kind](parts.details)
		};
	}
};
/** A cause on the wire has a kind and a message, and no code (`parse-error.ts:18-23`, `92-101`). */
const readCause = (values, raw$1, depth) => {
	if (!isFields(raw$1)) return void 0;
	const message = textOf$1(raw$1, "message");
	if (message === void 0) return void 0;
	return build(values, {
		kind: textOf$1(raw$1, "kind") ?? "Internal",
		code: void 0,
		message,
		details: raw$1.details,
		cause: raw$1.cause
	}, depth);
};
/**
* Reads the `error` of an RPC answer: `{ code, message, kind?, details?, cause? }`, the old form
* without a kind and the new form with one (`parse-error.ts:137-145`). Anything else is not an
* error the server sent, and gives `undefined`: the caller reports a protocol fault.
*/
const readRpcError = (values, raw$1) => {
	if (!isFields(raw$1)) return void 0;
	const message = textOf$1(raw$1, "message");
	const code = raw$1.code;
	if (message === void 0 || typeof code !== "number") return void 0;
	return build(values, {
		kind: textOf$1(raw$1, "kind"),
		code,
		message,
		details: raw$1.details,
		cause: raw$1.cause
	}, 0);
};
/**
* Reads the error of one statement of a query's answer: `{ status: "ERR", result, kind?,
* details?, cause? }`, whose message is in `result` and which has no code
* (`parse-error.ts:152-178`).
*
* The server can put the whole detail, its own kind with it, inside `details`. When the inner
* kind is the error's kind, the detail is the one inside (`parse-error.ts:156-169`).
*/
const readQueryError = (values, raw$1) => {
	if (!isFields(raw$1) || raw$1.status !== "ERR") return void 0;
	const message = textOf$1(raw$1, "result");
	if (message === void 0) return void 0;
	const kind = textOf$1(raw$1, "kind") ?? "Internal";
	const wrapped$1 = raw$1.details;
	const details = isFields(wrapped$1) && wrapped$1.kind === kind && isFields(wrapped$1.details) ? wrapped$1.details : wrapped$1;
	return build(values, {
		kind,
		code: 0,
		message,
		details,
		cause: raw$1.cause
	}, 0);
};
/**
* The error a frame of a streamed query reports, as a buffered answer would report it: with a
* code of `0`, which is what a statement's error carries there. An error with no kind keeps its
* code, which is all that says what it is (`packages/sdk/src/internal/query-stream.ts:131-141`).
*/
const readFrameError = (values, raw$1) => {
	const report = readRpcError(values, raw$1);
	if (report === void 0 || !isFields(raw$1) || textOf$1(raw$1, "kind") === void 0) return report;
	return {
		...report,
		code: 0
	};
};
/**
* The dialect of a socket, from the subprotocol the server picked (`internal/cbor-format.ts:76-93`,
* `engine/websocket.ts:743-745`). `shaped` needs a shaped codec. For `cbor.2` the `cbor.2` codec
* is used, or else the shaped codec, which reads `cbor.2`, or else plain `cbor`. Any other name,
* the empty one a socket reports when the server picked none included, is plain `cbor`.
*/
const dialectOf = (codecs, protocol) => {
	if (protocol === "shaped" && codecs.shaped !== void 0) return {
		format: "shaped",
		codec: codecs.shaped
	};
	if (protocol === "cbor.2") return {
		format: "cbor.2",
		codec: codecs.cbor2 ?? codecs.shaped ?? codecs.cbor
	};
	return {
		format: "cbor",
		codec: codecs.cbor
	};
};
/** The actions of a live notification (`types/live.ts:3`). */
const liveActions = [
	"CREATE",
	"UPDATE",
	"DELETE",
	"KILLED"
];
/** The text a call's id is written as. A `query_cancel` names a stream by it. */
const wireIdOf = (id) => String(id);
/** A plain object: what an envelope is (`engine/websocket.ts:922-930`). */
const isPlain = (value) => typeof value === "object" && value !== null && Object.getPrototypeOf(value) === Object.prototype;
const fault = (reason, cause) => ({
	source: "protocol",
	reason,
	cause
});
const isLiveAction = (value) => liveActions.some((action) => action === value);
/**
* The one row a block read for a notification holds (`engine/websocket.ts:1048-1059`). A block is
* read as a list of rows and a notification carries one record, so a block of one row is that
* row. A list of another length is handed back as it is.
*/
const unwrapRow = (read, original) => {
	if (read === original || !Array.isArray(read)) return read;
	return read.length === 1 ? read[0] : read;
};
/** Makes the wire of one socket. */
const openWire = ({ dialect, values }) => {
	/** The calls this wire framed and has not forgotten, by the text of their id. */
	const routes = /* @__PURE__ */ new Map();
	/** The shape scopes of the streams and live queries of this socket, by their id. */
	const scopes = /* @__PURE__ */ new Map();
	const scope = (key) => {
		const known = scopes.get(key);
		if (known !== void 0) return known;
		const made = new values.BlockReader();
		scopes.set(key, made);
		return made;
	};
	/**
	* `value` with each block in it read as rows, in the scope `key` names, or in a scope of its
	* own when there is no key (`internal/shaped.ts:40-80`, `engine/websocket.ts:1031-1045`). A
	* block reaches a value only through tag 57, which only the shaped codec decodes, so user
	* data cannot imitate one. The walk enters arrays and plain objects only.
	*/
	const readBlocks = (value, key) => {
		if (dialect.format !== "shaped") return value;
		const codec = dialect.codec;
		const reader$1 = key === void 0 ? new values.BlockReader() : scope(key);
		const walk = (item$1) => {
			if (item$1 instanceof values.ShapedBlock) return codec.rows(item$1, reader$1);
			if (Array.isArray(item$1)) {
				let changed = false;
				const out = item$1.map((each) => {
					const resolved = walk(each);
					if (resolved !== each) changed = true;
					return resolved;
				});
				return changed ? out : item$1;
			}
			if (isPlain(item$1)) {
				let changed = false;
				const out = {};
				for (const [name, each] of Object.entries(item$1)) {
					const resolved = walk(each);
					if (resolved !== each) changed = true;
					out[name] = resolved;
				}
				return changed ? out : item$1;
			}
			return item$1;
		};
		return walk(value);
	};
	/** `value` read in a scope, with a block that cannot be read reported as a fault. */
	const resolve = (value, key) => {
		try {
			return {
				ok: true,
				value: readBlocks(value, key)
			};
		} catch (cause) {
			return {
				ok: false,
				fault: fault("unreadable-frame", cause)
			};
		}
	};
	/** The error of an answer, or a fault when it is not an error the server sends. */
	const errorOf = (raw$1) => readRpcError(values, raw$1) ?? fault("unexpected-answer", raw$1);
	const frame$1 = (id, request, expects) => {
		const key = wireIdOf(id);
		if (routes.has(key)) return {
			ok: false,
			reason: "framed"
		};
		try {
			const envelope$1 = {
				id: key,
				method: request.method
			};
			if (request.params !== void 0) envelope$1.params = request.params;
			if (request.session !== void 0) envelope$1.session = new values.Uuid(request.session);
			if (request.txn !== void 0) envelope$1.txn = new values.Uuid(request.txn);
			const bytes = dialect.codec.encode(envelope$1);
			routes.set(key, {
				id,
				expects
			});
			return {
				ok: true,
				bytes
			};
		} catch (cause) {
			return {
				ok: false,
				reason: "encode",
				cause
			};
		}
	};
	/** A message with an id: the answer to a call this wire framed (`engine/websocket.ts:961-993`). */
	const routeAnswer = (key, envelope$1) => {
		const route = routes.get(key);
		if (route === void 0) return { kind: "unknown-call" };
		if (route.expects === "reply") {
			routes.delete(key);
			const read$1 = resolve(envelope$1, void 0);
			if (!read$1.ok) return {
				kind: "reply",
				id: route.id,
				answer: {
					ok: false,
					error: read$1.fault
				}
			};
			const answer = isPlain(read$1.value) ? read$1.value : envelope$1;
			return "error" in answer && answer.error !== void 0 && answer.error !== null ? {
				kind: "reply",
				id: route.id,
				answer: {
					ok: false,
					error: errorOf(answer.error)
				}
			} : {
				kind: "reply",
				id: route.id,
				answer: {
					ok: true,
					value: answer.result
				}
			};
		}
		return routeFrame(key, route.id, envelope$1);
	};
	/**
	* A frame of a stream. Every frame of one stream shares a scope. An error, or anything that is
	* not a frame, is the last thing a stream receives, and so is a frame of kind `end`
	* (`engine/websocket.ts:704-737`). After the last one the stream and its scope are forgotten.
	*/
	const routeFrame = (key, id, envelope$1) => {
		const last = (payload) => {
			routes.delete(key);
			scopes.delete(key);
			return {
				kind: "stream",
				id,
				payload,
				last: true
			};
		};
		if ("error" in envelope$1 && envelope$1.error !== void 0 && envelope$1.error !== null) return last({
			kind: "refused",
			error: errorOf(envelope$1.error)
		});
		const read$1 = resolve(envelope$1.result, key);
		if (!read$1.ok) return last({
			kind: "refused",
			error: read$1.fault
		});
		const result = read$1.value;
		if (!isPlain(result) || typeof result.stream !== "string") return last({
			kind: "refused",
			error: fault("unexpected-answer", result)
		});
		if (result.stream === "end") return last({
			kind: "frame",
			frame: result
		});
		return {
			kind: "stream",
			id,
			payload: {
				kind: "frame",
				frame: result
			},
			last: false
		};
	};
	/** A message without an id: a live notification (`engine/websocket.ts:995-1028`, `1116-1133`). */
	const routeLive = (envelope$1) => {
		const message = envelope$1.result;
		if (!isPlain(message) || !(message.id instanceof values.Uuid) || !isLiveAction(message.action)) return {
			kind: "fault",
			fault: fault("unexpected-answer", envelope$1)
		};
		const queryId = message.id.toString();
		if (message.action === "KILLED") {
			scopes.delete(queryId);
			return {
				kind: "live",
				notification: {
					queryId,
					action: "KILLED"
				}
			};
		}
		if (!("result" in message) || !(message.record instanceof values.RecordId)) return {
			kind: "fault",
			fault: fault("unexpected-answer", envelope$1)
		};
		const read$1 = resolve(message.result, queryId);
		if (!read$1.ok) return {
			kind: "fault",
			fault: read$1.fault
		};
		return {
			kind: "live",
			notification: {
				queryId,
				action: message.action,
				record: message.record,
				value: dialect.format === "shaped" ? unwrapRow(read$1.value, message.result) : read$1.value
			}
		};
	};
	const read = (data) => {
		const bytes = data instanceof Uint8Array ? data : data instanceof ArrayBuffer ? new Uint8Array(data) : void 0;
		if (bytes === void 0) return {
			kind: "fault",
			fault: fault("unreadable-frame", data)
		};
		let decoded;
		try {
			decoded = dialect.codec.decode(bytes);
		} catch (cause) {
			return {
				kind: "fault",
				fault: fault("unreadable-frame", cause)
			};
		}
		if (!isPlain(decoded)) return {
			kind: "fault",
			fault: fault("unexpected-answer", decoded)
		};
		const key = decoded.id;
		if (typeof key === "string") return routeAnswer(key, decoded);
		return routeLive(decoded);
	};
	const forget = (id) => {
		const key = wireIdOf(id);
		const route = routes.get(key);
		if (route?.expects === "reply") routes.delete(key);
	};
	const endLive = (id) => {
		scopes.delete(id);
	};
	return {
		format: dialect.format,
		frame: frame$1,
		read,
		forget,
		endLive
	};
};
/** A point in time, or nothing when the number is not a finite one. */
const instantOf = (milliseconds) => Number.isFinite(milliseconds) ? milliseconds : void 0;
/** A length of time, or nothing when the number is not a finite one of zero or more. */
const spanOf = (milliseconds) => Number.isFinite(milliseconds) && milliseconds >= 0 ? milliseconds : void 0;
/** The instant a span after another. */
const after = (at, by) => at + by;
/** The interval between pings when none is configured (`websocket.ts:51`). */
const DEFAULT_PING_INTERVAL = 3e4;
/** How long a ping waits for its answer when nothing is configured (`websocket.ts:52`). */
const DEFAULT_PONG_TIMEOUT = 1e4;
/**
* Pings every `interval`, each answered within `timeout`; or no pings at all. Made only by
* `heartbeatConfig`, which checks it: both lengths are positive when pings are on.
*/
var ConfigRecord = class {
	#made = true;
	pings;
	interval;
	timeout;
	constructor(interval, timeout) {
		this.pings = interval === 0 ? "off" : "on";
		this.interval = interval;
		this.timeout = timeout;
		Object.freeze(this);
	}
	/** True for every configuration `heartbeatConfig` made. It reads a private field. */
	get genuine() {
		return this.#made;
	}
};
/**
* The configuration of a heartbeat from the client's options, in milliseconds, with the 2.x
* defaults. An interval of zero turns pings off. Anything that is not a finite length of time,
* and an interval or a timeout that is negative, gives nothing: the client refuses the options.
* A timeout of zero is refused too, since no answer could ever be in time.
*/
const heartbeatConfig = (interval = DEFAULT_PING_INTERVAL, timeout = DEFAULT_PONG_TIMEOUT) => {
	const every = spanOf(interval);
	const within$1 = spanOf(timeout);
	if (every === void 0 || within$1 === void 0 || within$1 === 0) return void 0;
	return new ConfigRecord(every, within$1);
};
/** The configuration of 2.x when nothing is configured: a ping every 30 seconds, 10 to answer. */
const defaultHeartbeat = () => new ConfigRecord(DEFAULT_PING_INTERVAL, DEFAULT_PONG_TIMEOUT);
/** The request a ping sends (`websocket.ts:848`). */
const PING = Object.freeze({ method: "ping" });
/**
* The first instant on the cadence `from`, `from + interval`, ... that is after `now`. A ping
* that was skipped while another was unanswered is not made up for: 2.x pings on a fixed
* interval and skips a beat that comes while one is unanswered (`websocket.ts:833-836`).
*/
const nextBeat = (from, interval, now) => {
	if (from > now) return from;
	const beats = Math.floor((now - from) / interval) + 1;
	return from + beats * interval;
};
/** Makes the heartbeat of one socket, and the commands of its start. */
const openHeartbeat = ({ generation, config, now }) => {
	if (config.pings === "off") {
		const off = { phase: "off" };
		const ignoredOff = {
			accepted: false,
			ignored: "off"
		};
		return {
			heartbeat: {
				state: off,
				tick: () => ignoredOff,
				sent: () => ignoredOff,
				answered: () => ignoredOff,
				alive: () => ignoredOff
			},
			commands: []
		};
	}
	const { interval, timeout } = config;
	let state = {
		phase: "idle",
		due: after(now, interval)
	};
	const ignored = (why) => ({
		accepted: false,
		ignored: why
	});
	const wake = (at) => ({
		kind: "wake-at",
		at
	});
	const accepted$1 = (commands) => ({
		accepted: true,
		commands
	});
	const idle = (next, at) => {
		const due = nextBeat(next, interval, at);
		state = {
			phase: "idle",
			due
		};
		return accepted$1([wake(due)]);
	};
	const dead = (reason) => {
		state = { phase: "dead" };
		return accepted$1([{
			kind: "close-socket",
			generation,
			reason
		}]);
	};
	const tick = (at) => {
		switch (state.phase) {
			case "idle": {
				if (at < state.due) return accepted$1([wake(state.due)]);
				const deadline = after(at, timeout);
				state = {
					phase: "asking",
					deadline,
					next: nextBeat(state.due, interval, at)
				};
				return accepted$1([{
					kind: "ping",
					generation,
					request: PING
				}, wake(deadline)]);
			}
			case "asking":
			case "awaiting": return at < state.deadline ? accepted$1([wake(state.deadline)]) : dead("pong-timeout");
			case "off":
			case "dead": return ignored(state.phase);
		}
	};
	const sent = (id, at) => {
		switch (state.phase) {
			case "asking":
				if (at >= state.deadline) return dead("pong-timeout");
				state = {
					phase: "awaiting",
					ping: id,
					deadline: state.deadline,
					next: state.next
				};
				return accepted$1([wake(state.deadline)]);
			case "idle":
			case "awaiting": return ignored("no-ping");
			case "off":
			case "dead": return ignored(state.phase);
		}
	};
	const answered$1 = (id, ok$1, at) => {
		switch (state.phase) {
			case "awaiting":
				if (id !== state.ping) return ignored("other-call");
				return ok$1 ? idle(state.next, at) : dead("ping-failed");
			case "idle":
			case "asking": return ignored("other-call");
			case "off":
			case "dead": return ignored(state.phase);
		}
	};
	const alive = (at) => {
		switch (state.phase) {
			case "idle": return accepted$1([wake(state.due)]);
			case "asking":
			case "awaiting": return idle(state.next, at);
			case "off":
			case "dead": return ignored(state.phase);
		}
	};
	return {
		heartbeat: {
			get state() {
				return state;
			},
			tick,
			sent,
			answered: answered$1,
			alive
		},
		commands: [wake(after(now, interval))]
	};
};
/** The bound a buffer has unless the caller chooses another (decision 13). */
const DEFAULT_CAPACITY = 1024;
/** The bound of a buffer and what it does when full. Made only by `bufferPolicy`. */
var PolicyRecord = class {
	#made = true;
	capacity;
	overflow;
	constructor(capacity, overflow) {
		this.capacity = capacity;
		this.overflow = overflow;
		Object.freeze(this);
	}
	/** True for every policy `bufferPolicy` made. It reads a private field. */
	get genuine() {
		return this.#made;
	}
};
/** A policy, or nothing when the capacity is not a positive safe integer. */
const bufferPolicy = (capacity, overflow) => Number.isSafeInteger(capacity) && capacity > 0 ? new PolicyRecord(capacity, overflow) : void 0;
/** The bound of what is staged by default: 1,024 events, the oldest dropped first. */
const defaultStaging = () => new PolicyRecord(DEFAULT_CAPACITY, "sliding");
/** Makes the live router of one socket. */
const openLive = (options = {}) => {
	const staging = options.staging ?? defaultStaging();
	const readers = /* @__PURE__ */ new Map();
	const staged = /* @__PURE__ */ new Map();
	/** Ids that staging forgot, oldest first, with what each lost. Bounded like staging. */
	const lost$2 = /* @__PURE__ */ new Map();
	/** The id of every staged event, oldest first: one entry for each event `staged` holds. */
	const order = [];
	const left = /* @__PURE__ */ new Set();
	let ended = false;
	const ignored = (why) => ({
		accepted: false,
		ignored: why
	});
	const accepted$1 = (commands) => ({
		accepted: true,
		commands
	});
	/** `live-ready`, once until the reader pulls. */
	const ready = (id, reader$1) => {
		if (reader$1.signalled) return [];
		reader$1.signalled = true;
		return [{
			kind: "live-ready",
			id
		}];
	};
	/** One event into a reader's buffer, under its policy. */
	const push = (reader$1, event) => {
		if (reader$1.ending !== void 0) return;
		if (reader$1.buffer.length < reader$1.policy.capacity) {
			reader$1.buffer.push(event);
			return;
		}
		switch (reader$1.policy.overflow) {
			case "fail":
				reader$1.ending = "overflow";
				return;
			case "sliding":
				reader$1.buffer.shift();
				reader$1.buffer.push(event);
				reader$1.dropped += 1;
				return;
			case "dropping":
				reader$1.dropped += 1;
				return;
		}
	};
	/** Takes the oldest staged event out, to keep within the staging bound. */
	const evictOldest = () => {
		const id = order.shift();
		const entry$2 = id === void 0 ? void 0 : staged.get(id);
		if (entry$2 === void 0) return;
		entry$2.events.shift();
		entry$2.dropped += 1;
	};
	/** Forgets what was staged for an id, its events' places in `order` with them. */
	const unstage = (id) => {
		const entry$2 = staged.get(id);
		if (entry$2 === void 0) return void 0;
		staged.delete(id);
		let kept = 0;
		for (const each of order) if (each !== id) order[kept++] = each;
		order.length = kept;
		return entry$2;
	};
	/**
	* Forgets the id staged longest, to keep the ids staged within the bound, and keeps the count
	* of what it held, so that its reader is told of the loss when it comes.
	*/
	const forgetOldest = () => {
		const oldest = staged.keys().next();
		if (oldest.done === true) return;
		const entry$2 = unstage(oldest.value);
		if (entry$2 === void 0) return;
		lost$2.set(oldest.value, {
			dropped: entry$2.dropped + entry$2.events.length,
			killed: entry$2.killed
		});
		if (lost$2.size > staging.capacity) {
			const first = lost$2.keys().next();
			if (first.done !== true) lost$2.delete(first.value);
		}
	};
	/** What an id lost before, taken out of `lost`: nothing, for an id never forgotten. */
	const takeLost = (id) => {
		const before = lost$2.get(id);
		lost$2.delete(id);
		return before ?? {
			dropped: 0,
			killed: false
		};
	};
	const stage = (notification) => {
		const id = notification.queryId;
		let entry$2 = staged.get(id);
		if (entry$2 === void 0) {
			if (staged.size >= staging.capacity) forgetOldest();
			const before = takeLost(id);
			entry$2 = {
				events: [],
				dropped: before.dropped,
				killed: before.killed
			};
			staged.set(id, entry$2);
		}
		if (entry$2.killed) return;
		if (notification.action === "KILLED") {
			entry$2.killed = true;
			return;
		}
		if (order.length >= staging.capacity) {
			if (staging.overflow === "dropping") {
				entry$2.dropped += 1;
				return;
			}
			evictOldest();
		}
		entry$2.events.push(notification);
		order.push(id);
	};
	const subscribe = (id, policy) => {
		if (ended) return ignored("ended");
		if (readers.has(id)) return ignored("subscribed");
		left.delete(id);
		const reader$1 = {
			policy,
			buffer: [],
			dropped: 0,
			ending: void 0,
			signalled: false
		};
		readers.set(id, reader$1);
		const before = takeLost(id);
		const entry$2 = unstage(id) ?? {
			events: [],
			dropped: before.dropped,
			killed: before.killed
		};
		if (entry$2.events.length === 0 && entry$2.dropped === 0 && !entry$2.killed) return accepted$1([]);
		if (entry$2.dropped > 0) {
			if (policy.overflow === "fail") {
				for (const event of entry$2.events.slice(0, policy.capacity)) reader$1.buffer.push(event);
				reader$1.ending = "overflow";
				return accepted$1(ready(id, reader$1));
			}
			reader$1.dropped += entry$2.dropped;
		}
		for (const event of entry$2.events) push(reader$1, event);
		if (entry$2.killed && reader$1.ending === void 0) reader$1.ending = "killed";
		return reader$1.buffer.length > 0 || reader$1.ending !== void 0 || reader$1.dropped > 0 ? accepted$1(ready(id, reader$1)) : accepted$1([]);
	};
	const deliver = (notification) => {
		if (ended) return ignored("ended");
		const id = notification.queryId;
		if (left.has(id)) {
			if (notification.action === "KILLED") left.delete(id);
			return ignored("left");
		}
		const reader$1 = readers.get(id);
		if (reader$1 === void 0) {
			stage(notification);
			return accepted$1([]);
		}
		if (reader$1.ending !== void 0) return ignored("over");
		if (notification.action === "KILLED") reader$1.ending = "killed";
		else push(reader$1, notification);
		return accepted$1(ready(id, reader$1));
	};
	const pull = (id) => {
		const reader$1 = readers.get(id);
		if (reader$1 === void 0) return { kind: "unknown" };
		reader$1.signalled = false;
		const [first, ...rest] = reader$1.buffer;
		if (first !== void 0) {
			reader$1.buffer.length = 0;
			const dropped$1 = reader$1.dropped;
			reader$1.dropped = 0;
			return {
				kind: "events",
				events: [first, ...rest],
				dropped: dropped$1
			};
		}
		if (reader$1.ending !== void 0) {
			readers.delete(id);
			return {
				kind: "end",
				reason: reader$1.ending,
				dropped: reader$1.dropped
			};
		}
		const dropped = reader$1.dropped;
		reader$1.dropped = 0;
		return {
			kind: "empty",
			dropped
		};
	};
	const leave = (id) => {
		const reader$1 = readers.get(id);
		if (reader$1 === void 0) return ignored(ended ? "ended" : "unknown-reader");
		readers.delete(id);
		if (!ended && reader$1.ending !== "killed") left.add(id);
		return accepted$1([]);
	};
	const end = () => {
		if (ended) return ignored("ended");
		ended = true;
		const commands = [];
		for (const [id, reader$1] of readers) {
			if (reader$1.ending === void 0) reader$1.ending = "disconnected";
			for (const command of ready(id, reader$1)) commands.push(command);
		}
		staged.clear();
		lost$2.clear();
		order.length = 0;
		left.clear();
		return accepted$1(commands);
	};
	return {
		subscribe,
		deliver,
		pull,
		leave,
		end,
		get idle() {
			return ended && readers.size === 0;
		}
	};
};
/**
* The run-time identity of one machine. Each machine makes one, and a ticket or a piece of
* evidence holds it, so the machine can tell its own from another's when the types are erased.
*/
var OwnerRecord = class {
	#owner = true;
	constructor() {
		Object.freeze(this);
	}
	/** True for every owner this file made. It reads a private field. */
	get genuine() {
		return this.#owner;
	}
};
/** A call that has not been written. It holds the request it will send. */
var WaitingRecord = class {
	#state = "waiting";
	id;
	origin;
	request;
	/** The step of the handshake a call of the handshake belongs to. A user call has none. */
	step;
	constructor(id, origin, request, step) {
		this.id = id;
		this.origin = origin;
		this.request = request;
		this.step = step;
		Object.freeze(this);
	}
	/** The state of the call. It reads a private field, which only this class can give. */
	get state() {
		return this.#state;
	}
};
/**
* The right to hand one call's frame to the socket once. The machine offers one at a time, and
* takes it back with the `send-attempted` input that reports the attempt.
*/
var TicketRecord = class {
	#owner;
	kind = "ticket";
	id;
	origin;
	/** The socket this ticket may be sent on, and no other. */
	generation;
	/** What to send. The driver frames it with the id. */
	request;
	step;
	constructor(owner, call, generation) {
		this.#owner = owner;
		this.id = call.id;
		this.origin = call.origin;
		this.generation = generation;
		this.request = call.request;
		this.step = call.step;
		Object.freeze(this);
	}
	/** True when this ticket was made by the machine of `owner`. It reads a private field. */
	isOf(owner) {
		return this.#owner === owner;
	}
};
/**
* A call that was handed to the socket. It holds the generation of the socket that carried it. It
* holds no request: there is nothing to send again.
*/
var WrittenRecord = class {
	#state = "written";
	id;
	origin;
	generation;
	step;
	constructor(call, ticket) {
		this.id = call.id;
		this.origin = call.origin;
		this.generation = ticket.generation;
		this.step = call.step;
		Object.freeze(this);
	}
	/** The state of the call. It reads a private field, which only this class can give. */
	get state() {
		return this.#state;
	}
};
/**
* The machine's word that a call of the handshake was answered with a result on this socket. The
* driver checks the answer and gives the evidence back in `handshake-done`. A call answered with
* a server error, or never answered, gives none.
*/
var PassedRecord = class {
	#owner;
	kind = "passed";
	step;
	id;
	generation;
	constructor(owner, call, step) {
		this.#owner = owner;
		this.step = step;
		this.id = call.id;
		this.generation = call.generation;
		Object.freeze(this);
	}
	/** True when this evidence was made by the machine of `owner`. It reads a private field. */
	isOf(owner) {
		return this.#owner === owner;
	}
};
/**
* The right to offer a call to one socket in one open phase. Only this file makes one: the gate of
* the handshake when a socket opens, and the gate of the ready phase from the gate of the
* handshake and the evidence of its version check, on the same socket. An object that merely has
* a phase and a generation is not a gate (F33).
*/
var GateRecord = class {
	#owner;
	kind = "gate";
	phase;
	generation;
	constructor(owner, phase, generation) {
		this.#owner = owner;
		this.phase = phase;
		this.generation = generation;
		Object.freeze(this);
	}
	/** True when this gate was made by the machine of `owner`. It reads a private field. */
	isOf(owner) {
		return this.#owner === owner;
	}
};
/** Give this call its outcome. */
var SettleRecord = class {
	#made = true;
	kind = "settle";
	id;
	/** Who made the call. A check of it narrows the outcome (`SettleCommand`). */
	origin;
	outcome;
	/** For a call of the handshake answered with a result: the evidence of its step. */
	passed;
	constructor(id, origin, outcome, passed) {
		this.id = id;
		this.origin = origin;
		this.outcome = Object.freeze(outcome);
		this.passed = passed;
		Object.freeze(this);
	}
	/** True for every command this file made. It reads a private field. */
	get genuine() {
		return this.#made;
	}
};
/** Makes the identity of a new machine. Used by the machine alone, once. */
const makeOwner = () => new OwnerRecord();
/** Makes the record of a new call. Used by the machine alone, once for each id it makes. */
const admit = (id, origin, request, step) => new WaitingRecord(id, origin, request, step);
/** The gate of the handshake of a socket that has just opened. Used by the machine alone. */
const handshakeGate = (owner, generation) => new GateRecord(owner, "handshaking", generation);
/**
* The gate of the ready phase, from the gate of the handshake and the evidence that its version
* check passed. The type asks for the evidence; the machine checks it is fresh, of this socket
* and of this machine, before it calls this, and in one place only (`fresh` in `machine.ts`).
* Used by the machine alone.
*/
const readyGate = (owner, gate, _version) => new GateRecord(owner, "ready", gate.generation);
/**
* Offers a waiting call to be sent through a gate. This is the only source of a ticket. A user
* call needs the gate of the ready phase.
*/
const offer = (owner, gate, call) => new TicketRecord(owner, call, gate.generation);
/**
* A waiting call whose ticket's frame was handed to the socket, now written to the ticket's
* socket. This is the only way a call becomes written. It takes one ticket and the one call it
* names: one attempt, one call. A ticket of another call gives nothing.
*/
const attempt = (ticket, call) => ticket.id === call.id ? new WrittenRecord(call, ticket) : void 0;
/** True when a ticket or a piece of evidence is genuine and of this machine. */
const isOf = (value, owner) => (value instanceof TicketRecord || value instanceof PassedRecord) && value.isOf(owner);
function unavailable(call, reason) {
	return new SettleRecord(call.id, call.origin, {
		kind: "unavailable",
		sent: false,
		reason
	});
}
/** Ends a written call whose socket ended first. The outcome says it was sent. */
const terminated = (call, reason) => new SettleRecord(call.id, call.origin, {
	kind: "terminated",
	sent: true,
	reason
});
/**
* Ends a written call with the server's answer. A call of the handshake answered with a result
* carries the evidence of its step; any other call, or an answer that is an error, carries none.
*/
const answered = (owner, call, reply) => {
	if (!reply.ok) return new SettleRecord(call.id, call.origin, {
		kind: "server-error",
		sent: true,
		error: reply.error
	});
	const outcome = {
		kind: "result",
		sent: true,
		value: reply.value
	};
	if (call.step === void 0) return new SettleRecord(call.id, call.origin, outcome);
	return new SettleRecord(call.id, call.origin, outcome, passFor(owner, call, call.step));
};
/** The evidence of a step, as the member of the union for that step. */
const passFor = (owner, call, step) => {
	switch (step) {
		case "version": return new PassedRecord(owner, call, "version");
		case "authenticate": return new PassedRecord(owner, call, "authenticate");
		case "restore": return new PassedRecord(owner, call, "restore");
	}
};
/** The answer to cancelling a call that was never written. */
const withdrawWaiting = (_call) => Object.freeze({
	was: "waiting",
	sent: false
});
/** The answer to cancelling a call that was written. */
const withdrawWritten = (call) => Object.freeze({
	was: "written",
	sent: true,
	generation: call.generation
});
/**
* Makes a machine in the `connecting` phase. Only `withMachine` and `withConnection` call it. `E`
* is what a server error in a reply is read as.
*/
const make$1 = () => {
	const owner = makeOwner();
	let state = {
		phase: "connecting",
		waiting: /* @__PURE__ */ new Map()
	};
	/** The ticket offered last, until it is used, its call is withdrawn or the state moves on. */
	let offered;
	let calls = 0;
	let sockets = 0;
	const ignored = (why) => Object.freeze({
		accepted: false,
		ignored: why
	});
	const accepted$1 = (commands) => Object.freeze({
		accepted: true,
		commands: Object.freeze(commands)
	});
	const refused$2 = (reason) => Object.freeze({
		accepted: false,
		outcome: Object.freeze({
			kind: "unavailable",
			sent: false,
			reason
		})
	});
	const closeSocket = (generation, reason) => Object.freeze({
		kind: "close-socket",
		generation,
		reason
	});
	const notOpen = (why) => Object.freeze({
		accepted: false,
		ignored: why
	});
	const admitted$1 = (id) => Object.freeze({
		accepted: true,
		id
	});
	/** Moves to a new state. A ticket offered before belongs to the old one. */
	const enter$1 = (next$1) => {
		state = next$1;
		offered = void 0;
	};
	const nextCallId = () => {
		calls += 1;
		return calls;
	};
	const nextGeneration = () => {
		sockets += 1;
		return sockets;
	};
	/** Ends every written call of a socket, onto `commands`. The map is left empty. */
	const terminateAll = (commands, written, reason) => {
		for (const call of written.values()) commands.push(terminated(call, reason));
		written.clear();
		return commands;
	};
	/**
	* Ends every waiting user call, onto `commands`. Only the reasons a machine closes for are
	* given: a user call that lost its socket waits for the next one instead. The map is left
	* empty.
	*/
	const refuseUsers = (commands, waiting, reason) => {
		for (const call of waiting.values()) commands.push(unavailable(call, reason));
		waiting.clear();
		return commands;
	};
	/** Ends every waiting call of one socket, onto `commands`. The map is left empty. */
	const refuseOfSocket = (commands, waiting, reason) => {
		for (const call of waiting.values()) commands.push(unavailable(call, reason));
		waiting.clear();
		return commands;
	};
	/**
	* Settles the call a reply answers. A reply to a call the machine does not hold is ignored:
	* the call was withdrawn or answered already, or it was never written to this socket.
	*/
	const reply = (written, id, answer, evidence) => {
		for (const map of written) {
			const call = map.get(id);
			if (call === void 0) continue;
			map.delete(id);
			const settle = answered(owner, call, answer);
			if (settle.passed !== void 0) evidence?.add(settle.passed);
			return accepted$1([settle]);
		}
		return ignored("unknown-call");
	};
	/** The ticket names the call at the head of `due`, on this socket, and is the one offered. */
	const isOffered = (input, generation) => offered !== void 0 && input.ticket === offered && isOf(input.ticket, owner) && input.ticket.generation === generation;
	const whileConnecting = (now, input) => {
		switch (input.kind) {
			case "socket-opened": {
				const generation = nextGeneration();
				enter$1({
					phase: "handshaking",
					generation,
					gate: handshakeGate(owner, generation),
					waiting: new Map(now.waiting),
					due: /* @__PURE__ */ new Map(),
					bound: /* @__PURE__ */ new Map(),
					written: /* @__PURE__ */ new Map(),
					boundWritten: /* @__PURE__ */ new Map(),
					restores: /* @__PURE__ */ new Set(),
					evidence: /* @__PURE__ */ new Set()
				});
				now.waiting.clear();
				return accepted$1([]);
			}
			case "shutdown": {
				const commands = refuseUsers([], now.waiting, input.reason);
				enter$1({
					phase: "closed",
					reason: input.reason
				});
				return accepted$1(commands);
			}
			default: return ignored("phase");
		}
	};
	/** True when the evidence is this machine's, of this socket, unused and of its step. */
	const fresh = (now, passed, step$1) => isOf(passed, owner) && passed.step === step$1 && passed.generation === now.generation && now.evidence.has(passed);
	const handshakeDone = (now, input) => {
		if (input.generation !== now.generation) return ignored("generation");
		if (now.written.size > 0 || now.due.size > 0) return ignored("unanswered");
		const given = [[input.version, "version"]];
		if (input.authentication !== "unauthenticated") given.push([input.authentication, "authenticate"]);
		for (const passed of input.restored) given.push([passed, "restore"]);
		const used = /* @__PURE__ */ new Set();
		for (const [passed, step$1] of given) {
			if (!fresh(now, passed, step$1) || used.has(passed)) return ignored("evidence");
			used.add(passed);
		}
		const restored = new Set(input.restored.map((passed) => passed.id));
		for (const id of now.restores) if (!restored.has(id)) return ignored("evidence");
		enter$1({
			phase: "ready",
			generation: now.generation,
			gate: readyGate(owner, now.gate, input.version),
			due: new Map(now.waiting),
			bound: new Map(now.bound),
			written: /* @__PURE__ */ new Map(),
			boundWritten: new Map(now.boundWritten)
		});
		now.waiting.clear();
		now.bound.clear();
		now.boundWritten.clear();
		return accepted$1([]);
	};
	/**
	* The attempt of the ticket offered last: its call, taken out of `due`, written into
	* `written`. A ticket that is not the one offered, of this socket, names no call.
	*/
	const attempted = (input, generation, due, written) => {
		const call = due.get(input.ticket.id);
		if (call === void 0 || !isOffered(input, generation)) return false;
		const done = attempt(input.ticket, call);
		if (done === void 0) return false;
		due.delete(done.id);
		offered = void 0;
		written.set(done.id, done);
		return true;
	};
	const whileHandshaking = (now, input) => {
		switch (input.kind) {
			case "send-attempted": {
				const done = attempted(input, now.generation, now.bound, now.boundWritten) || attempted(input, now.generation, now.due, now.written);
				if (!done) return ignored("ticket");
				if (!input.threw) return accepted$1([]);
				return closeHandshake(now, "send-failed");
			}
			case "handshake-done": return handshakeDone(now, input);
			case "reply": {
				if (input.generation !== now.generation) return ignored("generation");
				const step$1 = reply([now.written, now.boundWritten], input.id, input.reply, now.evidence);
				if (step$1.accepted && !input.reply.ok) now.restores.delete(input.id);
				return step$1;
			}
			case "socket-closed":
				if (input.generation !== now.generation) return ignored("generation");
				return closeHandshake(now, void 0);
			case "shutdown": {
				const commands = terminateAll([], now.written, "closed");
				terminateAll(commands, now.boundWritten, "closed");
				refuseOfSocket(commands, now.due, input.reason);
				refuseOfSocket(commands, now.bound, input.reason);
				refuseUsers(commands, now.waiting, input.reason);
				commands.push(closeSocket(now.generation, "shutdown"));
				enter$1({
					phase: "closed",
					reason: input.reason
				});
				return accepted$1(commands);
			}
			default: return ignored("phase");
		}
	};
	/**
	* The socket of the handshake ended. Its written calls are terminated; its calls that never
	* had their attempt cannot be sent on another socket, so they are unavailable; the user calls
	* wait for the next socket.
	*/
	const closeHandshake = (now, failed$1) => {
		const commands = terminateAll([], now.written, "disconnected");
		terminateAll(commands, now.boundWritten, "disconnected");
		refuseOfSocket(commands, now.due, "disconnected");
		refuseOfSocket(commands, now.bound, "disconnected");
		if (failed$1 !== void 0) commands.push(closeSocket(now.generation, failed$1));
		enter$1({
			phase: "connecting",
			waiting: new Map(now.waiting)
		});
		now.waiting.clear();
		return accepted$1(commands);
	};
	/**
	* The socket of the ready phase ended. User calls that never had their attempt wait again;
	* calls bound to the socket cannot be sent on another, so they are unavailable.
	*/
	const closeReady = (now, failed$1) => {
		const commands = terminateAll([], now.written, "disconnected");
		terminateAll(commands, now.boundWritten, "disconnected");
		refuseOfSocket(commands, now.bound, "disconnected");
		if (failed$1 !== void 0) commands.push(closeSocket(now.generation, failed$1));
		enter$1({
			phase: "connecting",
			waiting: new Map(now.due)
		});
		now.due.clear();
		return accepted$1(commands);
	};
	const whileReady = (now, input) => {
		switch (input.kind) {
			case "send-attempted": {
				const done = attempted(input, now.generation, now.bound, now.boundWritten) || attempted(input, now.generation, now.due, now.written);
				if (!done) return ignored("ticket");
				if (!input.threw) return accepted$1([]);
				return closeReady(now, "send-failed");
			}
			case "reply":
				if (input.generation !== now.generation) return ignored("generation");
				return reply([now.written, now.boundWritten], input.id, input.reply);
			case "socket-closed":
				if (input.generation !== now.generation) return ignored("generation");
				return closeReady(now, void 0);
			case "shutdown": {
				const commands = terminateAll([], now.written, "closed");
				terminateAll(commands, now.boundWritten, "closed");
				refuseOfSocket(commands, now.bound, input.reason);
				refuseUsers(commands, now.due, input.reason);
				commands.push(closeSocket(now.generation, "shutdown"));
				enter$1({
					phase: "closed",
					reason: input.reason
				});
				return accepted$1(commands);
			}
			default: return ignored("phase");
		}
	};
	const step = (input) => {
		switch (state.phase) {
			case "connecting": return whileConnecting(state, input);
			case "handshaking": return whileHandshaking(state, input);
			case "ready": return whileReady(state, input);
			case "closed": return ignored("phase");
		}
	};
	/** The ticket of the call at the head of the open socket's queue, the same until used. */
	const next = () => {
		if (offered !== void 0) return offered;
		switch (state.phase) {
			case "handshaking": {
				const bound = state.bound.values().next();
				if (bound.done !== true) {
					offered = offer(owner, state.gate, bound.value);
					return offered;
				}
				const head = state.due.values().next();
				if (head.done === true) return void 0;
				offered = offer(owner, state.gate, head.value);
				return offered;
			}
			case "ready": {
				const bound = state.bound.values().next();
				if (bound.done !== true) {
					offered = offer(owner, state.gate, bound.value);
					return offered;
				}
				const head = state.due.values().next();
				if (head.done === true) return void 0;
				offered = offer(owner, state.gate, head.value);
				return offered;
			}
			case "connecting":
			case "closed": return void 0;
		}
	};
	/** A user call waits until the machine is ready and its turn comes. */
	const registerUser = (request) => {
		switch (state.phase) {
			case "connecting":
			case "handshaking": {
				const call = admit(nextCallId(), "user", request);
				state.waiting.set(call.id, call);
				return admitted$1(call.id);
			}
			case "ready": {
				const call = admit(nextCallId(), "user", request);
				state.due.set(call.id, call);
				return admitted$1(call.id);
			}
			case "closed": return refused$2(state.reason);
		}
	};
	/**
	* An internal call is queued to its socket while that socket's handshake is running.
	* Otherwise it is refused and no id is made: it is never sent on a socket whose handshake did
	* not make it.
	*/
	const registerInternal = (request, generation, handshakeStep) => {
		switch (state.phase) {
			case "connecting": return notOpen("phase");
			case "handshaking": {
				if (generation !== state.generation) return notOpen("generation");
				const call = admit(nextCallId(), "internal", request, handshakeStep);
				state.due.set(call.id, call);
				if (handshakeStep === "restore") state.restores.add(call.id);
				return admitted$1(call.id);
			}
			case "ready": return notOpen(generation === state.generation ? "phase" : "generation");
			case "closed": return refused$2(state.reason);
		}
	};
	/**
	* A call bound to a socket is queued to it while it is open, in either phase, and refused
	* otherwise, with no id made: it is never sent on another socket.
	*/
	const registerBound = (request, generation) => {
		switch (state.phase) {
			case "connecting": return notOpen("phase");
			case "handshaking":
			case "ready": {
				if (generation !== state.generation) return notOpen("generation");
				const call = admit(nextCallId(), "socket", request);
				state.bound.set(call.id, call);
				return admitted$1(call.id);
			}
			case "closed": return refused$2(state.reason);
		}
	};
	function register$1(...call) {
		switch (call[0]) {
			case "user": return registerUser(call[1]);
			case "internal": return registerInternal(call[1], call[2], call[3]);
			case "socket": return registerBound(call[1], call[2]);
		}
	}
	const cancelWaiting = (waiting, id) => {
		const call = waiting.get(id);
		if (call === void 0) return void 0;
		waiting.delete(id);
		if (offered?.id === id) offered = void 0;
		return withdrawWaiting(call);
	};
	const cancelWritten = (written, id) => {
		const call = written.get(id);
		if (call === void 0) return void 0;
		written.delete(id);
		return withdrawWritten(call);
	};
	const settled$2 = Object.freeze({ was: "settled" });
	const cancel = (id) => {
		switch (state.phase) {
			case "connecting": return cancelWaiting(state.waiting, id) ?? settled$2;
			case "handshaking": return cancelWaiting(state.waiting, id) ?? cancelWaiting(state.due, id) ?? cancelWaiting(state.bound, id) ?? cancelWritten(state.written, id) ?? cancelWritten(state.boundWritten, id) ?? settled$2;
			case "ready": return cancelWaiting(state.due, id) ?? cancelWaiting(state.bound, id) ?? cancelWritten(state.written, id) ?? cancelWritten(state.boundWritten, id) ?? settled$2;
			case "closed": return settled$2;
		}
	};
	const show = () => {
		switch (state.phase) {
			case "connecting": return Object.freeze({ phase: state.phase });
			case "closed": return Object.freeze({
				phase: state.phase,
				reason: state.reason
			});
			case "handshaking":
			case "ready": return Object.freeze({
				phase: state.phase,
				generation: state.generation
			});
		}
	};
	return {
		get state() {
			return show();
		},
		register: register$1,
		cancel,
		next,
		step
	};
};
/**
* The revision of the streaming protocol this reader implements (`query-stream.ts:12-29`). A
* `begin` frame of a higher revision fails the stream. One without a revision is revision 1.
*/
const QUERY_STREAM_VERSION = 1;
/** The method a query is streamed with (`websocket.ts:1107-1108`). */
const STREAM_METHOD = "query_stream";
/** The method that stops a streamed query on the server (`websocket.ts:655-669`). */
const CANCEL_METHOD = "query_cancel";
/** The first release that streams queries, and that stops one with `query_cancel` (decision 20). */
const STREAMING_SINCE = [
	3,
	3,
	0
];
/** Ask for this query again as a buffered `query`. Made only by `fallback`. */
var FallbackRecord = class {
	#made = true;
	kind = "fallback";
	id;
	constructor(id) {
		this.id = id;
		Object.freeze(this);
	}
	/** True for every command `fallback` made. It reads a private field. */
	get genuine() {
		return this.#made;
	}
};
/** The only source of a fallback: a stream that has received nothing. */
const fallback = (stream) => new FallbackRecord(stream.id);
/** The release of a version, or nothing when it does not begin with one (`websocket.ts:1100-1105`). */
const releaseOf = (version) => {
	const match = /^(?:surrealdb-)?v?(\d+)\.(\d+)(?:\.(\d+))?/.exec(version.trim());
	return match === null ? void 0 : [
		Number(match[1]),
		Number(match[2]),
		Number(match[3] ?? 0)
	];
};
/**
* Whether a version is known to come before streaming (`websocket.ts:1074-1098`). A prerelease
* is compared by the release it leads to.
*/
const predatesStreaming = (version) => {
	const have = releaseOf(version);
	if (have === void 0) return false;
	for (let at = 0; at < 3; at++) {
		const a = have[at] ?? 0;
		const b = STREAMING_SINCE[at] ?? 0;
		if (a !== b) return a < b;
	}
	return false;
};
/** The statement a frame names, or nothing when it is not one (`query-stream.ts:385-400`). */
const indexOf = (value) => {
	const index = typeof value === "number" || typeof value === "bigint" ? Number(value) : NaN;
	return Number.isSafeInteger(index) && index >= 0 ? index : void 0;
};
const textOf = (value) => typeof value === "string" ? value : void 0;
/** Makes the streams of one socket. */
const openStreams = ({ generation, values }) => {
	const streams = /* @__PURE__ */ new Map();
	let streaming = true;
	let ended = false;
	const ignored = (why) => ({
		accepted: false,
		ignored: why
	});
	const accepted$1 = (commands) => ({
		accepted: true,
		commands
	});
	const nextBatch = (stream, index) => {
		const batch = stream.batches.get(index) ?? 0;
		stream.batches.set(index, batch + 1);
		return batch;
	};
	const fail = (id, failure) => ({
		kind: "stream-fail",
		id,
		failure
	});
	const broken = (id, cause) => fail(id, {
		kind: "protocol",
		sent: true,
		reason: "broken-stream",
		cause
	});
	const failureOf$1 = (error) => error.source === "server" ? {
		kind: "server",
		sent: true,
		error
	} : {
		kind: "protocol",
		sent: true,
		reason: error.reason,
		cause: error.cause
	};
	/**
	* A stream refused before its first frame (`websocket.ts:473-510`). Only the server's refusal
	* leaves the query unrun and the socket whole, so only it is asked for again. When the refusal
	* is that this server cannot stream, no query is streamed on the socket again. A caller who
	* asked for a stream is told of any other refusal instead of being given a buffered answer.
	*/
	const refusedBeforeFrame = (stream, error) => {
		if (error.source !== "server") return fail(stream.id, failureOf$1(error));
		const cannotStream = error.code === METHOD_NOT_FOUND || error.code === METHOD_NOT_ALLOWED && error.kind === "NotAllowed" && error.details?.kind === "Method" && error.details.details.name === STREAM_METHOD;
		if (cannotStream) streaming = false;
		if (stream.requested && !cannotStream) return fail(stream.id, {
			kind: "server",
			sent: true,
			error
		});
		return fallback(stream);
	};
	/**
	* One frame of a running stream (`query-stream.ts:173-358`). Returns the commands, and whether
	* the stream ended.
	*/
	const onFrame = (stream, frame$1, out) => {
		const id = stream.id;
		const kind = frame$1.stream;
		if (kind === "rows" || kind === "value" || kind === "finished") {
			const index = indexOf(frame$1.index);
			if (index === void 0) {
				out.push(fail(id, {
					kind: "protocol",
					sent: true,
					reason: "unexpected-answer",
					cause: frame$1.index
				}));
				return true;
			}
			if (stream.finished.has(index)) return false;
			if (kind === "rows") {
				stream.unfinished.add(index);
				out.push({
					kind: "chunk",
					id,
					chunk: {
						kind: "rows",
						statement: index,
						batch: nextBatch(stream, index),
						rows: Array.isArray(frame$1.values) ? frame$1.values : [],
						traces: frame$1.trace === void 0 ? [] : [frame$1.trace]
					}
				});
				return false;
			}
			if (kind === "value") {
				stream.unfinished.add(index);
				stream.singles.set(index, frame$1.value);
				if (frame$1.trace !== void 0) stream.valueTraces.set(index, frame$1.trace);
				return false;
			}
			const sentValue = stream.singles.has(index);
			const value = stream.singles.get(index);
			const valueTrace = stream.valueTraces.get(index);
			stream.unfinished.delete(index);
			stream.singles.delete(index);
			stream.valueTraces.delete(index);
			stream.finished.add(index);
			const time = textOf(frame$1.time);
			if (frame$1.error !== void 0 && frame$1.error !== null) {
				const error = readFrameError(values, frame$1.error);
				if (error === void 0) {
					out.push(fail(id, {
						kind: "protocol",
						sent: true,
						reason: "unexpected-answer",
						cause: frame$1.error
					}));
					return true;
				}
				out.push({
					kind: "chunk",
					id,
					chunk: {
						kind: "failed",
						statement: index,
						batch: nextBatch(stream, index),
						time,
						error
					}
				});
				return false;
			}
			const single$1 = frame$1.single === true;
			if (single$1 && !sentValue) {
				out.push(broken(id, `statement ${index} finished as one value, and none was sent`));
				return true;
			}
			if (!single$1 && sentValue) {
				out.push(broken(id, `statement ${index} sent one value, and finished as a list`));
				return true;
			}
			const traces = [valueTrace, frame$1.trace].filter((trace) => trace !== void 0);
			const report = {
				time,
				type: textOf(frame$1.type),
				traces
			};
			out.push({
				kind: "chunk",
				id,
				chunk: single$1 ? {
					kind: "single",
					statement: index,
					batch: nextBatch(stream, index),
					value,
					...report
				} : {
					kind: "finished",
					statement: index,
					batch: nextBatch(stream, index),
					...report
				}
			});
			return false;
		}
		if (kind === "begin") {
			const version$1 = frame$1.version;
			if (typeof version$1 === "number" && Number.isInteger(version$1) && version$1 > QUERY_STREAM_VERSION) {
				out.push(broken(id, `the server streams revision ${version$1}, and this reader revision ${QUERY_STREAM_VERSION}`));
				return true;
			}
			return false;
		}
		if (kind === "end") {
			if (frame$1.error !== void 0 && frame$1.error !== null) {
				const error = readFrameError(values, frame$1.error);
				if (error === void 0) {
					out.push(fail(id, {
						kind: "protocol",
						sent: true,
						reason: "unexpected-answer",
						cause: frame$1.error
					}));
					return true;
				}
				const time = textOf(frame$1.time);
				for (const index of [...stream.unfinished].sort((a, b) => a - b)) out.push({
					kind: "chunk",
					id,
					chunk: {
						kind: "failed",
						statement: index,
						batch: nextBatch(stream, index),
						time,
						error
					}
				});
				stream.unfinished.clear();
				out.push(fail(id, {
					kind: "server",
					sent: true,
					error
				}));
				return true;
			}
			if (typeof frame$1.results === "number" && frame$1.results !== stream.finished.size) {
				out.push(broken(id, `the stream ended with ${frame$1.results} statements, and ${stream.finished.size} finished`));
				return true;
			}
			out.push({
				kind: "stream-end",
				id
			});
			return true;
		}
		return false;
	};
	const cancelOf = (id) => ({
		kind: "cancel",
		generation,
		request: {
			method: CANCEL_METHOD,
			params: [wireIdOf(id)]
		}
	});
	const open$4 = (id, requested) => {
		if (ended) return ignored("ended");
		if (streams.has(id)) return ignored("open");
		streams.set(id, {
			phase: "pending",
			id,
			requested
		});
		return accepted$1([]);
	};
	const receive = (id, payload, last) => {
		if (ended) return ignored("ended");
		const stream = streams.get(id);
		if (stream === void 0) return ignored("unknown-stream");
		const out = [];
		let done;
		switch (stream.phase) {
			case "left":
				done = last;
				break;
			case "pending":
				if (payload.kind === "refused") {
					out.push(refusedBeforeFrame(stream, payload.error));
					done = true;
					break;
				}
				{
					const running = {
						phase: "running",
						id,
						batches: /* @__PURE__ */ new Map(),
						singles: /* @__PURE__ */ new Map(),
						valueTraces: /* @__PURE__ */ new Map(),
						unfinished: /* @__PURE__ */ new Set(),
						finished: /* @__PURE__ */ new Set()
					};
					streams.set(id, running);
					done = onFrame(running, payload.frame, out);
				}
				break;
			case "running":
				if (payload.kind === "refused") {
					out.push(fail(id, failureOf$1(payload.error)));
					done = true;
					break;
				}
				done = onFrame(stream, payload.frame, out);
				break;
		}
		if (last && !done && stream.phase !== "left") {
			out.push(broken(id, "the last frame did not end the stream"));
			done = true;
		}
		if (last) streams.delete(id);
		else if (done) {
			streams.set(id, {
				phase: "left",
				id
			});
			out.push(cancelOf(id));
		}
		return accepted$1(out);
	};
	const leave = (id) => {
		if (ended) return ignored("ended");
		const stream = streams.get(id);
		if (stream === void 0 || stream.phase === "left") return ignored("unknown-stream");
		streams.set(id, {
			phase: "left",
			id
		});
		return accepted$1([cancelOf(id)]);
	};
	const end = (reason) => {
		if (ended) return ignored("ended");
		ended = true;
		const out = [];
		for (const stream of streams.values()) if (stream.phase !== "left") out.push(fail(stream.id, {
			kind: "terminated",
			sent: true,
			reason
		}));
		streams.clear();
		return accepted$1(out);
	};
	const choose = ({ requested, inTransaction, configured }) => !streaming || ended || !requested && (inTransaction || !configured) ? "buffered" : "stream";
	const version = (text$4) => {
		if (predatesStreaming(text$4)) streaming = false;
	};
	return {
		get streaming() {
			return streaming && !ended;
		},
		choose,
		version,
		open: open$4,
		receive,
		leave,
		end
	};
};
/**
* The bytes of one call's frame, made for one socket: what the driver hands to `send`, once, and
* reports with `send-attempted`. Only `next()` makes one, so a write cannot be made up, and a copy
* of one, made with a spread, is not one.
*/
var WriteRecord = class {
	#connection;
	#ticket;
	kind = "write";
	id;
	/** The socket these bytes may be sent on, and no other. */
	generation;
	bytes;
	/** The call is sent as `query_stream`, and its answer comes as frames. */
	streamed;
	constructor(connection$1, ticket, bytes, streamed) {
		this.#connection = connection$1;
		this.#ticket = ticket;
		this.id = ticket.id;
		this.generation = ticket.generation;
		this.bytes = bytes;
		this.streamed = streamed;
		Object.freeze(this);
	}
	/** The ticket of this write, when it was made by `connection`. It reads a private field. */
	ticketFor(connection$1) {
		return this.#connection === connection$1 ? this.#ticket : void 0;
	}
};
/**
* How many times a clean-up is sent, at most, while the server refuses it with a transaction
* conflict. A refused clean-up did nothing, so sending it again cannot do it twice; any other
* answer, and the last refusal, ends it (decision 21: bounded).
*/
const CLEANUP_ATTEMPTS = 3;
/** Whether an error the server sent is a transaction conflict: by its kind, never its message. */
const isConflict = (error) => error !== void 0 && error.source === "server" && error.kind === "Query" && error.details?.kind === "TransactionConflict";
/** Makes a connection in the `connecting` phase. Only `withConnection` calls it. */
const makeConnection = (options) => {
	const core = make$1();
	const config = options.heartbeat ?? defaultHeartbeat();
	/** The identity of this connection, which every write it makes holds. */
	const self = Object.freeze({});
	let socket;
	/** Routers of sockets that ended, kept until each of their readers has pulled its end. */
	const retired = /* @__PURE__ */ new Map();
	/** The user calls that may be streamed, until they are written or withdrawn. */
	const streamable = /* @__PURE__ */ new Map();
	/** The machine's own calls, which are never settled to the driver. */
	const own = /* @__PURE__ */ new Map();
	/** The request of each clean-up in flight, its socket, and how many times it was sent. */
	const cleanups = /* @__PURE__ */ new Map();
	/** The clean-up of each user call that has one, until it settles or is withdrawn. */
	const compensations = /* @__PURE__ */ new Map();
	const answered$1 = /* @__PURE__ */ new Map();
	/** The write offered last, until it is used or its call is withdrawn. */
	let pending;
	const ignored = (why) => Object.freeze({
		accepted: false,
		ignored: why
	});
	const accepted$1 = (commands) => Object.freeze({
		accepted: true,
		commands: Object.freeze(commands)
	});
	/** Why an input that names a socket is not for the open one. */
	const notOpen = () => {
		const phase = core.state.phase;
		return ignored(phase === "handshaking" || phase === "ready" ? "generation" : "phase");
	};
	const openSocket = (generation) => socket !== void 0 && socket.generation === generation ? socket : void 0;
	/** Registers a call of the machine's own on the open socket. */
	const registerOwn = (purpose, request, generation) => {
		const made = core.register("socket", request, generation);
		if (made.accepted) own.set(made.id, purpose);
	};
	/** Registers a clean-up on its socket, as the attempt-th time it is sent. */
	const registerCleanup = (request, generation, attempt$1$1 = 1) => {
		const made = core.register("socket", request, generation);
		if (!made.accepted) return;
		own.set(made.id, "compensate");
		cleanups.set(made.id, {
			request,
			generation,
			attempt: attempt$1$1
		});
	};
	/**
	* Whether a clean-up's answer is the server's refusal by a transaction conflict: as an error
	* of the call, or as the error of a statement of a query's answer.
	*/
	const refusedByConflict = (outcome) => {
		if (outcome.kind === "server-error") return isConflict(outcome.error);
		if (outcome.kind !== "result" || !Array.isArray(outcome.value)) return false;
		return outcome.value.some((statement$1) => isConflict(readQueryError(options.values, statement$1)));
	};
	/**
	* Ends what the open socket has, when the machine no longer has it: the live readers are told
	* after what they have buffered, the streams are dropped (their calls were settled by the
	* machine), and the heartbeat stops.
	*/
	const retireIfGone = (out) => {
		if (socket === void 0) return;
		const state = core.state;
		if ((state.phase === "handshaking" || state.phase === "ready") && state.generation === socket.generation) return;
		const ended = socket;
		socket = void 0;
		pending = void 0;
		answered$1.clear();
		ended.streams.end("disconnected");
		const told = ended.live.end();
		if (told.accepted) for (const ready of told.commands) out.push(Object.freeze({
			kind: "live-ready",
			generation: ended.generation,
			id: ready.id
		}));
		if (!ended.live.idle) retired.set(ended.generation, ended.live);
	};
	/** A settle of one of the machine's own calls: a ping's answer goes to the heartbeat. */
	const ownSettled = (command, purpose, at, out) => {
		own.delete(command.id);
		const cleanup = cleanups.get(command.id);
		cleanups.delete(command.id);
		if (cleanup !== void 0 && cleanup.attempt < CLEANUP_ATTEMPTS && openSocket(cleanup.generation) !== void 0 && refusedByConflict(command.outcome)) {
			registerCleanup(cleanup.request, cleanup.generation, cleanup.attempt + 1);
			return;
		}
		if (purpose !== "ping" || socket === void 0 || at === void 0) return;
		const outcome = command.outcome;
		if (outcome.kind !== "result" && outcome.kind !== "server-error") return;
		beat(socket.heartbeat.answered(command.id, outcome.kind === "result", at), out);
	};
	/** The commands of the machine, onto `out`, with its own calls taken out. */
	const fromCore = (commands, at, out) => {
		for (const command of commands) {
			if (command.kind === "close-socket") {
				out.push(command);
				continue;
			}
			streamable.delete(command.id);
			const owed = compensations.get(command.id);
			compensations.delete(command.id);
			if (owed !== void 0 && command.outcome.kind === "result" && socket !== void 0) answered$1.set(command.id, {
				generation: socket.generation,
				undo: owed(command.outcome.value)
			});
			const purpose = own.get(command.id);
			if (purpose !== void 0) {
				ownSettled(command, purpose, at, out);
				continue;
			}
			if (command.passed?.step === "version" && command.outcome.kind === "result" && typeof command.outcome.value === "string") socket?.streams.version(command.outcome.value);
			out.push(command);
		}
		retireIfGone(out);
	};
	/** Steps the machine, and gives its answer as the connection's. */
	const stepCore = (input, at, out = []) => {
		const step$1 = core.step(input);
		if (!step$1.accepted) return ignored(step$1.ignored);
		fromCore(step$1.commands, at, out);
		return accepted$1(out);
	};
	/**
	* The open socket ends because the machine says so: a ping had no answer in time, or the
	* server failed one. The driver is told to close it first, then every call of it is ended.
	*/
	const kill$1 = (reason, out) => {
		if (socket === void 0) return;
		const generation = socket.generation;
		out.push(Object.freeze({
			kind: "close-socket",
			generation,
			reason
		}));
		const step$1 = core.step({
			kind: "socket-closed",
			generation
		});
		if (step$1.accepted) fromCore(step$1.commands, void 0, out);
	};
	/** What the heartbeat asks for, onto `out`. */
	const beat = (step$1, out) => {
		if (!step$1.accepted) return;
		for (const command of step$1.commands) switch (command.kind) {
			case "ping":
				registerOwn("ping", PING, command.generation);
				break;
			case "wake-at":
				out.push(Object.freeze({
					kind: "wake-at",
					at: command.at
				}));
				break;
			case "close-socket":
				kill$1(command.reason, out);
				return;
		}
	};
	/** Ends a streamed call in the machine with what its stream came to. */
	const endStream = (generation, id, reply, out) => {
		const step$1 = core.step({
			kind: "reply",
			generation,
			id,
			reply
		});
		if (step$1.accepted) fromCore(step$1.commands, void 0, out);
	};
	/** The commands of the streams, onto `out`. */
	const fromStreams = (open$4, commands, payload, out) => {
		for (const command of commands) switch (command.kind) {
			case "chunk":
				out.push(Object.freeze({
					kind: "chunk",
					id: command.id,
					chunk: command.chunk
				}));
				break;
			case "stream-end":
				endStream(open$4.generation, command.id, {
					ok: true,
					value: void 0
				}, out);
				break;
			case "stream-fail": {
				const failure = command.failure;
				if (failure.kind === "terminated") break;
				const error = failure.kind === "server" ? failure.error : {
					source: "protocol",
					reason: failure.reason,
					cause: failure.cause
				};
				endStream(open$4.generation, command.id, {
					ok: false,
					error
				}, out);
				break;
			}
			case "fallback":
				out.push(command);
				if (payload?.kind === "refused") endStream(open$4.generation, command.id, {
					ok: false,
					error: payload.error
				}, out);
				break;
			case "cancel":
				registerOwn("cancel", command.request, command.generation);
				break;
		}
	};
	const onFrame = (input) => {
		const open$4 = openSocket(input.generation);
		if (open$4 === void 0) return notOpen();
		const received = open$4.wire.read(input.data);
		const out = [];
		switch (received.kind) {
			case "reply": {
				const owed = open$4.late.get(received.id);
				if (owed !== void 0) {
					open$4.late.delete(received.id);
					const undo = received.answer.ok ? owed(received.answer.value) : void 0;
					if (undo !== void 0) registerCleanup(undo, open$4.generation);
					return accepted$1(out);
				}
				return stepCore({
					kind: "reply",
					generation: open$4.generation,
					id: received.id,
					reply: received.answer
				}, input.at, out);
			}
			case "stream": {
				const step$1 = open$4.streams.receive(received.id, received.payload, received.last);
				if (!step$1.accepted) return ignored("unknown-call");
				fromStreams(open$4, step$1.commands, received.payload, out);
				return accepted$1(out);
			}
			case "live": return accepted$1(delivered(open$4, received.notification));
			case "unknown-call": return ignored("unknown-call");
			case "fault":
				out.push(Object.freeze({
					kind: "frame-fault",
					generation: open$4.generation,
					fault: received.fault
				}));
				return accepted$1(out);
		}
	};
	const delivered = (open$4, notification) => {
		const step$1 = open$4.live.deliver(notification);
		const out = [];
		if (step$1.accepted) for (const ready of step$1.commands) out.push(Object.freeze({
			kind: "live-ready",
			generation: open$4.generation,
			id: ready.id
		}));
		return out;
	};
	const onAttempt = (input) => {
		const ticket = input.write instanceof WriteRecord ? input.write.ticketFor(self) : void 0;
		if (ticket === void 0 || pending !== input.write) return ignored("ticket");
		const open$4 = socket;
		const step$1 = core.step({
			kind: "send-attempted",
			ticket,
			threw: input.threw
		});
		if (!step$1.accepted) return ignored(step$1.ignored);
		pending = void 0;
		const out = [];
		const choice = streamable.get(ticket.id);
		streamable.delete(ticket.id);
		if (!input.threw && open$4 !== void 0) {
			if (input.write.streamed) open$4.streams.open(ticket.id, choice?.requested ?? false);
			if (own.get(ticket.id) === "ping") beat(open$4.heartbeat.sent(ticket.id, input.at), out);
		}
		fromCore(step$1.commands, input.at, out);
		return accepted$1(out);
	};
	const onOpened = (input) => {
		const step$1 = core.step({ kind: "socket-opened" });
		if (!step$1.accepted) return ignored(step$1.ignored);
		const state = core.state;
		if (state.phase !== "handshaking") return accepted$1([]);
		const generation = state.generation;
		const started = openHeartbeat({
			generation,
			config,
			now: input.at
		});
		socket = {
			generation,
			wire: openWire({
				dialect: dialectOf(options.codecs, input.protocol),
				values: options.values
			}),
			streams: openStreams({
				generation,
				values: options.values
			}),
			live: openLive(options.staging === void 0 ? {} : { staging: options.staging }),
			heartbeat: started.heartbeat,
			late: /* @__PURE__ */ new Map()
		};
		const out = [];
		beat({
			accepted: true,
			commands: started.commands
		}, out);
		return accepted$1(out);
	};
	const routerOf = (generation) => openSocket(generation)?.live ?? retired.get(generation);
	const step = (input) => {
		switch (input.kind) {
			case "socket-opened": return onOpened(input);
			case "send-attempted": return onAttempt(input);
			case "frame": return onFrame(input);
			case "handshake-done": return stepCore(input, void 0);
			case "socket-closed": return stepCore(input, void 0);
			case "shutdown":
				streamable.clear();
				compensations.clear();
				answered$1.clear();
				cleanups.clear();
				return stepCore(input, void 0);
			case "tick": {
				if (socket === void 0) return ignored("phase");
				const out = [];
				beat(socket.heartbeat.tick(input.at), out);
				return accepted$1(out);
			}
			case "alive": {
				const open$4 = openSocket(input.generation);
				if (open$4 === void 0) return notOpen();
				const out = [];
				beat(open$4.heartbeat.alive(input.at), out);
				return accepted$1(out);
			}
			case "live-subscribe": {
				const open$4 = openSocket(input.generation);
				if (open$4 === void 0) return notOpen();
				const subscribed = open$4.live.subscribe(input.id, input.policy);
				if (!subscribed.accepted) return liveIgnored(subscribed.ignored);
				return accepted$1(subscribed.commands.map((ready) => Object.freeze({
					kind: "live-ready",
					generation: open$4.generation,
					id: ready.id
				})));
			}
			case "live-leave": {
				if (core.state.phase === "closed") return ignored("phase");
				const router = routerOf(input.generation);
				if (router === void 0) return ignored("generation");
				const left = router.leave(input.id);
				if (!left.accepted) return liveIgnored(left.ignored);
				if (router.idle) retired.delete(input.generation);
				return accepted$1([]);
			}
		}
	};
	const liveIgnored = (why) => ignored(why === "left" || why === "over" ? "unknown-reader" : why);
	/** The write of the call the machine offers, made once for its socket. */
	const next = () => {
		for (;;) {
			const ticket = core.next();
			if (ticket === void 0) return void 0;
			const open$4 = openSocket(ticket.generation);
			if (open$4 === void 0) return void 0;
			if (pending !== void 0 && pending.id === ticket.id) {
				if (pending.ticketFor(self) !== ticket) pending = new WriteRecord(self, ticket, pending.bytes, pending.streamed);
				return pending;
			}
			const choice = ticket.origin === "user" ? streamable.get(ticket.id) : void 0;
			const streamed = choice !== void 0 && open$4.streams.choose(choice) === "stream";
			const request = streamed ? {
				...ticket.request,
				method: STREAM_METHOD
			} : ticket.request;
			const framed = open$4.wire.frame(ticket.id, request, streamed ? "frames" : "reply");
			if (framed.ok) {
				pending = new WriteRecord(self, ticket, framed.bytes, streamed);
				return pending;
			}
			const withdrawn = core.cancel(ticket.id);
			streamable.delete(ticket.id);
			compensations.delete(ticket.id);
			if (own.delete(ticket.id)) continue;
			if (withdrawn.was !== "waiting") continue;
			return Object.freeze({
				kind: "unwritable",
				id: ticket.id,
				sent: false,
				cause: framed.reason === "encode" ? framed.cause : framed.reason
			});
		}
	};
	function register$1(...call) {
		if (call[0] === "internal") return core.register("internal", call[1], call[2], call[3]);
		const made = core.register("user", call[1]);
		const choice = call[2]?.stream;
		if (made.accepted && choice !== void 0) streamable.set(made.id, choice);
		const compensate = call[2]?.compensate;
		if (made.accepted && compensate !== void 0) compensations.set(made.id, compensate);
		return made;
	}
	const cancel = (id, unread) => {
		const answer = core.cancel(id);
		streamable.delete(id);
		const compensate = compensations.get(id);
		compensations.delete(id);
		const made = answered$1.get(id);
		answered$1.delete(id);
		if (pending?.id === id) pending = void 0;
		if (answer.was === "settled") {
			if (unread === "unread" && made?.undo !== void 0 && openSocket(made.generation) !== void 0) registerCleanup(made.undo, made.generation);
			return answer;
		}
		const open$4 = socket;
		if (open$4 === void 0) return answer;
		if (answer.was === "written" && answer.generation === open$4.generation) {
			const left = open$4.streams.leave(id);
			if (left.accepted) {
				for (const command of left.commands) if (command.kind === "cancel") registerOwn("cancel", command.request, command.generation);
				return answer;
			}
			if (compensate !== void 0) {
				open$4.late.set(id, compensate);
				return answer;
			}
		}
		open$4.wire.forget(id);
		return answer;
	};
	const pull = (generation, id) => {
		const router = routerOf(generation);
		if (router === void 0) return Object.freeze({ kind: "unknown" });
		const pulled = router.pull(id);
		if (router.idle) retired.delete(generation);
		return pulled;
	};
	return {
		get state() {
			return core.state;
		},
		get format() {
			return socket?.wire.format;
		},
		register: register$1,
		cancel,
		next,
		pull,
		step
	};
};
/**
* Runs `use` with a new connection: the machine of one WebSocket connection as a whole, which
* frames, reads, routes and keeps the heartbeat in its one `step`. Its owner is a type parameter
* of `use`, as with `withMachine`.
*/
const withConnection = (options, use) => use(makeConnection(options));

//#endregion
//#region src/internal/server-report.ts
/** The connection has already bounded the chain and decoded each detail. */
const causeOf = (report) => report === void 0 ? void 0 : Object.freeze({
	kind: report.sentKind,
	message: report.message,
	details: report.details,
	cause: causeOf(report.cause)
});
/**
* The server's error, as the connection's wire read it into one of the ten kinds with its
* detail, as a tagged error. Nothing is read again: the report already holds what the frame
* said. A failed statement of a query names its index.
*/
const fromReport = (report, source = {}) => {
	const { code, message } = report;
	const statement$1 = source.statement;
	const cause = causeOf(report.cause);
	const base = cause === void 0 ? {
		code,
		message,
		statement: statement$1
	} : {
		code,
		message,
		statement: statement$1,
		cause
	};
	switch (report.kind) {
		case "Validation": return new SurrealValidationError({
			...base,
			details: report.details
		});
		case "Configuration": return new SurrealConfigurationError({
			...base,
			details: report.details
		});
		case "Thrown": return new SurrealThrownError({
			...base,
			details: report.details
		});
		case "Query": return new SurrealQueryError({
			...base,
			details: report.details
		});
		case "Serialization": return new SurrealSerializationError({
			...base,
			details: report.details
		});
		case "NotAllowed": return new SurrealNotAllowedError({
			...base,
			details: report.details
		});
		case "NotFound": return new SurrealNotFoundError({
			...base,
			details: report.details
		});
		case "AlreadyExists": return new SurrealAlreadyExistsError({
			...base,
			details: report.details
		});
		case "Connection": return new SurrealServerConnectionError({
			...base,
			details: report.details
		});
		case "Internal": return new SurrealServerInternalError({
			...base,
			kind: report.sentKind,
			details: report.details
		});
	}
};
/** What a call's error read from its frame is: the server's error, or a frame that was not one. */
const failureOf = (error) => error.source === "server" ? fromReport(error) : new SurrealProtocolError({
	reason: error.reason,
	cause: error.cause
});

//#endregion
//#region src/internal/calls.ts
const makeCalls = () => {
	const holding = /* @__PURE__ */ new Map();
	const early = /* @__PURE__ */ new Map();
	const checks = /* @__PURE__ */ new Map();
	const deliver = (held, ending) => {
		held.ending = ending;
		Deferred.doneUnsafe(held.done, Exit.succeed(ending));
	};
	const end = (id, ending) => {
		checks.delete(id);
		const held = holding.get(id);
		if (held === void 0) early.set(id, ending);
		else {
			holding.delete(id);
			deliver(held, ending);
		}
		return void 0;
	};
	function admit$1(register$1, recheck) {
		const registration = register$1((id) => {
			if (recheck !== void 0) checks.set(id, recheck);
		});
		if (!registration.accepted) return "outcome" in registration ? {
			accepted: false,
			outcome: registration.outcome
		} : "refused";
		const held = {
			id: registration.id,
			done: Deferred.makeUnsafe(),
			ending: void 0
		};
		const already = early.get(held.id);
		if (already === void 0) holding.set(held.id, held);
		else {
			early.delete(held.id);
			deliver(held, already);
		}
		return held;
	}
	return {
		settle: (command) => end(command.id, {
			kind: "outcome",
			outcome: command.outcome,
			passed: command.passed
		}),
		refuse: (id, why) => end(id, {
			kind: "refused",
			why
		}),
		mayWrite: (id) => {
			const check = checks.get(id);
			return check === void 0 || check();
		},
		admit: admit$1,
		withdraw: (held, cancel) => {
			holding.delete(held.id);
			early.delete(held.id);
			checks.delete(held.id);
			return cancel(held.id);
		}
	};
};
/** A user call waits for the next socket instead, so the connection never ends one `disconnected`. */
const userUnavailable = (reason) => reason === "disconnected" ? Effect.die("the connection ended a user call as unavailable for `disconnected`") : Effect.fail(new SurrealConnectionUnavailableError({ reason }));
/** A call of the handshake whose socket ended before it was sent fails the dial. */
const handshakeUnavailable = (reason) => reason === "disconnected" ? Effect.fail(new SurrealConnectError({
	attempts: 1,
	cause: "the socket ended before the handshake's call was sent"
})) : Effect.fail(new SurrealConnectionUnavailableError({ reason }));
/** A call that carries no check: a withheld ending is a defect of the transport. */
const neverWithheld = (reason) => Effect.die(`a call that carries no check was withheld: ${reason}`);
/** The error or the value an ending stands for. */
const fromEnding = (method, ending, unavailable$1, onWithheld) => {
	if (ending.kind === "outcome") return fromOutcome(method, ending.outcome, unavailable$1);
	const why = ending.why;
	return why.kind === "unencodable" ? encodeFailure(why.cause) : onWithheld(why.reason);
};
const encodeFailure = (cause) => Effect.fail(new SurrealEncodeError({
	path: "",
	cause
}));
/** The error or the value an outcome stands for. */
const fromOutcome = (method, outcome, unavailable$1) => {
	switch (outcome.kind) {
		case "result": return Effect.succeed(outcome.value);
		case "server-error": return Effect.fail(failureOf(outcome.error));
		case "terminated": return Effect.fail(new SurrealCallTerminatedError({
			method,
			reason: outcome.reason
		}));
		case "unavailable": return unavailable$1(outcome.reason);
	}
};
/** A registration the connection refused: its outcome says it was never sent. */
const refusedWith = (refusal$2, unavailable$1) => unavailable$1(refusal$2.outcome.reason);
/** Whether a held call's ending says it reached the socket. */
const wasSent = (held) => held?.ending?.kind === "outcome" && held.ending.outcome.sent;
/**
* Whether a call that timed out had been sent, from what the connection said when it was
* withdrawn. `undefined` is a call that was never registered.
*/
const timedOut = (withdrawn, held) => {
	if (withdrawn === void 0) return new SurrealTimeoutError({ sent: false });
	switch (withdrawn.was) {
		case "waiting": return new SurrealTimeoutError({ sent: false });
		case "written": return new SurrealTimeoutError({ sent: true });
		case "settled": return wasSent(held) ? new SurrealTimeoutError({ sent: true }) : new SurrealTimeoutError({ sent: false });
	}
};
/**
* How a call that was registered ended, for what it did to its session: from its ending when it
* had one, and otherwise from what the connection said when it was withdrawn.
*/
const deliveredOf = (ending, withdrawn) => {
	if (ending === void 0) return withdrawn.was === "written" ? { kind: "unknown" } : { kind: "refused" };
	if (ending.kind === "refused") return { kind: "refused" };
	switch (ending.outcome.kind) {
		case "result": return {
			kind: "answered",
			value: ending.outcome.value
		};
		case "terminated": return { kind: "unknown" };
		case "server-error":
		case "unavailable": return { kind: "refused" };
	}
};
/**
* One user call: registered, waited for, and withdrawn when the wait ends. With a timeout, the
* timeout covers all of it. `observe` is told how a registered call ended, in the turn it is
* withdrawn: answered, refused, or written with its outcome unknown. A call with a `recheck` is
* withheld, unsent, when the check fails as it is about to be written, and fails with its error.
*/
const userCall = (section, calls, request, config = {}) => Effect.suspend(() => {
	let withdrawn;
	let held;
	let refusedBy$1;
	const recheck = config.recheck;
	const mayWrite = recheck === void 0 ? void 0 : () => {
		refusedBy$1 = recheck();
		return refusedBy$1 === void 0;
	};
	const onWithheld = (reason) => refusedBy$1 === void 0 ? Effect.die(`a call was withheld (${reason}) though its check let it go`) : Effect.fail(refusedBy$1);
	const call = Effect.acquireUseRelease(Effect.sync(() => calls.admit((registered) => section.register("user", request, config.options, registered), mayWrite)), (admitted$1) => {
		if (!("id" in admitted$1)) return refusedWith(admitted$1, userUnavailable);
		held = admitted$1;
		return Effect.flatMap(Deferred.await(admitted$1.done), (ending) => fromEnding(request.method, ending, userUnavailable, onWithheld));
	}, (admitted$1, exit) => Effect.sync(() => {
		if (!("id" in admitted$1)) return;
		const ending = admitted$1.ending;
		const unread = Exit.isSuccess(exit) ? void 0 : "unread";
		const answer = calls.withdraw(admitted$1, (id) => section.cancel(id, unread));
		withdrawn = answer;
		config.observe?.(deliveredOf(ending, answer));
	}));
	const timeout = config.timeout;
	return timeout === void 0 ? call : Effect.timeoutOrElse(call, {
		duration: timeout,
		orElse: () => Effect.fail(timedOut(withdrawn, held))
	});
});
/**
* Waits for a held user call to end, and fails as its ending says. A streamed query's reader uses
* it to learn how its call ended: `onWithheld` says what a call withheld unsent fails with.
*/
const awaitEnding = (held, method, onWithheld) => Effect.flatMap(Deferred.await(held.done), (ending) => fromEnding(method, ending, userUnavailable, onWithheld));
/** What a user call that the connection would not take fails with: it was never sent. */
const refusal = (refused$2) => refusedWith(refused$2, userUnavailable);
/**
* One call of one step of the handshake of the socket of `generation`. It is queued on that
* socket at once or refused, and never waits for another socket: a refusal means the socket's
* handshake is over, and fails the dial. A timeout of a call that was never written fails the
* dial; one of a call that was written is reported as sent.
*/
const handshakeCall = (section, calls, generation, step, request, timeout) => Effect.suspend(() => {
	let withdrawn;
	let held;
	const call = Effect.acquireUseRelease(Effect.sync(() => calls.admit(() => section.register("internal", request, generation, step))), (admitted$1) => {
		if (admitted$1 === "refused") return Effect.fail(new SurrealConnectError({
			attempts: 1,
			cause: "the socket's handshake is over"
		}));
		if (!("id" in admitted$1)) return refusedWith(admitted$1, handshakeUnavailable);
		held = admitted$1;
		return Effect.flatMap(Deferred.await(admitted$1.done), (ending) => Effect.map(fromEnding(request.method, ending, handshakeUnavailable, neverWithheld), (value) => ({
			value,
			passed: ending.kind === "outcome" ? ending.passed : void 0
		})));
	}, (admitted$1) => Effect.sync(() => {
		if (admitted$1 !== "refused" && "id" in admitted$1) withdrawn = calls.withdraw(admitted$1, section.cancel);
	}));
	return timeout === void 0 ? call : Effect.timeoutOrElse(call, {
		duration: timeout,
		orElse: () => timedOut(withdrawn, held).sent ? Effect.fail(new SurrealTimeoutError({ sent: true })) : Effect.fail(new SurrealConnectError({
			attempts: 1,
			cause: "handshake timed out"
		}))
	});
});

//#endregion
//#region src/internal/protocols.ts
const initialLadder = Object.freeze({
	shapedUnavailable: false,
	cborOnly: false
});
const shapedAlone = Object.freeze(["shaped"]);
const cborAlone = Object.freeze(["cbor"]);
const cborLadder = Object.freeze(["cbor.2", "cbor"]);
/** True when two offers name the same subprotocols in the same order. */
const same = (left, right) => left.length === right.length && left.every((protocol, at) => protocol === right[at]);
/**
* The offers of one connection attempt, in the order they are tried, each until one opens.
*
* - `shaped` alone, when there is a codec for it and no earlier handshake refused it
*   (`websocket.ts:171-174`);
* - then `cbor.2, cbor` when there is a `cbor.2` codec, or `cbor` (`websocket.ts:183-188`);
* - then `cbor` alone, when the one before offered more than one (`websocket.ts:194-197`).
*/
const offers = (formats, ladder) => {
	const tried = [];
	if (formats.shaped && !ladder.shapedUnavailable) tried.push(shapedAlone);
	const cbor$2 = ladder.cborOnly || !formats.cbor2 ? cborAlone : cborLadder;
	tried.push(cbor$2);
	if (cbor$2.length > 1) tried.push(cborAlone);
	return tried;
};
/**
* What an attempt teaches the ladder. `opened` is the offer that opened, or `undefined` when none
* did. As in 2.2.2, an attempt in which `shaped` was offered and nothing opened marks `shaped`
* unavailable even when the reason was that the server was down (`websocket.ts:178-180`), and
* `cbor` alone is kept to once it opened after the ladder failed (`websocket.ts:196`).
*/
const learn = (formats, ladder, opened) => {
	const triedShaped = formats.shaped && !ladder.shapedUnavailable;
	const shapedOpened = opened !== void 0 && same(opened, shapedAlone);
	const shapedUnavailable = ladder.shapedUnavailable || triedShaped && !shapedOpened;
	const fellBack = opened !== void 0 && same(opened, cborAlone) && formats.cbor2 && !ladder.cborOnly;
	const cborOnly = ladder.cborOnly || fellBack;
	return shapedUnavailable === ladder.shapedUnavailable && cborOnly === ladder.cborOnly ? ladder : Object.freeze({
		shapedUnavailable,
		cborOnly
	});
};
/**
* The subprotocol a socket settled on, read from what the implementation reports. Only one that
* was offered counts. Anything else, the empty string among them, which an implementation reports
* when the server named none, is read as plain `cbor`, as 2.2.2 reads it (`cbor-format.ts:88-93`).
*/
const settled = (offer$1, reported) => {
	for (const protocol of offer$1) if (protocol === reported) return protocol;
	return "cbor";
};

//#endregion
//#region src/internal/section.ts
/**
* Makes the section of one connection. The connection is reached through nothing else. `now` is
* the time a send attempt is reported at: the transport reads it from Effect's clock.
*/
const make = (connection$1, sink, now) => {
	const queue = [];
	let applying = false;
	const stepNow = (input) => {
		const step = connection$1.step(input);
		if (!step.accepted) {
			sink.ignored(input, step.ignored);
			return;
		}
		for (const command of step.commands) sink.command(command);
	};
	/** Hands one write to its socket and reports what happened, in the same turn. */
	const sendOne$1 = (write$2) => {
		const sent = sink.send(write$2);
		switch (sent.kind) {
			case "returned":
			case "threw":
				stepNow({
					kind: "send-attempted",
					write: write$2,
					threw: sent.kind === "threw",
					at: now()
				});
				return;
			case "withheld":
				connection$1.cancel(write$2.id);
				sink.refused(write$2.id, {
					kind: "withheld",
					reason: sent.reason
				});
				return;
			case "no-socket":
				stepNow({
					kind: "socket-closed",
					generation: write$2.generation
				});
				return;
		}
	};
	/**
	* Applies queued inputs until none is left, then sends what is due, one write at a time. An
	* input queued while a write was sent runs before the next write is taken. Only the
	* outermost entry drains.
	*/
	const drain = () => {
		if (applying) return;
		applying = true;
		try {
			for (;;) {
				const input = queue.shift();
				if (input !== void 0) {
					stepNow(input);
					continue;
				}
				const next = connection$1.next();
				if (next === void 0) break;
				if (next.kind === "unwritable") {
					sink.refused(next.id, {
						kind: "unencodable",
						cause: next.cause
					});
					continue;
				}
				sendOne$1(next);
			}
		} finally {
			applying = false;
		}
	};
	function register$1(...call) {
		if (call[0] === "internal") {
			const registration$1 = connection$1.register("internal", call[1], call[2], call[3]);
			if (registration$1.accepted) drain();
			return registration$1;
		}
		const registration = connection$1.register("user", call[1], call[2]);
		if (registration.accepted) {
			call[3]?.(registration.id);
			drain();
		}
		return registration;
	}
	return {
		state: () => connection$1.state,
		input: (input) => {
			const entered = applying ? "queued" : "applied";
			queue.push(input);
			drain();
			return entered;
		},
		register: register$1,
		cancel: (id, unread) => {
			const cancelled = connection$1.cancel(id, unread);
			drain();
			return cancelled;
		},
		pull: (generation, id) => connection$1.pull(generation, id)
	};
};

//#endregion
//#region src/internal/socket.ts
/** The global `WebSocket`, as 2.2.2 uses it when no implementation is given. */
const globalDial = (url, offer$1) => new WebSocket(url, [...offer$1]);
/** The ready states of the WebSocket standard that can still be closed. */
const CONNECTING = 0;
const OPEN = 1;
/**
* Asks the socket to close, and never waits for it. A socket that is closing or closed already is
* left alone, and an implementation that throws from `close` is ignored: the socket is let go of
* either way.
*/
const closeQuietly = (socket) => {
	if (socket.readyState !== CONNECTING && socket.readyState !== OPEN) return void 0;
	try {
		socket.close();
	} catch {}
	return void 0;
};
/** Reads a message's data as bytes, as 2.2.2 reads it (`websocket.ts:949-959`). */
const frameOf = (data) => data instanceof Uint8Array ? {
	kind: "bytes",
	bytes: data
} : data instanceof ArrayBuffer ? {
	kind: "bytes",
	bytes: new Uint8Array(data)
} : {
	kind: "unreadable",
	data
};
const connectError = (cause) => new SurrealConnectError({
	attempts: 1,
	cause
});
/**
* Opens one socket that offers `offer`, in the scope of the caller, and waits until it opens.
*
* Fails with `SurrealConnectError` when the socket cannot be made, or when it errors or closes
* before it opens. Its `attempts` is 1: the supervisor counts attempts. Closing the scope at any
* point, while it waits to open included, removes every listener and closes the socket.
*/
const open$1 = (dial$1, url, offer$1) => Effect.gen(function* () {
	const raw$1 = yield* Effect.acquireRelease(Effect.try({
		try: () => dial$1(url, offer$1),
		catch: connectError
	}), (socket) => Effect.sync(() => closeQuietly(socket)));
	if (raw$1.binaryType !== "arraybuffer") raw$1.binaryType = "arraybuffer";
	const opened = Deferred.makeUnsafe();
	const ended = Deferred.makeUnsafe();
	let receiver;
	let endedWith;
	let onEnd;
	let onPing;
	const early = [];
	/** True until the socket has ended. A listener of an ended socket does nothing. */
	const live = () => !Deferred.isDoneUnsafe(ended);
	const end = (why) => {
		if (!Deferred.doneUnsafe(ended, Exit.succeed(why))) return void 0;
		endedWith = why;
		Deferred.doneUnsafe(opened, Exit.fail(connectError(why)));
		closeQuietly(raw$1);
		return onEnd?.(why);
	};
	/**
	* Adds one listener, and removes it when the scope closes. The release is registered with
	* the listener, so a listener is never left on the socket, whatever fails after it.
	*/
	const listen = (type, listener) => Effect.acquireRelease(Effect.sync(() => raw$1.addEventListener(type, listener)), () => Effect.sync(() => raw$1.removeEventListener(type, listener)));
	yield* listen("open", () => {
		if (!live()) return void 0;
		Deferred.doneUnsafe(opened, Exit.succeed(settled(offer$1, raw$1.protocol)));
		return void 0;
	});
	yield* listen("error", (event) => {
		if (!live()) return void 0;
		Deferred.doneUnsafe(opened, Exit.fail(connectError(event)));
		return end({ kind: "errored" });
	});
	yield* listen("close", (event) => {
		if (!live()) return void 0;
		return end({
			kind: "closed",
			code: typeof event.code === "number" ? event.code : void 0
		});
	});
	yield* listen("ping", () => {
		if (!live()) return void 0;
		return onPing?.(void 0);
	});
	yield* listen("message", (event) => {
		if (!live()) return void 0;
		const frame$1 = frameOf(event.data);
		if (receiver === void 0) early.push(frame$1);
		else receiver(frame$1);
		return void 0;
	});
	yield* Effect.addFinalizer(() => Effect.sync(() => end({ kind: "released" })));
	const protocol = yield* Deferred.await(opened);
	return {
		protocol,
		send: (frame$1) => {
			raw$1.send(exactBuffer(frame$1));
			return void 0;
		},
		receive: (handler) => {
			receiver = handler;
			while (early.length > 0 && live()) {
				const frame$1 = early.shift();
				if (frame$1 !== void 0) handler(frame$1);
			}
			early.length = 0;
			return void 0;
		},
		end,
		onPing: (handler) => {
			onPing = handler;
			return void 0;
		},
		onEnd: (handler) => {
			onEnd = handler;
			return endedWith === void 0 ? void 0 : handler(endedWith);
		},
		ended: Deferred.await(ended)
	};
});
/**
* One connection attempt: each offer of the ladder in turn, until a socket opens
* (`websocket.ts:168-198`). Each offer is tried in a scope of its own, forked from the caller's,
* which is closed as soon as that offer fails, so a socket that did not open is let go of before
* the next is made. The socket that opens stays in its scope, which the caller's scope owns.
*
* What the attempt teaches the ladder is kept whether or not a socket opened, so the next attempt
* does not offer `shaped` again after a handshake offering it failed. Fails with the error of the
* last offer tried.
*/
const dial = (make$3, url, formats, state) => Effect.gen(function* () {
	const parent = yield* Effect.scope;
	const ladder = state.ladder;
	let last = connectError("no subprotocol to offer");
	for (const offer$1 of offers(formats, ladder)) {
		const own = yield* Scope.fork(parent);
		const exit = yield* Effect.exit(Scope.provide(open$1(make$3, url, offer$1), own));
		if (Exit.isSuccess(exit)) {
			state.ladder = learn(formats, ladder, offer$1);
			return exit.value;
		}
		yield* Scope.close(own, exit);
		const failure = Exit.findErrorOption(exit);
		if (failure._tag === "None") return yield* Effect.failCause(exit.cause);
		last = failure.value;
	}
	state.ladder = learn(formats, ladder, void 0);
	return yield* Effect.fail(last);
});

//#endregion
//#region src/transport/WebSocket.ts
/** 2.2.2's longest wait between attempts, jitter included (`internal/reconnect.ts:18`). */
const RECONNECT_DELAY_MAX = 2e4;
/** 2.2.2's jitter: each wait is moved by up to a tenth either way (`internal/reconnect.ts:19`). */
const RECONNECT_JITTER = .1;
/**
* 2.2.2's reconnect schedule (`internal/reconnect.ts:12-20`, `internal/backoff.ts:9-19`): the
* wait before attempt n, counted from 1, is 1 s × 2ⁿ, moved by up to ±10 %, and then capped at
* twenty seconds, so the jitter never takes a wait past the cap. It never gives up.
*/
const defaultReconnect = Schedule.exponential(Duration$1.seconds(2), 2).pipe(Schedule.modifyDelay(({ duration: duration$1 }) => Effect.map(Random.nextBetween(1 - RECONNECT_JITTER, 1 + RECONNECT_JITTER), (factor) => Duration$1.millis(Math.min(Duration$1.toMillis(duration$1) * factor, RECONNECT_DELAY_MAX)))));
const defaultCodecs = {
	cbor: new CborCodec({}),
	cbor2: new CborCodec({ version: 2 })
};
/** Milliseconds of a length of time, or nothing when it is not one. */
const millisOf = (input) => Option.getOrUndefined(Option.map(Duration$1.fromInput(input), Duration$1.toMillis));
/**
* The connection's heartbeat from the options: 2.2.2's when none is given, and nothing when the
* options are not lengths of time the heartbeat can keep.
*/
const heartbeatOf = (options) => {
	if (options === void 0) return defaultHeartbeat();
	const interval = millisOf(options.interval);
	const timeout = millisOf(options.timeout);
	return interval === void 0 || timeout === void 0 ? void 0 : heartbeatConfig(interval, timeout);
};
/** A failure that is not retried: the server will not change its version on a retry. */
const isFatal = (error) => error._tag === "SurrealUnsupportedVersionError";
/** A positive whole number, or the default. */
const capacityOf = (value) => value !== void 0 && Number.isSafeInteger(value) && value > 0 ? value : DEFAULT_CAPACITY;
/** The chunk a reader is given, with a failed statement's error read into its tagged error. */
const chunkOf = (chunk) => chunk.kind === "failed" ? {
	kind: "failed",
	statement: chunk.statement,
	batch: chunk.batch,
	time: chunk.time,
	error: fromReport(chunk.error, { statement: chunk.statement })
} : chunk;
/**
* How a handshake call's failure is taken: the server's refusal, which says this way did not
* work, or `undefined` when the attempt itself failed. The switch is over every tag of the union,
* and the default states what falls through: a tag added to the union that is not a server's
* failure does not compile until it is placed.
*/
const refusalOf = (error) => {
	switch (error._tag) {
		case "SurrealConnectError":
		case "SurrealCallTerminatedError":
		case "SurrealConnectionUnavailableError":
		case "SurrealTimeoutError":
		case "SurrealEncodeError":
		case "SurrealProtocolError": return void 0;
		default: return error;
	}
};
/** How a socket the connection closed is ended, by the connection's reason. */
const endOf = (reason, sendFailure) => {
	switch (reason) {
		case "send-failed": return {
			kind: "send-failed",
			cause: sendFailure
		};
		case "pong-timeout": return { kind: "pong-missing" };
		case "ping-failed": return { kind: "ping-failed" };
		case "shutdown": return { kind: "released" };
	}
};
/**
* Opens the connection, and keeps it until the scope closes. It returns at once; calls wait for a
* connection that is ready. Closing the scope stops the supervisor and the socket first, then
* shuts the connection down: a written call fails with `SurrealCallTerminatedError`, a waiting
* one with `SurrealConnectionUnavailableError`, and a call made after it fails at once.
*/
const open = (url, options = {}) => Effect.suspend(() => {
	const heartbeat = heartbeatOf(options.heartbeat);
	return withConnection({
		codecs: options.codecs ?? defaultCodecs,
		values: sqon_exports,
		heartbeat: heartbeat ?? defaultHeartbeat()
	}, (made) => openWith(made, webSocketRpcOf(url), options, heartbeat !== void 0));
});
const openWith = (made, url, options, configured) => Effect.gen(function* () {
	const make$3 = options.dial ?? globalDial;
	const codecs = options.codecs ?? defaultCodecs;
	const formats = {
		cbor2: codecs.cbor2 !== void 0,
		shaped: codecs.shaped !== void 0
	};
	const schedule = options.reconnect ?? defaultReconnect;
	const checkVersion = options.checkVersion ?? true;
	const streamBuffer = capacityOf(options.streamBuffer);
	const renewal$1 = {
		margin: options.expiryMargin === void 0 ? EXPIRY_MARGIN : Duration$1.toMillis(options.expiryMargin) / 1e3,
		invalidate: options.invalidateOnExpiry === true
	};
	const clock = yield* Clock.Clock;
	const started0 = instantOf(clock.currentTimeMillisUnsafe());
	if (started0 === void 0) return yield* Effect.die("the clock is not at a finite time");
	let lastInstant = started0;
	const now = () => {
		lastInstant = instantOf(clock.currentTimeMillisUnsafe()) ?? lastInstant;
		return lastInstant;
	};
	const status = yield* SubscriptionRef.make("connecting");
	const restored = yield* PubSub.unbounded();
	const failed$1 = yield* PubSub.unbounded({ replay: 1 });
	const started = Deferred.makeUnsafe();
	/** Done when the connection is shut down: what ends a health check in flight. */
	const shut = Deferred.makeUnsafe();
	const ladder = { ladder: initialLadder };
	let inUse = codecs.cbor;
	const copy$1 = (value) => copyThrough(inUse)(value);
	const watched = yield* watchedLedger(copy$1);
	const ledger = watched.ledger;
	/**
	* What a handshake told the ledger and the client has not yet been told: each restore
	* call the server refused, which the ledger no longer restores, and the tokens a restore
	* was given. The ledger learns them at once, but a report is published only when a
	* handshake finishes; one lost later in the same handshake would lose them (B-R08). So
	* they are owed here, carried into the next report of their session, and let go of only
	* once that report is published.
	*/
	const owed = /* @__PURE__ */ new Map();
	const oweTo = (session$1) => {
		const found = owed.get(session$1);
		if (found !== void 0) return found;
		const made$1 = {
			dropped: [],
			tokens: void 0
		};
		owed.set(session$1, made$1);
		return made$1;
	};
	/** The time the connection asked to be woken at, one at a time. */
	const wakes = yield* Queue.make({
		capacity: 1,
		strategy: "sliding"
	});
	let current;
	let version;
	let closing = false;
	/** Why the last `send` threw, for the `close-socket` the connection answers it with. */
	let sendFailure;
	const calls = makeCalls();
	const liveReaders = /* @__PURE__ */ new Map();
	const streamReaders = /* @__PURE__ */ new Map();
	const socketOf = (generation) => current !== void 0 && current.generation === generation ? current : void 0;
	const endLiveReader = (reader$1, error) => {
		Queue.failCauseUnsafe(reader$1.queue, Cause.fail(error));
	};
	/** Moves what the connection holds for `id` into its readers' queues, in this turn. */
	const drainLive = (generation, id) => {
		const entry$2 = liveReaders.get(id);
		if (entry$2 === void 0 || entry$2.generation !== generation) return;
		for (;;) {
			const pull = section.pull(generation, id);
			if (pull.kind === "unknown") return;
			if (pull.dropped > 0) for (const reader$1 of entry$2.readers) {
				if (reader$1.strategy !== "fail") continue;
				entry$2.readers.delete(reader$1);
				endLiveReader(reader$1, new SurrealLiveClosedError({
					reason: "overflow",
					cause: pull.dropped
				}));
			}
			if (pull.kind === "empty") return;
			if (pull.kind === "end") {
				liveReaders.delete(id);
				const error = new SurrealLiveClosedError({
					reason: pull.reason,
					cause: void 0
				});
				for (const reader$1 of entry$2.readers) endLiveReader(reader$1, error);
				return;
			}
			for (const event of pull.events) {
				const notification = {
					action: event.action,
					record: event.record,
					value: event.value
				};
				for (const reader$1 of entry$2.readers) {
					if (Queue.offerUnsafe(reader$1.queue, notification)) continue;
					if (reader$1.strategy !== "fail") continue;
					entry$2.readers.delete(reader$1);
					endLiveReader(reader$1, new SurrealLiveClosedError({
						reason: "overflow",
						cause: void 0
					}));
				}
			}
		}
	};
	const notifications = (id, buffer) => Stream.unwrap(Effect.gen(function* () {
		const capacity = capacityOf(buffer?.capacity);
		const strategy = buffer?.strategy ?? "fail";
		const queue = yield* Queue.make({
			capacity,
			strategy: strategy === "fail" ? "suspend" : strategy
		});
		const reader$1 = {
			queue,
			strategy
		};
		yield* Effect.acquireRelease(Effect.sync(() => subscribe(id, reader$1, capacity)), (entry$2) => Effect.sync(() => unsubscribe(id, reader$1, entry$2)));
		return Stream.fromQueue(queue);
	}));
	/** Adds a reader to the query on the socket open now, or ends it when there is none. */
	const subscribe = (id, reader$1, capacity) => {
		const open$4 = current;
		if (open$4 === void 0) {
			endLiveReader(reader$1, new SurrealLiveClosedError({
				reason: "disconnected",
				cause: void 0
			}));
			return void 0;
		}
		const known = liveReaders.get(id);
		if (known !== void 0 && known.generation === open$4.generation) {
			known.readers.add(reader$1);
			return known;
		}
		const entry$2 = {
			generation: open$4.generation,
			readers: new Set([reader$1])
		};
		liveReaders.set(id, entry$2);
		section.input({
			kind: "live-subscribe",
			generation: open$4.generation,
			id,
			policy: bufferPolicy(Math.max(capacity, DEFAULT_CAPACITY), "sliding") ?? defaultStaging()
		});
		return liveReaders.get(id) === entry$2 ? entry$2 : void 0;
	};
	const unsubscribe = (id, reader$1, entry$2) => {
		if (entry$2 === void 0) return;
		entry$2.readers.delete(reader$1);
		if (entry$2.readers.size > 0 || liveReaders.get(id) !== entry$2) return;
		liveReaders.delete(id);
		section.input({
			kind: "live-leave",
			generation: entry$2.generation,
			id
		});
	};
	/** A reader the connection would not subscribe ends at once. */
	const refusedSubscription = (id, why) => {
		const entry$2 = liveReaders.get(id);
		if (entry$2 === void 0) return;
		liveReaders.delete(id);
		const error = new SurrealLiveClosedError({
			reason: "disconnected",
			cause: why
		});
		for (const reader$1 of entry$2.readers) endLiveReader(reader$1, error);
	};
	const stream = (request$1, streamOptions = {}) => Stream.unwrap(Effect.gen(function* () {
		const recheck = streamOptions.recheck;
		const deadline = streamOptions.timeout ?? options.requestTimeout;
		let withdrawn;
		const withdraw = (made$1) => {
			if (withdrawn !== void 0) return withdrawn;
			streamReaders.delete(made$1.id);
			withdrawn = calls.withdraw(made$1, section.cancel);
			return withdrawn;
		};
		let refusedBy$1;
		const mayWrite = recheck === void 0 ? void 0 : () => {
			refusedBy$1 = recheck();
			return refusedBy$1 === void 0;
		};
		const known = version;
		if (known !== void 0 && !supports(known, "query-streaming")) return Stream.fail(unstreamable(known));
		const queue = yield* Queue.bounded(streamBuffer);
		const reader$1 = {
			offer: (chunk) => Queue.offerUnsafe(queue, chunk),
			fail: (error) => {
				Queue.failCauseUnsafe(queue, Cause.fail(error));
			}
		};
		const admitted$1 = yield* Effect.acquireRelease(Effect.sync(() => calls.admit((registered) => section.register("user", request$1, { stream: {
			requested: true,
			inTransaction: request$1.txn !== void 0,
			configured: true
		} }, (id) => {
			streamReaders.set(id, reader$1);
			registered(id);
		}), mayWrite)), (made$1) => Effect.sync(() => {
			if (!("id" in made$1)) return;
			withdraw(made$1);
		}));
		if (!("id" in admitted$1)) return Stream.fromEffect(refusal(admitted$1));
		const ending = awaitEnding(admitted$1, STREAM_METHOD, (reason) => {
			if (reason === "not-streamed") return Effect.fail(unstreamable(version ?? ""));
			return refusedBy$1 === void 0 ? Effect.die("a stream was withheld though its check let it go") : Effect.fail(refusedBy$1);
		});
		const bounded$1 = deadline === void 0 ? ending : Effect.timeoutOrElse(ending, {
			duration: deadline,
			orElse: () => Effect.suspend(() => {
				const was = withdraw(admitted$1);
				return Effect.fail(was.was === "written" || was.was === "settled" && admitted$1.ending?.kind === "outcome" && admitted$1.ending.outcome.sent ? new SurrealTimeoutError({ sent: true }) : new SurrealTimeoutError({ sent: false }));
			})
		});
		yield* Effect.forkScoped(Effect.matchEffect(bounded$1, {
			onFailure: (error) => Effect.sync(() => {
				Queue.failCauseUnsafe(queue, Cause.fail(error));
			}),
			onSuccess: () => Effect.sync(() => {
				Queue.endUnsafe(queue);
			})
		}));
		return Stream.fromQueue(queue);
	}));
	const unstreamable = (known) => new SurrealUnsupportedFeatureError({
		feature: "query-streaming",
		version: known
	});
	/** A reader is told its stream failed, and let go of. */
	const failStream = (id, error) => {
		const reader$1 = streamReaders.get(id);
		if (reader$1 === void 0) return;
		streamReaders.delete(id);
		reader$1.fail(error);
	};
	const apply = (command) => {
		switch (command.kind) {
			case "settle": return calls.settle(command);
			case "close-socket": return socketOf(command.generation)?.socket.end(endOf(command.reason, sendFailure));
			case "wake-at":
				Queue.offerUnsafe(wakes, command.at);
				return void 0;
			case "chunk": {
				const reader$1 = streamReaders.get(command.id);
				if (reader$1 === void 0) return void 0;
				if (reader$1.offer(chunkOf(command.chunk))) return void 0;
				failStream(command.id, new SurrealProtocolError({
					reason: "broken-stream",
					cause: `the reader fell ${streamBuffer} chunks behind`
				}));
				section.cancel(command.id);
				return void 0;
			}
			case "fallback":
				failStream(command.id, unstreamable(version ?? ""));
				return void 0;
			case "live-ready":
				drainLive(command.generation, command.id);
				return void 0;
			case "frame-fault": return socketOf(command.generation)?.socket.end({ kind: "errored" });
		}
	};
	const sink = {
		send: (write$2) => {
			const open$4 = socketOf(write$2.generation);
			if (open$4 === void 0) return { kind: "no-socket" };
			if (streamReaders.has(write$2.id) && !write$2.streamed) return {
				kind: "withheld",
				reason: "not-streamed"
			};
			if (!calls.mayWrite(write$2.id)) return {
				kind: "withheld",
				reason: "rechecked"
			};
			try {
				open$4.socket.send(write$2.bytes);
			} catch (cause) {
				sendFailure = cause;
				return { kind: "threw" };
			}
			return { kind: "returned" };
		},
		refused: calls.refuse,
		command: apply,
		ignored: (input, why) => {
			if (input.kind === "live-subscribe") refusedSubscription(input.id, why);
			return void 0;
		}
	};
	const section = make(made, sink, now);
	/**
	* Reports a socket's end, in the turn it ends: the connection learns the socket is gone,
	* and ends what it had of it, its live queries and streams after what they hold.
	*/
	const ended = (open$4) => {
		if (current !== open$4) return void 0;
		current = void 0;
		if (closing) return void 0;
		section.input({
			kind: "socket-closed",
			generation: open$4.generation
		});
		return void 0;
	};
	/**
	* Steps the connection from a fiber, and returns once the step has been applied. A fiber
	* that a step resumed runs inside that step, so what it gives the section is queued: it
	* yields once, which lets the outer step finish and apply it.
	*/
	const step = (input) => Effect.suspend(() => section.input(input) === "applied" ? Effect.void : Effect.yieldNow);
	/** Wakes the connection at the time it last asked for, with `tick`. */
	const timer = Effect.gen(function* () {
		let at;
		for (;;) {
			if (at === void 0) {
				at = yield* Queue.take(wakes);
				continue;
			}
			const wait = Math.max(0, at - clock.currentTimeMillisUnsafe());
			const sooner = yield* Effect.timeoutOrElse(Queue.take(wakes), {
				duration: Duration$1.millis(wait),
				orElse: () => Effect.succeed(void 0)
			});
			if (sooner !== void 0) {
				at = sooner;
				continue;
			}
			at = void 0;
			yield* step({
				kind: "tick",
				at: now()
			});
		}
	});
	let attempts = 0;
	/** A handshake that did not give the connection the evidence it needs: the attempt fails. */
	const noEvidence = (handshake$1) => Effect.fail(new SurrealConnectError({
		attempts,
		cause: `no evidence of the ${handshake$1} step`
	}));
	/**
	* The handshake of one socket: the version check, then the restore of every session the
	* transport knows (decision 24). It gives the input that ends it, with the connection's
	* evidence of each step that passed, and how each session was authenticated.
	*/
	const handshake = (open$4) => Effect.gen(function* () {
		const call = (at$1, request$1) => handshakeCall(section, calls, open$4.generation, at$1, request$1, options.handshakeTimeout);
		const answer = yield* call("version", { method: "version" });
		const passedVersion = answer.passed;
		if (passedVersion === void 0 || passedVersion.step !== "version") return yield* noEvidence("version");
		const reported = answer.value;
		if (typeof reported !== "string") return yield* Effect.fail(new SurrealConnectError({
			attempts,
			cause: { version: reported }
		}));
		if (checkVersion && !isVersionSupported(reported)) return yield* Effect.fail(new SurrealUnsupportedVersionError({
			version: reported,
			minimum: MINIMUM_VERSION,
			maximum: MAXIMUM_VERSION
		}));
		version = reported;
		let authentication = "unauthenticated";
		const evidence = [];
		const reports = [];
		/**
		* A restore call. One the server answered with an error was carried out and
		* refused, so its outcome is known: the ledger stops restoring it, the report
		* names it, and the handshake goes on (N02). Any other failure fails the attempt.
		* It answers whether the session still exists.
		*/
		/** The ledger stops restoring a refused call, and the report names it. */
		const drop = (session$1, request$1, refused$2) => {
			ledger.refusedRestore(request$1);
			const name = request$1.method === "let" ? request$1.params?.[0] : void 0;
			oweTo(session$1).dropped.push({
				method: request$1.method,
				...typeof name === "string" ? { variable: name } : {},
				error: refused$2
			});
		};
		const restoreCall = (session$1, request$1, deferred) => Effect.matchEffect(call("restore", request$1), {
			onFailure: (error) => {
				const refused$2 = refusalOf(error);
				if (refused$2 === void 0) return Effect.fail(error);
				if (request$1.method === "let" && deferred !== void 0) {
					deferred.push({
						request: request$1,
						refused: refused$2
					});
					return Effect.succeed(true);
				}
				drop(session$1, request$1, refused$2);
				return Effect.succeed(request$1.method !== "attach");
			},
			onSuccess: (got) => {
				if (got.passed?.step !== "restore") return noEvidence("restore");
				evidence.push(got.passed);
				return Effect.succeed(true);
			}
		});
		/**
		* One way to authenticate. A refusal by the server says this way did not work, and
		* the next is tried; anything else fails the attempt. A call that may have reached
		* the server is never sent again: a refresh token is spent before it is sent.
		*/
		const tryAuth = (request$1, refusals) => Effect.matchEffect(call("authenticate", request$1), {
			onFailure: (error) => {
				const refused$2 = refusalOf(error);
				if (refused$2 === void 0) return Effect.fail(error);
				refusals.push(refused$2);
				return Effect.succeed(void 0);
			},
			onSuccess: (got) => Effect.sync(() => {
				if (got.passed?.step === "authenticate" && authentication === "unauthenticated") authentication = got.passed;
				return got.passed?.step === "authenticate" ? got : void 0;
			})
		});
		/** What a report of `session` carries of what is owed to it. */
		const debtOf = (session$1) => {
			const debt = owed.get(session$1);
			const dropped = debt?.dropped ?? [];
			const tokens = debt?.tokens;
			return {
				...dropped.length === 0 ? {} : { dropped: [...dropped] },
				...tokens === void 0 ? {} : {
					access: tokens.access,
					refresh: tokens.refresh
				}
			};
		};
		const told = /* @__PURE__ */ new Set();
		const at = yield* Clock.currentTimeMillis;
		for (const session$1 of ledger.sessions()) {
			const plan = ledger.plan(session$1, at, renewal$1);
			if (plan === void 0) continue;
			let exists = true;
			const deferred = [];
			for (const request$1 of plan.calls) {
				if (!exists) break;
				exists = yield* restoreCall(session$1, request$1, deferred);
			}
			if (!exists) {
				told.add(session$1);
				reports.push({
					session: session$1,
					authentication: "unauthenticated",
					refusals: [],
					...debtOf(session$1)
				});
				continue;
			}
			const onSession = session$1 === void 0 ? {} : { session: session$1 };
			let how = "unauthenticated";
			const refusals = [];
			const token = plan.auth.token;
			if (token !== void 0) {
				const got = yield* tryAuth({
					method: "authenticate",
					params: authenticateParams(token),
					...onSession
				}, refusals);
				if (got !== void 0) how = "token";
			}
			const provider = plan.auth.credentials;
			if (how === "unauthenticated" && provider !== void 0) {
				const credentials = yield* Effect.match(provider, {
					onFailure: (failure) => ({
						given: false,
						failure
					}),
					onSuccess: (value) => ({
						given: true,
						value
					})
				});
				const provided = credentials.given ? providedCall(credentials.value) : void 0;
				if (!credentials.given) refusals.push(credentials.failure);
				else if (provided !== void 0) {
					const got = yield* tryAuth({
						method: provided.method,
						params: provided.params,
						...onSession
					}, refusals);
					const tokens = got === void 0 ? void 0 : provided.method === "authenticate" ? {
						access: provided.token,
						refresh: void 0
					} : tokensOf(got.value);
					if (tokens !== void 0) {
						ledger.authenticated(session$1, tokens);
						oweTo(session$1).tokens = tokens;
						how = "credentials";
					}
				}
			}
			if (how === "unauthenticated" && plan.auth.refresh) {
				const spent = ledger.spend(session$1);
				if (spent !== void 0) {
					const got = yield* tryAuth({
						method: "refresh",
						params: [refreshParams(spent)],
						...onSession
					}, refusals);
					const tokens = got === void 0 ? void 0 : tokensOf(got.value);
					if (tokens !== void 0) {
						ledger.authenticated(session$1, tokens);
						oweTo(session$1).tokens = tokens;
						how = "refresh";
					}
				}
			}
			for (const { request: request$1, refused: refused$2 } of deferred) if (how === "unauthenticated") drop(session$1, request$1, refused$2);
			else yield* restoreCall(session$1, request$1);
			if (how === "unauthenticated") {
				ledger.unauthenticated(session$1);
				const debt = owed.get(session$1);
				if (debt !== void 0) debt.tokens = void 0;
			}
			told.add(session$1);
			reports.push({
				session: session$1,
				authentication: how,
				refusals,
				...debtOf(session$1)
			});
		}
		for (const session$1 of owed.keys()) {
			if (told.has(session$1)) continue;
			const debt = debtOf(session$1);
			if (debt.dropped === void 0) continue;
			reports.push({
				session: session$1,
				authentication: "unauthenticated",
				refusals: [],
				...debt
			});
		}
		const done = {
			kind: "handshake-done",
			generation: open$4.generation,
			version: passedVersion,
			authentication,
			restored: evidence
		};
		return {
			done,
			reports
		};
	});
	/**
	* One attempt: it fails if no socket became ready, and succeeds when a socket that was
	* ready has ended. Everything it made is released when it returns.
	*/
	const attempt$2 = Effect.scoped(Effect.gen(function* () {
		attempts += 1;
		const socket = yield* Effect.mapError(dial(make$3, url, formats, ladder), (error) => new SurrealConnectError({
			attempts,
			cause: error.cause
		}));
		inUse = dialectOf(codecs, socket.protocol).codec;
		yield* step({
			kind: "socket-opened",
			protocol: socket.protocol,
			at: now()
		});
		const state = section.state();
		if (state.phase !== "handshaking") return yield* Effect.fail(new SurrealConnectError({
			attempts,
			cause: `the connection is ${state.phase}`
		}));
		const open$4 = {
			generation: state.generation,
			socket
		};
		current = open$4;
		socket.onEnd(() => ended(open$4));
		socket.onPing(() => {
			section.input({
				kind: "alive",
				generation: open$4.generation,
				at: now()
			});
			return void 0;
		});
		yield* Effect.addFinalizer(() => Effect.sync(() => ended(open$4)));
		socket.receive((frame$1) => {
			if (frame$1.kind !== "bytes") return socket.end({ kind: "errored" });
			section.input({
				kind: "frame",
				generation: open$4.generation,
				data: frame$1.bytes,
				at: now()
			});
			return void 0;
		});
		const shaken = yield* Effect.raceFirst(Effect.mapError(handshake(open$4), (error) => error._tag === "SurrealConnectError" ? new SurrealConnectError({
			attempts,
			cause: error.cause
		}) : error), Effect.flatMap(socket.ended, (why) => Effect.fail(new SurrealConnectError({
			attempts,
			cause: why
		}))));
		yield* step(shaken.done);
		const after$1 = section.state();
		if (after$1.phase !== "ready" || after$1.generation !== open$4.generation) return yield* Effect.fail(new SurrealConnectError({
			attempts,
			cause: "the handshake did not finish"
		}));
		attempts = 0;
		yield* SubscriptionRef.set(status, "connected");
		owed.clear();
		for (const report of shaken.reports) PubSub.publishUnsafe(restored, report);
		Deferred.doneUnsafe(started, Exit.void);
		yield* socket.ended;
	}));
	/** Narrows a failure of an attempt to what starting can fail with. */
	const asReadyFailure = (error) => {
		switch (error._tag) {
			case "SurrealConnectError":
			case "SurrealUnsupportedVersionError": return error;
		}
		return new SurrealConnectError({
			attempts,
			cause: error
		});
	};
	/** Stops for good: the schedule gave up, or the failure is not one a retry can mend. */
	const giveUp = (failure) => Effect.gen(function* () {
		section.input({
			kind: "shutdown",
			reason: "reconnect-exhausted"
		});
		yield* SubscriptionRef.set(status, "closed");
		Deferred.doneUnsafe(started, Exit.fail(failure));
	});
	/**
	* Attempts until one is ready and has ended, then again. Each outage has a fresh step of the
	* schedule, so the budget starts again once a socket was ready. As in 2.2.2
	* (`websocket.ts:246-249`), the schedule's wait comes before every attempt but the first
	* of the connection, a socket that dropped after it was ready included.
	*/
	const supervise = Effect.gen(function* () {
		if (!configured) return yield* giveUp(new SurrealConnectError({
			attempts: 0,
			cause: "the heartbeat's options are not lengths of time it can keep"
		}));
		let first = true;
		for (;;) {
			const next = yield* Schedule.toStepWithSleep(schedule);
			let last;
			for (;;) {
				if (!first) {
					const waited = yield* Effect.exit(next(last));
					if (Exit.isFailure(waited)) {
						const found = Exit.findErrorOption(waited);
						if (found._tag === "None") return yield* Effect.orDie(Effect.failCause(waited.cause));
						return yield* giveUp(last ?? new SurrealConnectError({
							attempts,
							cause: "no attempt allowed"
						}));
					}
				}
				first = false;
				const exit = yield* Effect.exit(Effect.mapError(attempt$2, asReadyFailure));
				if (Exit.isSuccess(exit)) break;
				const failure = Exit.findErrorOption(exit);
				if (failure._tag === "None") return yield* Effect.orDie(Effect.failCause(exit.cause));
				PubSub.publishUnsafe(failed$1, failure.value);
				if (isFatal(failure.value)) return yield* giveUp(failure.value);
				last = failure.value;
			}
			yield* SubscriptionRef.set(status, "reconnecting");
		}
	});
	yield* Effect.addFinalizer(() => Effect.andThen(Effect.sync(() => {
		Deferred.doneUnsafe(shut, Exit.void);
		section.input({
			kind: "shutdown",
			reason: "closed"
		});
		Deferred.doneUnsafe(started, Exit.fail(new SurrealConnectError({
			attempts,
			cause: "closed"
		})));
	}), SubscriptionRef.set(status, "closed")));
	yield* Effect.addFinalizer(() => PubSub.shutdown(restored));
	const clockFiber = yield* FiberHandle.make();
	yield* FiberHandle.run(clockFiber, timer);
	const supervisor = yield* FiberHandle.make();
	yield* Effect.addFinalizer(() => Effect.sync(() => {
		closing = true;
	}));
	yield* FiberHandle.run(supervisor, supervise);
	/**
	* The health check: `GET /health` beside the socket's address, as 2.2.2's
	* `requestHealthEndpoint` asks it over WebSocket. It is not a call of the connection, so
	* it does not wait for a socket. After the connection closed it fails at once, and one in
	* flight when it closes is ended, as a written call is.
	*/
	const fetch = options.health?.fetch ?? ((input, init) => globalThis.fetch(input, init));
	const healthEndpoint = endpointOf(httpUrlOf(url), { kind: "health" });
	const health = Effect.suspend(() => Deferred.isDoneUnsafe(shut) ? Effect.fail(new SurrealConnectionUnavailableError({ reason: "closed" })) : Effect.raceFirst(Effect.flatMap(limitOf(options.requestTimeout), (limit) => askHealth(fetch, healthEndpoint, {}, limit)), Effect.andThen(Deferred.await(shut), Effect.fail(new SurrealCallTerminatedError({
		method: "ping",
		reason: "closed"
	})))));
	/**
	* The server's endpoints beside `/rpc`, asked over HTTP beside the socket's address with
	* the session's namespace, database and token, as 2.2.2's `fetchSurreal` asks `/import`
	* from a WebSocket connection. Like the health check, it does not wait for a socket.
	*/
	const site = {
		fetch: options.endpoints?.fetch ?? fetch,
		url: httpUrlOf(url),
		requestTimeout: options.requestTimeout,
		session: (asked) => {
			const view = ledger.view(asked.session);
			return {
				...view?.namespace === void 0 ? {} : { namespace: view.namespace },
				...view?.database === void 0 ? {} : { database: view.database },
				...view?.access === void 0 ? {} : { token: view.access }
			};
		},
		closed: () => Deferred.isDoneUnsafe(shut),
		closing: Deferred.await(shut),
		ownFetch: options.endpoints?.fetch === void 0 && options.health?.fetch === void 0
	};
	/**
	* The caller's calls that change who a session is, out now, by session: from when each is
	* made until it ends. The endpoint renewal's own sign-in is not written while one is.
	*/
	const authenticating = /* @__PURE__ */ new Map();
	const authenticatingWhile = (call, effect) => callerAuthenticates(call.method) ? Effect.acquireUseRelease(Effect.sync(() => {
		authenticating.set(call.session, (authenticating.get(call.session) ?? 0) + 1);
	}), () => effect, () => Effect.sync(() => {
		const left = (authenticating.get(call.session) ?? 1) - 1;
		if (left === 0) authenticating.delete(call.session);
		else authenticating.set(call.session, left);
	})) : effect;
	const endpointRenewal = {
		ask: (made$1) => askEndpoint(site, made$1),
		ledger,
		authenticate: (call, mayWrite) => userCall(section, calls, call, {
			timeout: options.requestTimeout,
			recheck: () => (authenticating.get(call.session) ?? 0) === 0 && mayWrite() ? void 0 : "superseded"
		}),
		renewed: (report) => {
			PubSub.publishUnsafe(restored, report);
		},
		requestTimeout: options.requestTimeout
	};
	const endpoint = renewingEndpoint(endpointRenewal);
	const endpointStream = renewingStream({
		stream: (made$1) => streamEndpoint(site, made$1),
		renew: (session$1, refused$2) => Effect.map(renewOnce(endpointRenewal, session$1, refused$2), (renewed) => renewed !== void 0),
		view: (session$1) => ledger.view(session$1),
		requestTimeout: options.requestTimeout
	});
	/** One user call, told to the ledger as it ends. */
	const request = (call, callOptions) => authenticatingWhile(call, traced("websocket", call.method, userCall(section, calls, call, {
		timeout: callOptions?.timeout ?? options.requestTimeout,
		observe: (delivered) => ledger.observe(call, delivered),
		recheck: callOptions?.recheck,
		options: callOptions?.compensate === void 0 ? void 0 : { compensate: callOptions.compensate }
	})));
	return {
		request,
		copy: copy$1,
		status: {
			current: SubscriptionRef.get(status),
			changes: SubscriptionRef.changes(status)
		},
		supports: (feature) => version !== void 0 && supports(version, feature),
		session: watched.session,
		version: () => version,
		ready: Deferred.await(started),
		notifications,
		stream: (call, streamOptions) => Stream.withSpan(stream(call, streamOptions), rpcSpanName(call.method), {
			kind: "client",
			attributes: rpcSpanAttributes("websocket", call.method)
		}),
		credentials: (session$1, provider) => Effect.sync(() => ledger.provide(session$1, provider)),
		restores: Stream.fromPubSub(restored),
		failures: Stream.fromPubSub(failed$1),
		health,
		endpoint,
		endpointStream
	};
});
/** The request of a call, as the machine frames it. */
const requestOf = (call) => ({
	method: call.method,
	params: call.params,
	...call.session === void 0 ? {} : { session: call.session },
	...call.transaction === void 0 ? {} : { txn: call.transaction }
});
/** A UUID read from an answer: one already decoded, or text that parses as one. */
const uuidOf = (value) => {
	if (value instanceof Uuid) return value;
	if (typeof value !== "string") return void 0;
	try {
		return new Uuid(value);
	} catch {
		return void 0;
	}
};
/**
* The id of a transaction, from the server's answer to `begin`: a UUID, decoded or as text that
* parses as one. Anything else is an answer the call cannot have, so the id that `commit` and
* `cancel` turn back into a UUID always is one (F35).
*/
const transactionOf = (value) => {
	const uuid = uuidOf(value);
	if (uuid === void 0) return Effect.fail(new SurrealProtocolError({
		reason: "unexpected-answer",
		cause: value
	}));
	const transaction = uuid.toString();
	return Effect.succeed(transaction);
};
/**
* What undoes a call the server answered after its caller had stopped waiting: a transaction
* begun late is cancelled, on the session it was begun on, and a session attached late is
* detached. It is a new call, sent once; the call itself is never sent again.
*/
const compensationOf = (request) => {
	const onSession = request.session === void 0 ? {} : { session: request.session };
	if (request.method === "attach") return () => ({
		method: "detach",
		...onSession
	});
	if (request.method !== "begin") return void 0;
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
* The transport service and the four capabilities of one connection. Each capability holds the
* connection's identity, made here once, so an operation can tell by reference that a capability
* in its context is its own client's (decision 30).
*/
const contextOf = (opened) => {
	const id = connection();
	const call = (request$1) => opened.request(request$1);
	const onSession = (session$1) => session$1 === void 0 ? {} : { session: session$1 };
	function request(made) {
		const sent = requestOf(made);
		const undo = made.compensate;
		const compensate = undo === void 0 ? compensationOf(sent) : (answer) => {
			const next = undo(answer);
			return next === void 0 ? void 0 : requestOf(next);
		};
		const extra = {
			...made.timeout === void 0 ? {} : { timeout: made.timeout },
			...compensate === void 0 ? {} : { compensate }
		};
		const batch = made;
		const check = batch[batchCheck];
		if (check !== void 0) {
			const session$1 = "recheck" in made ? made.recheck : void 0;
			return opened.request(sent, {
				...extra,
				recheck: () => session$1?.() ?? check()
			});
		}
		return "recheck" in made ? opened.request(sent, {
			recheck: made.recheck,
			...extra
		}) : opened.request(sent, extra);
	}
	const transport = {
		[batchVersion]: opened.version,
		connection: id,
		request,
		supports: opened.supports,
		copy: opened.copy,
		session: opened.session,
		status: opened.status,
		ready: opened.ready,
		health: opened.health,
		credentials: opened.credentials,
		restores: opened.restores,
		failures: opened.failures
	};
	const live = {
		capability: "live",
		connection: id,
		notifications: opened.notifications
	};
	const attach = (timeout) => Effect.suspend(() => {
		const session$1 = Uuid.v4().toString();
		const sent = {
			method: "attach",
			session: session$1
		};
		const compensate = compensationOf(sent);
		return Effect.as(opened.request(sent, {
			...compensate && { compensate },
			...timeout === void 0 ? {} : { timeout }
		}), session$1);
	});
	const sessions = {
		capability: "sessions",
		connection: id,
		attach: Effect.flatMap(Effect.service(CurrentRequestTimeout), attach),
		attachWithTimeout: attach,
		detach: (session$1) => Effect.asVoid(call({
			method: "detach",
			session: session$1
		}))
	};
	const unsupported = (feature) => new SurrealUnsupportedFeatureError({
		feature,
		version: opened.version() ?? ""
	});
	function begin(session$1, options = {}) {
		return Effect.suspend(() => {
			if (opened.version() !== void 0 && !opened.supports("transactions")) return Effect.fail(unsupported("transactions"));
			const made = {
				method: "begin",
				...onSession(session$1)
			};
			const compensate = compensationOf(made);
			const timeout = {
				...options.timeout === void 0 ? {} : { timeout: options.timeout },
				...compensate === void 0 ? {} : { compensate }
			};
			const answer = "recheck" in options ? opened.request(made, {
				recheck: options.recheck,
				...timeout
			}) : opened.request(made, timeout);
			return Effect.flatMap(answer, transactionOf);
		});
	}
	function stream(made) {
		const timeout = made.timeout === void 0 ? {} : { timeout: made.timeout };
		return "recheck" in made ? opened.stream(requestOf(made), {
			recheck: made.recheck,
			...timeout
		}) : opened.stream(requestOf(made), timeout);
	}
	const transactions = {
		capability: "transactions",
		connection: id,
		begin,
		commit: (transaction, session$1) => Effect.asVoid(call({
			method: "commit",
			params: [new Uuid(transaction)],
			...onSession(session$1)
		})),
		cancel: (transaction, session$1) => Effect.asVoid(call({
			method: "cancel",
			params: [new Uuid(transaction)],
			...onSession(session$1)
		}))
	};
	const streaming = {
		capability: "streaming",
		connection: id,
		stream
	};
	const endpoints = {
		capability: "endpoints",
		connection: id,
		request: opened.endpoint,
		stream: opened.endpointStream
	};
	return Context.make(SurrealTransport, transport).pipe(Context.add(Live, live), Context.add(Sessions, sessions), Context.add(Transactions, transactions), Context.add(Streaming, streaming), Context.add(Endpoints, endpoints), Context.add(Transfer, {
		capability: "transfer",
		connection: id,
		via: {
			kind: "endpoints",
			endpoints
		}
	}));
};
/**
* The layer of one WebSocket connection: the transport and every capability, each holding the
* connection's identity. The layer is built at once and calls wait for a connection that is
* ready; the client's layer waits on `ready` when it starts `connected` (decision 23). It cannot
* fail and needs nothing: what it can fail to do is the connection's, and is reported by `ready`.
*/
const layer$1 = (url, options) => Layer.effectContext(Effect.map(open(url, options), contextOf));
/** The WebSocket transport (decision 15). */
const WebSocketTransport = Object.freeze({ layer: layer$1 });

//#endregion
//#region src/Url.ts
/** The printable characters the URL standard forbids in a host, beside those that end one. */
const forbiddenInHost = new Set([
	"<",
	">",
	"^",
	"|"
]);
/**
* The host of the address as written: what follows its `://`, up to the first `/`, `\`, `?` or
* `#`, after any `user:password@`. With its port, if it has one.
*/
const writtenHost = (url) => {
	const authority = url.slice(url.indexOf("://") + 3).split(/[/\\?#]/, 1)[0] ?? "";
	return authority.slice(authority.lastIndexOf("@") + 1);
};
/**
* True when the host as written holds a character the URL standard forbids there: a space, a
* control character, or one of `forbiddenInHost`. Bun's and Node's parsers refuse such a host,
* and Chromium's accepts it (`ws://not a host`), so the guards check it themselves.
*/
const forbiddenHost = (url) => {
	for (const character of writtenHost(url)) {
		const code = character.codePointAt(0) ?? 0;
		if (code <= 32 || code === 127 || forbiddenInHost.has(character)) return true;
	}
	return false;
};
/** True when the text can be read as a URL, on every runtime. */
const parses = (url) => {
	if (forbiddenHost(url)) return false;
	try {
		new URL(url);
		return true;
	} catch {
		return false;
	}
};
/** True when the address begins `ws://` or `wss://` and can be read as a URL. */
const isWebSocketUrl = (url) => (url.startsWith("ws://") || url.startsWith("wss://")) && parses(url);
/** True when the address begins `http://` or `https://` and can be read as a URL. */
const isHttpUrl = (url) => (url.startsWith("http://") || url.startsWith("https://")) && parses(url);
/**
* The address with `/rpc` at the end of its path, as 2.2.2's `parseEndpoint` makes it
* (`sdk/src/internal/http.ts`): an address whose path does not end in `/rpc` has it appended, so
* `ws://host:8000` dials `ws://host:8000/rpc`. Its query and fragment are kept.
*/
const withRpc = (url) => {
	const parsed = new URL(url);
	if (parsed.pathname.endsWith("/rpc")) return url;
	parsed.pathname = `${parsed.pathname.endsWith("/") ? parsed.pathname : `${parsed.pathname}/`}rpc`;
	return parsed.href;
};
/** A WebSocket address with `/rpc` at the end of its path (see `withRpc`). */
const webSocketEndpoint = (url) => {
	const endpoint = withRpc(url);
	return isWebSocketUrl(endpoint) ? endpoint : url;
};
/** An HTTP address with `/rpc` at the end of its path (see `withRpc`). */
const httpEndpoint = (url) => {
	const endpoint = withRpc(url);
	return isHttpUrl(endpoint) ? endpoint : url;
};

//#endregion
//#region src/Surreal.ts
/**
* A route on a transport. A session that was detached admits nothing. `started` is what a call
* waits on before it is sent when the client starts in the background: the start of the
* connection's own session (`StartWait`).
*
* `admit` waits for the start too, and fails as the wait does after a failed start, so that a
* part of `Transaction.ts` or `Live.ts` that sends through a capability, not the transport's
* `request`, sends nothing either (decision 23, F03). A call of `send` and a streamed query wait
* on `started` first, so `admit` then finds the start ended.
*/
const routeOf = (transport, state, requestTimeout, started) => {
	const open$4 = Effect.suspend(() => state.closed ? Effect.fail(new SurrealUsageError({ reason: "session-closed" })) : Effect.void);
	return {
		transport,
		session: state.id,
		transaction: void 0,
		admit: started === void 0 ? open$4 : Effect.andThen(started, open$4),
		recheck: () => state.closed ? new SurrealUsageError({ reason: "session-closed" }) : void 0,
		...started === void 0 ? {} : { started },
		...requestTimeout === void 0 ? {} : { requestTimeout },
		...started === void 0 || requestTimeout === void 0 ? {} : { limit: Duration$1.millis(Duration$1.toMillis(requestTimeout)) }
	};
};
/** Hands a session's credentials provider to a transport that restores sessions, or takes it. */
const provide = (transport, session$1, provider) => transport.credentials === void 0 ? Effect.void : transport.credentials(session$1, provider);
/** The calls a session needs to restore it on a transport, as `request`s. */
const requestOn = (transport) => (method, params, session$1) => transport.request({
	method,
	params,
	...session$1 === void 0 ? {} : { session: session$1 }
});
/** What a failure while starting is, as the layer reports it. */
const startupOf = (error) => {
	switch (error._tag) {
		case "SurrealConnectError":
		case "SurrealAuthenticationError":
		case "SurrealAuthResolverError": return error;
	}
	return new SurrealConnectError({
		attempts: 1,
		cause: error
	});
};
/**
* Reads the transport's reports of each session restored after a reconnect (decision 24), for as
* long as the client's scope is open, and keeps them for `status.restored`. A session left
* unauthenticated is logged with what refused it. A session whose `attach` the server refused is
* gone from the server, and the transport no longer restores it: it is closed, so that its calls
* are refused from then on (B-R08). What a session is after a restore, its tokens included, the
* transport holds, and the client reads it there (N03): nothing is copied here.
*
* It is started once the client's own start has ended, never before: the transport reports the
* first socket's handshake too, which ran before the start authenticated anything, and a report
* of it would let go of the token the start is about to use. A stream of the transport's reports
* holds only what was published after it was subscribed to, so the reader runs at once.
*/
const readRestores = (transport, sessions, held, keep$2) => transport.restores === void 0 ? Effect.void : Effect.forkScoped(Stream.runForEach(transport.restores, (restored) => Effect.gen(function* () {
	const kept = yield* held;
	yield* keep$2(Object.freeze([restored, ...kept.filter((report) => report.session !== restored.session)]));
	const state = sessions.get(restored.session);
	if (state !== void 0 && restored.dropped?.some((each) => each.method === "attach") === true) {
		state.closed = true;
		sessions.delete(restored.session);
		yield* Effect.logWarning("surrealdb: the server refused to restore a session, which is closed", restored);
		return;
	}
	if (restored.authentication !== "unauthenticated") return;
	yield* Effect.logWarning("surrealdb: a session was restored unauthenticated after a reconnect", restored);
})), { startImmediately: true });
/**
* A transport with its own deadline can withdraw a queued attach and knows
* whether it wrote it. Otherwise the client owns the deadline and a late
* success, even if the caller abandoned the wait before the deadline.
*/
const attachWithin = (granted, configured, scope, wait) => Effect.gen(function* () {
	const limit = yield* limitOf(configured);
	if (limit === void 0) return yield* wait(granted.attach);
	if (granted.attachWithTimeout) return yield* wait(granted.attachWithTimeout(limit));
	const attaching = yield* Effect.forkIn(granted.attach, scope);
	const releaseLate = Effect.forkIn(Effect.flatMap(Fiber.await(attaching), (exit) => Exit.isSuccess(exit) ? Effect.ignore(Effect.timeout(granted.detach(exit.value), "5 seconds")) : Effect.void), scope);
	const ended = yield* Effect.onInterrupt(wait(Effect.timeoutOption(Fiber.join(attaching), limit)), () => releaseLate);
	if (Option.isSome(ended)) return ended.value;
	yield* releaseLate;
	return yield* new SurrealTimeoutError({ sent: true });
});
/** What the renewal before expiry needs of a session (`internal/renewal.ts`). */
const renewableOf = (transport, route, state, made, reported) => ({
	session: made,
	renewal: renewalSignIn(route, state),
	view: transport.session(state.id),
	report: (cause) => SubscriptionRef.set(reported, Object.freeze({
		session: state.id,
		cause
	})),
	handOver: (provider) => provide(transport, state.id, provider)
});
/** The client on a transport. */
const connectionOf = (transport, root, sessions, started, startup, status, requestTimeout, clientScope, renewal$1, reported) => {
	const rootRoute = routeOf(transport, root, requestTimeout, started);
	const newSession = operation("newSession")(function* (options) {
		const granted = yield* Sessions;
		if (!sameConnection(rootRoute, granted)) return yield* new SurrealUsageError({ reason: "other-connection" });
		yield* admitted(rootRoute);
		if (!transport.supports("sessions")) {
			const version$1 = yield* Effect.orElseSucceed(versionOf, () => "unknown");
			return yield* new SurrealUnsupportedFeatureError({
				feature: "sessions",
				version: version$1
			});
		}
		const { id, state } = yield* Effect.uninterruptibleMask((wait) => Effect.gen(function* () {
			const id$1 = yield* attachWithin(granted, requestTimeout, clientScope, wait);
			const state$1 = stateOf(id$1);
			sessions.set(id$1, state$1);
			yield* Effect.addFinalizer(() => Effect.suspend(() => {
				state$1.closed = true;
				sessions.delete(id$1);
				return Effect.andThen(provide(transport, id$1, void 0), Effect.ignore(Effect.timeout(granted.detach(id$1), "5 seconds")));
			}));
			return {
				id: id$1,
				state: state$1
			};
		}));
		const start = startOf(transport.copy, id, options);
		const route = routeOf(transport, state, requestTimeout);
		yield* restore(start, (method, params) => send(route, method, params), true);
		yield* provide(transport, id, start.provider);
		const made = session(route, state, partsOn(route), newSession);
		yield* renewing(renewableOf(transport, route, state, made, reported), renewal$1);
		return made;
	});
	const versionOf = Effect.flatMap(send(rootRoute, "version"), (answer) => typeof answer === "string" ? Effect.succeed(answer) : Effect.fail(new SurrealProtocolError({
		reason: "unexpected-answer",
		cause: answer
	})));
	const version = operation("version")(function* () {
		return yield* versionOf;
	});
	const health = operation("health")(function* () {
		if (transport.health !== void 0) return yield* transport.health;
		yield* send(rootRoute, "ping");
	});
	const connection$1 = {
		...session(rootRoute, root, partsOn(rootRoute), newSession),
		newSession,
		status,
		version: version(),
		health: health(),
		...transferOn(rootRoute),
		startup,
		supports: (feature) => transport.supports(feature)
	};
	return Object.freeze(connection$1);
};
/**
* The transport as the client's sessions use it. Every call waits for the client's start when it
* starts in the background, and fails at once after a failed start, so that nothing is sent
* unauthenticated (decision 23). `limit` is the request timeout for a transport that applies none
* of its own: one deadline over the wait and the request (decision 19). A call that runs out of
* time while it waits for the start fails as not sent; what is left of the deadline goes to the
* transport as the call's `timeout`, and the transport says whether it was sent. Nothing else of the transport changes, its
* identity included, so the capabilities it granted are still its own.
*/
const clientTransport = (transport, gate, configured) => {
	if (gate === void 0 && configured === void 0) return transport;
	const request = (call) => Effect.gen(function* () {
		const limit = (yield* Effect.service(CurrentRequestTimeout)) ?? configured;
		if (limit === void 0) {
			if (gate !== void 0) yield* gate;
			return yield* transport.request(call);
		}
		const began = yield* Clock.currentTimeMillis;
		if (gate !== void 0) yield* gate;
		const waited = (yield* Clock.currentTimeMillis) - began;
		const left = Math.max(0, Duration$1.toMillis(limit) - waited);
		const own = call.timeout === void 0 ? left : Math.min(left, Duration$1.toMillis(call.timeout));
		return yield* bounded(transport.request({
			...call,
			timeout: Duration$1.millis(own)
		}), Duration$1.millis(own));
	});
	const health = transport.health;
	return Object.freeze({
		...transport,
		request,
		...health === void 0 || configured === void 0 ? {} : { health: Effect.flatMap(limitOf(configured), (limit) => bounded(health, Duration$1.millis(Duration$1.toMillis(limit ?? configured)))) }
	});
};
/**
* The client's own limit over a call it handed to the transport with its `timeout` : a
* transport that applies the timeout answers first, and says itself whether the call was sent;
* one that ignores it is stopped at the same deadline. The call was handed over, so it may have
* been sent, and the timeout says `sent: true`. The call is started first, so that a transport's
* own timer at the same deadline answers first and wins a tie.
*/
const bounded = (call, limit) => Effect.raceFirst(call, Effect.andThen(Effect.sleep(limit), Effect.fail(new SurrealTimeoutError({ sent: true }))));
/**
* The connection's status as the client shows it: the transport's, and `closed` from when a
* background start failed (decision 23), since no call is sent from then on. A value to read and
* a stream to watch, and nothing to write (decision 35).
*/
const statusOf = (status, failed$1, ended) => {
	const shown = (current) => failed$1() ? "closed" : current;
	const closed = "closed";
	return Object.freeze({
		current: Effect.map(status.current, shown),
		changes: Stream.merge(Stream.map(status.changes, shown), Stream.unwrap(Effect.match(ended, {
			onFailure: () => Stream.make(closed),
			onSuccess: () => Stream.empty
		})))
	});
};
/**
* Builds the client on the transport in the context (decision 23). Starting `connected`, it
* waits for the transport's first connection, then selects, sets and authenticates the
* connection's own session, and a failure of either fails the layer. Starting `background`, the
* layer is built at once and the session's start runs in the layer's scope; every call of the
* session waits for it, within the request timeout, and fails after it when it failed.
*
* `timesRequests` says that the client applies the request timeout itself, over a transport that
* applies none: `Surreal.layer`. The layers that build their transport give it the timeout, and
* the client then applies it only to the wait for a background start.
*/
const startOn = (config, timesRequests) => Effect.gen(function* () {
	const given = yield* SurrealTransport;
	const clientScope = yield* Effect.scope;
	const limit = config.requestTimeout;
	const own = timesRequests ? limit : void 0;
	const root = stateOf(void 0);
	const sessions = new Map([[void 0, root]]);
	const first = startOf(given.copy, void 0, config);
	const reports = yield* SubscriptionRef.make(Object.freeze([]));
	const lastFailure = yield* SubscriptionRef.make(void 0);
	if (given.failures !== void 0) yield* Effect.forkScoped(Stream.runForEach(given.failures, (failure$1) => SubscriptionRef.set(lastFailure, failure$1)), { startImmediately: true });
	const failure = Object.freeze({
		current: SubscriptionRef.get(lastFailure),
		changes: SubscriptionRef.changes(lastFailure)
	});
	const lastRenewal = yield* SubscriptionRef.make(void 0);
	const renewal$1 = Object.freeze({
		current: SubscriptionRef.get(lastRenewal),
		changes: SubscriptionRef.changes(lastRenewal)
	});
	const restored = Object.freeze({
		current: SubscriptionRef.get(reports),
		changes: SubscriptionRef.changes(reports)
	});
	const start = Effect.andThen(given.ready === void 0 ? Effect.void : given.ready, Effect.andThen(Effect.mapError(restore(first, requestOn(clientTransport(given, void 0, own))), startupOf), Effect.andThen(provide(given, void 0, first.provider), Effect.asVoid(readRestores(given, sessions, SubscriptionRef.get(reports), (kept) => SubscriptionRef.set(reports, kept))))));
	if (config.startup === "background") {
		const done = yield* Deferred.make();
		let failed$1 = false;
		yield* Effect.forkScoped(Deferred.into(Effect.tapError(start, (error) => Effect.andThen(Effect.sync(() => {
			failed$1 = true;
		}), Effect.logError("surrealdb: the client did not start", error))), done));
		const ended = Deferred.await(done);
		const waited = Effect.mapError(ended, (cause) => new SurrealConnectionUnavailableError({
			reason: "startup-failed",
			cause
		}));
		const gate = Effect.flatMap(limitOf(limit), (within$1) => within$1 === void 0 ? waited : Effect.timeoutOrElse(waited, {
			duration: within$1,
			orElse: () => Effect.fail(new SurrealTimeoutError({ sent: false }))
		}));
		const backgroundTransport = clientTransport(given, gate, own);
		const background = connectionOf(backgroundTransport, root, sessions, gate, ended, Object.freeze({
			...statusOf(given.status, () => failed$1, ended),
			restored,
			failure,
			renewal: renewal$1
		}), limit, clientScope, config, lastRenewal);
		yield* renewing(renewableOf(given, routeOf(backgroundTransport, root, limit, gate), root, background, lastRenewal), config);
		return background;
	}
	yield* start;
	const connectedTransport = clientTransport(given, void 0, own);
	const connected = connectionOf(connectedTransport, root, sessions, void 0, Effect.void, Object.freeze({
		current: given.status.current,
		changes: given.status.changes,
		restored,
		failure,
		renewal: renewal$1
	}), limit, clientScope, config, lastRenewal);
	yield* renewing(renewableOf(given, routeOf(connectedTransport, root, limit), root, connected, lastRenewal), config);
	return connected;
});
const layerOf = (config, timesRequests) => Layer.effect(Surreal, startOn(config, timesRequests));
const layer = (config = {}) => layerOf(clientConfig(config), true);
/**
* The client's own configuration, each field read by its name: a field given through a
* getter, of a class or inherited, is read as one given as an own property, and nothing of the
* caller's object is copied by rest or by spread. The transport's own fields are not among them.
*/
const clientConfig = (config) => {
	const namespace = config.namespace;
	const database = config.database;
	const auth$1 = config.auth;
	const variables = config.variables;
	const reconnect = config.reconnect;
	const requestTimeout = config.requestTimeout;
	const startup = config.startup;
	const expiryMargin = config.expiryMargin;
	const invalidateOnExpiry = config.invalidateOnExpiry;
	return {
		...namespace === void 0 ? {} : { namespace },
		...database === void 0 ? {} : { database },
		...auth$1 === void 0 ? {} : { auth: auth$1 },
		...variables === void 0 ? {} : { variables },
		...reconnect === void 0 ? {} : { reconnect },
		...requestTimeout === void 0 ? {} : { requestTimeout },
		...startup === void 0 ? {} : { startup },
		...expiryMargin === void 0 ? {} : { expiryMargin },
		...invalidateOnExpiry === void 0 ? {} : { invalidateOnExpiry }
	};
};
/**
* The client's own part of a layer whose transport applies the request timeout itself, and is
* given its own options. The client keeps the timeout for the wait for a background start.
*/
const over = (config) => layerOf(clientConfig(config), false);
/** The WebSocket transport's options, each read by its name, with the client's two. */
const webSocketOptions = (config) => {
	const own = config.transport;
	const reconnect = config.reconnect;
	const requestTimeout = config.requestTimeout;
	const expiryMargin = config.expiryMargin;
	const invalidateOnExpiry = config.invalidateOnExpiry;
	const dial$1 = own?.dial;
	const health = own?.health;
	const endpoints = own?.endpoints;
	const codecs = own?.codecs;
	const heartbeat = own?.heartbeat;
	const handshakeTimeout = own?.handshakeTimeout;
	const checkVersion = own?.checkVersion;
	const streamBuffer = own?.streamBuffer;
	return {
		...dial$1 === void 0 ? {} : { dial: dial$1 },
		...health === void 0 ? {} : { health },
		...endpoints === void 0 ? {} : { endpoints },
		...codecs === void 0 ? {} : { codecs },
		...reconnect === void 0 ? {} : { reconnect },
		...heartbeat === void 0 ? {} : { heartbeat },
		...handshakeTimeout === void 0 ? {} : { handshakeTimeout },
		...requestTimeout === void 0 ? {} : { requestTimeout },
		...expiryMargin === void 0 ? {} : { expiryMargin },
		...invalidateOnExpiry === void 0 ? {} : { invalidateOnExpiry },
		...checkVersion === void 0 ? {} : { checkVersion },
		...streamBuffer === void 0 ? {} : { streamBuffer }
	};
};
/** The HTTP transport's options, each read by its name, with the client's request timeout. */
const httpOptions = (config) => {
	const own = config.transport;
	const requestTimeout = config.requestTimeout;
	const fetch = own?.fetch;
	const codecs = own?.codecs;
	const checkVersion = own?.checkVersion;
	return {
		...fetch === void 0 ? {} : { fetch },
		...codecs === void 0 ? {} : { codecs },
		...requestTimeout === void 0 ? {} : { requestTimeout },
		...checkVersion === void 0 ? {} : { checkVersion }
	};
};
/**
* The layer `make` gives, made as it is built, from an address that `readable` says can be read
* as a URL. One of the right scheme that cannot be read fails the layer as a dial that could not
* be made: making the layer does not throw, and nothing is dialled.
*/
const checked = (readable, url, make$3) => Layer.unwrap(Effect.suspend(() => readable ? Effect.succeed(make$3()) : Effect.fail(new SurrealConnectError({
	attempts: 0,
	cause: `not a URL: ${url}`
}))));
const layerWebSocket = (url, config = {}) => checked(isWebSocketUrl(url), url, () => Layer.provideMerge(over(config), WebSocketTransport.layer(webSocketEndpoint(url), webSocketOptions(config))));
const layerHttp = (url, config = {}) => checked(isHttpUrl(url), url, () => Layer.provideMerge(over(config), HttpTransport.layer(httpEndpoint(url), httpOptions(config))));
/** A `Config` that may be absent, read as `undefined` when it is. */
const optionally = (config) => config ?? Effect.succeed(void 0);
/**
* What `layerConfig` reads: the whole from one `Config`, or each field from its own. A `Config`
* is an Effect, so it is read where it is yielded, from the `ConfigProvider` of the context, and
* the client imports no module of `Config`, which would load Effect's schema modules (decision 10).
*/
const readConnection = (config) => Effect.isEffect(config) ? config : Effect.gen(function* () {
	const url = yield* config.url;
	const namespace = yield* optionally(config.namespace);
	const database = yield* optionally(config.database);
	const user = yield* optionally(config.user);
	return {
		url,
		...namespace === void 0 ? {} : { namespace },
		...database === void 0 ? {} : { database },
		...user === void 0 ? {} : { user }
	};
});
function layerConfig(config, options = {}) {
	const { webSocket, http,...shared } = options;
	return Layer.unwrap(Effect.flatMap(readConnection(config), ({ url, namespace, database, user }) => {
		const settings = {
			...shared,
			...namespace === void 0 ? {} : { namespace },
			...database === void 0 ? {} : { database },
			...user === void 0 ? {} : { auth: Auth.provider(Effect.succeed(user)) }
		};
		if (isWebSocketUrl(url)) return Effect.succeed(layerWebSocket(url, {
			...settings,
			...webSocket
		}));
		if (isHttpUrl(url)) return Effect.succeed(layerHttp(url, {
			...settings,
			...http
		}));
		return Effect.fail(new SurrealConnectError({
			attempts: 0,
			cause: `not a WebSocket or HTTP URL: ${url}`
		}));
	}));
}
/**
* Runs `self` on a session of the connection: inside it `Surreal` is that session. Each call of
* a session that `self` makes goes to `session`, with its namespace, database, variables and
* authentication, and what only the connection has, `newSession`, `status`, `version`, `health`,
* `supports`, `startup` and the transfers, is the connection's it is piped under. A pipeable:
* `program.pipe(Surreal.withSession(session))`.
*
* So code written against `Surreal` runs on a session it was handed, one of `newSession` or of
* `fork`, and one connection carries a session for each namespace, database and principal. The
* service is a new object, frozen as the connection is; neither the connection nor the session
* is changed, and the session ends with the scope that made it, not with `self`.
*/
const withSession = (session$1) => (self) => Effect.flatMap(Effect.service(Surreal), (connection$1) => Effect.provideService(Surreal)(Object.freeze({
	...connection$1,
	...session$1
}))(self));
/** The client. */
var Surreal = class extends Context.Service()("surrealdb/Surreal") {
	/** The client over any transport. Merge the transport's layer to keep its capabilities. */
	static layer = layer;
	/** Transport and client in one layer, with the four capabilities. */
	static layerWebSocket = layerWebSocket;
	/** Transport and client in one layer. HTTP has none of the four capabilities. */
	static layerHttp = layerHttp;
	/**
	* `layerWebSocket` or `layerHttp` by the scheme of an address read from Effect `Config`,
	* with the namespace, database and system user read beside it.
	*/
	static layerConfig = layerConfig;
	/**
	* Replaces the configured `requestTimeout` for every call inside the effect it is piped to,
	* with a duration or `"none"`; `Effect.timeout` still shortens (`RequestTimeout.ts`).
	*/
	static withRequestTimeout = withRequestTimeout;
	/**
	* Provides a session of the connection as `Surreal` to the effect it is piped to: its calls
	* go to that session, and what only the connection has stays the connection's.
	*/
	static withSession = withSession;
};

//#endregion
//#region src/HttpQueryBudget.ts
const snapshot = (send$1) => (request) => {
	try {
		return send$1({
			mode: request?.mode,
			statement: request?.statement,
			maxBytes: request?.maxBytes
		});
	} catch {
		return Effect.fail(new SurrealEncodeError({
			path: "request",
			cause: { reason: "unreadable-query-options" }
		}));
	}
};
/** Opt in with `HttpQueryBudget.layer(url, httpConfig)`. Each send checks the
* client and endpoint connection before running one query or one atomic batch.
* A positive safe-integer ceiling includes all bytes of the encoded RPC body.
* Oversize bodies fail with a never-sent SurrealEncodeError at request.body. */
var HttpQueryBudget = class HttpQueryBudget extends Context.Service()("surrealdb/HttpQueryBudget") {
	static layer = (url, config) => {
		const grant = Layer.effect(HttpQueryBudget, Effect.gen(function* () {
			const owner = yield* Surreal;
			const { connection: connection$1 } = yield* Endpoints;
			const send$1 = (input) => Effect.gen(function* () {
				const current = yield* Surreal;
				const endpoints = yield* Endpoints;
				if (current !== owner || endpoints.connection !== connection$1) return yield* Effect.fail(new SurrealUsageError({ reason: "other-connection" }));
				const mode = input?.mode;
				if (mode !== "query" && mode !== "atomic") return yield* Effect.fail(new SurrealEncodeError({
					path: "request.mode",
					cause: { reason: "invalid-query-mode" }
				}));
				const { maxBytes, statement: statement$1 } = input;
				if (!Number.isSafeInteger(maxBytes) || maxBytes <= 0) return yield* Effect.fail(new SurrealEncodeError({
					path: "request.maxBytes",
					cause: { reason: "invalid-query-byte-limit" }
				}));
				if (!(statement$1 instanceof BoundQuery)) return yield* Effect.fail(new SurrealEncodeError({
					path: "request.statement",
					cause: { reason: "expected-bound-query" }
				}));
				const request = mode === "atomic" ? current.transaction([statement$1]) : current.query(statement$1);
				return yield* Effect.provideService(scopedQueryBytes)(maxBytes)(request);
			});
			return Object.freeze({
				connection: connection$1,
				send: snapshot(send$1)
			});
		}));
		return Layer.provideMerge(grant, Surreal.layerHttp(url, config));
	};
	static send = snapshot((request) => Effect.flatMap(HttpQueryBudget, (grant) => grant.send(request)));
};

//#endregion
//#region src/LiveActions.ts
const LIVE_ACTIONS = Object.freeze([
	"CREATE",
	"UPDATE",
	"DELETE",
	"GAP"
]);

//#endregion
//#region src/MergeBindings.ts
/** The bindings of `target` and of `source`, or the refusal of a name both hold. */
const mergeBindings = (target, source) => {
	const merged = {};
	for (const name of Object.keys(target)) merged[name] = target[name];
	for (const name of Object.keys(source)) {
		if (Object.hasOwn(merged, name)) {
			const cause = {
				reason: "binding-conflict",
				name
			};
			return Effect.fail(new SurrealEncodeError({
				path: `bindings.${name}`,
				cause
			}));
		}
		merged[name] = source[name];
	}
	return Effect.succeed(Object.freeze(merged));
};

//#endregion
//#region src/Prefixes.ts
/** The text of a template, each value written where it stands. */
const s = (strings, ...values) => strings.reduce((text$4, part, index) => index < values.length ? `${text$4}${part}${String(values[index])}` : `${text$4}${part}`, "");
/** A `DateTime` of the template's text. */
const d = (strings, ...values) => new DateTime(s(strings, ...values));
/** A `StringRecordId` of the template's text. */
const r = (strings, ...values) => new StringRecordId(s(strings, ...values));
/** A `Uuid` of the template's text. */
const u = (strings, ...values) => new Uuid(s(strings, ...values));

//#endregion
//#region src/QueryParams.ts
/** The parameters of a `query` or `gql` call of `query`. */
const queryParams = (query$1, method, options) => Effect.map(render(query$1), (text$4) => {
	const trace = method === "query" ? options?.trace : void 0;
	return Object.freeze(trace !== void 0 && trace.length > 0 ? [
		text$4.query,
		text$4.bindings,
		{ trace: [...trace] }
	] : [text$4.query, text$4.bindings]);
});

//#endregion
export { AccessName, AccessToken, Auth, BLOCK_THRESHOLD, BigDecimal, BlockReader, BoundExcluded, BoundIncluded, BoundQuery, ByteReader, Capability_exports as Capability, CborCodec, Columns, Database, DateTime, Decimal, Duration, F16, F32, FileRef, FlatBufferCodec, Float, Future, Geometry, GeometryCollection, GeometryLine, GeometryMultiLine, GeometryMultiPoint, GeometryMultiPolygon, GeometryPoint, GeometryPolygon, HttpQueryBudget, HttpTransport, I16, I32, I8, Interval, InvalidDateError, InvalidDecimalError, InvalidDurationError, InvalidNumberError, InvalidRecordIdError, InvalidRegexError, InvalidTableError, JsonCodec, Kind, LIVE_ACTIONS, LiveQueryId, MAXIMUM_VERSION, MAX_COLUMNS, MAX_DEPTH, MAX_FIXED, MAX_SHAPES, MAY_BE_ABSENT, MAY_BE_NULL, MINIMUM_VERSION, NO_SLOT, Namespace, PlainDate, PlainTime, Range, _RecordId as RecordId, _RecordIdRange as RecordIdRange, RefreshToken, Regex, SHAPED_TAG, VERSION as SHAPED_VERSION, Shape, ShapedBlock, ShapedCodec, ShapedFrameError, SizedNumber, Slices, SqonError, StringRecordId, Surreal, SurrealAlreadyExistsError, SurrealAuthResolverError, SurrealAuthenticationError, SurrealCallTerminatedError, SurrealConfigurationError, SurrealConnectError, SurrealConnectionUnavailableError, SurrealDecodeError, SurrealEncodeError, SurrealEndpointTerminatedError, SurrealExpressionError, SurrealHttpError, SurrealImportError, SurrealLiveClosedError, SurrealNotAllowedError, SurrealNotFoundError, SurrealProtocolError, SurrealQueryError, SurrealSerializationError, SurrealServerConnectionError, SurrealServerInternalError, SurrealThrownError, SurrealTimeoutError, SurrealTransactionOutcomeUnknownError, SurrealTransport, SurrealUnsuccessfulApiError, SurrealUnsupportedFeatureError, SurrealUnsupportedVersionError, SurrealUsageError, SurrealValidationError, TRACE_KINDS, _Table as Table, TextCodec, TextParseError, Timestamp, Transport_exports as Transport, U16, U32, U64, U8, UnsupportedValueError, Uuid, Value, WebSocketTransport, WireValueError, and, between, contains, containsAll, containsAny, containsNone, d, decodeRow, dedupeTrace, delivery, deliveryOf, deriveShape, eeq, eq, equals, err, escapeIdPart, escapeIdent, escapeNumber, escapeRangeBound, expr, gt, gte, httpEndpoint, inTransactionScope, inside, intersects, isHttpUrl, isSurrealError, isTransactionConflict, isTransactionHandle, isVersionSupported, isWebSocketUrl, joinTraces, jsonOnlyWireRejections, jsonify, kindOf, knn, lt, lte, matches, mergeBindings, mergeTraces, ne, not, ok, or, outside, protocolReasons, queryParams, r, raw, readServerError, readTrace, rpcMethods, s, serverFeatures, statement, statementTarget, surql, timeoutOf, toSurqlString, toSurqlString as toSurrealqlString, traceKindsOf, u, usageReasons, supports as versionSupports, webSocketEndpoint, wireRejections, writeBlock, writeRow };