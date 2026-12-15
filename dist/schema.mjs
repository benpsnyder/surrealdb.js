import * as Schema from "effect/Schema";
import * as Option from "effect/Option";
import * as SchemaGetter from "effect/SchemaGetter";
import * as Effect from "effect/Effect";
import * as SchemaIssue from "effect/SchemaIssue";
import { DateTime, Decimal, Duration, F16, F32, FileRef, Float, Geometry, GeometryCollection, GeometryLine, GeometryMultiLine, GeometryMultiPoint, GeometryMultiPolygon, GeometryPoint, GeometryPolygon, I16, I32, I8, Range, RecordId, RecordIdRange, StringRecordId, Table, U16, U32, U64, U8, Uuid } from "./index.mjs";

//#region src/schema/brands.ts
/** A name the server checks. It may hold any text but must not be empty. */
const Name = Schema.String.check(Schema.isNonEmpty());
/** A token as the server issues it: text that is not empty, held redacted from the moment it is read. */
const Token = Schema.RedactedFromValue(Schema.String.check(Schema.isNonEmpty()), { disallowEncode: true });
/** The name of a namespace. Decodes into `Namespace`. */
const NamespaceFromString = Name.pipe(Schema.brand("surrealdb/Namespace"));
/** The name of a database. Decodes into `Database`. */
const DatabaseFromString = Name.pipe(Schema.brand("surrealdb/Database"));
/** The name of an access method. Decodes into `AccessName`. */
const AccessNameFromString = Name.pipe(Schema.brand("surrealdb/AccessName"));
/** An access token. Decodes text into a redacted `AccessToken`, and refuses to encode one. */
const AccessTokenFromString = Token.pipe(Schema.brand("surrealdb/AccessToken"));
/** A refresh token. Decodes text into a redacted `RefreshToken`, and refuses to encode one. */
const RefreshTokenFromString = Token.pipe(Schema.brand("surrealdb/RefreshToken"));
/** The id of a live query, as the server writes it: a UUID. Decodes into `LiveQueryId`. */
const LiveQueryIdFromString = Schema.String.check(Schema.isUUID()).pipe(Schema.brand("surrealdb/LiveQueryId"));

//#endregion
//#region src/schema/none.ts
const NoneAsAbsent = (schema) => Schema.optional(schema).pipe(Schema.decodeTo(Schema.optionalKey(Schema.toType(schema)), {
	decode: SchemaGetter.transformOptional(Option.filter((value) => value !== void 0)),
	encode: SchemaGetter.transformOptional((value) => value)
}));

//#endregion
//#region src/schema/values.ts
/** Any table. */
const TableSchema = Schema.instanceOf(Table, { identifier: "Table" });
/** A table of this name, typed by it. */
const TableOf = (name) => Schema.declare((input) => input instanceof Table && input.name === name, { identifier: `Table<${name}>` });
/** Any record id. */
const RecordIdSchema = Schema.instanceOf(RecordId, { identifier: "RecordId" });
/**
* A record id of this table, typed by it. A record id of another table is refused, so a link to
* the wrong table is found where the answer is read.
*/
const RecordIdOf = (table) => Schema.declare((input) => input instanceof RecordId && input.table.name === table, { identifier: `RecordId<${table}>` });
/** A record id written as text, `table:id`, which the server parses. */
const StringRecordIdSchema = Schema.instanceOf(StringRecordId, { identifier: "StringRecordId" });
/** A range of record ids in one table. */
const RecordIdRangeSchema = Schema.instanceOf(RecordIdRange, { identifier: "RecordIdRange" });
const DateTimeSchema = Schema.instanceOf(DateTime, { identifier: "DateTime" });
const DurationSchema = Schema.instanceOf(Duration, { identifier: "Duration" });
const DecimalSchema = Schema.instanceOf(Decimal, { identifier: "Decimal" });
const UuidSchema = Schema.instanceOf(Uuid, { identifier: "Uuid" });
const FileRefSchema = Schema.instanceOf(FileRef, { identifier: "FileRef" });
const RangeSchema = Schema.instanceOf(Range, { identifier: "Range" });
/**
* A value read from its text by a constructor that throws when the text does not parse, and
* written back with `toString`. A throw is the parser's refusal, so it becomes the schema's issue.
*/
const fromString = (to, parse, what) => Schema.String.pipe(Schema.decodeTo(to, {
	decode: SchemaGetter.transformEffect((text, options) => Effect.try({
		try: () => parse(text),
		catch: () => new SchemaIssue.InvalidValue({ message: `not a ${what}: ${JSON.stringify(text)}` }, text, options)
	})),
	encode: SchemaGetter.transform((value) => value.toString())
}));
/** A datetime from its ISO text. */
const DateTimeFromString = fromString(DateTimeSchema, (text) => new DateTime(text), "datetime");
/** A duration from its SurrealQL text, such as `1h30m`. */
const DurationFromString = fromString(DurationSchema, (text) => new Duration(text), "duration");
/** A decimal from its text, without the loss of a float. */
const DecimalFromString = fromString(DecimalSchema, (text) => new Decimal(text), "decimal");
/** A UUID from its text. */
const UuidFromString = fromString(UuidSchema, (text) => new Uuid(text), "UUID");
const GeometrySchema = Schema.instanceOf(Geometry, { identifier: "Geometry" });
const GeometryPointSchema = Schema.instanceOf(GeometryPoint, { identifier: "GeometryPoint" });
const GeometryLineSchema = Schema.instanceOf(GeometryLine, { identifier: "GeometryLine" });
const GeometryPolygonSchema = Schema.instanceOf(GeometryPolygon, { identifier: "GeometryPolygon" });
const GeometryMultiPointSchema = Schema.instanceOf(GeometryMultiPoint, { identifier: "GeometryMultiPoint" });
const GeometryMultiLineSchema = Schema.instanceOf(GeometryMultiLine, { identifier: "GeometryMultiLine" });
const GeometryMultiPolygonSchema = Schema.instanceOf(GeometryMultiPolygon, { identifier: "GeometryMultiPolygon" });
const GeometryCollectionSchema = Schema.instanceOf(GeometryCollection, { identifier: "GeometryCollection" });
/**
* Each `FromNumber` schema makes the requested numeric value. The constructor checks
* any width restriction. A plain Float leaves the number at its original precision.
*/
const numeric = (Class, make, what) => {
	const self = Schema.declare((input) => input instanceof Class, { identifier: what });
	const fromNumber = Schema.Number.pipe(Schema.decodeTo(self, {
		decode: SchemaGetter.transformEffect((value, options) => Effect.try({
			try: () => make(value),
			catch: () => new SchemaIssue.InvalidValue({ message: `${value} does not fit ${what}` }, value, options)
		})),
		encode: SchemaGetter.transform((sizedValue) => Number(sizedValue.value))
	}));
	return [self, fromNumber];
};
/** A float with explicit wire kind. Primitive numbers still use Schema.Number. */
const [FloatSchema, FloatFromNumber] = numeric(Float, (value) => new Float(value), "Float");
const [I8Schema, I8FromNumber] = numeric(I8, (value) => new I8(value), "I8");
const [U8Schema, U8FromNumber] = numeric(U8, (value) => new U8(value), "U8");
const [I16Schema, I16FromNumber] = numeric(I16, (value) => new I16(value), "I16");
const [U16Schema, U16FromNumber] = numeric(U16, (value) => new U16(value), "U16");
const [I32Schema, I32FromNumber] = numeric(I32, (value) => new I32(value), "I32");
const [U32Schema, U32FromNumber] = numeric(U32, (value) => new U32(value), "U32");
const [U64Schema, U64FromNumber] = numeric(U64, (value) => new U64(value), "U64");
const [F16Schema, F16FromNumber] = numeric(F16, (value) => new F16(value), "F16");
const [F32Schema, F32FromNumber] = numeric(F32, (value) => new F32(value), "F32");

//#endregion
export { AccessNameFromString, AccessTokenFromString, DatabaseFromString, DateTimeFromString, DateTimeSchema, DecimalFromString, DecimalSchema, DurationFromString, DurationSchema, F16FromNumber, F16Schema, F32FromNumber, F32Schema, FileRefSchema, FloatFromNumber, FloatSchema, GeometryCollectionSchema, GeometryLineSchema, GeometryMultiLineSchema, GeometryMultiPointSchema, GeometryMultiPolygonSchema, GeometryPointSchema, GeometryPolygonSchema, GeometrySchema, I16FromNumber, I16Schema, I32FromNumber, I32Schema, I8FromNumber, I8Schema, LiveQueryIdFromString, NamespaceFromString, NoneAsAbsent, RangeSchema, RecordIdOf, RecordIdRangeSchema, RecordIdSchema, RefreshTokenFromString, StringRecordIdSchema, TableOf, TableSchema, U16FromNumber, U16Schema, U32FromNumber, U32Schema, U64FromNumber, U64Schema, U8FromNumber, U8Schema, UuidFromString, UuidSchema };