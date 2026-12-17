# CBOR codecs

[← back to the README](../README.md) · [all guides](README.md)

`surreal4s-codec` implements SurrealDB 4.0's binary `cbor.2` wire protocol directly with zero third-party dependencies.
Case classes (including default parameter values), `enum`s and `sealed trait` ADTs derive codecs explicitly via
`Mirror.Of` and encode/decode straight to and from `CborWriter` and `CborReader` without an intermediate AST on the hot
path.

```scala
import surreal4s.*
import surreal4s.codec.{SurrealCodec, SurrealDecoder, SurrealEncoder}

enum RaceClass derives SurrealCodec:
  case Mx250
  case Mx450

final case class Specs(cc: Int, stroke: U8) derives SurrealCodec
final case class Machine(model: String, specs: Specs, tags: Set[String] = Set.empty) derives SurrealCodec
final case class ModelCount(model: String, total: Long) derives SurrealDecoder
```

* [Explicit derivation only](#explicit-derivation-only)
* [Enums, sealed ADTs and default field values](#enums-sealed-adts-and-default-field-values)
* [Built-in and SurrealDB 4.0 wire types](#built-in-and-surrealdb-40-wire-types)
* [`Option[A]` vs `Nullable[A]`](#optiona-vs-nullablea)
* [Temporal edge cases (`24:00:00` and infinities)](#temporal-edge-cases-240000-and-infinities)
* [`Record[A]` and `EdgeRecord[From, Data, To]`](#recorda-and-edgerecordfrom-data-to)
* [Field naming (`FieldNaming`)](#field-naming-fieldnaming)
* [Custom codecs (`imap`, `iemap`, `contramap`, `map`, `emap`)](#custom-codecs-imap-iemap-contramap-map-emap)
* [Strictness, `DecodingError` and `FieldPath`](#strictness-decodingerror-and-fieldpath)
* [Direct `CborCodec` helpers](#direct-cborcodec-helpers)

## Explicit derivation only

A type receives a `SurrealCodec`, `SurrealEncoder` or `SurrealDecoder` only when you write `derives SurrealCodec` (or
`derives SurrealEncoder` / `derives SurrealDecoder`) or define an explicit `given`. Nothing derives silently from merely
being a `Product` or `Sum`:

* Forgetting a codec on a nested field produces a compile error naming that type rather than silently synthesizing a
  codec.
* Read-only projections (such as `GROUP BY` output models) only need `derives SurrealDecoder`.
* `opaque type` wrappers keep whatever codec you put in their companion rather than borrowing the underlying type's
  representation.

## Enums, sealed ADTs and default field values

* **Parameterless `enum`s** (where every case is a singleton, such as `RaceClass` above) encode as CBOR text matching
  the case name (`"Mx250"`, `"Mx450"`).
* **Parameterized `enum`s and `sealed trait` ADTs** (including recursive ADTs) encode flat CBOR maps with `"_type"` set
  to the case label (`{"_type": "Lap", "number": 3, "seconds": 91.2}` for case classes, `{"_type": "PitStop"}` for
  singleton cases).
* **Default field values:** when a case class field has a Scala default (`tags: Vector[String] = Vector.empty`),
  decoding a CBOR object that omits that key evaluates the default instead of failing with `DecodingError.MissingField`.

## Built-in and SurrealDB 4.0 wire types

Every primitive, collection, standard duration and SurrealDB 4.0 `cbor.2` tagged type has a built-in `SurrealCodec`:

| Scala type | `cbor.2` wire representation | Notes |
| --- | --- | --- |
| `Boolean`, `String`, `Array[Byte]` | CBOR bool, text, byte string | UTF-8 validated on decode; unpaired UTF-16 surrogates rejected on encode |
| `Byte`, `Short`, `Int`, `Long` | CBOR int or Tags `180` (`i8`), `182` (`i16`), `184` (`i32`) | range-checked on decode (`NumericOverflow`) |
| `U8`, `U16`, `U32`, `U64` | Tags `181` (`u8`), `183` (`u16`), `185` (`u32`), `186` (`u64`) | lossless opaque wrappers (`from` / `unsafe`) |
| `F16`, `Float`, `Double` | Tag `187` (`f16`), Tag `188` (`f32`), CBOR `f64` | `Float` rejects lossy `f64` narrowing with `NumericOverflow`; `Double` accepts lossless widening from integers and decimals |
| `BigInt` | CBOR int, Tags `180`–`186`, RFC 8949 Tag `2`/`3`, or whole-number Tag `10`/`192` decimal | round-trips arbitrary precision beyond `u64` and below `i64` |
| `BigDecimal`, `SurrealDecimal`, `SurrealBigDecimal` | Tag `10` (decimal96 text) or Tag `192` (`bigdecimal` text) | pre-scanned up to 147,455 digits before allocating `BigDecimal` |
| `Instant` | Tag `12` (`[epochSeconds, nanos]`) | nanosecond precision preserved |
| `LocalDate`, `SurrealDate` | Tag `100` (`epochDays` int) | `SurrealDate` preserves `NegInfinity` and `Infinity` |
| `LocalTime`, `SurrealTime` | Tag `189` (`nanoOfDay` int) | `SurrealTime` preserves `24:00:00` (`SurrealTime.EndOfDay`) |
| `LocalDateTime`, `SurrealTimestamp` | Tag `190` (`[epochSeconds, nanos]`) | `SurrealTimestamp` preserves `NegInfinity` and `Infinity` |
| `SurrealInterval` | Tag `191` (`[months, days, micros]`) | |
| `SurrealDuration`, `FiniteDuration`, `java.time.Duration` | Tag `14` (`[seconds, nanos]`) | non-negative durations; `seconds: BigInt` up to `u64::MAX`, `toFiniteDuration` |
| `UUID` | Tag `37` (16-byte binary UUID) | |
| `SurrealRegex` | Tag `193` (pattern text) | |
| `FileRef(bucket, key)` | Tag `55` (`[bucket, key]`) | SurrealDB 4.0 normalizes keys with a leading `/` |
| `Set[A]` | Tag `56` (`cbor.2` set) | |
| `Geometry` (`Point`, `Line`, `Polygon`, `MultiPoint`, `MultiLine`, `MultiPolygon`, `Collection`) | Tags `88`–`94` | |
| `Bound[A]`, `SurrealRange[A]` | Tags `49` / `50` / `51` | inclusive, exclusive and unbounded bounds |
| `RecordId[A]`, `RecordRange[A]` | Tag `8` (`[table, key]`, or `[table, Tag 49]` for ranges) | plain strings are never coerced into `RecordId`; `RecordKey.Obj` compares order-independently |
| `Vector[A]`, `List[A]`, `Seq[A]` | CBOR array | |
| `Map[String, A]` | CBOR map | |
| `SurrealValue` | lossless AST for any `cbor.2` value | `SurrealValue.Bytes` implements structural `equals`/`hashCode`; `CborWriter` enforces `MaxNestingDepth = 128` |

## `Option[A]` vs `Nullable[A]`

SurrealDB distinguishes **absent / `NONE`** (CBOR Tag 6) from **explicit `NULL`** (CBOR simple value `null`):

* **`Option[A]`** is the everyday choice:
  * Encoding `None` omits the field from the CBOR map.
  * Decoding treats a missing key, CBOR Tag 6 `NONE`, and untagged `null` all as `None`.
* **`Nullable[A]`** (`Value(a)`, `Null`, `None`) is for schemas that distinguish `NULL` from `NONE`:
  * `Nullable.Value(a)` encodes `a`.
  * `Nullable.Null` encodes an explicit CBOR `null`.
  * `Nullable.None` omits the field on encode and reads missing keys or Tag 6 `NONE`.

## Temporal edge cases (`24:00:00` and infinities)

SurrealDB 4.0 represents three temporal values that `java.time` cannot hold:

* **End-of-day time `24:00:00`** (`86_400_000_000_000` nanos): decoding into `LocalTime` fails cleanly with a
  `DecodingError` advising `SurrealTime`. Use `SurrealTime` (`SurrealTime.EndOfDay`) to round-trip it losslessly.
* **Infinite dates and timestamps**: decoding `-inf` or `+inf` into `LocalDate` or `LocalDateTime` fails cleanly. Use
  `SurrealDate` (`NegInfinity`, `Value`, `Infinity`) or `SurrealTimestamp` (`NegInfinity`, `Value`, `Infinity`) when
  columns can hold infinities.

## `Record[A]` and `EdgeRecord[From, Data, To]`

Domain models stay free of `id`, `in` and `out`:

* `SurrealDecoder.recordDecoder[A](expectedTable)` reads the `"id"` field as a typed `RecordId[A]` (checking that its
  table matches `expectedTable` when given, failing with `DecodingError.TableMismatch` otherwise, and stamping the
  active `FieldNaming` onto the returned `RecordId`) and decodes the remaining fields into `A`.
* `SurrealDecoder.edgeRecordDecoder[From, Data, To](expectedTable)` extracts `"id"`, `"in"` and `"out"` as typed
  `RecordId`s and decodes the remaining fields into `Data`.

## Field naming (`FieldNaming`)

By default, Scala field names are written verbatim (`FieldNaming.identity`). Pass a `FieldNaming` to `Table`, `Edge`,
`ClientSettings.withFieldNaming`, `Read.withNaming` or `LiveRead.withNaming`:

```scala
import surreal4s.codec.FieldNaming

val snake   = FieldNaming.snakeCase                                    // homeCountry -> home_country
val kebab   = FieldNaming.kebabCase                                    // homeCountry -> home-country
val custom  = FieldNaming.snakeCase.withOverride("userId", "user_id")
val riders  = Table[Rider]("rider", FieldNaming.snakeCase)
```

`FieldNaming.snakeCase` handles acronym boundaries (`userID` → `user_id`, `HTTPStatus` → `http_status`). Predicates,
sorts, updates, `Table.id(...)` operations and `sql"..."` `Field` interpolation all render through the same
`FieldNaming`.

## Custom codecs (`imap`, `iemap`, `contramap`, `map`, `emap`)

Wrap primitive or derived codecs for `opaque type`s and validated value classes:

```scala
import surreal4s.codec.SurrealCodec

opaque type CountryCode = String

object CountryCode:
  def from(raw: String): Either[String, CountryCode] =
    if raw.length == 2 && raw.forall(_.isUpper)
    then Right(raw)
    else Left(s"Expected 2-letter uppercase ISO country code, got '$raw'")

  extension (code: CountryCode) def value: String = code

  given SurrealCodec[CountryCode] =
    SurrealCodec[String].iemap(from)(_.value)
```

* `imap` transforms total bidirectional wrappers.
* `iemap` (and `SurrealDecoder.emap`) turns `Left(msg)` into `DecodingError.ValidationFailed(path, msg)` carrying the
  exact `FieldPath` where decoding failed.
* `SurrealEncoder.contramap` and `SurrealDecoder.map` adapt one-way encoders and decoders.

## Strictness, `DecodingError` and `FieldPath`

Every decoding failure returns a structured `DecodingError` with a rendered `FieldPath` (for example
`$.items[2].specs.cc`):

| Case | Raised when |
| --- | --- |
| `NumericOverflow(path, observed, targetType)` | a wire integer, float or decimal exceeds or loses precision in the target Scala type |
| `UnknownTag(path, tag)` | a decoded field carries an unsupported CBOR tag (unused fields with unknown tags are skipped safely without breaking projections or sibling elements) |
| `TypeMismatch(path, expected, actual)` | wire major type or tag does not match the target type |
| `MissingField(path, field, expectedType)` | a required field with no default value is absent |
| `InvalidRecordId(path, detail)` | malformed Tag 8 record ID |
| `TableMismatch(path, expected, actual)` | a `Record[A]` or `EdgeRecord` arrived from an unexpected table |
| `DuplicateKey(path, key)` | duplicate map key in a CBOR object |
| `MalformedCbor(path, detail)` | truncated, invalid UTF-8, overflowed length header or non-well-formed CBOR bytes |
| `ValidationFailed(path, detail)` | `iemap`/`emap` validation or BigDecimal digit-limit guard rejected a value |

## Direct `CborCodec` helpers

For tests or tools that encode and decode CBOR outside a WebSocket connection, `CborCodec` exposes pure helpers:

```scala
import surreal4s.codec.{CborCodec, FieldNaming}

val bytes: Array[Byte]                       = CborCodec.encode(Rider("Jett", "AU"), FieldNaming.snakeCase)
val decoded: Either[DecodingError, Rider]    = CborCodec.decode[Rider](bytes, FieldNaming.snakeCase)
val ast: Either[DecodingError, SurrealValue] = CborCodec.decodeValue(bytes)
```
