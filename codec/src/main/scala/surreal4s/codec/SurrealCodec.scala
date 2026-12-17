package surreal4s.codec

import java.util.UUID
import java.time.{Duration as JDuration, Instant, LocalDate, LocalDateTime, LocalTime}

import scala.deriving.Mirror
import scala.collection.mutable
import scala.concurrent.duration.FiniteDuration
import scala.compiletime.{constValue, constValueTuple, erasedValue, summonAll, summonFrom}

import surreal4s.*
import surreal4s.codec.internal.{CborValidation, CodecDefaultsMacro}

trait SurrealEncoder[A]:
  def encode(value: A, writer: CborWriter, naming: FieldNaming): Unit
  def isOmitted(value: A): Boolean   = false
  def productFieldNames: Set[String] = Set.empty

  def contramap[B](f: B => A): SurrealEncoder[B] =
    val self = this
    new SurrealEncoder[B]:
      def encode(value: B, writer: CborWriter, naming: FieldNaming): Unit =
        self.encode(f(value), writer, naming)

trait SurrealDecoder[A]:
  def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, A]
  def missingValue: Option[A]        = None
  def productFieldNames: Set[String] = Set.empty
  def typeName: String

  def map[B](f: A => B): SurrealDecoder[B] =
    val self = this
    new SurrealDecoder[B]:
      def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, B] =
        self.decode(reader, path, naming).map(f)
      override def missingValue: Option[B]                                                           = self.missingValue.map(f)
      def typeName: String                                                                           = self.typeName

  def emap[B](f: A => Either[String, B]): SurrealDecoder[B] =
    val self = this
    new SurrealDecoder[B]:
      def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, B] =
        self.decode(reader, path, naming).flatMap { a =>
          f(a).left.map(DecodingError.ValidationFailed(path, _))
        }
      def typeName: String                                                                           = self.typeName

trait SurrealCodec[A] extends SurrealEncoder[A], SurrealDecoder[A]:
  override def productFieldNames: Set[String] = Set.empty

  def imap[B](f: A => B)(g: B => A): SurrealCodec[B] =
    val self = this
    new SurrealCodec[B]:
      def encode(value: B, writer: CborWriter, naming: FieldNaming): Unit                            =
        self.encode(g(value), writer, naming)
      def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, B] =
        self.decode(reader, path, naming).map(f)
      override def missingValue: Option[B]                                                           = self.missingValue.map(f)
      def typeName: String                                                                           = self.typeName

  def iemap[B](f: A => Either[String, B])(g: B => A): SurrealCodec[B] =
    val self = this
    new SurrealCodec[B]:
      def encode(value: B, writer: CborWriter, naming: FieldNaming): Unit                            =
        self.encode(g(value), writer, naming)
      def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, B] =
        self.decode(reader, path, naming).flatMap { a =>
          f(a).left.map(DecodingError.ValidationFailed(path, _))
        }
      def typeName: String                                                                           = self.typeName

object SurrealEncoder:
  private[codec] trait ProductEncoder[A] extends SurrealEncoder[A]:
    def encodeWithDiscriminator(value: A, discKey: String, discValue: String, writer: CborWriter, naming: FieldNaming): Unit

  inline def apply[A](using enc: SurrealEncoder[A]): SurrealEncoder[A] = enc

  inline def derived[A](using m: Mirror.Of[A]): SurrealEncoder[A] =
    inline m match
      case p: Mirror.ProductOf[A] => derivedProduct[A](using p)
      case s: Mirror.SumOf[A]     => derivedSum[A](using s)

  inline def derivedProduct[A](using m: Mirror.ProductOf[A]): SurrealEncoder[A] =
    val labels   = constValueTuple[m.MirroredElemLabels].toList.asInstanceOf[List[String]].toArray
    val encoders = summonAll[Tuple.Map[m.MirroredElemTypes, SurrealEncoder]].toList.asInstanceOf[List[SurrealEncoder[Any]]].toArray
    productEncoder[A](labels, encoders)

  inline def derivedSum[A](using m: Mirror.SumOf[A]): SurrealEncoder[A] =
    val labels     = constValueTuple[m.MirroredElemLabels].toList.asInstanceOf[List[String]].toArray
    val singletons = sumIsSingleton[m.MirroredElemTypes].toArray
    sumEncoder[A](
      ordinalOf = m.ordinal,
      labels = labels,
      singletons = singletons,
      caseEncoders = sumCaseEncoders[m.MirroredElemTypes].toArray,
    )

  private inline def isSingletonCase[H]: Boolean =
    summonFrom {
      case _: ValueOf[H] => true
      case _             => false
    }

  private inline def sumIsSingleton[T <: Tuple]: List[Boolean] =
    inline erasedValue[T] match
      case _: EmptyTuple => Nil
      case _: (h *: t)   => isSingletonCase[h] :: sumIsSingleton[t]

  private inline def caseEncoderOf[H]: SurrealEncoder[Any] =
    summonFrom {
      case _: ValueOf[H]          => null.asInstanceOf[SurrealEncoder[Any]]
      case e: SurrealEncoder[H]   => e.asInstanceOf[SurrealEncoder[Any]]
      case p: Mirror.ProductOf[H] => derivedProduct[H](using p).asInstanceOf[SurrealEncoder[Any]]
      case s: Mirror.SumOf[H]     => derivedSum[H](using s).asInstanceOf[SurrealEncoder[Any]]
    }

  private inline def sumCaseEncoders[T <: Tuple]: List[SurrealEncoder[Any]] =
    inline erasedValue[T] match
      case _: EmptyTuple => Nil
      case _: (h *: t)   => caseEncoderOf[h] :: sumCaseEncoders[t]

  def productEncoder[A](
      labels: Array[String],
      encoders: Array[SurrealEncoder[Any]],
  ): SurrealEncoder[A] =
    val fieldNameSet = labels.toSet
    val wire         = WireNames(labels)
    new ProductEncoder[A]:
      override val productFieldNames: Set[String] = fieldNameSet

      def encode(value: A, writer: CborWriter, naming: FieldNaming): Unit =
        write(value.asInstanceOf[Product], null, null, writer, naming)

      def encodeWithDiscriminator(value: A, discKey: String, discValue: String, writer: CborWriter, naming: FieldNaming): Unit =
        write(value.asInstanceOf[Product], discKey, discValue, writer, naming)

      private def write(value: Product, discKey: String, discValue: String, writer: CborWriter, naming: FieldNaming): Unit =
        val keys   = wire.of(naming).keys
        val n      = labels.length
        val extra  = if discKey == null then 0 else 1
        val small  = n + extra < 24
        val header = writer.size
        writer.writeMapHeader(if small then 0 else extra + present(value))
        if discKey != null then
          writer.writeText(discKey)
          writer.writeText(discValue)
        var count  = extra
        var i      = 0
        while i < n do
          val elem    = value.productElement(i)
          val encoder = encoders(i)
          if !encoder.isOmitted(elem) then
            writer.writeRawCbor(keys(i))
            encoder.encode(elem, writer, naming)
            count += 1
          i += 1
        if small
        then writer.setSmallMapHeader(header, count)
      end write

      private def present(value: Product): Int =
        var count = 0
        var i     = 0
        while i < labels.length do
          if !encoders(i).isOmitted(value.productElement(i))
          then count += 1
          i += 1
        count
  end productEncoder

  def sumEncoder[A](
      ordinalOf: A => Int,
      labels: Array[String],
      singletons: Array[Boolean],
      caseEncoders: => Array[SurrealEncoder[Any]],
  ): SurrealEncoder[A] =
    val allSingletons = singletons.forall(identity)
    new SurrealEncoder[A]:
      private lazy val resolved = caseEncoders

      def encode(value: A, writer: CborWriter, naming: FieldNaming): Unit =
        val ord = ordinalOf(value)
        val lbl = labels(ord)
        if allSingletons then writer.writeText(lbl)
        else if singletons(ord) then
          writer.writeMapHeader(1)
          writer.writeText("_type")
          writer.writeText(lbl)
        else
          resolved(ord) match
            case pe: ProductEncoder[Any @unchecked] =>
              pe.encodeWithDiscriminator(value, "_type", lbl, writer, naming)
            case other                              =>
              writer.writeMapHeader(2)
              writer.writeText("_type")
              writer.writeText(lbl)
              writer.writeText("value")
              other.encode(value, writer, naming)

  given boolean: SurrealEncoder[Boolean]                     = SurrealCodec.boolean
  given byte: SurrealEncoder[Byte]                           = SurrealCodec.byte
  given short: SurrealEncoder[Short]                         = SurrealCodec.short
  given int: SurrealEncoder[Int]                             = SurrealCodec.int
  given long: SurrealEncoder[Long]                           = SurrealCodec.long
  given float: SurrealEncoder[Float]                         = SurrealCodec.float
  given double: SurrealEncoder[Double]                       = SurrealCodec.double
  given string: SurrealEncoder[String]                       = SurrealCodec.string
  given bytes: SurrealEncoder[Array[Byte]]                   = SurrealCodec.bytes
  given uuid: SurrealEncoder[UUID]                           = SurrealCodec.uuid
  given instant: SurrealEncoder[Instant]                     = SurrealCodec.instant
  given localDate: SurrealEncoder[LocalDate]                 = SurrealCodec.localDate
  given localTime: SurrealEncoder[LocalTime]                 = SurrealCodec.localTime
  given localDateTime: SurrealEncoder[LocalDateTime]         = SurrealCodec.localDateTime
  given bigDecimal: SurrealEncoder[BigDecimal]               = SurrealCodec.bigDecimal
  given bigInt: SurrealEncoder[BigInt]                       = SurrealCodec.bigInt
  given u8: SurrealEncoder[U8]                               = SurrealCodec.u8
  given u16: SurrealEncoder[U16]                             = SurrealCodec.u16
  given u32: SurrealEncoder[U32]                             = SurrealCodec.u32
  given u64: SurrealEncoder[U64]                             = SurrealCodec.u64
  given f16: SurrealEncoder[F16]                             = SurrealCodec.f16
  given surrealDate: SurrealEncoder[SurrealDate]             = SurrealCodec.surrealDate
  given surrealTime: SurrealEncoder[SurrealTime]             = SurrealCodec.surrealTime
  given surrealTimestamp: SurrealEncoder[SurrealTimestamp]   = SurrealCodec.surrealTimestamp
  given surrealInterval: SurrealEncoder[SurrealInterval]     = SurrealCodec.surrealInterval
  given surrealDuration: SurrealEncoder[SurrealDuration]     = SurrealCodec.surrealDuration
  given finiteDuration: SurrealEncoder[FiniteDuration]       = SurrealCodec.finiteDuration
  given javaDuration: SurrealEncoder[JDuration]              = SurrealCodec.javaDuration
  given surrealDecimal: SurrealEncoder[SurrealDecimal]       = SurrealCodec.surrealDecimal
  given surrealBigDecimal: SurrealEncoder[SurrealBigDecimal] = SurrealCodec.surrealBigDecimal
  given surrealRegex: SurrealEncoder[SurrealRegex]           = SurrealCodec.surrealRegex
  given fileRef: SurrealEncoder[FileRef]                     = SurrealCodec.fileRef
  given geometry: SurrealEncoder[Geometry]                   = SurrealCodec.geometry
  given surrealValue: SurrealEncoder[SurrealValue]           = SurrealCodec.surrealValue

  given recordId: [A] => SurrealEncoder[RecordId[A]] = SurrealCodec.recordId[A]

  given option: [A] => (enc: SurrealEncoder[A]) => SurrealEncoder[Option[A]] =
    new SurrealEncoder[Option[A]]:
      override def isOmitted(value: Option[A]): Boolean                           = value.isEmpty
      def encode(value: Option[A], writer: CborWriter, naming: FieldNaming): Unit =
        value match
          case Some(v) => enc.encode(v, writer, naming)
          case None    => writer.writeNone()

  given nullable: [A] => (enc: SurrealEncoder[A]) => SurrealEncoder[Nullable[A]] =
    new SurrealEncoder[Nullable[A]]:
      def encode(value: Nullable[A], writer: CborWriter, naming: FieldNaming): Unit =
        value match
          case Nullable.Value(v) => enc.encode(v, writer, naming)
          case Nullable.Null     => writer.writeNull()
          case Nullable.None     => writer.writeNone()

  given vector: [A] => (enc: SurrealEncoder[A]) => SurrealEncoder[Vector[A]] =
    new SurrealEncoder[Vector[A]]:
      def encode(value: Vector[A], writer: CborWriter, naming: FieldNaming): Unit =
        writer.writeArrayHeader(value.size)
        value.foreach(enc.encode(_, writer, naming))

  given list: [A] => (enc: SurrealEncoder[A]) => SurrealEncoder[List[A]] =
    new SurrealEncoder[List[A]]:
      def encode(value: List[A], writer: CborWriter, naming: FieldNaming): Unit =
        writer.writeArrayHeader(value.size)
        value.foreach(enc.encode(_, writer, naming))

  given set: [A] => (enc: SurrealEncoder[A]) => SurrealEncoder[Set[A]] =
    new SurrealEncoder[Set[A]]:
      def encode(value: Set[A], writer: CborWriter, naming: FieldNaming): Unit =
        writer.writeTag(56L)
        writer.writeArrayHeader(value.size)
        value.foreach(enc.encode(_, writer, naming))

  given stringMap: [A] => (enc: SurrealEncoder[A]) => SurrealEncoder[Map[String, A]] =
    new SurrealEncoder[Map[String, A]]:
      def encode(value: Map[String, A], writer: CborWriter, naming: FieldNaming): Unit =
        writer.writeMapHeader(value.size)
        value.foreach { case (k, v) =>
          writer.writeText(k)
          enc.encode(v, writer, naming)
        }

  given surrealRange: [A] => (enc: SurrealEncoder[A]) => SurrealEncoder[SurrealRange[A]] =
    new SurrealEncoder[SurrealRange[A]]:
      def encode(value: SurrealRange[A], writer: CborWriter, naming: FieldNaming): Unit =
        writer.writeTag(49L)
        writer.writeArrayHeader(2)
        writer.writeBound(value.start, enc.encode(_, writer, naming))
        writer.writeBound(value.end, enc.encode(_, writer, naming))

object SurrealDecoder:
  inline def apply[A](using dec: SurrealDecoder[A]): SurrealDecoder[A] = dec

  private final class ArrayProduct(private val elems: Array[Any]) extends Product:
    def canEqual(that: Any): Boolean = that.isInstanceOf[ArrayProduct]
    def productArity: Int            = elems.length
    def productElement(n: Int): Any  = elems(n)

  inline def derived[A](using m: Mirror.Of[A]): SurrealDecoder[A] =
    inline m match
      case p: Mirror.ProductOf[A] => derivedProduct[A](using p)
      case s: Mirror.SumOf[A]     => derivedSum[A](using s)

  inline def derivedProduct[A](using m: Mirror.ProductOf[A]): SurrealDecoder[A] =
    val name     = constValue[m.MirroredLabel]
    val labels   = constValueTuple[m.MirroredElemLabels].toList.asInstanceOf[List[String]].toArray
    val decoders = summonAll[Tuple.Map[m.MirroredElemTypes, SurrealDecoder]].toList.asInstanceOf[List[SurrealDecoder[Any]]].toArray
    val defaults = CodecDefaultsMacro.defaultsOf[A]
    productDecoder[A](name, labels, decoders, m.fromProduct, defaults)

  inline def derivedSum[A](using m: Mirror.SumOf[A]): SurrealDecoder[A] =
    val name       = constValue[m.MirroredLabel]
    val labels     = constValueTuple[m.MirroredElemLabels].toList.asInstanceOf[List[String]].toArray
    val singletons = sumSingletonValues[m.MirroredElemTypes, A].toArray
    sumDecoder[A](
      name = name,
      labels = labels,
      singletonValues = singletons,
      caseDecoders = sumCaseDecoders[m.MirroredElemTypes].toArray,
    )

  private inline def singletonValueOf[H, A]: Option[A] =
    summonFrom {
      case v: ValueOf[H] => Some(v.value.asInstanceOf[A])
      case _             => None
    }

  private inline def sumSingletonValues[T <: Tuple, A]: List[Option[A]] =
    inline erasedValue[T] match
      case _: EmptyTuple => Nil
      case _: (h *: t)   => singletonValueOf[h, A] :: sumSingletonValues[t, A]

  private inline def caseDecoderOf[H]: SurrealDecoder[Any] =
    summonFrom {
      case _: ValueOf[H]          => null.asInstanceOf[SurrealDecoder[Any]]
      case d: SurrealDecoder[H]   => d.asInstanceOf[SurrealDecoder[Any]]
      case p: Mirror.ProductOf[H] => derivedProduct[H](using p).asInstanceOf[SurrealDecoder[Any]]
      case s: Mirror.SumOf[H]     => derivedSum[H](using s).asInstanceOf[SurrealDecoder[Any]]
    }

  private inline def sumCaseDecoders[T <: Tuple]: List[SurrealDecoder[Any]] =
    inline erasedValue[T] match
      case _: EmptyTuple => Nil
      case _: (h *: t)   => caseDecoderOf[h] :: sumCaseDecoders[t]

  private[codec] trait ProductDecoder[A] extends SurrealDecoder[A]

  def productDecoder[A](
      name: String,
      labels: Array[String],
      decoders: Array[SurrealDecoder[Any]],
      fromProduct: Product => A,
      defaults: Array[Option[() => Any]] = Array.empty,
  ): SurrealDecoder[A] =
    val fieldNameSet = labels.toSet
    val wire         = WireNames(labels)
    new ProductDecoder[A]:
      val typeName: String                        = name
      override val productFieldNames: Set[String] = fieldNameSet
      private val order: Array[Int]               = Array.range(0, labels.length)

      def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, A] =
        reader.readMapHeader(path) match
          case Left(err)    => Left(err)
          case Right(count) => readFields(reader, path, naming, wire.of(naming), count)

      private def readFields(reader: CborReader, path: FieldPath, naming: FieldNaming, names: WireNames.Names, count: Int): Either[DecodingError, A] =
        val n                    = labels.length
        val slots                = new Array[Any](n)
        val filled               = new Array[Boolean](n)
        val unknown              = SeenKeys()
        var position             = 0
        var remaining            = count
        var error: DecodingError = null
        while error == null && (if count < 0 then !reader.isBreak else remaining > 0) do
          val found = knownKey(reader, names, position)
          if found >= 0 then
            if filled(found) then error = DecodingError.DuplicateKey(path, names.wire(found))
            else
              decoders(found).decode(reader, FieldPath.Root, naming) match
                case Right(value) =>
                  slots(found) = value
                  filled(found) = true
                case Left(err)    => error = err.within(path.field(names.wire(found)))
          else
            reader.readMapKey(path) match
              case Left(err)  => error = err
              case Right(key) =>
                names.index.get(key) match
                  case Some(idx) =>
                    if filled(idx) then error = DecodingError.DuplicateKey(path, key)
                    else
                      decoders(idx).decode(reader, FieldPath.Root, naming) match
                        case Right(value) =>
                          slots(idx) = value
                          filled(idx) = true
                        case Left(err)    => error = err.within(path.field(key))
                  case None      =>
                    if !unknown.add(key) then error = DecodingError.DuplicateKey(path, key)
                    else
                      reader.skipValue(FieldPath.Root) match
                        case Left(err) => error = err.within(path.field(key))
                        case Right(_)  => ()
          end if
          position += 1
          remaining -= 1
        end while
        if error == null && count < 0 then
          reader.consumeBreak(path) match
            case Left(err) => error = err
            case Right(_)  => ()
        var i                    = 0
        while i < n && error == null do
          if !filled(i) then
            if i < defaults.length && defaults(i).isDefined then slots(i) = defaults(i).get()
            else
              decoders(i).missingValue match
                case Some(value) => slots(i) = value
                case None        => error = DecodingError.MissingField(path.field(names.wire(i)), names.wire(i), decoders(i).typeName)
          i += 1
        if error == null
        then Right(fromProduct(new ArrayProduct(slots)))
        else Left(error)
      end readFields

      private def knownKey(reader: CborReader, names: WireNames.Names, position: Int): Int =
        val keys = names.keys
        if !names.distinct then -1
        else
          val expected = if position < order.length then order(position) else -1
          if expected >= 0 && reader.skipKey(keys(expected)) then expected
          else
            var i = 0
            while i < keys.length && !reader.skipKey(keys(i)) do i += 1
            if i == keys.length then -1
            else
              if position < order.length
              then order(position) = i
              i
      end knownKey
  end productDecoder

  def sumDecoder[A](
      name: String,
      labels: Array[String],
      singletonValues: Array[Option[A]],
      caseDecoders: => Array[SurrealDecoder[Any]],
  ): SurrealDecoder[A] =
    val indexByLabel = labels.zipWithIndex.toMap
    new SurrealDecoder[A]:
      val typeName: String      = name
      private lazy val resolved = caseDecoders

      def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, A] =
        reader.peekByte(path).flatMap { b =>
          val major = b >>> 5
          if major == 3 then
            reader.readString(path).flatMap { tag =>
              indexByLabel.get(tag) match
                case Some(idx) =>
                  singletonValues(idx) match
                    case Some(v) => Right(v)
                    case None    => Left(DecodingError.ValidationFailed(path, s"Case '$tag' of $name requires an object payload"))
                case None      => Left(DecodingError.ValidationFailed(path, s"Unknown $name case '$tag'"))
            }
          else if major == 5 then
            val mapStart = reader.position
            reader.readMapHeader(path).flatMap { count =>
              val seenKeys  = mutable.HashSet.empty[String]
              var remaining = count
              var discOpt   = Option.empty[String]
              var valPosOpt = Option.empty[Int]
              var error     = Option.empty[DecodingError]
              var done      = false
              while !done && error.isEmpty do
                if count < 0 then
                  if reader.isBreak then
                    reader.consumeBreak(path) match
                      case Left(err) => error = Some(err)
                      case Right(_)  => done = true
                else if remaining <= 0 then done = true
                if !done && error.isEmpty then
                  reader.readMapKey(path) match
                    case Left(err)  => error = Some(err)
                    case Right(key) =>
                      if !seenKeys.add(key) then error = Some(DecodingError.DuplicateKey(path, key))
                      else if key == "_type" then
                        reader.readString(path.field("_type")) match
                          case Left(err) => error = Some(err)
                          case Right(s)  => discOpt = Some(s)
                      else if key == "value" then
                        valPosOpt = Some(reader.position)
                        reader.skipValue(path.field("value")) match
                          case Left(err) => error = Some(err)
                          case Right(_)  => ()
                      else
                        reader.skipValue(FieldPath.Root) match
                          case Left(err) => error = Some(err.within(path.field(key)))
                          case Right(_)  => ()
                      if count >= 0
                      then remaining -= 1
              val mapEnd    = reader.position
              error match
                case Some(err) => Left(err)
                case None      =>
                  discOpt match
                    case None      => Left(DecodingError.MissingField(path.field("_type"), "_type", "String"))
                    case Some(tag) =>
                      indexByLabel.get(tag) match
                        case None      => Left(DecodingError.ValidationFailed(path.field("_type"), s"Unknown $name case '$tag'"))
                        case Some(idx) =>
                          singletonValues(idx) match
                            case Some(v) => Right(v)
                            case None    =>
                              val dec = resolved(idx)
                              dec match
                                case _: ProductDecoder[?] =>
                                  reader.seek(mapStart)
                                  dec.decode(reader, path, naming).map { decoded =>
                                    reader.seek(mapEnd)
                                    decoded.asInstanceOf[A]
                                  }
                                case _                    =>
                                  valPosOpt match
                                    case Some(vp) =>
                                      reader.seek(vp)
                                      dec.decode(reader, path.field("value"), naming).map { decoded =>
                                        reader.seek(mapEnd)
                                        decoded.asInstanceOf[A]
                                      }
                                    case None     =>
                                      reader.seek(mapStart)
                                      dec.decode(reader, path, naming).map { decoded =>
                                        reader.seek(mapEnd)
                                        decoded.asInstanceOf[A]
                                      }
            }
          else Left(DecodingError.TypeMismatch(path, name, s"major($major)"))
        }
  end sumDecoder

  def recordDecoder[A](expectedTable: Option[String] = None)(using valueDec: SurrealDecoder[A]): SurrealDecoder[Record[A]] =
    new SurrealDecoder[Record[A]]:
      val typeName: String = s"Record[${valueDec.typeName}]"

      def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, Record[A]] =
        val mapStart = reader.position
        reader.readMapHeader(path).flatMap { count =>
          val seenKeys  = mutable.HashSet.empty[String]
          var remaining = count
          var idFound   = Option.empty[RecordId[A]]
          var error     = Option.empty[DecodingError]
          var done      = false
          while !done && error.isEmpty do
            if count < 0 then
              if reader.isBreak then
                reader.consumeBreak(path) match
                  case Left(err) => error = Some(err)
                  case Right(_)  => done = true
            else if remaining <= 0 then done = true
            if !done && error.isEmpty then
              reader.readMapKey(path) match
                case Left(err)  => error = Some(err)
                case Right(key) =>
                  if !seenKeys.add(key) then error = Some(DecodingError.DuplicateKey(path, key))
                  else if key == "id" then
                    val idPath = path.field("id")
                    reader.readRecordId(idPath) match
                      case Left(err)        => error = Some(err)
                      case Right((tbl, rk)) =>
                        expectedTable match
                          case Some(exp) if exp != tbl =>
                            error = Some(DecodingError.TableMismatch(idPath, exp, tbl))
                          case _                       =>
                            idFound = Some(RecordId.withTableNaming[A](tbl, rk, naming))
                  else
                    reader.skipValue(FieldPath.Root) match
                      case Left(err) => error = Some(err.within(path.field(key)))
                      case Right(_)  => ()
                  if count >= 0
                  then remaining -= 1
          val mapEnd    = reader.position
          error match
            case Some(err) => Left(err)
            case None      =>
              idFound match
                case None      => Left(DecodingError.MissingField(path.field("id"), "id", "RecordId"))
                case Some(rid) =>
                  reader.seek(mapStart)
                  valueDec.decode(reader, path, naming).map { value =>
                    reader.seek(mapEnd)
                    Record(rid, value)
                  }
        }
  end recordDecoder

  def edgeRecordDecoder[From, Data, To](
      expectedEdgeTable: Option[String] = None,
      expectedFromTable: Option[String] = None,
      expectedToTable: Option[String] = None,
  )(using dataDec: SurrealDecoder[Data]): SurrealDecoder[EdgeRecord[From, Data, To]] =
    new SurrealDecoder[EdgeRecord[From, Data, To]]:
      val typeName: String = s"EdgeRecord[${dataDec.typeName}]"

      def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, EdgeRecord[From, Data, To]] =
        val mapStart = reader.position
        reader.readMapHeader(path).flatMap { count =>
          val seenKeys  = mutable.HashSet.empty[String]
          var remaining = count
          var idFound   = Option.empty[RecordId[Data]]
          var inFound   = Option.empty[RecordId[From]]
          var outFound  = Option.empty[RecordId[To]]
          var error     = Option.empty[DecodingError]
          var done      = false
          while !done && error.isEmpty do
            if count < 0 then
              if reader.isBreak then
                reader.consumeBreak(path) match
                  case Left(err) => error = Some(err)
                  case Right(_)  => done = true
            else if remaining <= 0 then done = true
            if !done && error.isEmpty then
              reader.readMapKey(path) match
                case Left(err)  => error = Some(err)
                case Right(key) =>
                  if !seenKeys.add(key) then error = Some(DecodingError.DuplicateKey(path, key))
                  else if key == "id" then
                    decodeCheckedId[Data](reader, path.field("id"), expectedEdgeTable, Some(naming)) match
                      case Left(err) => error = Some(err)
                      case Right(id) => idFound = Some(id)
                  else if key == "in" then
                    decodeCheckedId[From](reader, path.field("in"), expectedFromTable, None) match
                      case Left(err) => error = Some(err)
                      case Right(id) => inFound = Some(id)
                  else if key == "out" then
                    decodeCheckedId[To](reader, path.field("out"), expectedToTable, None) match
                      case Left(err) => error = Some(err)
                      case Right(id) => outFound = Some(id)
                  else
                    reader.skipValue(FieldPath.Root) match
                      case Left(err) => error = Some(err.within(path.field(key)))
                      case Right(_)  => ()
                  if count >= 0
                  then remaining -= 1
          val mapEnd    = reader.position
          error match
            case Some(err) => Left(err)
            case None      =>
              (idFound, inFound, outFound) match
                case (None, _, _)                        => Left(DecodingError.MissingField(path.field("id"), "id", "RecordId"))
                case (_, None, _)                        => Left(DecodingError.MissingField(path.field("in"), "in", "RecordId"))
                case (_, _, None)                        => Left(DecodingError.MissingField(path.field("out"), "out", "RecordId"))
                case (Some(id), Some(inId), Some(outId)) =>
                  reader.seek(mapStart)
                  dataDec.decode(reader, path, naming).map { value =>
                    reader.seek(mapEnd)
                    EdgeRecord(id, inId, outId, value)
                  }
        }
  end edgeRecordDecoder

  private def decodeCheckedId[T](
      reader: CborReader,
      path: FieldPath,
      expectedTable: Option[String],
      naming: Option[FieldNaming],
  ): Either[DecodingError, RecordId[T]] =
    reader.readRecordId(path).flatMap { case (tbl, rk) =>
      expectedTable match
        case Some(exp) if exp != tbl => Left(DecodingError.TableMismatch(path, exp, tbl))
        case _                       =>
          Right(naming.map(n => RecordId.withTableNaming[T](tbl, rk, n)).getOrElse(RecordId[T](tbl, rk)))
    }

  given boolean: SurrealDecoder[Boolean]                     = SurrealCodec.boolean
  given byte: SurrealDecoder[Byte]                           = SurrealCodec.byte
  given short: SurrealDecoder[Short]                         = SurrealCodec.short
  given int: SurrealDecoder[Int]                             = SurrealCodec.int
  given long: SurrealDecoder[Long]                           = SurrealCodec.long
  given float: SurrealDecoder[Float]                         = SurrealCodec.float
  given double: SurrealDecoder[Double]                       = SurrealCodec.double
  given string: SurrealDecoder[String]                       = SurrealCodec.string
  given bytes: SurrealDecoder[Array[Byte]]                   = SurrealCodec.bytes
  given uuid: SurrealDecoder[UUID]                           = SurrealCodec.uuid
  given instant: SurrealDecoder[Instant]                     = SurrealCodec.instant
  given localDate: SurrealDecoder[LocalDate]                 = SurrealCodec.localDate
  given localTime: SurrealDecoder[LocalTime]                 = SurrealCodec.localTime
  given localDateTime: SurrealDecoder[LocalDateTime]         = SurrealCodec.localDateTime
  given bigDecimal: SurrealDecoder[BigDecimal]               = SurrealCodec.bigDecimal
  given bigInt: SurrealDecoder[BigInt]                       = SurrealCodec.bigInt
  given u8: SurrealDecoder[U8]                               = SurrealCodec.u8
  given u16: SurrealDecoder[U16]                             = SurrealCodec.u16
  given u32: SurrealDecoder[U32]                             = SurrealCodec.u32
  given u64: SurrealDecoder[U64]                             = SurrealCodec.u64
  given f16: SurrealDecoder[F16]                             = SurrealCodec.f16
  given surrealDate: SurrealDecoder[SurrealDate]             = SurrealCodec.surrealDate
  given surrealTime: SurrealDecoder[SurrealTime]             = SurrealCodec.surrealTime
  given surrealTimestamp: SurrealDecoder[SurrealTimestamp]   = SurrealCodec.surrealTimestamp
  given surrealInterval: SurrealDecoder[SurrealInterval]     = SurrealCodec.surrealInterval
  given surrealDuration: SurrealDecoder[SurrealDuration]     = SurrealCodec.surrealDuration
  given finiteDuration: SurrealDecoder[FiniteDuration]       = SurrealCodec.finiteDuration
  given javaDuration: SurrealDecoder[JDuration]              = SurrealCodec.javaDuration
  given surrealDecimal: SurrealDecoder[SurrealDecimal]       = SurrealCodec.surrealDecimal
  given surrealBigDecimal: SurrealDecoder[SurrealBigDecimal] = SurrealCodec.surrealBigDecimal
  given surrealRegex: SurrealDecoder[SurrealRegex]           = SurrealCodec.surrealRegex
  given fileRef: SurrealDecoder[FileRef]                     = SurrealCodec.fileRef
  given geometry: SurrealDecoder[Geometry]                   = SurrealCodec.geometry
  given surrealValue: SurrealDecoder[SurrealValue]           = SurrealCodec.surrealValue

  given recordId: [A] => SurrealDecoder[RecordId[A]] = SurrealCodec.recordId[A]

  given record: [A] => (dec: SurrealDecoder[A]) => SurrealDecoder[Record[A]] =
    recordDecoder[A](None)

  given edgeRecord: [From, Data, To] => (dec: SurrealDecoder[Data]) => SurrealDecoder[EdgeRecord[From, Data, To]] =
    edgeRecordDecoder[From, Data, To](None, None, None)

  given option: [A] => (dec: SurrealDecoder[A]) => SurrealDecoder[Option[A]] =
    new SurrealDecoder[Option[A]]:
      override val missingValue: Option[Option[A]] = Some(None)
      val typeName: String                         = s"Option[${dec.typeName}]"

      def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, Option[A]] =
        reader.consumeNullOrNone(path).flatMap { consumed =>
          if consumed
          then Right(None)
          else dec.decode(reader, path, naming).map(Some(_))
        }

  given nullable: [A] => (dec: SurrealDecoder[A]) => SurrealDecoder[Nullable[A]] =
    new SurrealDecoder[Nullable[A]]:
      override val missingValue: Option[Nullable[A]] = Some(Nullable.None)
      val typeName: String                           = s"Nullable[${dec.typeName}]"

      def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, Nullable[A]] =
        if reader.isNull then reader.consumeNullOrNone(path).map(_ => Nullable.Null)
        else if reader.isNoneTag then reader.consumeNullOrNone(path).map(_ => Nullable.None)
        else dec.decode(reader, path, naming).map(Nullable.Value(_))

  private def readElements[A, C](
      reader: CborReader,
      path: FieldPath,
      naming: FieldNaming,
      count: Int,
      builder: mutable.Builder[A, C],
  )(using dec: SurrealDecoder[A]): Either[DecodingError, C] =
    var index                = 0
    var error: DecodingError = null
    while error == null && (if count < 0 then !reader.isBreak else index < count) do
      dec.decode(reader, FieldPath.Root, naming) match
        case Right(value) => builder += value
        case Left(err)    => error = err.within(path.index(index))
      index += 1
    if error == null && count < 0 then
      reader.consumeBreak(path) match
        case Left(err) => error = err
        case Right(_)  => ()
    if error == null
    then Right(builder.result())
    else Left(error)
  end readElements

  given vector: [A] => (dec: SurrealDecoder[A]) => SurrealDecoder[Vector[A]] =
    new SurrealDecoder[Vector[A]]:
      val typeName: String = s"Vector[${dec.typeName}]"

      def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, Vector[A]] =
        reader.readArrayHeader(path).flatMap { count =>
          readElements(reader, path, naming, count, Vector.newBuilder[A])
        }

  given list: [A] => (dec: SurrealDecoder[A]) => SurrealDecoder[List[A]] =
    new SurrealDecoder[List[A]]:
      val typeName: String = s"Vector[${dec.typeName}]"

      def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, List[A]] =
        reader.readArrayHeader(path).flatMap { count =>
          readElements(reader, path, naming, count, List.newBuilder[A])
        }

  given set: [A] => (dec: SurrealDecoder[A]) => SurrealDecoder[Set[A]] =
    new SurrealDecoder[Set[A]]:
      val typeName: String = s"Set[${dec.typeName}]"

      def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, Set[A]] =
        reader.readSetHeader(path).flatMap { count =>
          readElements(reader, path, naming, count, Set.newBuilder[A])
        }

  given stringMap: [A] => (dec: SurrealDecoder[A]) => SurrealDecoder[Map[String, A]] =
    new SurrealDecoder[Map[String, A]]:
      val typeName: String = s"Map[String, ${dec.typeName}]"

      def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, Map[String, A]] =
        reader.readMapHeader(path).flatMap { count =>
          val seenKeys  = mutable.HashSet.empty[String]
          val bld       = Map.newBuilder[String, A]
          var remaining = count
          var error     = Option.empty[DecodingError]
          var done      = false
          while !done && error.isEmpty do
            if count < 0 then
              if reader.isBreak then
                reader.consumeBreak(path) match
                  case Left(err) => error = Some(err)
                  case Right(_)  => done = true
            else if remaining <= 0 then done = true
            if !done && error.isEmpty then
              reader.readMapKey(path) match
                case Left(err)  => error = Some(err)
                case Right(key) =>
                  if !seenKeys.add(key) then error = Some(DecodingError.DuplicateKey(path, key))
                  else
                    dec.decode(reader, path.field(key), naming) match
                      case Left(err) => error = Some(err)
                      case Right(v)  => bld += (key -> v)
                  if count >= 0
                  then remaining -= 1
          error.toLeft(bld.result())
        }

  given surrealRange: [A] => (dec: SurrealDecoder[A]) => SurrealDecoder[SurrealRange[A]] =
    new SurrealDecoder[SurrealRange[A]]:
      val typeName: String = s"SurrealRange[${dec.typeName}]"

      def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, SurrealRange[A]] =
        reader.readValue(path).flatMap {
          case SurrealValue.Range(s, e) =>
            for
              sb <- decodeBound(s, path.field("start"), naming)
              eb <- decodeBound(e, path.field("end"), naming)
            yield SurrealRange(sb, eb)
          case other                    =>
            Left(DecodingError.TypeMismatch(path, "range", other.typeName))
        }

      private def decodeBound(bound: Bound[SurrealValue], path: FieldPath, naming: FieldNaming): Either[DecodingError, Bound[A]] =
        bound match
          case Bound.Unbounded   => Right(Bound.Unbounded)
          case Bound.Included(v) =>
            val w = new CborWriter()
            w.writeValue(v)
            dec.decode(new CborReader(w.toByteArray), path, naming).map(Bound.Included(_))
          case Bound.Excluded(v) =>
            val w = new CborWriter()
            w.writeValue(v)
            dec.decode(new CborReader(w.toByteArray), path, naming).map(Bound.Excluded(_))

object SurrealCodec:
  inline def apply[A](using codec: SurrealCodec[A]): SurrealCodec[A] = codec

  private final class ProductCodec[A](
      pe: SurrealEncoder.ProductEncoder[A],
      dec: SurrealDecoder[A],
  ) extends SurrealCodec[A], SurrealEncoder.ProductEncoder[A], SurrealDecoder.ProductDecoder[A]:
    def encode(value: A, writer: CborWriter, naming: FieldNaming): Unit =
      pe.encode(value, writer, naming)

    def encodeWithDiscriminator(value: A, discKey: String, discValue: String, writer: CborWriter, naming: FieldNaming): Unit =
      pe.encodeWithDiscriminator(value, discKey, discValue, writer, naming)

    override def isOmitted(value: A): Boolean = pe.isOmitted(value)

    override def productFieldNames: Set[String] = pe.productFieldNames

    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, A] =
      dec.decode(reader, path, naming)

    override def missingValue: Option[A] = dec.missingValue

    def typeName: String = dec.typeName

  def from[A](enc: SurrealEncoder[A], dec: SurrealDecoder[A]): SurrealCodec[A] =
    (enc, dec) match
      case (pe: SurrealEncoder.ProductEncoder[A @unchecked], _: SurrealDecoder.ProductDecoder[?]) =>
        new ProductCodec[A](pe, dec)
      case _                                                                                      =>
        new SurrealCodec[A]:
          def encode(value: A, writer: CborWriter, naming: FieldNaming): Unit                            =
            enc.encode(value, writer, naming)
          override def isOmitted(value: A): Boolean                                                      = enc.isOmitted(value)
          override def productFieldNames: Set[String]                                                    =
            if enc.productFieldNames.nonEmpty then enc.productFieldNames else dec.productFieldNames
          def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, A] =
            dec.decode(reader, path, naming)
          override def missingValue: Option[A]                                                           = dec.missingValue
          def typeName: String                                                                           = dec.typeName

  inline def derived[A](using m: Mirror.Of[A]): SurrealCodec[A] =
    inline m match
      case p: Mirror.ProductOf[A] => derivedProduct[A](using p)
      case s: Mirror.SumOf[A]     => derivedSum[A](using s)

  inline def derivedProduct[A](using m: Mirror.ProductOf[A]): SurrealCodec[A] =
    val name     = constValue[m.MirroredLabel]
    val labels   = constValueTuple[m.MirroredElemLabels].toList.asInstanceOf[List[String]].toArray
    val encoders = summonAll[Tuple.Map[m.MirroredElemTypes, SurrealEncoder]].toList.asInstanceOf[List[SurrealEncoder[Any]]].toArray
    val decoders = summonAll[Tuple.Map[m.MirroredElemTypes, SurrealDecoder]].toList.asInstanceOf[List[SurrealDecoder[Any]]].toArray
    val defaults = CodecDefaultsMacro.defaultsOf[A]
    from(
      SurrealEncoder.productEncoder[A](labels, encoders),
      SurrealDecoder.productDecoder[A](name, labels, decoders, m.fromProduct, defaults),
    )

  inline def derivedSum[A](using m: Mirror.SumOf[A]): SurrealCodec[A] =
    from(
      SurrealEncoder.derivedSum[A](using m),
      SurrealDecoder.derivedSum[A](using m),
    )

  given boolean: SurrealCodec[Boolean] = new SurrealCodec[Boolean]:
    val typeName: String                                                                                 = "Boolean"
    def encode(value: Boolean, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeBoolean(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, Boolean] = reader.readBoolean(path)

  given byte: SurrealCodec[Byte] = new SurrealCodec[Byte]:
    val typeName: String                                                                              = "Byte"
    def encode(value: Byte, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeI8(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, Byte] = reader.readByteValue(path)

  given short: SurrealCodec[Short] = new SurrealCodec[Short]:
    val typeName: String                                                                               = "Short"
    def encode(value: Short, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeI16(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, Short] = reader.readShort(path)

  given int: SurrealCodec[Int] = new SurrealCodec[Int]:
    val typeName: String                                                                             = "Int"
    def encode(value: Int, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeInt64(value.toLong)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, Int] = reader.readInt(path)

  given long: SurrealCodec[Long] = new SurrealCodec[Long]:
    val typeName: String                                                                              = "Long"
    def encode(value: Long, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeInt64(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, Long] = reader.readLong(path)

  given float: SurrealCodec[Float] = new SurrealCodec[Float]:
    val typeName: String                                                                               = "Float"
    def encode(value: Float, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeF32(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, Float] = reader.readFloat(path)

  given double: SurrealCodec[Double] = new SurrealCodec[Double]:
    val typeName: String                                                                                = "Double"
    def encode(value: Double, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeFloat64(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, Double] = reader.readDouble(path)

  given string: SurrealCodec[String] = new SurrealCodec[String]:
    val typeName: String                                                                                = "String"
    def encode(value: String, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeText(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, String] = reader.readString(path)

  given bytes: SurrealCodec[Array[Byte]] = new SurrealCodec[Array[Byte]]:
    val typeName: String                                                                                     = "Array[Byte]"
    def encode(value: Array[Byte], writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeBytes(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, Array[Byte]] = reader.readBytes(path)

  given uuid: SurrealCodec[UUID] = new SurrealCodec[UUID]:
    val typeName: String                                                                              = "UUID"
    def encode(value: UUID, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeUuid(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, UUID] = reader.readUuid(path)

  given instant: SurrealCodec[Instant] = new SurrealCodec[Instant]:
    val typeName: String                                                                                 = "Instant"
    def encode(value: Instant, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeInstant(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, Instant] =
      reader.readValue(path).flatMap {
        case SurrealValue.Datetime(sec, ns) => Right(Instant.ofEpochSecond(sec, ns.toLong))
        case other                          => Left(DecodingError.TypeMismatch(path, "datetime", other.typeName))
      }

  given localDate: SurrealCodec[LocalDate] = new SurrealCodec[LocalDate]:
    val typeName: String                                                                                   = "LocalDate"
    def encode(value: LocalDate, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeLocalDate(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, LocalDate] =
      reader.readValue(path).flatMap {
        case SurrealValue.PlainDate(SurrealDate.Value(date)) => Right(date)
        case SurrealValue.PlainDate(_)                       =>
          Left(DecodingError.ValidationFailed(path, "Infinite date cannot be represented as java.time.LocalDate; decode as SurrealDate instead"))
        case other                                           => Left(DecodingError.TypeMismatch(path, "date", other.typeName))
      }

  given localTime: SurrealCodec[LocalTime] = new SurrealCodec[LocalTime]:
    val typeName: String                                                                                   = "LocalTime"
    def encode(value: LocalTime, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeLocalTime(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, LocalTime] =
      reader.readValue(path).flatMap {
        case SurrealValue.PlainTime(t) =>
          t.toLocalTime.toRight(
            DecodingError.ValidationFailed(path, "Time 24:00:00 cannot be represented as java.time.LocalTime; decode as SurrealTime instead")
          )
        case other                     => Left(DecodingError.TypeMismatch(path, "time", other.typeName))
      }

  given localDateTime: SurrealCodec[LocalDateTime] = new SurrealCodec[LocalDateTime]:
    val typeName: String                                                                                       = "LocalDateTime"
    def encode(value: LocalDateTime, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeLocalDateTime(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, LocalDateTime] =
      reader.readValue(path).flatMap {
        case SurrealValue.Timestamp(ts) =>
          ts.toLocalDateTime.toRight(
            DecodingError.ValidationFailed(path, "Infinite timestamp cannot be represented as java.time.LocalDateTime; decode as SurrealTimestamp instead")
          )
        case other                      => Left(DecodingError.TypeMismatch(path, "timestamp", other.typeName))
      }

  given bigDecimal: SurrealCodec[BigDecimal] = new SurrealCodec[BigDecimal]:
    val typeName: String                                                         = "BigDecimal"
    def encode(value: BigDecimal, writer: CborWriter, naming: FieldNaming): Unit =
      val plain = value.bigDecimal.toPlainString
      SurrealDecimal.parse(plain) match
        case Right(dec) => writer.writeDecimal(dec)
        case Left(_)    =>
          val big = SurrealBigDecimal.parse(plain).fold(msg => throw new IllegalArgumentException(msg), identity)
          writer.writeBigDecimal(big)

    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, BigDecimal] =
      reader.readValue(path).flatMap {
        case SurrealValue.Decimal(d)       => Right(d.toBigDecimal)
        case SurrealValue.BigDecimalVal(d) => Right(d.toBigDecimal)
        case SurrealValue.Int64(n)         => Right(BigDecimal(n))
        case SurrealValue.I8(n)            => Right(BigDecimal(n.toInt))
        case SurrealValue.U8(n)            => Right(BigDecimal(n.value))
        case SurrealValue.I16(n)           => Right(BigDecimal(n.toInt))
        case SurrealValue.U16(n)           => Right(BigDecimal(n.value))
        case SurrealValue.I32(n)           => Right(BigDecimal(n))
        case SurrealValue.U32(n)           => Right(BigDecimal(n.value))
        case SurrealValue.U64(n)           => Right(BigDecimal(n.value))
        case other                         => Left(DecodingError.TypeMismatch(path, "decimal", other.typeName))
      }

  given bigInt: SurrealCodec[BigInt] = new SurrealCodec[BigInt]:
    val typeName: String                                                     = "BigInt"
    def encode(value: BigInt, writer: CborWriter, naming: FieldNaming): Unit =
      if value.isValidLong then writer.writeInt64(value.toLong)
      else if value >= 0 && value <= U64.MaxValue.value then writer.writeU64(U64.unsafe(value))
      else
        val plain = value.toString
        SurrealDecimal.parse(plain) match
          case Right(dec) => writer.writeDecimal(dec)
          case Left(_)    => writer.writeBigDecimal(SurrealBigDecimal.unsafe(plain))

    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, BigInt] =
      reader.readBigInt(path)

  given u8: SurrealCodec[U8] = new SurrealCodec[U8]:
    val typeName: String                                                                            = "U8"
    def encode(value: U8, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeU8(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, U8] =
      reader.readSignedBigInt(path, "U8").flatMap { n =>
        if n >= 0 && n <= 255
        then Right(U8.unsafe(n.toInt))
        else Left(DecodingError.NumericOverflow(path, n.toString, "U8"))
      }

  given u16: SurrealCodec[U16] = new SurrealCodec[U16]:
    val typeName: String                                                                             = "U16"
    def encode(value: U16, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeU16(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, U16] =
      reader.readSignedBigInt(path, "U16").flatMap { n =>
        if n >= 0 && n <= 65535
        then Right(U16.unsafe(n.toInt))
        else Left(DecodingError.NumericOverflow(path, n.toString, "U16"))
      }

  given u32: SurrealCodec[U32] = new SurrealCodec[U32]:
    val typeName: String                                                                             = "U32"
    def encode(value: U32, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeU32(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, U32] =
      reader.readSignedBigInt(path, "U32").flatMap { n =>
        if n >= 0 && n <= 4294967295L
        then Right(U32.unsafe(n.toLong))
        else Left(DecodingError.NumericOverflow(path, n.toString, "U32"))
      }

  given u64: SurrealCodec[U64] = new SurrealCodec[U64]:
    val typeName: String                                                                             = "U64"
    def encode(value: U64, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeU64(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, U64] =
      reader.readSignedBigInt(path, "U64").flatMap { n =>
        if n >= 0 && n <= U64.MaxValue.value
        then Right(U64.unsafe(n))
        else Left(DecodingError.NumericOverflow(path, n.toString, "U64"))
      }

  given f16: SurrealCodec[F16] = new SurrealCodec[F16]:
    val typeName: String                                                                             = "F16"
    def encode(value: F16, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeF16(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, F16] =
      reader.readDouble(path).flatMap { d =>
        CborValidation.doubleToFloatExact(d).flatMap(f => F16.from(f).toOption) match
          case Some(v) => Right(v)
          case None    => Left(DecodingError.NumericOverflow(path, d.toString, "F16"))
      }

  given surrealDate: SurrealCodec[SurrealDate] = new SurrealCodec[SurrealDate]:
    val typeName: String                                                                                     = "SurrealDate"
    def encode(value: SurrealDate, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeDate(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, SurrealDate] =
      reader.readValue(path).flatMap {
        case SurrealValue.PlainDate(d) => Right(d)
        case other                     => Left(DecodingError.TypeMismatch(path, "date", other.typeName))
      }

  given surrealTime: SurrealCodec[SurrealTime] = new SurrealCodec[SurrealTime]:
    val typeName: String                                                                                     = "SurrealTime"
    def encode(value: SurrealTime, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeTime(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, SurrealTime] =
      reader.readValue(path).flatMap {
        case SurrealValue.PlainTime(t) => Right(t)
        case other                     => Left(DecodingError.TypeMismatch(path, "time", other.typeName))
      }

  given surrealTimestamp: SurrealCodec[SurrealTimestamp] = new SurrealCodec[SurrealTimestamp]:
    val typeName: String                                                                                          = "SurrealTimestamp"
    def encode(value: SurrealTimestamp, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeTimestamp(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, SurrealTimestamp] =
      reader.readValue(path).flatMap {
        case SurrealValue.Timestamp(ts) => Right(ts)
        case other                      => Left(DecodingError.TypeMismatch(path, "timestamp", other.typeName))
      }

  given surrealInterval: SurrealCodec[SurrealInterval] = new SurrealCodec[SurrealInterval]:
    val typeName: String                                                                                         = "SurrealInterval"
    def encode(value: SurrealInterval, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeInterval(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, SurrealInterval] =
      reader.readValue(path).flatMap {
        case SurrealValue.Interval(iv) => Right(iv)
        case other                     => Left(DecodingError.TypeMismatch(path, "interval", other.typeName))
      }

  given surrealDuration: SurrealCodec[SurrealDuration] = new SurrealCodec[SurrealDuration]:
    val typeName: String                                                                                         = "SurrealDuration"
    def encode(value: SurrealDuration, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeDuration(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, SurrealDuration] =
      reader.readValue(path).flatMap {
        case SurrealValue.Duration(d) => Right(d)
        case other                    => Left(DecodingError.TypeMismatch(path, "duration", other.typeName))
      }

  given finiteDuration: SurrealCodec[FiniteDuration] = new SurrealCodec[FiniteDuration]:
    val typeName: String                                                                                        = "FiniteDuration"
    def encode(value: FiniteDuration, writer: CborWriter, naming: FieldNaming): Unit                            =
      val sd = SurrealDuration.fromFiniteDuration(value).fold(msg => throw new IllegalArgumentException(msg), identity)
      writer.writeDuration(sd)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, FiniteDuration] =
      surrealDuration.decode(reader, path, naming).flatMap { sd =>
        sd.toFiniteDuration.toRight(DecodingError.NumericOverflow(path, s"${sd.seconds}s+${sd.nanos}ns", "FiniteDuration"))
      }

  given javaDuration: SurrealCodec[JDuration] = new SurrealCodec[JDuration]:
    val typeName: String                                                                                   = "Duration"
    def encode(value: JDuration, writer: CborWriter, naming: FieldNaming): Unit                            =
      val sd = SurrealDuration.fromJavaDuration(value).fold(msg => throw new IllegalArgumentException(msg), identity)
      writer.writeDuration(sd)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, JDuration] =
      surrealDuration.decode(reader, path, naming).flatMap { sd =>
        if sd.seconds.isValidLong
        then Right(JDuration.ofSeconds(sd.seconds.toLong, sd.nanos.toLong))
        else Left(DecodingError.NumericOverflow(path, s"${sd.seconds}s+${sd.nanos}ns", "java.time.Duration"))
      }

  given surrealDecimal: SurrealCodec[SurrealDecimal] = new SurrealCodec[SurrealDecimal]:
    val typeName: String                                                                                        = "SurrealDecimal"
    def encode(value: SurrealDecimal, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeDecimal(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, SurrealDecimal] =
      reader.readValue(path).flatMap {
        case SurrealValue.Decimal(d) => Right(d)
        case other                   => Left(DecodingError.TypeMismatch(path, "decimal", other.typeName))
      }

  given surrealBigDecimal: SurrealCodec[SurrealBigDecimal] = new SurrealCodec[SurrealBigDecimal]:
    val typeName: String                                                                                           = "SurrealBigDecimal"
    def encode(value: SurrealBigDecimal, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeBigDecimal(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, SurrealBigDecimal] =
      reader.readValue(path).flatMap {
        case SurrealValue.BigDecimalVal(d) => Right(d)
        case SurrealValue.Decimal(d)       => Right(SurrealBigDecimal.unsafe(d.raw))
        case other                         => Left(DecodingError.TypeMismatch(path, "bigdecimal", other.typeName))
      }

  given surrealRegex: SurrealCodec[SurrealRegex] = new SurrealCodec[SurrealRegex]:
    val typeName: String                                                                                      = "SurrealRegex"
    def encode(value: SurrealRegex, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeRegex(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, SurrealRegex] =
      reader.readValue(path).flatMap {
        case SurrealValue.Regex(r) => Right(r)
        case other                 => Left(DecodingError.TypeMismatch(path, "regex", other.typeName))
      }

  given fileRef: SurrealCodec[FileRef] = new SurrealCodec[FileRef]:
    val typeName: String                                                                                 = "FileRef"
    def encode(value: FileRef, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeFileRef(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, FileRef] =
      reader.readValue(path).flatMap {
        case SurrealValue.File(f) => Right(f)
        case other                => Left(DecodingError.TypeMismatch(path, "file", other.typeName))
      }

  given geometry: SurrealCodec[Geometry] = new SurrealCodec[Geometry]:
    val typeName: String                                                                                  = "Geometry"
    def encode(value: Geometry, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeGeometry(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, Geometry] =
      reader.readValue(path).flatMap {
        case SurrealValue.Geom(g) => Right(g)
        case other                => Left(DecodingError.TypeMismatch(path, "geometry", other.typeName))
      }

  given surrealValue: SurrealCodec[SurrealValue] = new SurrealCodec[SurrealValue]:
    val typeName: String                                                                                      = "SurrealValue"
    def encode(value: SurrealValue, writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeValue(value)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, SurrealValue] = reader.readValue(path)

  given recordId: [A] => SurrealCodec[RecordId[A]] = new SurrealCodec[RecordId[A]]:
    val typeName: String                                                                                     = "RecordId"
    def encode(value: RecordId[A], writer: CborWriter, naming: FieldNaming): Unit                            = writer.writeRecordId(value.table, value.key)
    def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, RecordId[A]] =
      reader.readRecordId(path).map { case (table, key) => RecordId[A](table, key) }

  given option: [A] => (codec: SurrealCodec[A]) => SurrealCodec[Option[A]] =
    from(SurrealEncoder.option[A](using codec), SurrealDecoder.option[A](using codec))

  given nullable: [A] => (codec: SurrealCodec[A]) => SurrealCodec[Nullable[A]] =
    from(SurrealEncoder.nullable[A](using codec), SurrealDecoder.nullable[A](using codec))

  given vector: [A] => (codec: SurrealCodec[A]) => SurrealCodec[Vector[A]] =
    from(SurrealEncoder.vector[A](using codec), SurrealDecoder.vector[A](using codec))

  given list: [A] => (codec: SurrealCodec[A]) => SurrealCodec[List[A]] =
    from(SurrealEncoder.list[A](using codec), SurrealDecoder.list[A](using codec))

  given set: [A] => (codec: SurrealCodec[A]) => SurrealCodec[Set[A]] =
    from(SurrealEncoder.set[A](using codec), SurrealDecoder.set[A](using codec))

  given stringMap: [A] => (codec: SurrealCodec[A]) => SurrealCodec[Map[String, A]] =
    from(SurrealEncoder.stringMap[A](using codec), SurrealDecoder.stringMap[A](using codec))

  given surrealRange: [A] => (codec: SurrealCodec[A]) => SurrealCodec[SurrealRange[A]] =
    from(SurrealEncoder.surrealRange[A](using codec), SurrealDecoder.surrealRange[A](using codec))
