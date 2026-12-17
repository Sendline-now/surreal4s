package surreal4s.codec

import surreal4s.SurrealValue

object CborCodec:
  def encode[A](value: A, naming: FieldNaming = FieldNaming.default, cbor2: Boolean = true)(using enc: SurrealEncoder[A]): Array[Byte] =
    val writer = new CborWriter(128, cbor2)
    enc.encode(value, writer, naming)
    writer.toByteArray

  def decode[A](bytes: Array[Byte], naming: FieldNaming = FieldNaming.default, cbor2: Boolean = true)(using dec: SurrealDecoder[A]): Either[DecodingError, A] =
    val reader = new CborReader(bytes, bytes.length, cbor2)
    dec.decode(reader, FieldPath.Root, naming).flatMap { value =>
      if reader.hasRemaining
      then Left(DecodingError.MalformedCbor(FieldPath.Root, s"Trailing ${reader.remaining} bytes after CBOR item"))
      else Right(value)
    }

  def encodeValue(value: SurrealValue, cbor2: Boolean = true): Array[Byte] =
    val writer = new CborWriter(128, cbor2)
    writer.writeValue(value)
    writer.toByteArray

  def decodeValue(bytes: Array[Byte], cbor2: Boolean = true): Either[DecodingError, SurrealValue] =
    val reader = new CborReader(bytes, bytes.length, cbor2)
    reader.readValue(FieldPath.Root).flatMap { value =>
      if reader.hasRemaining
      then Left(DecodingError.MalformedCbor(FieldPath.Root, s"Trailing ${reader.remaining} bytes after CBOR item"))
      else Right(value)
    }
