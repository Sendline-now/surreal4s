package surreal4s.benchmarks

import java.util.concurrent.TimeUnit

import scala.compiletime.uninitialized

import org.openjdk.jmh.annotations.*
import io.bullet.borer.{Cbor, Decoder, Encoder, Reader, Writer}

import surreal4s.codec.{CborCodec, SurrealCodec}

@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.Throughput))
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(1)
class CborCodecBenchmark:
  import CborCodecBenchmark.*

  private var single: Rider            = uninitialized
  private var singleBytes: Array[Byte] = uninitialized
  private var batch: Vector[Rider]     = uninitialized
  private var batchBytes: Array[Byte]  = uninitialized

  @Setup
  def setup(): Unit =
    single = Rider("Jett Lawrence", "AU", 18, 99.5, active = true)
    singleBytes = CborCodec.encode(single)
    batch = Vector.tabulate(500)(i => Rider(s"Rider #$i", if i % 2 == 0 then "AU" else "US", i, 50.0 + i * 0.25, active = i % 3 != 0))
    batchBytes = CborCodec.encode(batch)

  @Benchmark
  def surreal4sEncodeSingle(): Array[Byte] =
    CborCodec.encode(single)

  @Benchmark
  def borerEncodeSingle(): Array[Byte] =
    Cbor.encode(single).toByteArray

  @Benchmark
  def surreal4sDecodeSingle(): Rider =
    CborCodec.decode[Rider](singleBytes).toOption.get

  @Benchmark
  def borerDecodeSingle(): Rider =
    Cbor.decode(singleBytes).to[Rider].value

  @Benchmark
  def surreal4sEncodeBatch500(): Array[Byte] =
    CborCodec.encode(batch)

  @Benchmark
  def borerEncodeBatch500(): Array[Byte] =
    Cbor.encode(batch).toByteArray

  @Benchmark
  def surreal4sDecodeBatch500(): Vector[Rider] =
    CborCodec.decode[Vector[Rider]](batchBytes).toOption.get

  @Benchmark
  def borerDecodeBatch500(): Vector[Rider] =
    Cbor.decode(batchBytes).to[Vector[Rider]].value

object CborCodecBenchmark:
  final case class Rider(name: String, country: String, number: Int, rating: Double, active: Boolean) derives SurrealCodec

  given borerRiderEncoder: Encoder[Rider] = new Encoder[Rider]:
    def write(w: Writer, r: Rider): Writer =
      w.writeMapOpen(5)
        .writeString("name")
        .writeString(r.name)
        .writeString("country")
        .writeString(r.country)
        .writeString("number")
        .writeInt(r.number)
        .writeString("rating")
        .writeDouble(r.rating)
        .writeString("active")
        .writeBoolean(r.active)
        .writeMapClose()

  given borerRiderDecoder: Decoder[Rider] = new Decoder[Rider]:
    def read(r: Reader): Rider =
      var name    = ""
      var country = ""
      var number  = 0
      var rating  = 0.0
      var active  = false
      val count   = r.readMapHeader()
      var i       = 0L
      while i < count do
        r.readString() match
          case "name"    => name = r.readString()
          case "country" => country = r.readString()
          case "number"  => number = r.readInt()
          case "rating"  => rating = r.readDouble()
          case "active"  => active = r.readBoolean()
          case _         => r.skipElement()
        i += 1L
      Rider(name, country, number, rating, active)
