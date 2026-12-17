package surreal4s.benchmarks

import java.util.concurrent.TimeUnit

import io.bullet.borer.Cbor
import org.openjdk.jmh.annotations.*

import surreal4s.codec.CborCodec

@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.AverageTime))
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(3)
class OrderCodecBenchmark:
  private val order = Order.numbered(7)
  private val bytes = CborCodec.encode(order)

  require(surreal4sDecode() == order && handWrittenDecode() == order && borerDecode() == order, "the codecs read different orders")
  require(
    List(surreal4sEncode(), handWrittenEncode(), borerEncode()).forall(CborCodec.decode[Order](_) == Right(order)),
    "the codecs write different orders",
  )

  @Benchmark def surreal4sEncode(): Array[Byte] = CborCodec.encode(order)
  @Benchmark def surreal4sDecode(): Order       = CborCodec.decode[Order](bytes).toOption.get

  @Benchmark def handWrittenEncode(): Array[Byte] =
    import Order.HandWritten.given
    Cbor.encode(order).toByteArray

  @Benchmark def handWrittenDecode(): Order =
    import Order.HandWritten.given
    Cbor.decode(bytes).to[Order].value

  @Benchmark def borerEncode(): Array[Byte] =
    import Order.Derived.given
    Cbor.encode(order).toByteArray

  @Benchmark def borerDecode(): Order =
    import Order.Derived.given
    Cbor.decode(bytes).to[Order].value
