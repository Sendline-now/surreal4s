# Benchmarks

[← back to the README](README.md)

The [benchmarks](benchmarks/src/main/scala/surreal4s/benchmarks) module contains a JMH harness for the CBOR wire codec.
No measured numbers are published in this file yet; run the suite on your target JVM and hardware rather than relying on
rough estimates.

## What is measured

[CborCodecBenchmark](benchmarks/src/main/scala/surreal4s/benchmarks/CborCodecBenchmark.scala) compares
`surreal4s-codec`'s direct `cbor.2` encoder and decoder against `io.bullet:borer-core` (`1.19.0`) on two payload sizes:

| Benchmark | Workload |
| --- | --- |
| `surreal4sEncodeSingle` / `borerEncodeSingle` | encode one `BenchmarkPayload` (strings, numbers, `Instant`, `UUID`, `BigDecimal`, `Vector[String]`, `Option[String]`) to a CBOR `Array[Byte]` |
| `surreal4sDecodeSingle` / `borerDecodeSingle` | decode one `BenchmarkPayload` from pre-encoded CBOR bytes |
| `surreal4sEncodeBatch500` / `borerEncodeBatch500` | encode a `Vector` of 500 `BenchmarkPayload` values |
| `surreal4sDecodeBatch500` / `borerDecodeBatch500` | decode a `Vector` of 500 `BenchmarkPayload` values |

Note that `surreal4s-codec` encodes `Instant` as SurrealDB `cbor.2` tag 12, `UUID` as tag 37 and `BigDecimal` as tag 10
/ tag 60, whereas the `borer` baseline uses plain CBOR primitives (`Long` epoch millis and strings) where `borer` does
not carry SurrealDB tags natively. Both paths start and end at `Array[Byte]`.

## Running the suite

Quick smoke run (1 fork, 2 warmup and 2 measurement iterations of 1 second each):

```bash
sbt "benchmarks/Jmh/run -i 2 -wi 2 -f 1 -t 1 -prof gc surreal4s.benchmarks.CborCodecBenchmark"
```

Full run (3 forks, 3 warmup and 5 measurement iterations with JMH GC allocation profiling):

```bash
sbt "benchmarks/Jmh/run -i 5 -wi 3 -f 3 -t 1 -prof gc surreal4s.benchmarks.CborCodecBenchmark"
```

Run on an otherwise idle machine with fixed JVM heap (`-Xms1g -Xmx1g`) and record the JVM version, CPU model, OS and
JMH output JSON (`-rf json -rff target/jmh-cbor.json`) before publishing numbers here.
