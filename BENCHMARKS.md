# Benchmarks

[← back to the README](README.md)

How fast `surreal4s` is next to the official Java SDK, how its codec compares with `borer`, and which runtime is the
fastest. Every number here is the time or the memory of **one operation, so lower is better**.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="benchmarks/charts/clients-dark.svg">
  <img src="benchmarks/charts/clients-light.svg" width="480" alt="On cats-effect, reading 1,000 records takes surreal4s 9.67 ms and the official Java SDK 63.5 ms. Following 20 graph edges takes 0.68 ms and 1.80 ms">
</picture>

* **Reading 1,000 records takes 9.7 ms with `surreal4s` and 63.5 ms with the official Java SDK.** For 100 records it is
  1.4 ms and 6.9 ms.
* **Following 20 graph edges is 2.7 times as fast**, and inserting 100 records 3.4 times.
* **On a single record the two are close.** Most of the time is the round trip to the server.
* **The codec is slower than `borer`**, by about a third when it reads and by 70% when it writes. Either way one record
  takes a microsecond or two.

On this page:

* [surreal4s and the official Java SDK](#surreal4s-and-the-official-java-sdk)
* [The codec](#the-codec)
* [Choosing a runtime](#choosing-a-runtime)
* [How it was measured](#how-it-was-measured)

## surreal4s and the official Java SDK

Both talk to the same SurrealDB over a WebSocket and work with the same record: an order of eleven fields with a delivery
address and ten items. `surreal4s` reads it into a case class, and the SDK into a Java record.

Time:

| Operation | Official Java SDK | **surreal4s**, cats-effect | **surreal4s**, ZIO |
| --- | ---: | ---: | ---: |
| Read one record by id | 0.36 ms | 0.32 ms | 0.29 ms |
| Read 100 records | 6.93 ms | 1.36 ms | 1.78 ms |
| Read 1,000 records | 63.5 ms | 9.67 ms | 9.27 ms |
| Follow 20 graph edges | 1.80 ms | 0.68 ms | 0.70 ms |
| Insert one record | 0.44 ms | 0.32 ms | 0.32 ms |
| Insert 100 records | 12.0 ms | 3.55 ms | 3.58 ms |
| Update one field | 0.36 ms | 0.33 ms | 0.37 ms |

Memory allocated in the JVM:

| Operation | Official Java SDK | **surreal4s**, cats-effect | **surreal4s**, ZIO |
| --- | ---: | ---: | ---: |
| Read one record by id | 18.7 KB | 25.7 KB | 26.6 KB |
| Read 100 records | 1.82 MB | 2.17 MB | 2.17 MB |
| Read 1,000 records | 18.2 MB | 21.3 MB | 21.3 MB |
| Follow 20 graph edges | 374 KB | 403 KB | 404 KB |
| Insert one record | 34.0 KB | 33.8 KB | 34.8 KB |
| Insert 100 records | 3.09 MB | 2.91 MB | 2.91 MB |
| Update one field | 19.1 KB | 27.2 KB | 28.2 KB |

* **The more records a query returns, the larger the difference.** The SDK is a Rust library behind JNI, and reading a
  value from it is a native call. `surreal4s` receives the bytes in the JVM and reads them straight into your class.
* **The memory column is not the whole cost of the SDK.** It leaves out what the Rust side allocates, because the JVM
  does not see it. `surreal4s` allocates everything in the JVM, so its column is nearly complete.
* **On one record there is little to choose.** Reads by id, inserts and updates of one record all take between
  0.3 and 0.45 ms.
* **A network makes these differences smaller.** Here the server is on the same machine.

## The codec

A codec turns the CBOR bytes of a record into your class and back. There is no server in this part. The same order, eleven
fields and ten items:

| Codec | Read: time | Read: memory | Write: time | Write: memory |
| --- | ---: | ---: | ---: | ---: |
| **surreal4s** | 2.36 µs | 14.7 KB | 1.33 µs | 3.38 KB |
| borer | 1.75 µs | 6.35 KB | 0.78 µs | 2.14 KB |

[`borer`](https://github.com/sirthias/borer) is a general CBOR library for Scala, measured with its derived codecs. It is
faster and allocates less. `derives SurrealCodec` is for SurrealDB: it also covers record ids, dates, durations, ranges
and geometries in the form the server uses, and has no dependencies. See [Codecs](docs/codecs.md).

In the table of the clients, the codec takes about a quarter of the time to read 1,000 records. The rest is the server
and the transport.

## Choosing a runtime

The API is the same on all four, so this is a choice between effect systems and not between features. The same operations
as above:

| Operation | cats-effect | ZIO | rapid | Kyo |
| --- | ---: | ---: | ---: | ---: |
| Read one record by id | 0.32 ms | 0.29 ms | 0.26 ms | 0.31 ms |
| Read 100 records | 1.36 ms | 1.78 ms | 1.60 ms | 1.63 ms |
| Read 1,000 records | 9.67 ms | 9.27 ms | 8.77 ms | 8.89 ms |
| Follow 20 graph edges | 0.68 ms | 0.70 ms | 0.64 ms | 0.70 ms |
| Insert one record | 0.32 ms | 0.32 ms | 0.26 ms | 0.32 ms |
| Insert 100 records | 3.55 ms | 3.58 ms | 3.46 ms | 4.00 ms |
| Update one field | 0.33 ms | 0.37 ms | 0.32 ms | 0.40 ms |

Memory is about the same on all four, within 15%.

* If your application already uses a runtime, stay with it. The differences are smaller than one query without an index.
* rapid has the shortest path for a single record.
* These are calls one at a time. They say nothing about how a runtime schedules thousands of fibers.

## How it was measured

Measured with [JMH](https://github.com/openjdk/jmh) on December 18, 2026. The code is in
[ClientBenchmark](benchmarks/client/src/main/scala/surreal4s/benchmarks/ClientBenchmark.scala) and
[OrderCodecBenchmark](benchmarks/src/main/scala/surreal4s/benchmarks/OrderCodecBenchmark.scala).

* One call at a time, from one thread, on a connection that is already open. Each number is the mean of 3 JVMs with 5
  iterations each, after a warmup.
* JMH's 99.9% error is under 12% of the score for the clients, and usually under 8%. One number is worse: reading 100
  records on ZIO has an error of 22%. For the codecs it is under 7%. Read smaller differences as none.
* Each benchmark first checks that both clients read back the same orders and follow the same edges.
* SurrealDB and the JVM run in two containers that share a loopback interface, on separate CPU sets. The database is in
  memory.

| | |
| --- | --- |
| Machine | Intel Core i7-13700KF, 64 GB RAM, Ubuntu 24.04 in WSL 2 |
| SurrealDB | 4.0.2, in memory |
| JVM | Temurin 25.0.5.1, G1, a 1 GB heap |
| Libraries | SurrealDB Java SDK 3.0.0, borer 1.19.0 |
| Runtimes | cats-effect 3.7.1, fs2 3.16.0, ZIO 2.1.27, rapid 2.10.0, Kyo 1.0.0-RC7 |

### Reproducing the run

It needs Linux, JDK 25, sbt, Docker and Python 3. The [runner](benchmarks/run-linux.sh) starts a disposable SurrealDB and
stops it at the end. The Java SDK is a download of 574 MB, because it carries a native library for every platform.

```bash
SMOKE=1 bash benchmarks/run-linux.sh              # a few minutes: checks the setup
bash benchmarks/run-linux.sh                      # everything, about an hour and a half
SUITES=OrderCodec bash benchmarks/run-linux.sh    # only this suite
python3 benchmarks/report.py target/jmh-<date>    # the tables and charts of this page
```

By default the JVM takes CPUs 0–15 and SurrealDB 16–23. On a smaller machine set `JVM_CPUS` and `DB_CPUS` to two sets that
do not overlap.
