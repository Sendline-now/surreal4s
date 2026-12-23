# Benchmarks

[← back to the README](README.md)

How fast `surreal4s` is next to the official Java SDK, how its codec compares with `borer`, and which runtime is the
fastest. Every number here is the time or the memory of **one operation, so lower is better**.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="benchmarks/charts/clients-dark.svg">
  <img src="benchmarks/charts/clients-light.svg" width="480" alt="On cats-effect, reading 1,000 records takes surreal4s 8.43 ms and the official Java SDK 65.6 ms. Following 20 graph edges takes 0.77 ms and 2.04 ms">
</picture>

* **Reading 1,000 records takes 8.4 ms with `surreal4s` and 65.6 ms with the official Java SDK.** For 100 records it is
  1.2 ms and 7.1 ms.
* **Following 20 graph edges is 2.6 times as fast**, and inserting 100 records 3.1 times.
* **On a single record `surreal4s` is ahead by 0.05 to 0.1 ms.** Most of the time is the round trip to the server.
* **`surreal4s` allocates less than the SDK in every operation**, about half as much when it reads many records.
* **The codec reads a record in about half of `borer`'s time and writes it as fast.**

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
| Read one record by id | 0.32 ms | 0.26 ms | 0.27 ms |
| Read 100 records | 7.08 ms | 1.20 ms | 1.18 ms |
| Read 1,000 records | 65.6 ms | 8.43 ms | 8.35 ms |
| Follow 20 graph edges | 2.04 ms | 0.77 ms | 0.74 ms |
| Insert one record | 0.41 ms | 0.31 ms | 0.30 ms |
| Insert 100 records | 13.2 ms | 4.24 ms | 3.57 ms |
| Update one field | 0.37 ms | 0.30 ms | 0.30 ms |

Memory allocated in the JVM:

| Operation | Official Java SDK | **surreal4s**, cats-effect | **surreal4s**, ZIO |
| --- | ---: | ---: | ---: |
| Read one record by id | 19.1 KB | 14.8 KB | 15.8 KB |
| Read 100 records | 1.91 MB | 1.10 MB | 1.10 MB |
| Read 1,000 records | 19.1 MB | 10.6 MB | 10.6 MB |
| Follow 20 graph edges | 383 KB | 178 KB | 179 KB |
| Insert one record | 34.8 KB | 22.7 KB | 23.7 KB |
| Insert 100 records | 3.24 MB | 1.85 MB | 1.85 MB |
| Update one field | 19.5 KB | 16.4 KB | 17.3 KB |

* **The more records a query returns, the larger the difference.** The SDK is a Rust library behind JNI, and reading a
  value from it is a native call. `surreal4s` receives the bytes in the JVM and reads them straight into your class.
* **The memory column is not the whole cost of the SDK.** It leaves out what the Rust side allocates, because the JVM
  does not see it. `surreal4s` allocates everything in the JVM, so its column is nearly complete, and it is still the
  smaller one.
* **On one record there is little to choose.** Reads by id, inserts and updates of one record take 0.26 to 0.31 ms
  with `surreal4s` and 0.32 to 0.41 ms with the SDK.
* **A network makes these differences smaller.** Here the server is on the same machine.

## The codec

A codec turns the CBOR bytes of a record into your class and back. There is no server in this part. The same order, eleven
fields and ten items:

| Codec | Read: time | Read: memory | Write: time | Write: memory |
| --- | ---: | ---: | ---: | ---: |
| **surreal4s** | 0.95 µs | 4.66 KB | 770 ns | 3.11 KB |
| borer | 1.78 µs | 6.50 KB | 765 ns | 2.19 KB |

[`borer`](https://github.com/sirthias/borer) is a general CBOR library for Scala, measured with its derived codecs. It is
`derives SurrealCodec` reads the order in about half of `borer`'s time and with less memory, and writes it as fast, with
a third more memory. It is made for SurrealDB: it also covers record ids, dates, durations, ranges
and geometries in the form the server uses, and has no dependencies. See [Codecs](docs/codecs.md).

In the table of the clients, the codec takes about a ninth of the time to read 1,000 records. The rest is the server
and the transport.

## Choosing a runtime

The API is the same on all four, so this is a choice between effect systems and not between features. The same operations
as above:

| Operation | cats-effect | ZIO | rapid | Kyo |
| --- | ---: | ---: | ---: | ---: |
| Read one record by id | 0.26 ms | 0.27 ms | 0.22 ms | 0.28 ms |
| Read 100 records | 1.20 ms | 1.18 ms | 1.16 ms | 1.19 ms |
| Read 1,000 records | 8.43 ms | 8.35 ms | 8.15 ms | 8.27 ms |
| Follow 20 graph edges | 0.77 ms | 0.74 ms | 0.69 ms | 0.81 ms |
| Insert one record | 0.31 ms | 0.30 ms | 0.26 ms | 0.32 ms |
| Insert 100 records | 4.24 ms | 3.57 ms | 3.38 ms | 3.48 ms |
| Update one field | 0.30 ms | 0.30 ms | 0.26 ms | 0.31 ms |

Memory is the same on all four within 1% when many records are read or written. On a single record Kyo allocates up to
a quarter more than rapid, 16.9 KB against 13.3 KB to read one.

* If your application already uses a runtime, stay with it. The differences are smaller than one query without an index.
* rapid has the shortest path for a single record.
* Inserting 100 records is the one operation where cats-effect is behind: 4.2 ms, against 3.4 to 3.6 ms on the
  others. Everywhere else it is level with them.
* These are calls one at a time. They say nothing about how a runtime schedules thousands of fibers.

## How it was measured

Measured with [JMH](https://github.com/openjdk/jmh) on December 18, 2026, on surreal4s 0.2.1. The code is in
[ClientBenchmark](benchmarks/client/src/main/scala/surreal4s/benchmarks/ClientBenchmark.scala) and
[OrderCodecBenchmark](benchmarks/src/main/scala/surreal4s/benchmarks/OrderCodecBenchmark.scala).

* One call at a time, from one thread, on a connection that is already open. Each number is the mean of 3 JVMs with 5
  iterations each, after a warmup.
* JMH's 99.9% error is under 8% of the score for the clients, and 2% in the median. For the codecs it is under 4%.
  Read smaller differences as none.
* The memory is what the client allocates in the JVM, in decimal units: 1 KB is 1,000 bytes.
* The memory is what the client allocates in the JVM. Memory is in decimal units: 1 KB is 1,000 bytes.
* Each benchmark first checks that both clients read back the same orders and follow the same edges.
* SurrealDB and the JVM run in two containers that share a loopback interface, on separate CPU sets. The database is in
  memory.

| | |
| --- | --- |
| Machine | Intel Core i7-13700KF, Ubuntu 24.04 in WSL 2 with 31 GB of memory |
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
