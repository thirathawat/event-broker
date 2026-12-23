# event-broker

[![CI][ci-badge]][ci]
[![License: MIT][license-badge]](LICENSE)

`event-broker` is a small message broker that keeps its records on disk. It works
with existing [Apache Kafka][kafka] clients, because it implements the same protocol.
It runs as one process without other services. It's written in Go and uses only the
standard library.

Use it for development and tests, or for small services on one machine. For what it
leaves out, see [Limitations](#limitations).

## Before you begin

Install the following tools on Linux or macOS:

*   [Go](https://go.dev/doc/install) 1.27.5 or later.
*   [`kcat`][kcat], to send and read records in the example. The broker itself
    doesn't need it.

## Get started

1.  Install the command:

    ```sh
    go install github.com/thirathawat/event-broker@latest
    ```

    Go installs it in `$(go env GOPATH)/bin` unless you set `GOBIN`. Make sure
    that the directory is in your `PATH`.

1.  Start the broker:

    ```sh
    event-broker
    ```

    The broker listens on `127.0.0.1:9092`, keeps its data in the `event-data`
    directory of the current directory, and writes its log to standard error.

1.  In another terminal, send two records to the topic `greetings`, and read them.
    The broker creates the topic with the first record.

    ```sh
    printf 'hello\nworld\n' | kcat -b 127.0.0.1:9092 -t greetings -P
    kcat -b 127.0.0.1:9092 -t greetings -C -e -q
    ```

    The output is the following:

    ```none
    hello
    world
    ```

1.  To stop the broker, press Control+C in its terminal.

1.  Start the broker in the same directory again, and read the topic. The records
    are still there.

## What works

The broker is tested with the following clients:

| Client | Used by |
| --- | --- |
| Java client 4.4.0 | Java and Kotlin applications, and the command-line tools of Kafka |
| librdkafka 2.16.0 | `kcat`, and the clients for Python, .NET, and Go from Confluent |
| franz-go 1.22.5 | Go applications |

With them, you can do the following:

*   Create, list, and delete topics. A topic that a client uses for the first time
    is created with one partition, if the client allows it.
*   Send records with or without compression. If a client with idempotence turned on
    sends records again, the broker stores them once.
*   Read records from any offset, from the start or the end of a partition, or from
    a point in time.
*   Share the partitions of topics among the members of a consumer group, and save
    how far the group has read.

## Options

The command accepts the following options:

| Option | Default | Description |
| --- | --- | --- |
| `-listen` | `127.0.0.1:9092` | Address and port to listen on |
| `-advertise` | The address of `-listen` | Address and port that clients connect to. See [Accept other machines](#accept-other-machines) |
| `-dir` | `event-data` | Directory for the data. The broker creates it, but not its parent |
| `-sync` | `everysec` | When to flush records to disk. See [Keep data safe](#keep-data-safe) |
| `-retention` | `168h0m0s` | How long to keep records, such as `24h`. With `0`, they stay forever |

The broker deletes records in groups, so they can stay for up to twice the time in
`-retention`.

### Accept other machines

By default, only programs on the same machine can connect. The broker has no
passwords and no encryption: everyone who can reach it can read, change, and delete
all data. Let other machines connect only over a private network or an encrypted
tunnel.

A client uses its configured address only for the first connection. Then it connects
to the address that the broker tells it, so that address must work from the machine
of the client. For example, if other machines reach the broker as `broker.internal`,
start it as follows:

```sh
event-broker -listen 0.0.0.0:9092 -advertise broker.internal:9092
```

## Keep data safe

The broker writes records to a file in the data directory before it replies. If the
process crashes, no record that a client got a reply for is lost.

After a power loss, records that the operating system hasn't flushed to disk are gone.
The `-sync` option decides when the broker flushes them:

| Value | Records that a power loss can remove | Speed |
| --- | --- | --- |
| `always` | None that a client got a reply for | Each request waits for the disk |
| `everysec` | About the last second | Fast |
| `no` | Those that the operating system hasn't flushed, which can be many seconds | Fast |

The broker always flushes changes of topics and the offsets of consumer groups before
it replies.

After the broker restarts, the members of a consumer group join again. They can get
records again that they read but didn't commit, so consumers must handle repeated
records.

The broker deletes the offsets of a consumer group after 7 days without members and
commits.

### Recover from problems

*   **The last records of a partition are incomplete or damaged.** The broker treats
    them as cut off by a crash. It removes everything from the damage on, logs a
    warning, and starts.
*   **The files are damaged in another place, or one between others is missing.** The
    broker doesn't start, because it can't know which data is right. It has no repair
    tool, so restore the directory from a backup.
*   **Only the newest of several files of a partition is missing.** The broker can't
    detect this. It starts without the records in that file.
*   **The offset of a consumer group is after the last record.** This can happen when
    a power loss removes records. Clients then follow their setting for offsets out of
    range, such as `auto.offset.reset`.
*   **The disk is full or fails.** If the broker can't write records or the list of
    topics, it replies with an error, and then stops. After you fix the disk, start
    the broker again. The rejected changes might be there after all. If it can't save
    the offsets of a consumer group, it only replies with an error.

To back up the data, stop the broker and copy the data directory.

## Limitations

*   There is one broker, so records have no replicas.
*   Transactions, compacted topics, and settings of single topics aren't supported.
    `kafka-topics --describe` fails, because it asks for those settings.
*   The administration requests that list and describe consumer groups aren't
    supported, so `kafka-consumer-groups` doesn't work.
*   Consumer groups use the classic protocol, without static members. Don't set
    `group.instance.id`, and don't set `group.protocol` to `consumer`.
*   A search by time finds a batch of records. The first records of the batch can be
    older than the time.
*   A batch of records can have up to 1 MiB, and a topic up to 1,000 partitions.
*   Each partition needs one open file or more, and clients can use up to half of the
    files that the process can open. To see that number, run `ulimit -Hn`. If records
    need another file and none is left, the broker stops. The number of topics has no
    limit, so a client can cause that.
*   The broker reads all records before it accepts clients, so a start with much data
    takes a while. Until then, the broker stops only after you press Control+C twice.
*   There is no authentication and no encryption.
*   The broker doesn't limit its memory or its disk space. A client can make it use
    several hundred megabytes of memory with one large request.
*   The broker doesn't run on Windows.

## Contribute

To report a bug or suggest a change, [open an issue][issues]. To work on the code,
see [Contribute to event-broker](CONTRIBUTING.md). To report a vulnerability, follow
the [security policy](SECURITY.md).

`event-broker` is an independent project. It isn't affiliated with or endorsed by the
Apache Software Foundation. Apache Kafka and Kafka are trademarks of the Apache
Software Foundation.

## License

This project is available under the [MIT License](LICENSE).

[ci]: https://github.com/thirathawat/event-broker/actions/workflows/ci.yml
[ci-badge]: https://github.com/thirathawat/event-broker/actions/workflows/ci.yml/badge.svg?branch=main
[issues]: https://github.com/thirathawat/event-broker/issues
[kafka]: https://kafka.apache.org/
[kcat]: https://github.com/edenhill/kcat
[license-badge]: https://img.shields.io/badge/license-MIT-blue.svg
