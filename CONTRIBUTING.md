# Contribute to event-broker

Bug reports, suggestions, and pull requests are welcome. Before you start a
large change, [open an issue][issues] to discuss it.

## Set up the project

1.  Install the following tools on Linux or macOS:

    *   [Go](https://go.dev/doc/install), at the version in [`go.mod`](go.mod)
        or later.
    *   [golangci-lint][golangci-lint], at the version in
        [`ci.yml`](.github/workflows/ci.yml).
    *   [`kcat`][kcat], to try changes with a real client. The tests don't need it.
    *   `make`. On Linux, also install a C compiler, which the race detector in
        `make test` needs.

1.  Clone the repository:

    ```sh
    git clone https://github.com/thirathawat/event-broker.git
    cd event-broker
    ```

## Code layout

The following table describes the packages:

| Package | Responsibility |
| --- | --- |
| `main` | Reads the options, and starts and stops the other parts |
| `internal/server` | Accepts clients, and answers their requests |
| `internal/protocol` | Reads requests and encodes responses in the [Kafka protocol][protocol] |
| `internal/storage` | Keeps topics and records on disk |
| `internal/group` | Coordinates consumer groups, and keeps their offsets on disk |
| `internal/atomicfile` | Replaces small files safely |
| `internal/recordtest` | Makes and reads record batches for tests |

The `protocol`, `storage`, and `group` packages don't depend on each other. The
`server` package translates between them.

The data directory has the following files:

| File | Content |
| --- | --- |
| `topics.json` | The topics that exist |
| `topics/ID/PARTITION/OFFSET.log` | Record batches from an offset on, as clients send them |
| `groups/HASH.json` | The offsets of a consumer group |
| `lock` | Keeps a second broker from using the directory |

## Make a change

1.  Add a test that fails without your change.
1.  Make the change. Use only the standard library.
1.  If you change the protocol, also try it with `kcat`.
    `internal/protocol/testdata/messages.json` has the bytes of each message version,
    from an encoder that follows the message schemas of Kafka. Don't create them with
    the code that they test.
1.  If the behavior or an option changes, update the [README](README.md).
1.  Run the same checks as CI:

    ```sh
    make test
    make lint
    make vuln
    ```

1.  Open a pull request that explains what changes and why.

If you change how files are written, the broker must still read the files of earlier
versions.

[golangci-lint]: https://golangci-lint.run/docs/welcome/install/
[issues]: https://github.com/thirathawat/event-broker/issues
[kcat]: https://github.com/edenhill/kcat
[protocol]: https://kafka.apache.org/protocol.html
