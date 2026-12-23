# PipeStream Protocol

PipeStream lets programs on different machines split up a job, track each
part, and put the results back together.

Imagine you're building a search index for a book. One program splits the
book into chapters. Several workers index them in parallel. You get 19
results back. Is the index ready, or is chapter 20 still on its way?

PipeStream gives the program that divides the work a way to say when the
list of chapters is final. The program building the index can then check
that every chapter has a result, even if they arrive out of order.

[See Java and Rust build a search index together](examples/durable-index-build/README.md)

## How it works

PipeStream runs over [QUIC](https://www.rfc-editor.org/rfc/rfc9000.html).
Programs use a control stream to agree on the features they'll use, send
requests, and report progress. Separate streams carry the data.

The working draft defines two optional features for jobs that need to
survive a dropped connection.

- **Durable work** lets a service keep track of the tasks it accepts and
  what happens to each one. If a reply gets lost, the caller can reconnect,
  identify itself, and check the original request before deciding what to do.
- **Result delivery** lets an authorized caller fetch and verify saved
  results without running the job again. It requires durable work, and
  the service tells the caller how long the results will be available.

With durable work, either the caller or the service can divide a task
again. A scanned chapter, for example, might need text recognition on
each page. If 29 pages succeed and one fails, all 30 pages are accounted
for. The chapter still failed, and the caller can find out which page
needs attention.

Applications decide where the work runs and how to combine the results.
PipeStream lets teams make those choices independently while agreeing on
what it means to accept, finish, or cancel a task.

## Read the proposal

PipeStream is an individual Internet-Draft under development. It hasn't
been adopted as an IETF standard. The links below point to the working
text in this repository. The IETF Datatracker hosts the submitted draft.

- [Introduction and reading guide](sections-src/section-01.md)
- [Durable work and results](sections-src/section-12.md) · [Message formats](sections-src/appendix-f.md)
- [How applications can handle restarts safely](sections-src/appendix-g.md)
- [All sections and appendices](sections-src/) · [Document order](draft-template.md)
- [IETF Datatracker](https://datatracker.ietf.org/doc/draft-krickert-pipestream/) · [Submitted draft](https://datatracker.ietf.org/doc/html/draft-krickert-pipestream)

## Implementations

The Java and Rust implementations each include a client and a server.
Both support durable work and result delivery over mutually authenticated
connections. The C++ implementation supports basic transfers only.

- [Java with Netty](implementations/java-netty/README.md)
- [Rust with Quinn](implementations/rust-quinn/README.md) · [Command-line guide](implementations/rust-quinn/docs/v2-cli.md)
- [C++ with MsQuic](implementations/cpp-msquic/)
- [Example applications](examples/README.md) · [Implementation guide](REFERENCE_IMPLEMENTATION.md)

## Interoperability tests

A Java client and a Rust server built a tree of tasks, recovered from lost
replies and process restarts, and retrieved the results. The tests also
ran with the roles reversed.

The September 16, 2026 test run recorded **64 passes and two waived
scenarios**. Two other tests had a waiver in one direction each. The
results cover the builds listed in the archive, running on one machine.
The log shows which pairings ran each test.

- [Results by scenario](conformance/results/async-neutral-v2/m22-coordinator-rerun.log) · [Tested builds and waivers](conformance/results/async-neutral-v2/runs/durable-18d5e94dc4306b7a/run.tsv) · [Run archive](conformance/results/async-neutral-v2/runs/durable-18d5e94dc4306b7a/)
- [Coverage and limits](sections-src/appendix-d.md) · [Java requirements and tests](docs/standards/section-12-java-traceability.md)
- [Storage tests](docs/standards/storage-spi-verification.md) · [Differences between implementations](docs/standards/lane-divergence-register.md)

A separate [basic transfer test](conformance/README.md) passed in all
nine client and server pairings across Java, Rust, and C++. It checks
the transfer of a single item.

## Research and comparisons

The project built the same file processing job with PipeStream and
streaming gRPC. The gRPC implementation finished faster in the
single-machine tests. The comparison also shows which parts of tracking
work and recovering from crashes the gRPC application had to implement
itself.

- [Workload and comparison criteria](benchmarks/durable-transform/contract.md) · [Measurements and limitations](benchmarks/durable-transform/report.md)
- [How PipeStream relates to HTTP/3, gRPC, WebTransport, and message brokers](sections-src/appendix-b.md)
- [TLS for QUIC](https://www.rfc-editor.org/rfc/rfc9001.html) · [Guidance for application protocols over QUIC](https://www.rfc-editor.org/rfc/rfc9308.html)

## Build the draft

Edit the Markdown files in [sections-src](sections-src/).
The [build script](build.sh) assembles them into XML, text, and HTML
and checks the rendered text with idnits. Generated drafts stay local.

With Ruby, Bundler, uv, and idnits available, run these commands from
the repository root.

```sh
bundle install
./build.sh
```

## Run the tests

The [test runner](conformance/run_all.sh) also needs the Rust, Java, and
C++ toolchains. It builds the [Java QUIC extension](implementations/java-netty/transport/)
from source before running Maven. When building Java separately, follow
the [Java build instructions](implementations/java-netty/README.md).

Run the standard suite with the following command.

```sh
./conformance/run_all.sh
```

To include the longer failure and resource tests for durable work, run
this instead.

```sh
PIPESTREAM_DURABLE_ACCEPTANCE=1 ./conformance/run_all.sh
```

- [Conformance tools](conformance/) · [Test vectors](test-vectors/) · [CDDL schemas](cddl/)
- [Design decisions and test records](docs/standards/) · [IETF discussion materials](advocacy/)

## Project and contact

Development and pull requests take place on Forgejo at
`git.rokkon.com/ai-pipestream/pipestream-quic-protocol-rfc`.
[GitHub](https://github.com/ai-pipestream/pipestream-quic-protocol-rfc)
is a mirror. Contributors run tests locally and record the results.

[Kristian Rickert](mailto:kristian.rickert@pipestream.ai) · PipeStream AI · [License](LICENSE)
