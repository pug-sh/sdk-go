# Development

Internal guide for working on `sdk-go`. End-user docs live in the [README](../README.md).

## Toolchain

- **[Go](https://go.dev/dl/)** 1.26 or newer: builds, tests, and runs the protobuf generators
  (`protoc-gen-go` and `protoc-gen-connect-go` are `tool` dependencies in `go.mod`, run through
  `go tool`).
- **[golangci-lint](https://golangci-lint.run)** v2: lint and import formatting (see
  `.golangci.yml`). It must be built with a Go at least as new as the one whose standard
  library it loads.
- **[buf](https://buf.build/docs/installation)** 1.75.0 or newer: re-vendor and regenerate the
  protobuf code. Only needed when updating protos.

## Protobuf types (vendored)

Protobuf types are **vendored**, not pulled from a Buf Schema Registry Go module: the generated
code is committed under `gen/` and imported by the SDK and its users, so `go get` needs nothing
but the Go module proxy. The `.proto` sources are mirrored under `proto/` from a **pinned** BSR
commit, with the same allowlist as sdk-node. See the `Makefile`:

| Command             | What it does                                                                                                                           |
| ------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `make sync-protos`  | `buf export buf.build/pugsh/pug:$(PROTO_COMMIT)` (read-only) into the `proto/` mirror, allowlisted to the SDK packages (incl. the server-only `shared/**` and `public/protocol/v1`). While `PROTO_COMMIT` predates `public/protocol/v1`, the export leaves it out and the package comes from `PROTOCOL_COMMIT`, the first commit that has it. Needs BSR network. |
| `make protos`       | `buf generate` into `gen/`, then `internal/cmd/protocolgen` rewrites `protocol.json` and `minors.go` from the vendored version table. Offline. |
| `make proto-latest` | Print the newest commit on the module's `main` branch (to bump `PROTO_COMMIT`).                                                        |

`PROTO_COMMIT` moves in lockstep across the SDKs: when pug's protos change, Leo
(`leo-the-pug[bot]`) opens a "Sync protos to <commit>" PR in each SDK repo, skipping one whose own
branch carries a sync (`skip_protos` in Leo's `leo.yaml`). The pins differ until those PRs merge.
`PROTOCOL_COMMIT` stays where it is: once a sync moves `PROTO_COMMIT` to a commit that carries
`public/protocol/v1`, the package comes with the rest of the export and `PROTOCOL_COMMIT` goes
unused, so a sync never drops, duplicates or lags it.

To take a newer schema: run `make proto-latest`, set `PROTO_COMMIT` in the `Makefile`, then
`make sync-protos && make protos`, run the tests, and review + commit the `proto/`, `gen/`,
`protocol.json` and `minors.go` diff. Builds and CI never touch the BSR: they compile the
committed snapshot, and CI fails if a fresh `make protos` differs from it.

`buf.gen.yaml` keeps the upstream Go package names (`eventsv1`, `commoneventsv1`,
`sdkprofilesv1`, ...) under the `github.com/pug-sh/sdk-go/gen` prefix. It does **not** generate
`buf/validate/validate.proto`: protovalidate-go links its own copy, and a second registration of
the same file panics at init, so imports of it point at
`buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go/buf/validate` instead.

`public/protocol/v1` holds `CheckCompatibility` and pug's version table. `make protos` generates
the service and its messages (`protocolv1`, `protocolv1connect`) but not the table: `table.proto`
and the `FileOptions` extension it sets (`public.protocol.v1.packages`, field 52001, in the range
set aside for in-house use) stay out of `gen/`. Generated, the extension would register in every
program that imports this module, and protobuf-go panics at init when two registered extensions
share a number on one message. `internal/cmd/protocolgen` reads the table from `buf build`'s
descriptor set instead, and rewrites `protocol.json` and `minors.go` with the minor of each
package the client calls, which the client sends as `required_minors`; CI fails when they drift
from the vendored protos. To call a new package, add it to `protocol.json`'s `requires` and run
`make protos`. Filtering the extension out of an Edition 2024 file takes buf 1.75.0 or newer,
the version CI pins.

The generated types use protobuf-go's Opaque API (`default_api_level=API_OPAQUE`). The flag
covers the Edition 2023 schemas in `proto/`. Edition 2024 schemas default to the Opaque API and
protoc-gen-go ignores the flag for them, so moving `PROTO_COMMIT` to one keeps the same API. Code
here builds messages with builders, except in `internal/ingest`'s property value helpers, which
run for every property of every event: there setters save the allocation a builder spends on
each oneof scalar.

The same applies to any program that links two copies of the pug protos (this module's `gen/`
alongside the monorepo's `internal/gen`, say): protobuf-go refuses the duplicate registration
at startup.

## Well-known events

Unlike sdk-node, there is no generated registry: the catalog is read at runtime from the
`(common.events.v1.kind)` option of the messages in the generated `commoneventsv1` package
(`internal/ingest/wellknown.go`), and the typed messages themselves are what `TrackWellKnown`
takes.

- **Filter policy** (same as sdk-node): an event is well-known here if its
  `(common.events.v1.platforms)` option contains `PLATFORM_SERVER` **or** is unset. Events
  tagged only with web/mobile/desktop platforms are custom events to this SDK, and
  `TrackWellKnown` refuses their messages.
- `internal/ingest/testdata/well_known_events.golden` lists the catalog (`kind` to message). A
  proto sync that adds, drops or re-targets an event fails `TestWellKnownCatalogMatchesGolden`;
  review the change and accept it with
  `go test ./internal/ingest -run TestWellKnownCatalogMatchesGolden -update`.

`Track` looks up the kind in the catalog: known kinds get their properties type-checked against
the schema (by the fields' JSON names, keeping int-vs-double from the field type) and validated
with protovalidate; unknown kinds map their properties by Go type.

## Scripts

| Command        | What it does                                                        |
| -------------- | ------------------------------------------------------------------- |
| `make build`   | `go build ./...`                                                    |
| `make test`    | `go test ./... -race -count=1 -shuffle=on`                          |
| `make cover`   | Tests with a coverage profile in `coverage.out`                     |
| `make lint`    | `golangci-lint run ./...`                                           |
| `make fmt`     | `golangci-lint fmt` (goimports, `gen/` excluded)                    |
| `make vuln`    | `govulncheck ./...`                                                 |
| `make check`   | `lint`, `test`, `build`                                             |
| `make ci`      | `protos`, `check-codegen`, then `check` (what CI runs)              |

`Version` in `version.go` is sent with every event as `$sdkVersion`, and to `CheckCompatibility`,
whose hold messages name it. Bump it together with the release tag (`vX.Y.Z`).

## Source layout

The root package is the public API only. Everything between `Track` and the wire lives in
`internal/ingest`, which users can't import, so it can change without a release note.

| File                          | Responsibility                                                            |
| ----------------------------- | ------------------------------------------------------------------------- |
| `client.go`                   | `Client`, `Options`, `New`, `Kind`: ingestion (`Track`/`TrackWellKnown`/`Identify`) and lifecycle; the compatibility gate; Connect clients with the `x-api-key` interceptor, except `CheckCompatibility`'s, which sends no key; the `BatchCreate` sink and the identify sink, which falls back to one `Identify` per item when `BatchIdentify` answers `Unimplemented`. Both report the items the server refused as an `ingest.RefusedError`. |
| `fields.go`                   | `Field` and its constructors (`String`, `Int`, ...); the named traits (`Name`, `FirstName`, ...). |
| `options.go`                  | `TrackOption`/`IdentifyOption`, `Properties`, `Traits`, the `With...` options, `Location`. |
| `reads.go`                    | `Profiles`/`Activity`/`Insights` read facades; each read asks the gate about its package first. |
| `errors.go`                   | `Error`, its per-code sentinels, and its normalization from Connect errors and holds; the `OnError` sentinels and `ErrIncompatible`. |
| `protocol.go`                 | The protocol packages the client calls, and the SDK's name in `CheckCompatibility`. |
| `protocol.json`, `minors.go`  | `protocol.json`'s `requires` names the packages the client calls; `internal/cmd/protocolgen` fills in their minors there and in `minors.go`. |
| `doc.go`, `version.go`        | Package docs; SDK version.                                                |
| `internal/ingest/event.go`    | `Builder`: builds `Event` protos and validates them with `IncomingEvent`'s rules, as the server does on arrival; maps Go values and typed schemas to `PropertyValue`; location. |
| `internal/ingest/batch.go`    | `Batcher[T]`, one per queue (events, identifies): one sender goroutine, flush triggers, retry, dead-letter, and the wait while the gate holds its package. |
| `internal/ingest/gate.go`     | `Gate`: asks `CheckCompatibility`, one call at a time (a hold again about 5 minutes after its answer, a running answer after an hour, a failure on a backoff from 5 s to 5 minutes), decides whether a package's sends and reads run, and words each hold. `QueueGate` is one batcher's view of it. |
| `internal/cmd/protocolgen/`   | Reads the vendored version table and writes `protocol.json` and `minors.go`. |
| `internal/ingest/wellknown.go`| Well-known event catalog from the proto options.                          |
| `internal/ingest/countries.go`| ISO 3166-1 alpha-2 set, mirroring the server's `internal/geo`.            |
| `internal/ingest/log.go`      | `Logger`, the `slog` wrapper that adds the `pug: ` prefix.                |

## Behaviour notes (vs sdk-node)

The contract matches sdk-node; these are the places the Go port deliberately differs:

- **One sender goroutine per queue.** Flushes run sequentially instead of overlapping, so event
  order holds across flushes. Identifies have their own queue and sender, so a burst of them
  can't hold up event batches.
- **Retry backoff.** A send stops at the first transiently failing chunk and re-queues it with
  the unsent ones, then waits `MaxWait` from the failure before retrying; size triggers during
  that wait don't retry early. During `Close`, the failed chunk is dead-lettered and the unsent
  rest reported as undelivered. `Close`'s flush is the last send: a `Flush` queued behind it
  sends nothing, so `Close` can't outlive its `ctx` waiting on one.
- **Every drop is logged**, whether or not `OnError` is set; `OnError` receives the events or
  identifies too.
- **Byte-aware chunks.** Requests are also cut at 4 MiB, and an event that alone exceeds it is
  dropped at `Track`: the server refuses bodies over 8 MiB with a transient code, so an
  oversized batch would otherwise retry forever. An identify over 900 KiB is dropped at
  `Identify`: one identify can't be split across NATS messages, and NATS refuses a message over
  its default 1 MiB however small the request.
- **`MaxQueueSize` holds after a retry**, too: re-queued events that overflow it drop the oldest.
- **Invalid UTF-8.** protobuf-go refuses to marshal it, failing a whole batch, so property
  strings and keys are repaired with U+FFFD and a non-UTF-8 `distinctID` is rejected.
- **Types over heuristics.** A Go `float64` is always a double and an integer always an int;
  the whole-number-is-int rule exists in sdk-node only because JavaScript has one number type.
  Likewise a duration is a `time.Duration` or `*durationpb.Duration`, where sdk-node also reads a
  plain object of nothing but `seconds` and `nanos` as one.
- **Properties are options.** Go has no optional parameters and only a final variadic one, so
  `Properties` and `Traits` implement `TrackOption` and `IdentifyOption`: optional like
  sdk-node's `props?`, in any position, and merged when given more than once.
- **Errors match by code.** `*Error` has an `Is` method and a sentinel per Connect code
  (`ErrNotFound`, ...), and `OnError` gets a failed send as an `*Error` where sdk-node passes the
  raw `ConnectError`, so one `errors.Is` check works for reads and dead letters. The events or
  identifies the server refused come with an `*Error` matching `ErrInvalidArgument`, the code a
  server before v0.0.55 refused their whole batch with, where sdk-node passes a `RefusedError`.
- **Proto-name hint.** Well-known fields are keyed by JSON name, as in sdk-node, but a key that is
  a field's proto name (`product_id`) also logs a did-you-mean warning, as in sdk-python, and
  still goes out as a custom property. Unlike sdk-python, the warning comes before validation, so
  it also shows when the slip leaves a required field unset and the event is dropped.
- **Typed call shape.** sdk-node takes plain objects for props and traits. Here they are fields
  (`pug.String`, `pug.Int`, ...) in the same variadic list as the `With...` options, with
  `Properties`/`Traits` maps for run-time keys, and the kind is a `Kind`, so a swapped distinct ID
  and kind fails to compile. Named traits (`Name`, `FirstName`, `LastName`, `Email`, `Avatar`)
  write the keys the dashboard reads.
- **Queued `Identify`.** sdk-node awaits the `Identify` RPC. Here `Identify` returns at once, and
  identifies are sent in batches with `BatchIdentify`; a server that answers `Unimplemented` (one
  older than `BatchIdentify`) gets one `Identify` call per item for the rest of the client's life.
  Those calls share the chunk's `Timeout`, so a slow server may not finish a chunk; the sink
  reports the delivered prefix (`ingest.PartialSendError`) and the next attempt resumes after it.
  `OnError` receives undeliverable identifies through `Undelivered.Identifies`; sdk-node's covers
  events only.
- **Bad session IDs.** A `WithSessionID` that isn't a hyphenated UUID is ignored with a warning,
  and the event keeps the client's session instead of being dropped.
- **First compatibility call.** sdk-node makes its first `CheckCompatibility` call at its first
  send or read. Here it starts in the background at the first `Track`, `TrackWellKnown` or
  `Identify` that accepts its input, so the first batch usually finds the answer already there.
  `New` makes no call, and a read before any of those asks and waits.

**Porting:** sdk-ruby, sdk-rust and sdk-python copy this design. None of them yet sends durations
as `duration_value`, validates events with `IncomingEvent`'s rules, or passes refused events to
`OnError` (sdk-rust only logs refused events and identifies; sdk-python passes refused
identifies), so those need porting. Their `Track` checks only the `cookieless-` prefix by hand,
so a `crawler-` distinct ID gets through until it validates with `IncomingEvent`'s rules; their
`Identify` refuses both prefixes once their protos are synced. `Kind` and typed fields are Go
idioms; those SDKs would get the same safety their own way (keyword arguments, say).

## Testing notes

- Tests run through real protovalidate (the validator is not mocked), so they exercise the
  actual validation contract.
- Batcher and gate tests run in `testing/synctest` bubbles, so timer-driven behaviour (`MaxWait`,
  retry backoff, send timeouts, the gate's re-check, refresh and failure backoff) is
  deterministic and instant. `TestBatchAccountsForEveryEvent` instead uses real concurrency and
  checks every event is delivered or dead-lettered exactly once; run it under `-race`.
- Client tests use fake Connect clients; `e2e_test.go` runs the SDK against an in-process Connect
  server (`httptest`), covering the wire format, the API key header and its absence on
  `CheckCompatibility`, a server that doesn't answer the check, streaming `List`, error mapping
  and timeouts.
- The never-fails contract is asserted through a capturing `slog.Handler` standing in for
  sdk-node's console spies.

Before opening a PR: `make check`.
