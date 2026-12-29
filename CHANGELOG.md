# Changelog

All notable changes to `BabelQueue.Pulsar` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The envelope wire format is versioned separately by `meta.schema_version`
(currently **1**) — see the contract at [babelqueue.com](https://babelqueue.com).

## [Unreleased]

## [1.6.1] - 2026-12-29

Metadata only: no source, behaviour, dependency or wire change (`schema_version` stays 1).

### Changed

- Package description and tags, and the README opening, now use the canonical BabelQueue definition.
- Vendored conformance suite updated to v1.13.0 (tests only; no source or wire change, `schema_version` stays 1). The conformance runner no longer reads the removed `expect.outcome_no_writer` (no 1.13.0 row carries it). CI pins `BQ_CONFORMANCE_VERSION` to 1.13.0; the `fetch.sh` sha256 (`BQ_FETCH_SH_SHA256`) is unchanged, the 1.13.0 script is byte-identical.

## [1.6.0] - 2026-12-08

### Fixed

- **A lone UTF-16 surrogate escape anywhere in a body is poison and no longer ends the consume loop (ADR-0045).** A body with an unpaired surrogate escape (`"\ud800"`) in any string or member name, wherever it sits (`data`, `job`, `trace_id`, `meta`, an unknown or forbidden member such as `timestamp`, a `urn` alias next to a `job`, inside a nested array), is poison. Where `EnvelopeCodec.Decode` reads the string it threw an `InvalidOperationException` out of `PulsarConsumer.ReceiveAsync` that `RunAsync` did not catch (it only handled cancellation): the loop died and the message was left unsettled. Where Decode does not read it (an unknown or forbidden member, a `urn` next to a `job`) the body was handed to the handler. The consumer now also asks the core `BodyVerdict` (which reads every string and member name) for a body Decode accepted. It takes the poison route of any non-conformant body (ADR-0036 decisions 2 and 4): the handler is never called, `OnError` is told, and with a `DeadLetterProducer` the body is written unchanged in the ADR-0035 wrapper (`raw` is the body text, no `raw_encoding`, `dead_letter.reason: "poison"`) and acknowledged; with dead-lettering off it is retried up to `MaxAttempts` and then dropped, as every poison body is. A valid surrogate pair is still delivered. Nothing changes on the wire (`schema_version` stays `1`); no new `BabelQueue.Core` requirement (`BodyVerdict` ships in 1.14.0).

### Changed

- **Bodies the contract classifies as poison are now poison (behaviour change, hence a MINOR).** Besides the lone surrogate rule above, the consumer now applies the core `BodyVerdict` (the `identity_verdict` rules of ADR-0036 decision 4, locked by the conformance suite) to every body `EnvelopeCodec.Decode` accepts. A body that used to reach the handler but that the contract calls poison is now poison and takes the poison route: the handler is never called; with a `DeadLetterProducer` the ADR-0035 record is written and the message acknowledged, with none it takes the bounded retry of any poison body and is then dropped with the ADR-0044 `reason=exhausted` warning. Concretely: a known member of the wrong JSON type (`attempts` as a string or a non-integer number, `"1"` or `1.0`; `meta.created_at` as a string such as an ISO date; `meta.queue` as a number; `dead_letter` that is not an object or `dead_letter.failed_at` that is not an integer), a number in `data` that is not a finite double (`1e400`), and a repeated known member with a wrongly typed occurrence (`"trace_id":5` before `"trace_id":"t"`). A producer that writes these members loosely will find its messages in the dead-letter path after the upgrade instead of in the handler; fix the producer. The Kafka transport already behaved this way.

- **The terminal-drop log carries the ADR-0044 decision 2 fields.** With no `DeadLetterProducer` every terminal drop (a failing handler or a poison body that reached `MaxAttempts`, an unmapped URN that did, a version-gated delivery) is acknowledged and now logged exactly once as one `System.Diagnostics.Trace` warning of `key=value` pairs, `BabelQueue.Pulsar: terminal drop, no dead-letter producer is configured: reason=exhausted meta_id=... trace_id=... queue=orders attempts=3`, instead of the free-text `dropped a message from ...`. `reason` is `exhausted` (a failing handler or a poison body on the bounded retry path), `unknown_urn`, or `dead_letter_disabled` (a version-gated delivery); `meta_id` and `trace_id` are empty when the body is not an envelope; a failing trace listener never reaches the settle path. The drop itself does not change.
- **A poison body is always retried as the empty envelope, never as the decoded one.** With a `RetryProducer` and no `DeadLetterProducer` the bounded retry re-encodes the envelope it is given. For a poison body that is now always the empty envelope (broker-bindings §5.5: the original bytes are not kept on the retry path), whatever the decoder produced: an envelope `Accepts` refuses (`data`, `trace_id` or `meta` missing, `schema_version` 2) or one the core verdict rejects, holding a lone surrogate escape in a member the decoder does not read (an unknown or forbidden member, a `urn` next to a `job`), carries that member as an unwritable element, so the retry used to throw on re-encoding, was nacked again and, on Exclusive and Failover subscriptions where a nack does not advance `RedeliveryCount`, looped without end. The retry can no longer alter the body or fail to encode, so the bound ends in the ADR-0044 terminal drop.

## [1.5.0] - 2026-11-11

### Added

- **`PulsarPublisher.PublishEnvelopeAsync(envelope, headers, ...)`.** Sends an already-built `Envelope` exactly as given, with `delay` and the §5 property projection and the optional out-of-band `headers`, and returns `meta.id`. Use it as the `send` callback of `Telemetry.PublishAsync(..., headers, env => publisher.PublishEnvelopeAsync(env, headers), queue)`: the producer span's `messaging.message.id` was the `meta.id` of the envelope `Telemetry` built, while `PublishWithHeadersAsync(urn, data, ...)` rebuilt a different one, so the span id never matched the wire. Now it does. `PublishWithHeadersAsync` and `PublishAsync` delegate to it; their behaviour is unchanged. Envelope unchanged (`schema_version` stays `1`); no new `BabelQueue.Core` requirement.

## [1.4.0] - 2026-11-03

### Added

- **Dead-letter observer (ADR-0039 section 5.1).** `PulsarConsumerOptions.DeadLetterObserver` takes the core's optional `BabelQueue.IDeadLetterObserver` (needs a `BabelQueue.Core` that ships it). `PulsarConsumer` calls it once per dead-letter the SDK itself carried out: a message written through `DeadLetterProducer`, right after the write is confirmed: an exhausted `failed` / `unknown_urn` message, a poison body, and a raw message rejected by the schema-version gate (empty `Reason`). `Queue` is `meta.queue` when the envelope carries one, else the consumed topic's queue name; `DeadLetterQueue` is the dead-letter producer's topic. It is not called when the write fails (the message is redelivered), for a retry, or when dead-lettering is off. The call goes through `DeadLetterObservers.NotifySafely`, so an observer exception is caught and logged and never changes the settle outcome. Without an observer nothing changes. Envelope unchanged (`schema_version` stays 1).
- **W3C `traceparent` propagation (ADR-0028).** `PulsarPublisher.PublishWithHeadersAsync(urn, data, headers, traceId, delay)` overlays an out-of-band header carrier (e.g. the one `Telemetry.PublishAsync(..., headers, ...)` fills from the producer span) as message properties, **beside** the frozen envelope and the `bq-` / `bq_` contract projection, never inside the body. The transport-owned `bq-*` properties (including `bq-delay`) are always dropped from the carrier (parity with the Go reference), keys already present are never overwritten and empty keys/values are skipped; a `null`/empty carrier is identical to `PublishAsync`.
- `PulsarTraceHeaders.Extract(...)`: surfaces a received message's message properties as a flat map to hand to `Telemetry.Wrap(handler, headers)`, so the consumer span becomes a true child of the producer span. The transport-owned contract keys are left out of the map, so it can be handed back to `PublishWithHeadersAsync` safely. With no `traceparent` the core falls back to the v0.1 `trace_id` mapping. The `BabelHandler` signature is unchanged; call `PulsarTraceHeaders.Extract(message)` inside the handler.
- Envelope unchanged (`schema_version` stays 1); additive, no wire change.

### Changed

- `BabelQueue.Core` dependency raised from `1.13.0` to `1.14.0` (`IDeadLetterObserver`).

## [1.3.0] - 2026-10-26

Implements ADR-0037 decision 1 (version-gate parity, broker-bindings §5.7). The envelope stays at `schema_version: 1`;
every change is a consumer-side settle decision. Ships as a **MINOR**.

### Changed

- **Behaviour change: a `bq-schema-version`-gated message is settled on its first delivery.** Before, it took the
  bounded ADR-0036 poison route (a bounded retry while dead-lettering was off, the ADR-0035 poison record while it was on),
  spending up to `MaxAttempts` deliveries on a message that can never succeed. Now it is never decoded, never retried and
  never handed to a handler or the `OnUnknownUrn` hook, whatever `bq-attempts`, `RedeliveryCount` or `MaxAttempts` say:
  with a `DeadLetterProducer` its body is written **exactly as received** (no `dead_letter` block, no ADR-0035 wrapping)
  to `<queue>.dlq` and acknowledged after the write; a failed write leaves it unacknowledged (negative acknowledgement)
  and is reported; without a `DeadLetterProducer` it is acknowledged and dropped (a `Trace` warning). This consumer has no
  unknown-URN strategy option, so it behaves as `fail` (ADR-0037 "Strategy"). ADR-0036 `MaxAttempts` / retry rules for
  handler failures, unknown URNs and poison bodies are unchanged.
- Vendored conformance suite updated to v1.8.0; CI pins v1.8.0. The runner covers the new `version_gate_pulsar` section
  (rows with an `on_unknown_urn` value other than `fail` are reported as `skip` citing ADR-0037: the consumer has no
  strategy option).

## [1.2.0] - 2026-10-25

Implements ADR-0036 decisions 1, 2 and 4 (post-R1 parity). The envelope stays at `schema_version: 1`; every change is a
consumer-side settle decision. Ships as a **MINOR**.

### Added

- `PulsarConsumerOptions.MaxAttempts` (default **3**): the SDK-owned bound on redelivery, the total number of deliveries a
  message gets, the first included (`1` = no retry; a value below 1 makes the `PulsarConsumer` constructor throw
  `ArgumentOutOfRangeException`). The counted attempt is `reconciled + 1` (`bq-attempts`, falling back to the body's
  `attempts`, floored by `RedeliveryCount`). No native `DeadLetterPolicy` is used (DotPulsar 5.3.1 has none; ADR-0014 is
  amended by ADR-0036).
- `PulsarConsumerOptions.DeadLetterProducer`: a producer bound to `<queue>.dlq`. Setting it turns dead-lettering on. An
  exhausted message is written there as the canonical envelope plus the `dead_letter` block (`reason` `failed` or
  `unknown_urn`, `dead_letter.attempts` = the counted attempt, `lang: "dotnet"`), and the original is acknowledged only
  after the write succeeded; a failed write leaves it unacknowledged (redelivered) and is reported to `OnError`. With it
  unset, an exhausted message is acknowledged and dropped (a `Trace` warning is written).
- Retry by re-publish (the Go model, broker-bindings 5.5): a retry re-publishes the message to the consumer's own topic with
  `bq-attempts` + 1 (the body re-encoded by the codec with `attempts` in sync, not the original bytes: Go parity; a poison body is re-published as the empty envelope) and acknowledges the original, so `MaxAttempts` bounds the retries on
  **every** subscription type. `PulsarConsumerOptions.Client` (the `IPulsarClient` the consumer was built from) lets the
  consumer create that producer itself on `consumer.Topic`; `PulsarConsumerOptions.RetryProducer` supplies one instead
  (used as given, never disposed by the consumer; no API break). `PulsarConsumer` now implements `IAsyncDisposable` to dispose
  the producer it created.
- **Behaviour change (fail-closed):** a consumer whose subscription type is not reported (the DotPulsar `SubscriptionType`
  default is `Exclusive`) is treated as Exclusive, so without a `Client` or `RetryProducer` the constructor throws instead of
  risking an unbounded nack loop. A `Shared` or `Key_Shared` subscription that is reported as such keeps the nack path.
- With neither `Client` nor `RetryProducer` a retry stays a negative acknowledgement, which advances `RedeliveryCount` only on
  Shared and Key_Shared subscriptions. The `PulsarConsumer` constructor therefore throws `InvalidOperationException` for an
  Exclusive or Failover subscription without one of them, instead of looping forever at run time.
- Conformance v1.7.0 runner: the `pulsar_exhaustion` section (the ten `on_unknown_urn` rows are reported as `skip`, citing
  ADR-0036, because the .NET consumer has no unknown-URN strategy option) and `poison_dlq`; the test project writes
  `results.json` to `BQ_CONFORMANCE_RESULTS`, `ci.yml` uploads it and `release.yml` attaches it to the GitHub release.

### Changed

- The `failed` / `unknown_urn` dead-letter record keeps the routed `bq-job` property and the other incoming properties (Go parity); `bq-attempts` is the counted attempt.
- A failing `Acknowledge` after a successful handler is no longer treated as a handler failure (it no longer republishes or dead-letters a handled message); it is reported to `OnError` and the message stays unacknowledged (redelivered when the consumer reconnects or is reopened; DotPulsar has no client-side ack timeout), so the poll loop keeps running.
- **Behaviour change:** a message that keeps failing is no longer redelivered without limit. With the defaults it is
  dropped after its third delivery (dead-lettered to `<queue>.dlq` when a `DeadLetterProducer` is set). A deployment that
  relied on unbounded redelivery must raise `MaxAttempts`.
- **Behaviour change:** an unmapped URN with no `OnUnknownUrn` hook follows the same bounded path (retry, then
  `<queue>.dlq` with `reason: "unknown_urn"` or a drop).
- **Behaviour change:** a body that never reaches a handler (not valid UTF-8, not a JSON object, a JSON object with no valid
  `job`/`urn` identity per ADR-0032 section 6 / ADR-0036 decision 4, any other non-conformant envelope, or a message
  rejected by the `bq-schema-version` gate) takes the poison route instead of being rejected and redelivered forever. With
  dead-lettering on it is written as the ADR-0035 record (`reason: "poison"`, original bytes preserved, the message's
  properties carried over) and acknowledged without a retry; with it off it takes the bounded retry and is then dropped.
- `OnError` is invoked after the message is settled, and an exception thrown by the hook is swallowed (it can no longer
  leave a message unsettled). A handler that throws `OperationCanceledException` while the loop is being cancelled leaves
  the message unsettled instead of counting an attempt.
- Depends on `BabelQueue.Core` 1.13.0 (was 1.0.0) for `PoisonRecord` and `DeadLetters`.
- Vendored conformance suite updated to v1.7.0; CI pins `BQ_CONFORMANCE_VERSION` 1.7.0 (the `fetch.sh` sha256 is unchanged).
  The test project now copies `conformance/CONFORMANCE_VERSION` next to the test assembly.
- CI pins the `fetch.sh` it downloads by sha256 (`BQ_FETCH_SH_SHA256`) before running it.

## [1.1.0] - 2026-10-10

### Added
- Optional `OnRoutingMismatch` hook on the consumer options: called with the property URN, the body URN
  and the envelope when `bq-job` differs from the body's `job`. Defaults to a no-op; a throwing
  hook is swallowed. New public API, so the next release is a MINOR.

### Fixed
- `PulsarConsumer` now version-gates on the `bq-schema-version` message property **before** decoding
  the body (§5.7 step 3, MUST). A present value that is not exactly the core's supported schema version
  (`EnvelopeCodec.SchemaVersion`; compared exactly as sent, with no trimming; so `"2"`, `"x"`, `"01"` and `" 1"` are rejected) skips decoding and routing:
  `OnError` receives a `BabelQueueException` naming the property (with an empty envelope) and the
  message is redelivered, like a non-conformant envelope. A missing/blank (empty or ASCII-whitespace-only: space, tab, LF, VT, FF, CR; NBSP, U+0085, U+FEFF etc. are not blank) property and a supported
  value behave as before (the post-decode `Accepts` check is unchanged). No public API or wire change;
  `schema_version` stays 1.
- `PulsarConsumer` now follows contract §5.2/§5.7: it routes on the `bq-job` message property
  (the body's `job`/`urn` is only a fallback when the property is absent or blank), and takes
  `attempts` from the authoritative `bq-attempts` property (falling back to the body's value when
  it is absent or does not match `^[0-9]+$` — ASCII digits only, no sign or whitespace, within `int`), still raised to `RedeliveryCount` when that is higher. Previously it
  routed on the decoded body URN and ignored `bq-attempts`. When `bq-job` differs from the body's `job`, the new optional `OnRoutingMismatch` hook is called (property URN, body URN, envelope/message); the property still routes, a throwing hook is swallowed and `OnError` is untouched. No breaking public API or wire-format change (only the optional hook is added).

## [1.0.0] - 2026-06-13

### Added
- Initial release. An Apache Pulsar transport on `BabelQueue.Core` + `DotPulsar`:
  `PulsarPublisher` (canonical-envelope send with the §5 property projection — `bq-job` =
  URN, `bq-trace-id` = `trace_id`, `bq-message-id` = `meta.id`, plus `bq-schema-version`/
  `bq-source-lang`/`bq-attempts`; native `DeliverAtTime` for delays) and `PulsarConsumer`
  (receive → URN-routed `BabelHandler`s → `Acknowledge`; a throwing handler redelivers for
  at-least-once; `attempts` reconciled to `max(bq-attempts, RedeliveryCount)` — Pulsar's
  redelivery count is 0-based so it maps directly with no −1, and the `max` keeps a
  republish-driven retry and a native redelivery in agreement; `OnError`/`OnUnknownUrn`
  hooks). .NET 8, xUnit, analyzers-as-errors, ≥90% line coverage; the DotPulsar
  `IProducer`/`IConsumer`/`IMessage` interfaces are mocked with Moq (no Pulsar, no network).
  The envelope is unchanged (`schema_version: 1`); Apache Pulsar is purely additive.
