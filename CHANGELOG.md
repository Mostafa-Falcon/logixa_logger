# Changelog

## 1.2.2

- **Hot-path allocation removed in `LogRedactor`.** `_normalizeKey` built a
  fresh `RegExp('[^a-z0-9]')` for every context key of every record. The
  pattern is now a `static final` shared across calls, eliminating one regex
  allocation per field per log record.
- Analysis and tests remain clean (60/60, `dart analyze --fatal-infos` 0 issues).

## 1.2.1

- **`AsyncBufferedLogSink` flush/close lifecycle (P0).** `flush()` no longer
  returns early when another drain is in flight. Every concurrent caller now
  joins the same shared future, so `close()` waits for the timer-driven flush
  to finish before closing the delegate. Previously a second `flush()` from
  `close()` returned immediately while the first write was still awaiting the
  delegate, which could lose buffered records or write into a closed sink.
- **A failing delegate `close()` is reported, not thrown (P0).** If
  `delegate.close()` threw, `AsyncBufferedLogSink.close()` propagated the
  exception to the caller and left the sink health inconsistent. The failure
  is now recorded as a `close` `LogSinkFailure` (counted in `failureCount`,
  sets `health = failed`) and routed to `onWriteError`; a throwing
  `onWriteError` callback can neither escape nor abort the drain. Added tests
  for close failure, retry exhaustion (restores every record once, never
  re-sends), a throwing `onWriteError`, and bounded buffer while records keep
  arriving during a failed drain.
- **`LogRetryPolicy` is exported** from `package:logixa_logger/logixa_logger.dart`
  so callers can configure retry attempts/backoff without importing `src/`.
- **Bounded buffer on failed batches.** When a delegate write fails, the
  restored records are trimmed to `maxBufferSize` (oldest evicted first and
  counted in `droppedCount`), so records that arrive during a failing write
  can no longer grow the buffer past its configured limit.
- Added 5 lifecycle tests in `test/pipeline_integrity_test.dart`: close waits
  for an in-flight flush, concurrent flushes join one operation, records left
  after close are drained, a failing delegate keeps the buffer bounded, and a
  failed batch is restored in order ahead of newer records.
- Total suite: 60/60 passing, `dart analyze --fatal-infos` clean.

## 1.2.0

- **Batch buffer integrity (`BatchRemoteLogSink`, P1-3).** `_drain()` now
  captures the uploaded batch by record identity and removes only those
  records after `uploader` resolves. Previously it removed a fixed count from
  the front of the queue, so a `write()` arriving while the upload was in
  flight (or an overflow eviction) could delete records that were never
  uploaded. A failed upload still keeps every record buffered for the next
  cycle.
- **Stack trace redaction (`LogRedactor.redactRecord`, P1-4).** The stack
  trace is now passed through `redactString` (via `StackTrace.fromString`)
  before the record leaves the pipeline, so tokens or query strings embedded
  in source URLs and error messages cannot leak. `correlationId` is
  intentionally preserved for tracing.
- **Callback isolation (`LogPipeline`, P1-5).** `onSinkError` and
  `onDroppedRecord` are invoked through a guarded helper; if the host
  callback throws, the error is swallowed so the pipeline keeps draining and
  never throws from a user-owned callback.
- Added `test/pipeline_integrity_test.dart` (9 tests) covering concurrent
  writes during upload, overflow during upload, failed-upload retention,
  stack-trace redaction and throwing callbacks.
- Total suite: 48/48 passing, `dart analyze` clean.

## 1.1.1

- **Documented `BatchRemoteLogSink`.** Added a full usage example showing
  the `uploader` callback, `batchSize`, `maxBufferSize` and `flushInterval`,
  plus a note that the buffer evicts the oldest records on overflow.
- **Documented the zone correlation key.** `'lx.cid'` is now explicitly
  described as the default, with the `correlationKey` override shown.
- **Added measured throughput numbers.** A benchmark table now reports
  disabled-level emit (≈0.16–0.31 µs/op), enabled emit (≈3.2–5.2 µs/op) and
  emit + drain (≈3.0–5.1 µs/op) on a mid-range Windows x64 machine with
  Dart 3.14, so developers can reproduce them with
  `dart run tool/benchmark.dart`.
- **Added the standard Logixa badge header, ecosystem table, License and
  Credits footer**, matching the other packages in the ecosystem.
- **Added `test/readme_examples_test.dart`.** Every Dart snippet in the
  README is now compiled and executed by the test suite, including the
  missing `dart:async` import for `runZoned`.
- **Added `example/main.dart`.** A runnable standalone example covering the
  console + memory sinks, module logging with a correlation id, automatic
  redaction, and `traceAsync` timing — this also restores the 10 pub.dev
  points for a package example.
- Total suite: 39/39 passing, `dart analyze` clean.


## [1.1.0] - 2026-12-30

### Added
- **`MultiLogSink`** — fans records out to several sinks with per-sink minimum
  levels (`MultiLogSink.leveled`) and isolates failures so one broken sink
  never blocks the others. Optional `onError` callback receives structured
  `LogSinkFailure` diagnostics.
- **`AsyncBufferedLogSink`** — drains slow sinks (files, network, IO) off the
  caller's hot path using a bounded buffer, a configurable flush interval,
  optional flush-per-record mode, and a re-entrancy guard that keeps record
  order stable under concurrent flushes. Exposes `droppedCount`,
  `writtenCount`, and `bufferedCount`.
- **`LogRecordFormatter`** — `LogFormatter.compact` (human-readable) and
  `LogFormatter.json` (machine-readable) formats with toggles for level,
  module, timestamp, and context.
- **`LogPipelineStats`** — immutable counters snapshot (`accepted`, `dropped`,
  `failures`, `sinkCount`, `queued`) plus `acceptedCount`, `failureCount`,
  `queuedCount`, `isDisposed`, `onSinkError`, `onDroppedRecord`, and
  `removeSink` runtime sink management.
- **Zone-aware correlation** — `LogPipeline.moduleForZone(name, correlationKey: ...)`
  reads the correlation id from `Zone.current`, ideal for tracing async
  request flows with zero parameter threading.
- **`LogixaLogger.traceSync` / `traceAsync`** — measure an operation, log
  completion with `elapsedUs` context, log failures with the error/stack, and
  rethrow.
- **`SyncLogSink` and `NamedLogSink`** mixins shared by all sinks for
  consistent naming and zero-cost `flush()` defaults.

### Performance
- Disabled levels now short-circuit **before** any `LogRecord` allocation or
  redaction, making filtered log calls effectively free on hot paths.
- `LogPipeline` drain is microtask-scheduled and never blocks callers on sink
  IO; the async sink's re-entrancy guard removes duplicate concurrent drains.
- Added `tool/benchmark.dart` covering hot-path emit cost, filtered emit cost,
  and sink dispatch throughput.

### Changed
- `LogSinkErrorHandler` and shared sink types moved to `log_sink_types.dart`
  and exported once from the barrel file to remove ambiguous exports.

## [1.0.1] - 2026-12-28

### Fixed
- `LICENSE` replaced with the canonical MIT text so pub.dev / Pana recognizes the license (previously scored 0/10 for "No license was recognized").
- Package metadata now points to the dedicated `Mostafa-Falcon/logixa_logger` repository (previously the soon-to-be-private `logixa-lx` website repository, which caused "Repository URL doesn't exist").
- Added `license: MIT` to `pubspec.yaml` alongside the `LICENSE` file.

### Documentation
- Added a "Like it? Get in touch" section to the README.

## [1.0.0] - 2026-12-28

### Added
- Structured `LogLevel` (`trace`, `debug`, `info`, `warn`, `error`, `fatal`) and immutable `LogRecord` with `correlationId` and context metadata.
- Automatic recursive sensitive-data redaction via `LogRedactor` (keys + inline JWT/Bearer/secret patterns).
- Non-blocking bounded `LogDispatcher` and composable `LogSink` implementations: `ConsoleLogSink`, `MemoryLogSink`, `RotatingFileLogSink`, and `BatchRemoteLogSink`.
- `LogixaLogger` module-scoped facade with zero external runtime dependencies beyond `meta`.
