# Changelog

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
