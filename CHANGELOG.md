# Changelog

## [1.0.0] - 2026-12-28

### Added
- Structured `LogLevel` (`trace`, `debug`, `info`, `warn`, `error`, `fatal`) and immutable `LogRecord` with `correlationId` and context metadata.
- Automatic recursive sensitive-data redaction via `LogRedactor` (keys + inline JWT/Bearer/secret patterns).
- Non-blocking bounded `LogDispatcher` and composable `LogSink` implementations: `ConsoleLogSink`, `MemoryLogSink`, `RotatingFileLogSink`, and `BatchRemoteLogSink`.
- `LogixaLogger` module-scoped facade with zero external runtime dependencies beyond `meta`.
