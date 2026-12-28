# Changelog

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
