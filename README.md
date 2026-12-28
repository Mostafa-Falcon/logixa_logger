# logixa_logger

Structured, non-blocking, privacy-redacting logging library for Dart and Flutter
by **Logixa Digital Systems**.

## Features

- **Structured records (`LogRecord`):** UTC timestamps, `LogLevel` (`trace`..`fatal`), `module`, `correlationId`, `context`, `error`, and `stackTrace`.
- **Automatic privacy redaction (`LogRedactor`):** Recursively masks sensitive keys (`password`, `token`, `jwt`, `secret`, `apiKey`, `pin`, etc.) and inline Bearer/JWT patterns before records reach any sink.
- **Non-blocking pipeline (`LogPipeline`):** Bounded microtask dispatch queue with safe sink isolation.
- **Composable sinks (`LogSink`):** `ConsoleLogSink`, `MemoryLogSink`, `RotatingFileLogSink` (native size-based rotation with web stub), and `BatchRemoteLogSink` (offline-buffered telemetry).

## Usage

```dart
import 'package:logixa_logger/logixa_logger.dart';

Future<void> main() async {
  final memory = MemoryLogSink(capacity: 200);
  final pipeline = LogPipeline(
    minLevel: LogLevel.debug,
    sinks: [ConsoleLogSink(), memory],
  );

  final log = pipeline.module('sync_engine', correlationId: 'pass_01');
  log.info('Sync started', context: {'tables': 5, 'apiKey': 'secret-123'});

  await pipeline.dispose();
}
```

## Like it? Get in touch

If `logixa_logger` helps your project, please give the package a **like on pub.dev** — it supports the team and helps other developers find it.

- **Like on pub.dev**: [pub.dev/packages/logixa_logger](https://pub.dev/packages/logixa_logger)
- **Comments, issues or ideas**: [github.com/Mostafa-Falcon/logixa_logger/issues](https://github.com/Mostafa-Falcon/logixa_logger/issues)
- **Contact the team**: [logixa-ds.vercel.app](https://logixa-ds.vercel.app/)

Feedback is always welcome — report a bug, request a feature, or tell us how you use the package.

