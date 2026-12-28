# logixa_logger

Structured, non-blocking, privacy-redacting logging library for Dart and Flutter
by **Logixa Digital Systems**.

## Features

- **Structured records (`LogRecord`):** UTC timestamps, `LogLevel` (`trace`..`fatal`), `module`, `correlationId`, `context`, `error`, and `stackTrace`.
- **Automatic privacy redaction (`LogRedactor`):** Recursively masks sensitive keys (`password`, `token`, `jwt`, `secret`, `apiKey`, `pin`, etc.) and inline Bearer/JWT patterns before records reach any sink.
- **Non-blocking pipeline (`LogPipeline`):** Bounded microtask dispatch queue with safe sink isolation, runtime sink management, counters, and structured failure callbacks.
- **Composable sinks (`LogSink`):** `ConsoleLogSink`, `MemoryLogSink`, `RotatingFileLogSink` (native size-based rotation with web stub), and `BatchRemoteLogSink` (offline-buffered telemetry).
- **Fan-out and buffering:** `MultiLogSink` routes to multiple sinks with per-sink levels and error isolation; `AsyncBufferedLogSink` drains slow sinks off the hot path.
- **Formatters:** `LogRecordFormatter` with `compact` and `json` output.
- **Tracing helpers:** `LogixaLogger.traceSync` / `traceAsync` time operations and log `elapsedUs` context.
- **Zone correlation:** `LogPipeline.moduleForZone` reads `correlationId` from `Zone.current` for async request flows.

## Usage

```dart
import 'package:logixa_logger/logixa_logger.dart';

Future<void> main() async {
  final memory = MemoryLogSink(capacity: 200);
  final pipeline = LogPipeline(
    minLevel: LogLevel.debug,
    sinks: [
      ConsoleLogSink(),
      AsyncBufferedLogSink(
        RotatingFileLogSink('logs/app.log'),
        flushInterval: const Duration(milliseconds: 250),
      ),
      memory,
    ],
    onSinkError: (failure, _, _) => debugPrint('${failure.sinkName} ${failure.operation} failed'),
  );

  final log = pipeline.module('sync_engine', correlationId: 'pass_01');
  log.info('Sync started', context: {'tables': 5, 'apiKey': 'secret-123'});

  final rows = await log.traceAsync('pull rows', () async => 42);
  debugPrint('rows: $rows');
  debugPrint('stats: ${pipeline.stats}');

  await pipeline.dispose();
}
```

### Multi-sink fan-out with per-sink levels

```dart
final sink = MultiLogSink.leveled([
  (ConsoleLogSink(), LogLevel.info),
  (RotatingFileLogSink('logs/debug.log'), LogLevel.trace),
], onError: (failure, _, _) => debugPrint(failure.toString()));
```

### Zone-based correlation

```dart
final log = pipeline.moduleForZone('orders');

await runZoned(
  () async => log.info('order created'),
  zoneValues: {'lx.cid': 'req-42'},
);
```

## Performance

- Disabled levels short-circuit before allocating a `LogRecord`, so filtered
  calls are effectively free.
- The pipeline never blocks callers on sink IO; records drain in microtasks.
- `AsyncBufferedLogSink` batches slow sinks and is re-entrancy safe.

Run `dart run tool/benchmark.dart` to reproduce the numbers on your machine.

## Like it? Get in touch

If `logixa_logger` helps your project, please give the package a **like on pub.dev** — it supports the team and helps other developers find it.

- **Like on pub.dev**: [pub.dev/packages/logixa_logger](https://pub.dev/packages/logixa_logger)
- **Comments, issues or ideas**: [github.com/Mostafa-Falcon/logixa_logger/issues](https://github.com/Mostafa-Falcon/logixa_logger/issues)
- **Contact the team**: [logixa-ds.vercel.app](https://logixa-ds.vercel.app/)

Feedback is always welcome — report a bug, request a feature, or tell us how you use the package.
