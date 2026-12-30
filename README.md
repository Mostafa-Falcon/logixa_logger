# logixa_logger

<!-- LOGIXA:BADGES -->
[![pub.dev](https://img.shields.io/pub/v/logixa_logger.svg)](https://pub.dev/packages/logixa_logger)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![Dart](https://img.shields.io/badge/Dart-%5E3.13.0-0175C2?logo=dart)](https://dart.dev)
[![Logixa Digital Systems](https://img.shields.io/badge/Logixa-Digital%20Systems-111827?logo=github)](https://logixa-ds.vercel.app/)
<!-- /LOGIXA:BADGES -->

<!-- LOGIXA:COMPANY -->
Built and maintained by **Logixa Digital Systems** — Lead Architect: Eng. Mostafa Mousa (أبو رحيم / Abu Raheem).

Structured, non-blocking, privacy-redacting logging library for Dart and Flutter.

> [logixa-ds.vercel.app](https://logixa-ds.vercel.app/)  ·  MIT licensed  ·  Dart ^3.13.0
<!-- /LOGIXA:COMPANY -->

Structured, non-blocking, privacy-redacting logging library for Dart and Flutter
by **Logixa Digital Systems**.

## Installation

```yaml
dependencies:
  logixa_logger: ^1.2.2
```

```dart
import 'package:logixa_logger/logixa_logger.dart';
```

## Features

- **Structured records (`LogRecord`):** UTC timestamps, `LogLevel` (`trace`..`fatal`), `module`, `correlationId`, `context`, `error`, and `stackTrace`.
- **Privacy redaction (`LogRedactor`):** scrubs secrets from the message, context, error, **and the stack trace** before records reach any sink.
- **Fault-isolated callbacks:** a throwing `onSinkError` or `onDroppedRecord` callback can never break the logging path.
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

### Batched remote telemetry (`BatchRemoteLogSink`)

`BatchRemoteLogSink` buffers records in memory and flushes them to your
endpoint in batches — useful when the device is offline, because the buffer
absorbs records until connectivity returns.

```dart
// Imports assumed: dart:convert, package:http/http.dart as http.
final remote = BatchRemoteLogSink(
  uploader: (batch) async {
    // `batch` holds up to `batchSize` redacted records.
    await http.post(
      Uri.parse('https://telemetry.example.com/logs'),
      body: jsonEncode(batch.map((r) => r.toJson()).toList()),
    );
  },
  batchSize: 25,
  maxBufferSize: 500,
  flushInterval: const Duration(seconds: 10),
);

final pipeline = LogPipeline(sinks: [remote]);
```

- `uploader` is a `Future<void> Function(List<LogRecord> batch)` callback —
  you own the HTTP client, retry policy and auth headers.
- `maxBufferSize` bounds memory usage; the oldest records are evicted first
  when the buffer overflows.
- `flushInterval` triggers a periodic background flush. Pass `Duration.zero`
  to disable the timer and flush manually.
- Uploaded records are removed by identity: a record written while an upload
  is in flight is never mistaken for part of that batch, and a failed upload
  keeps every record buffered for the next cycle.

### Zone-based correlation

`moduleForZone` reads the correlation id from the current `Zone`, so every
record emitted inside that zone inherits the same id.

```dart
import 'dart:async';

final log = pipeline.moduleForZone('orders');

await runZoned(
  () async => log.info('order created'),
  zoneValues: {'lx.cid': 'req-42'},
);
```

`'lx.cid'` is the default correlation key. Override it per call when your
app already uses a different zone key:

```dart
final log = pipeline.moduleForZone('orders', correlationKey: 'my.app.cid');
```

## Performance

- Disabled levels short-circuit before allocating a `LogRecord`, so filtered
  calls are effectively free.
- The pipeline never blocks callers on sink IO; records drain in microtasks.
- `AsyncBufferedLogSink` batches slow sinks and is re-entrancy safe.

Run `dart run tool/benchmark.dart` to reproduce the numbers on your machine.

### Measured throughput

Measured on a mid-range Windows x64 machine with Dart 3.14 (100 000
iterations for the emit cases, 20 000 for end-to-end). Your numbers vary with
hardware — the script prints them for your own machine.

| Path | Result | Notes |
| --- | --- | --- |
| Disabled-level emit | **≈0.16–0.31 µs/op** | Short-circuits before allocating a `LogRecord` |
| Enabled emit (queue only) | **≈3.2–5.2 µs/op** | Record creation + redaction + enqueue |
| Emit + drain (memory sink) | **≈3.0–5.1 µs/op** | Full path including ring-buffer write |

At the low end the pipeline sustains roughly **300 000 records/second** on the
hot path, with the caller never blocking on sink IO.

```bash
dart run tool/benchmark.dart
# disabled-level emit     : 0.16 us/op (100000 ops in 15 ms)
# enabled emit (queue)    : 3.20 us/op (100000 ops in 319 ms)
# emit+drain (memory sink): 2.96 us/op (20000 ops in 59 ms)
```

## Ecosystem telemetry

`logixa_logger` is the sink for the whole Logixa ecosystem — but the other
libraries never import it. They expose opt-in static hooks and the host app
wires them through `LxTelemetryBridge`, a thin adapter that writes structured
events into a module-scoped `LogixaLogger`:

```dart
// Imports assumed: package:logixa_db_sync/logixa_db_sync.dart,
// package:logixa_math/logixa_math.dart, package:logixa_logger/logixa_logger.dart.
final memory = MemoryLogSink(capacity: 200);
final pipeline = LogPipeline(sinks: [memory]);
final log = pipeline.module('app');
final telemetry = LxTelemetryBridge(log);

// logixa_db_sync emits LxSyncEvent on every SyncEventType.
SyncTelemetry.onEvent = (event) => telemetry.emit(
  event.name,
  level: event.error != null ? LogLevel.error : LogLevel.info,
  context: event.toStructuredMap(),
  error: event.error,
);

// logixa_math emits LxMathEvent for matrix multiply, solve and FFT.
LxMathTelemetry.onEvent = (event) => telemetry.emit(
  event.name,
  level: event.error != null ? LogLevel.error : LogLevel.info,
  context: event.toStructuredMap(),
  error: event.error,
);
```

`LxTelemetryBridge` also has `record(LogRecord)` for sinks that already
produce records, and a `minLevel` guard that short-circuits before any string
formatting. See the [ecosystem guide](https://github.com/Mostafa-Falcon/logixa_ecosystem#readme)
for the adapters that ship with `logixa_ecosystem` (`LxSyncTelemetryAdapter`,
`LxMathTelemetryAdapter`).

<!-- LOGIXA:ECOSYSTEM -->
## Part of the Logixa ecosystem

Every Logixa package is **standalone by default** — adopt only what you
need. They are also designed to compose: no package depends on another,
so you can mix and match freely without version lock-in.

| Package | Use it for |
| :--- | :--- |
| [`logixa_design_system`](https://pub.dev/packages/logixa_design_system) | UI kit, theming and ERP widgets |
| [`logixa_state`](https://pub.dev/packages/logixa_state) | Signals, BLoC, commands and Arabic i18n |
| [`logixa_db_sync`](https://pub.dev/packages/logixa_db_sync) | Offline-first SQLite to Supabase sync |
| [`logixa_math`](https://pub.dev/packages/logixa_math) | ERP, payroll, finance and geodesy math |
| **`logixa_logger`** (this package) | Structured, privacy-redacting telemetry |
| [`logixa_router`](https://pub.dev/packages/logixa_router) | Typed pure-Dart routing and navigation |
| [`logixa_cli`](https://pub.dev/packages/logixa_cli) | Developer CLI: diagnostics, compatibility and codegen |
| [`logixa_ecosystem`](https://pub.dev/packages/logixa_ecosystem) | Integration guide and verification suite |

Integrations are opt-in and live in the host app, not in the libraries:
bridge `logixa_state` to `logixa_logger` through `LxStateEngine.observer`,
and feed `logixa_db_sync` (`SyncTelemetry.onEvent` / `SyncConfig.logger`),
`logixa_math` (`LxMathTelemetry.onEvent`) and `logixa_router`
(route/guard events) into `logixa_logger` with `LxTelemetryBridge`. See the
[ecosystem guide](https://github.com/Mostafa-Falcon/logixa_ecosystem#readme)
for end-to-end wiring, including the `LogPipeline.minLevel` gotcha that
silently drops `debug` records.

<!-- /LOGIXA:ECOSYSTEM -->

<!-- LOGIXA:FOOTER -->
## License & changelog

MIT — see the [LICENSE](LICENSE) file and the [CHANGELOG](CHANGELOG.md) for release history.

## Credits

Developed by **Logixa Digital Systems** — Lead Architect:
Eng. Mostafa Mousa (أبو رحيم / Abu Raheem).

- **Official showcase**: [logixa-ds.vercel.app](https://logixa-ds.vercel.app/)
- **pub.dev**: [pub.dev/packages/logixa_logger](https://pub.dev/packages/logixa_logger)
- **Source**: [github.com/Mostafa-Falcon/logixa_logger](https://github.com/Mostafa-Falcon/logixa_logger)

<!-- /LOGIXA:FOOTER -->
