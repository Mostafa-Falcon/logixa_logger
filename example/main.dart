// Standalone example for `logixa_logger`.
//
// Run with:
//   dart run example/main.dart
//
// It demonstrates the three most common wiring patterns:
//   1. A pipeline with a console + memory sink and automatic redaction.
//   2. A module-scoped logger with a correlation id.
//   3. Timing a slow operation with `traceAsync`.
import 'dart:io';

import 'package:logixa_logger/logixa_logger.dart';

Future<void> main() async {
  // `MemoryLogSink` keeps the last N records so the example can print what
  // actually reached a sink after the pipeline drains.
  final memory = MemoryLogSink(capacity: 50);

  final pipeline = LogPipeline(
    // The default `minLevel` is `LogLevel.info`; lower it to see `debug`
    // records in this demo.
    minLevel: LogLevel.debug,
    sinks: [ConsoleLogSink(), memory],
  );

  // A module logger tags every record with `module` and `correlationId`.
  final log = pipeline.module('sync_engine', correlationId: 'pass_01');

  // ignore: cascade_invocations — traceAsync below returns a value we need.
  log
    ..info(
      'Sync started',
      // Sensitive keys are masked by the built-in redactor before any sink
      // sees the record, so this prints `apiKey: [REDACTED]` rather than
      // the raw value.
      context: {'tables': 5, 'apiKey': 'secret-123'},
    )
    ..debug('Preparing change set')
    ..warn('Retrying after a transient timeout');

  // `traceAsync` logs the elapsed time and returns the wrapped value, so it
  // cannot join the cascade above.
  // ignore: cascade_invocations — traceAsync returns a value we need.
  final rows = await log.traceAsync('pull rows', () async => 42);
  stdout.writeln('rows: $rows');

  // Give the non-blocking microtask queue a chance to flush, then inspect
  // the stats and the records that landed in the memory sink.
  await pipeline.flush();
  stdout
    ..writeln('stats: ${pipeline.stats}')
    ..writeln('captured records: ${memory.records.length}');

  await pipeline.dispose();
}
