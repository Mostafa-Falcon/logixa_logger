// The snippets below are copied verbatim from README.md, so their formatting
// is intentionally not rewritten to satisfy style lints.
//
// ignore_for_file: cascade_invocations, avoid_redundant_argument_values
// Verifies that every Dart snippet in README.md compiles and runs.
//
// The snippets are copied verbatim from the README, so this test fails the
// moment the documentation drifts from the public API.
import 'dart:async';

import 'package:logixa_logger/logixa_logger.dart';
import 'package:test/test.dart';

void main() {
  group('README quick examples', () {
    test('main() pipeline setup', () async {
      final memory = MemoryLogSink(capacity: 200);
      final pipeline = LogPipeline(
        minLevel: LogLevel.debug,
        sinks: [
          ConsoleLogSink(),
          AsyncBufferedLogSink(
            MemoryLogSink(capacity: 50),
            flushInterval: const Duration(milliseconds: 250),
          ),
          memory,
        ],
        onSinkError: (failure, _, _) => failure.sinkName,
      );

      final log = pipeline.module('sync_engine', correlationId: 'pass_01');
      log.info('Sync started', context: {'tables': 5, 'apiKey': 'secret-123'});

      final rows = await log.traceAsync('pull rows', () async => 42);
      expect(rows, 42);

      expect(pipeline.stats.accepted, greaterThan(0));

      await pipeline.dispose();
    });

    test('multi-sink fan-out with per-sink levels', () {
      final sink = MultiLogSink.leveled([
        (ConsoleLogSink(), LogLevel.info),
        (MemoryLogSink(capacity: 10), LogLevel.trace),
      ], onError: (failure, _, _) => failure.toString());

      expect(sink, isA<LogSink>());
    });

    test('batched remote telemetry', () async {
      final uploaded = <List<LogRecord>>[];
      final remote = BatchRemoteLogSink(
        uploader: (batch) async {
          uploaded.add(batch);
        },
        batchSize: 25,
        maxBufferSize: 500,
        flushInterval: const Duration(seconds: 10),
      );

      final pipeline = LogPipeline(sinks: [remote]);
      final log = pipeline.module('telemetry');
      log.info('batch me');

      await pipeline.flush();
      expect(uploaded, isNotEmpty);
      expect(uploaded.first.first.toJson(), isA<Map<String, Object?>>());

      await pipeline.dispose();
    });

    test('zone-based correlation', () async {
      final memory = MemoryLogSink(capacity: 10);
      final pipeline = LogPipeline(sinks: [memory]);
      final log = pipeline.moduleForZone('orders');

      await runZoned(
        () async => log.info('order created'),
        zoneValues: {'lx.cid': 'req-42'},
      );

      await pipeline.flush();
      expect(memory.records, isNotEmpty);
      expect(memory.records.first.correlationId, 'req-42');

      await pipeline.dispose();
    });

    test('zone correlation key can be overridden', () async {
      final memory = MemoryLogSink(capacity: 10);
      final pipeline = LogPipeline(sinks: [memory]);
      final log = pipeline.moduleForZone(
        'orders',
        correlationKey: 'my.app.cid',
      );

      await runZoned(
        () async => log.info('order created'),
        zoneValues: {'my.app.cid': 'req-99'},
      );

      await pipeline.flush();
      expect(memory.records.first.correlationId, 'req-99');

      await pipeline.dispose();
    });

    test('redaction masks sensitive keys before they reach a sink', () async {
      final memory = MemoryLogSink(capacity: 10);
      final pipeline = LogPipeline(sinks: [memory]);
      final log = pipeline.module('redaction');

      log.info('auth', context: {'password': 'hunter2', 'apiKey': 'k-123'});

      await pipeline.flush();
      final context = memory.records.first.context;
      expect(context['password'], isNot('hunter2'));
      expect(context['apiKey'], isNot('k-123'));

      await pipeline.dispose();
    });
  });
}
