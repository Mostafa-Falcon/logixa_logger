import 'dart:async';

import 'package:logixa_logger/logixa_logger.dart';
import 'package:test/test.dart';

void main() {
  group('Concurrency stress, correlation propagation, and deadlock safety', () {
    test(
      'multi-module burst logging preserves all records and closes cleanly',
      () async {
        final memory = MemoryLogSink(capacity: 5000);
        final pipeline = LogPipeline(
          minLevel: LogLevel.debug,
          sinks: [memory],
          maxQueueSize: 5000,
        );

        final auth = pipeline.module('auth');
        final router = pipeline.module('router');
        final math = pipeline.module('math');

        await Future.wait([
          Future<void>(() {
            for (var i = 0; i < 400; i++) {
              auth.info(
                'login-$i',
                context: <String, Object?>{'token': 'secret-$i', 'step': i},
              );
            }
          }),
          Future<void>(() {
            for (var i = 0; i < 400; i++) {
              router.debug('nav-$i', correlationId: 'cid-$i');
            }
          }),
          Future<void>(() {
            for (var i = 0; i < 400; i++) {
              math.warn('calc-$i');
            }
          }),
        ]);

        await pipeline.flush();
        await pipeline.dispose();

        expect(memory.records.length, 1200);
        // Redaction check: auth tokens never appear in raw form.
        for (final record in memory.records.where((r) => r.module == 'auth')) {
          expect(record.context['token'], '[REDACTED]');
        }
      },
    );

    test(
      'concurrent flush and close calls resolve without deadlocking',
      () async {
        final slowSink = AsyncBufferedLogSink(
          MemoryLogSink(capacity: 100),
          maxBufferSize: 100,
          flushInterval: const Duration(milliseconds: 5),
        );

        for (var i = 0; i < 25; i++) {
          slowSink.write(
            LogRecord(
              timestamp: DateTime.utc(2026, 12, 30),
              level: LogLevel.info,
              module: 'stress',
              message: 'msg-$i',
            ),
          );
        }

        await Future.wait([
          slowSink.flush(),
          slowSink.flush(),
          slowSink.close(),
        ]).timeout(const Duration(seconds: 3));

        expect(slowSink.writtenCount, 25);
      },
    );

    test(
      'zone correlation id propagates through nested async operations',
      () async {
        final memory = MemoryLogSink(capacity: 50);
        final pipeline = LogPipeline(sinks: [memory]);
        final log = pipeline.moduleForZone('checkout');

        await runZoned(() async {
          log.info('step-1');
          await Future<void>.delayed(const Duration(milliseconds: 1));
          await Future<void>(() => log.info('step-2'));
        }, zoneValues: const <Object?, Object?>{'lx.cid': 'trace-9988'});

        await pipeline.flush();
        await pipeline.dispose();

        expect(memory.records, hasLength(2));
        expect(
          memory.records.every((r) => r.correlationId == 'trace-9988'),
          isTrue,
        );
      },
    );

    test(
      '100k burst logging keeps memory bounded and isolates failing sinks',
      () async {
        final memory = MemoryLogSink(capacity: 250);
        final buffered = AsyncBufferedLogSink(
          memory,
          maxBufferSize: 500,
          flushInterval: Duration.zero,
        );
        final throwingSink = _FailingStressSink();
        var droppedEvents = 0;

        final pipeline = LogPipeline(
          sinks: [throwingSink, buffered],
          maxQueueSize: 500,
          onDroppedRecord: (_) => droppedEvents++,
        );
        final log = pipeline.module('burst');

        for (var i = 0; i < 100000; i++) {
          log.info('msg-$i', context: <String, Object?>{'i': i});
        }

        await pipeline.flush();
        await pipeline.dispose();

        // Bounded ring buffers prevent unbounded memory growth under 100k load.
        expect(memory.records.length, lessThanOrEqualTo(250));
        expect(buffered.bufferedCount, 0);
        expect(pipeline.stats.accepted, 100000);
        expect(droppedEvents, pipeline.stats.dropped);
        expect(pipeline.stats.dropped, 99500);
        expect(buffered.writtenCount, 500);
        expect(throwingSink.attempts, 500);
      },
    );
  });
}

class _FailingStressSink implements LogSink {
  int attempts = 0;

  @override
  void write(LogRecord record) {
    attempts++;
    throw StateError('disk full');
  }

  @override
  Future<void> flush() async {}

  @override
  Future<void> close() async {}
}
