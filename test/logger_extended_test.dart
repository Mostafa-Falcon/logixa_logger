import 'dart:async';
import 'dart:io';

import 'package:logixa_logger/logixa_logger.dart';
import 'package:test/test.dart';

/// Counting sink exposing its name for diagnostics assertions.
class _CountingSink implements LogSink, NamedLogSink {
  _CountingSink(this.label, {this.failWrites = 0});

  final String label;
  int failWrites;
  final List<String> messages = <String>[];
  int flushes = 0;
  int closes = 0;

  @override
  String get name => label;

  @override
  void write(LogRecord record) {
    if (failWrites > 0) {
      failWrites--;
      throw StateError('$label write boom');
    }
    messages.add(record.message);
  }

  @override
  Future<void> flush() async => flushes++;

  @override
  Future<void> close() async => closes++;
}

class _ThrowingFlushSink implements LogSink {
  @override
  void write(LogRecord record) {}

  @override
  Future<void> flush() async => throw StateError('flush boom');

  @override
  Future<void> close() async {}
}

void main() {
  group('LogRecordFormatter', () {
    final record = LogRecord(
      // Full 8-field DateTime.utc constructor so no argument hits its default.
      timestamp: DateTime.utc(2026, 12, 28, 12, 0, 5, 25, 250),
      level: LogLevel.warn,
      module: 'sync',
      message: 'retry scheduled',
      correlationId: 'cid-1',
      context: const {'attempt': 2},
      error: 'timeout',
    );

    test('compact format includes level, module, correlation and context', () {
      const formatter = LogRecordFormatter();
      final line = formatter.formatRecord(record);
      expect(line, contains('[WARN]'));
      expect(line, contains('sync'));
      expect(line, contains('(cid-1)'));
      expect(line, contains('retry scheduled'));
      expect(line, contains('attempt'));
      expect(line, contains('error=timeout'));
    });

    test('compact format honours toggles', () {
      const formatter = LogRecordFormatter(
        includeTimestamp: false,
        includeLevel: false,
        includeContext: false,
        includeModule: false,
      );
      final line = formatter.formatRecord(record);
      expect(line, isNot(contains('[WARN]')));
      expect(line, isNot(contains('attempt')));
      expect(line, startsWith('(cid-1) '));
    });

    test('json format produces valid json line', () {
      const formatter = LogRecordFormatter(format: LogFormatter.json);
      final line = formatter.formatRecord(record);
      expect(line, contains('"level":"WARN"'));
    });
  });

  group('MultiLogSink', () {
    test('fans out to every sink and isolates failures', () async {
      final healthy = _CountingSink('memory');
      final broken = _CountingSink('broken', failWrites: 5);
      final failures = <LogSinkFailure>[];
      final fanOut = MultiLogSink([
        healthy,
        broken,
      ], onError: (failure, record, error) => failures.add(failure));
      final pipeline = LogPipeline(minLevel: LogLevel.trace, sinks: [fanOut]);
      addTearDown(pipeline.dispose);

      pipeline.module('m').info('hello');
      await pipeline.flush();

      expect(healthy.messages, ['hello']);
      expect(failures, hasLength(1));
      expect(failures.single.sinkName, 'broken');
      expect(failures.single.operation, 'write');
    });

    test('leveled factory applies per-sink minimum severity', () async {
      final infoLevel = _CountingSink('info');
      final warnLevel = _CountingSink('warn');
      final fanOut = MultiLogSink.leveled([
        (infoLevel, LogLevel.info),
        (warnLevel, LogLevel.warn),
      ]);
      final pipeline = LogPipeline(minLevel: LogLevel.trace, sinks: [fanOut]);
      addTearDown(pipeline.dispose);

      pipeline.module('m')
        ..debug('d')
        ..info('i')
        ..warn('w');

      await pipeline.flush();
      expect(infoLevel.messages, ['i', 'w']);
      expect(warnLevel.messages, ['w']);
    });

    test('flush and close forward to children and report failures', () async {
      final ok = _CountingSink('ok');
      final throwing = _ThrowingFlushSink();
      final failures = <LogSinkFailure>[];
      final fanOut = MultiLogSink([
        ok,
        throwing,
      ], onError: (failure, _, _) => failures.add(failure));

      await fanOut.flush();
      await fanOut.close();

      expect(ok.flushes, 1);
      expect(ok.closes, 1);
      expect(failures.map((f) => f.operation), ['flush']);
    });
  });

  group('AsyncBufferedLogSink', () {
    test('buffers records and drains to delegate on flush', () async {
      final delegate = _CountingSink('delegate');
      final asyncSink = AsyncBufferedLogSink(
        delegate,
        flushInterval: Duration.zero,
      );
      final pipeline = LogPipeline(
        minLevel: LogLevel.trace,
        sinks: [asyncSink],
      );
      addTearDown(pipeline.dispose);

      pipeline.module('m')
        ..info('a')
        ..info('b');
      await pipeline.flush();
      // The recorder sink sees records once the pipeline drain completes.
      expect(delegate.messages, ['a', 'b']);
      expect(asyncSink.writtenCount, 2);
      expect(asyncSink.bufferedCount, 0);

      await asyncSink.close();
      expect(delegate.closes, 1);
    });

    test(
      'evicts oldest when buffer is full and keeps records on failure',
      () async {
        final delegate = _CountingSink('delegate', failWrites: 1);
        final asyncSink = AsyncBufferedLogSink(
          delegate,
          maxBufferSize: 2,
          flushInterval: Duration.zero,
        );

        // Feed via the pipeline so records reach the async buffer.
        final pipeline = LogPipeline(
          minLevel: LogLevel.trace,
          sinks: [asyncSink],
        );
        addTearDown(pipeline.dispose);
        pipeline.module('m')
          ..info('1')
          ..info('2')
          ..info('3');
        // pipeline.flush() drains the queue into the async buffer.
        await pipeline.flush();

        // Capacity is 2, so the oldest record ("1") was evicted; the two most
        // recent records are held in the async buffer.
        expect(asyncSink.droppedCount, 1);
        expect(asyncSink.bufferedCount, 2);
        expect(delegate.messages, isEmpty);

        // The delegate fails on the first write attempt, so the flush leaves
        // both records buffered — nothing is lost.
        delegate.failWrites = 1;
        await asyncSink.flush();
        expect(delegate.messages, isEmpty);
        expect(asyncSink.bufferedCount, 2);

        // The retry succeeds and delivers both records in order.
        await asyncSink.flush();
        expect(delegate.messages, ['2', '3']);
        expect(asyncSink.bufferedCount, 0);

        // A later failure keeps the newly buffered record queued for retry.
        delegate.failWrites = 1;
        asyncSink.write(
          LogRecord(
            timestamp: DateTime.now().toUtc(),
            level: LogLevel.info,
            module: 'm',
            message: '4',
          ),
        );
        await asyncSink.flush();
        expect(asyncSink.bufferedCount, 1);
        expect(delegate.messages, ['2', '3']);

        await asyncSink.flush();
        expect(delegate.messages, ['2', '3', '4']);
        expect(asyncSink.bufferedCount, 0);
        await asyncSink.close();
      },
    );
  });

  group('LogPipeline metrics & zone correlation', () {
    test('tracks accepted, dropped, failure counters and stats', () async {
      final memory = MemoryLogSink();
      final failures = <LogSinkFailure>[];
      final pipeline = LogPipeline(
        minLevel: LogLevel.trace,
        maxQueueSize: 2,
        sinks: [_ThrowingFlushSink(), memory],
        onSinkError: (failure, _, _) => failures.add(failure),
        onDroppedRecord: (_) {},
      );
      addTearDown(pipeline.dispose);

      pipeline.module('m').info('x');
      await pipeline.flush();

      expect(pipeline.acceptedCount, 1);
      expect(pipeline.stats.accepted, 1);
      expect(failures, hasLength(1));
      expect(pipeline.failureCount, 1);
      expect(pipeline.stats.sinkCount, 2);
      expect(pipeline.isDisposed, isFalse);
    });

    test('reads correlation id from the current Zone', () async {
      final memory = MemoryLogSink();
      final pipeline = LogPipeline(sinks: [memory]);
      addTearDown(pipeline.dispose);
      final zoned = pipeline.moduleForZone('api');

      await runZoned(() async {
        zoned.info('inside zone');
      }, zoneValues: <Object?, Object?>{'lx.cid': 'zone-42'});

      await pipeline.flush();
      expect(memory.records.single.correlationId, 'zone-42');
    });

    test('removeSink detaches sink at runtime', () async {
      final memory = MemoryLogSink();
      final pipeline = LogPipeline(sinks: [memory]);
      addTearDown(pipeline.dispose);

      expect(pipeline.removeSink(memory), isTrue);
      pipeline.module('m').info('ignored');
      await pipeline.flush();
      expect(memory.records, isEmpty);
    });
  });

  group('LogixaLogger tracing helpers', () {
    test('traceSync logs duration and returns the result', () async {
      final memory = MemoryLogSink();
      final pipeline = LogPipeline(minLevel: LogLevel.trace, sinks: [memory]);
      addTearDown(pipeline.dispose);
      final log = pipeline.module('perf');

      final result = log.traceSync('compute', () => 21 + 21);
      await pipeline.flush();

      expect(result, 42);
      expect(memory.records.single.message, contains('compute completed'));
      expect(memory.records.single.context['elapsedUs'], isA<int>());
    });

    test('traceAsync logs failures then rethrows', () async {
      final memory = MemoryLogSink();
      final pipeline = LogPipeline(minLevel: LogLevel.trace, sinks: [memory]);
      addTearDown(pipeline.dispose);

      await expectLater(
        pipeline.module('perf').traceAsync('load', () async {
          throw StateError('nope');
        }),
        throwsA(isA<StateError>()),
      );
      await pipeline.flush();
      expect(memory.records.single.level, LogLevel.error);
      expect(memory.records.single.message, 'load failed');
    });

    test('disabled levels short-circuit before allocation', () async {
      final memory = MemoryLogSink();
      final pipeline = LogPipeline(minLevel: LogLevel.error, sinks: [memory]);
      addTearDown(pipeline.dispose);

      pipeline.module('m')
        ..trace('t')
        ..debug('d')
        ..info('i')
        ..warn('w');
      await pipeline.flush();
      expect(memory.records, isEmpty);
      expect(pipeline.acceptedCount, 0);
    });
  });

  group('RotatingFileLogSink edge cases', () {
    test('keeps at most maxFiles archives when rotating repeatedly', () async {
      final dir = await Directory.systemTemp.createTemp('logixa_rot2_');
      addTearDown(() => dir.delete(recursive: true));
      final path = '${dir.path}${Platform.pathSeparator}app.log';
      final sink = RotatingFileLogSink(path, maxFileSizeBytes: 64);
      final pipeline = LogPipeline(sinks: [sink]);
      final log = pipeline.module('worker');

      for (var i = 0; i < 12; i++) {
        log.info('entry $i padded to force multiple rotations clearly');
        await pipeline.flush();
      }
      await pipeline.dispose();

      final files = dir
          .listSync()
          .whereType<File>()
          .map((f) => f.uri.pathSegments.last)
          .toList();
      expect(files, contains('app.log'));
      expect(files, contains('app.log.1'));
      expect(files, contains('app.log.2'));
      expect(files.any((name) => name == 'app.log.3'), isFalse);
    });
  });
}
