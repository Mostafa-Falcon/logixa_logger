import 'dart:async';

import 'package:logixa_logger/logixa_logger.dart';
import 'package:test/test.dart';

/// Builds a record with an identifiable message for ordering assertions.
LogRecord _record(String message) => LogRecord(
  timestamp: DateTime.utc(2026, 12, 29),
  level: LogLevel.error,
  module: 'test',
  message: message,
);

/// Sink that throws on every write, used to exercise error isolation.
class _AlwaysThrowingSink implements LogSink {
  @override
  void write(LogRecord record) => throw StateError('sink down');

  @override
  Future<void> flush() async {}

  @override
  Future<void> close() async {}
}

void main() {
  group('BatchRemoteLogSink batch integrity (P1-3)', () {
    test(
      'concurrent writes during upload do not remove unsent records',
      () async {
        final gate = Completer<void>();
        final uploaded = <List<String>>[];
        final sink = BatchRemoteLogSink(
          batchSize: 2,
          maxBufferSize: 100,
          flushInterval: Duration.zero,
          uploader: (batch) async {
            uploaded.add(batch.map((r) => r.message).toList());
            // Hold the first upload open while new records are written.
            if (uploaded.length == 1) await gate.future;
          },
        );
        addTearDown(sink.close);

        sink
          ..write(_record('m1'))
          ..write(_record('m2'))
          ..write(_record('m3'));
        // Let the first upload start and pause on the gate.
        await Future<void>.delayed(Duration.zero);
        expect(uploaded, [
          ['m1', 'm2'],
        ]);

        // New records arrive while 'm1','m2' are still in flight.
        sink
          ..write(_record('m4'))
          ..write(_record('m5'));
        gate.complete();
        await sink.flush();

        // m1/m2 were uploaded once and removed; m3/m4/m5 are uploaded next.
        expect(uploaded, [
          ['m1', 'm2'],
          ['m3', 'm4'],
          ['m5'],
        ]);
        expect(sink.bufferedCount, 0);
      },
    );

    test('buffer overflow during upload never deletes a record that was not '
        'uploaded', () async {
      final gate = Completer<void>();
      final uploaded = <List<String>>[];
      final sink = BatchRemoteLogSink(
        batchSize: 2,
        maxBufferSize: 4,
        flushInterval: Duration.zero,
        uploader: (batch) async {
          uploaded.add(batch.map((r) => r.message).toList());
          if (uploaded.length == 1) await gate.future;
        },
      );
      addTearDown(sink.close);

      sink
        ..write(_record('m1'))
        ..write(_record('m2'));
      await Future<void>.delayed(Duration.zero);
      expect(uploaded, [
        ['m1', 'm2'],
      ]);

      // Overflow the buffer while the first batch is still in flight: with
      // maxBufferSize=4 the oldest queued records (m3, m4) are evicted and
      // m5..m8 are retained.
      for (var i = 3; i <= 8; i++) {
        sink.write(_record('m$i'));
      }
      gate.complete();
      await sink.flush();

      // m1/m2 were uploaded and removed exactly once; the evicted records are
      // gone by policy (never uploaded, never wrongly removed after upload);
      // every retained record was uploaded exactly once.
      final uploadedFlat = uploaded.expand((b) => b).toList();
      expect(uploadedFlat, ['m1', 'm2', 'm5', 'm6', 'm7', 'm8']);
      expect(uploadedFlat.toSet().length, uploadedFlat.length);
      expect(sink.bufferedCount, 0);
    });

    test(
      'upload completion never removes records that are still queued',
      () async {
        final gate = Completer<void>();
        final uploaded = <List<String>>[];
        final sink = BatchRemoteLogSink(
          batchSize: 2,
          maxBufferSize: 10,
          flushInterval: Duration.zero,
          uploader: (batch) async {
            uploaded.add(batch.map((r) => r.message).toList());
            if (uploaded.length == 1) await gate.future;
          },
        );
        addTearDown(sink.close);

        sink
          ..write(_record('m1'))
          ..write(_record('m2'))
          ..write(_record('m3'))
          ..write(_record('m4'));
        await Future<void>.delayed(Duration.zero);
        expect(uploaded, [
          ['m1', 'm2'],
        ]);

        // New records arrive while the first batch is in flight. m3/m4 are
        // still queued and must survive the upload completion; m5/m6 are
        // appended behind them.
        sink
          ..write(_record('m5'))
          ..write(_record('m6'));
        expect(sink.bufferedCount, 6);
        gate.complete();
        await sink.flush();

        expect(uploaded, [
          ['m1', 'm2'],
          ['m3', 'm4'],
          ['m5', 'm6'],
        ]);
        expect(sink.bufferedCount, 0);
      },
    );

    test(
      'failed upload keeps every record buffered for the next cycle',
      () async {
        var fail = true;
        final uploaded = <String>[];
        final sink = BatchRemoteLogSink(
          batchSize: 2,
          maxBufferSize: 10,
          flushInterval: Duration.zero,
          uploader: (batch) async {
            if (fail) throw StateError('offline');
            uploaded.addAll(batch.map((r) => r.message));
          },
        );
        addTearDown(sink.close);

        for (var i = 1; i <= 3; i++) {
          sink.write(_record('m$i'));
        }
        await sink.flush();
        expect(sink.bufferedCount, 3);
        expect(uploaded, isEmpty);

        fail = false;
        await sink.flush();
        expect(uploaded, ['m1', 'm2', 'm3']);
        expect(sink.bufferedCount, 0);
      },
    );
  });

  group('LogRedactor stack trace redaction (P1-4)', () {
    final redactor = LogRedactor();

    test('redactRecord scrubs secrets embedded in the stack trace', () {
      final trace = StackTrace.fromString(
        '#0 handler (https://api.example.com/v1?token=abc123)\n'
        '#1 auth (Bearer eyJhbGciOiJIUzI1NiJ9.payload.signature)',
      );
      final record = LogRecord(
        timestamp: DateTime.utc(2026, 12, 29),
        level: LogLevel.error,
        module: 'http',
        message: 'request failed',
        error: 'password=supersecret',
        stackTrace: trace,
      );

      final redacted = redactor.redactRecord(record);
      final stack = redacted.stackTrace.toString();
      expect(stack, isNot(contains('abc123')));
      expect(stack, isNot(contains('eyJhbGciOiJIUzI1NiJ9')));
      expect(stack, contains('[REDACTED]'));
      // Non-sensitive frames are preserved.
      expect(stack, contains('#0 handler'));
      expect(stack, contains('#1 auth'));
    });

    test('redactRecord leaves null stack traces null', () {
      final record = LogRecord(
        timestamp: DateTime.utc(2026, 12, 29),
        level: LogLevel.info,
        module: 'm',
        message: 'ok',
      );
      expect(redactor.redactRecord(record).stackTrace, isNull);
    });

    test('redactRecord scrubs message, context and error consistently', () {
      final record = LogRecord(
        timestamp: DateTime.utc(2026, 12, 29),
        level: LogLevel.error,
        module: 'm',
        message: 'token=abc123 failed',
        context: const {'apiKey': 'k-123', 'note': 'secret=xyz'},
        error: 'Authorization: Bearer zzz',
        stackTrace: StackTrace.current,
      );
      final redacted = redactor.redactRecord(record);
      expect(redacted.message, isNot(contains('abc123')));
      expect(redacted.context['apiKey'], '[REDACTED]');
      expect(redacted.context['note'], isNot(contains('xyz')));
      expect(redacted.error, isNot(contains('zzz')));
      // Correlation id is intentionally preserved for tracing.
      expect(redacted.correlationId, record.correlationId);
    });
  });

  group('LogPipeline callback isolation (P1-5)', () {
    test('a throwing onSinkError callback cannot break the pipeline', () async {
      final memory = MemoryLogSink();
      var callbackCalls = 0;
      final pipeline = LogPipeline(
        minLevel: LogLevel.trace,
        sinks: [_AlwaysThrowingSink(), memory],
        onSinkError: (_, _, _) {
          callbackCalls++;
          throw StateError('callback boom');
        },
      );
      addTearDown(pipeline.dispose);

      pipeline.module('m').info('first');
      pipeline.module('m').info('second');
      await pipeline.flush();

      expect(callbackCalls, 2);
      expect(pipeline.failureCount, 2);
      // The healthy sink still received both records.
      expect(memory.records.map((r) => r.message), ['first', 'second']);
      expect(pipeline.queuedCount, 0);
    });

    test('a throwing onDroppedRecord callback cannot break submit', () async {
      final pipeline = LogPipeline(
        minLevel: LogLevel.trace,
        maxQueueSize: 1,
        sinks: [MemoryLogSink()],
        onDroppedRecord: (_) => throw StateError('drop callback boom'),
      );
      addTearDown(pipeline.dispose);

      pipeline.module('m').info('a');
      // Second submit overflows the queue and invokes the throwing callback;
      // submit must still succeed and enqueue the new record.
      expect(() => pipeline.module('m').info('b'), returnsNormally);
      await pipeline.flush();

      expect(pipeline.droppedCount, 1);
      expect(pipeline.acceptedCount, 2);
      expect(pipeline.queuedCount, 0);
    });
  });
}
