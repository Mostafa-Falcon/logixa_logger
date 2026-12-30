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

  group('AsyncBufferedLogSink flush/close lifecycle', () {
    test('close waits for an in-flight flush before closing the delegate', () async {
      final delegate = _GatedDelegateSink();
      final sink = AsyncBufferedLogSink(
        delegate,
        maxBufferSize: 8,
        flushInterval: const Duration(milliseconds: 10),
      );

      // Two records queued before the first timer tick fires.
      final batch = <LogRecord>[_record('a'), _record('b')];
      for (final record in batch) {
        sink.write(record);
      }
      // The timer-driven flush starts and blocks on the delegate.
      await Future<void>.delayed(const Duration(milliseconds: 25));
      expect(delegate.writes, isEmpty);

      // close() must join the in-flight flush instead of closing underneath it.
      var closed = false;
      final closing = sink.close().whenComplete(() => closed = true);
      await Future<void>.delayed(const Duration(milliseconds: 5));
      expect(closed, isFalse, reason: 'close must not finish before the flush');
      expect(delegate.closed, isFalse);

      delegate.release();
      await closing;

      expect(delegate.writes.map((r) => r.message).toList(), ['a', 'b']);
      expect(delegate.closed, isTrue);
      expect(sink.bufferedCount, 0);
      expect(sink.droppedCount, 0);
    });

    test(
      'concurrent flush callers join the same in-flight operation',
      () async {
        final delegate = _GatedDelegateSink();
        final sink = AsyncBufferedLogSink(
          delegate,
          maxBufferSize: 8,
          flushInterval: Duration.zero,
        );

        // Single record; the second flush() below must join the first.
        final record = _record('x');
        sink.write(record);
        final first = sink.flush();
        final second = sink.flush();
        delegate.release();
        await Future.wait(<Future<void>>[first, second]);

        // The delegate saw the record exactly once: no duplicate drain.
        expect(delegate.writes.map((r) => r.message).toList(), ['x']);
        expect(sink.writtenCount, 1);
      },
    );

    test('flush after close still drains remaining records', () async {
      final delegate = _GatedDelegateSink()..release();
      final sink = AsyncBufferedLogSink(delegate, flushInterval: Duration.zero);

      final record = _record('last');
      sink.write(record);
      await sink.close();

      expect(delegate.writes.map((r) => r.message).toList(), ['last']);
      expect(delegate.closed, isTrue);
      // Writing after close is a no-op.
      sink.write(_record('ignored'));
      expect(sink.bufferedCount, 0);
    });

    test('a failing delegate keeps the buffer within maxBufferSize', () async {
      final delegate = _FailingDelegateSink();
      final sink = AsyncBufferedLogSink(
        delegate,
        maxBufferSize: 4,
        flushInterval: Duration.zero,
      );

      // First flush fails on the first record; everything is restored.
      for (var i = 1; i <= 4; i++) {
        sink.write(_record('r$i'));
      }
      await sink.flush();
      expect(sink.bufferedCount, 4);
      expect(sink.droppedCount, 0);

      // More records arrive while the buffer is full; capacity must hold.
      for (var i = 5; i <= 7; i++) {
        sink.write(_record('r$i'));
      }
      expect(sink.bufferedCount, 4);
      expect(sink.droppedCount, 3);
    });

    test('failed batch is restored in order ahead of newer records', () async {
      final delegate = _FailingDelegateSink(failAfter: 1);
      final sink = AsyncBufferedLogSink(
        delegate,
        maxBufferSize: 10,
        flushInterval: Duration.zero,
      );

      for (final message in const <String>['r1', 'r2', 'r3']) {
        sink.write(_record(message));
      }
      await sink.flush();

      // r1 was written, r2/r3 restored at the front; a new record appends.
      expect(delegate.writes.map((r) => r.message).toList(), ['r1']);
      expect(sink.bufferedCount, 2);
      sink.write(_record('r4'));
      expect(sink.bufferedCount, 3);

      delegate.recover();
      await sink.flush();
      expect(delegate.writes.map((r) => r.message).toList(), [
        'r1',
        'r2',
        'r3',
        'r4',
      ]);
      expect(sink.bufferedCount, 0);
    });

    test(
      'a delegate that fails during close is reported, not thrown',
      () async {
        final delegate = _CloseFailingSink();
        final sink = AsyncBufferedLogSink(
          delegate,
          flushInterval: Duration.zero,
        );
        // The delegate accepts the write, then throws when the sink closes it.
        // The close failure must be reported through the sink's diagnostics,
        // never thrown back at the caller.
        final closed = (sink..write(_record('kept'))).close();
        await expectLater(closed, completes);
        expect(sink.isClosed, isTrue);
        expect(delegate.closedAttempts, 1);
        expect(delegate.writes.map((r) => r.message).toList(), ['kept']);
      },
    );

    test(
      'retry exhaustion restores every record once and does not re-send',
      () async {
        final delegate = _CountingFailingSink();
        final sink = AsyncBufferedLogSink(
          delegate,
          maxBufferSize: 8,
          flushInterval: Duration.zero,
          retryPolicy: LogRetryPolicy(
            maxAttemptsPerFlush: 3,
            maxDelay: Duration.zero,
          ),
        );
        for (final message in const <String>['a', 'b']) {
          sink.write(_record(message));
        }
        await sink.flush();

        // Three attempts for the batch, then the drain stops: two records are
        // restored in order and nothing was written twice.
        expect(delegate.attempts, 3);
        expect(sink.failureCount, 1);
        expect(sink.retryCount, 2);
        expect(sink.bufferedCount, 2);
        expect(sink.writtenCount, 0);
        expect(sink.health, LogSinkHealth.failed);

        // A later flush retries the same two records, still in order.
        await sink.flush();
        expect(delegate.attempts, 6);
        expect(sink.bufferedCount, 2);
      },
    );

    test('a throwing onWriteError callback cannot break the drain', () async {
      final delegate = _CountingFailingSink();
      final sink = AsyncBufferedLogSink(
        delegate,
        maxBufferSize: 4,
        flushInterval: Duration.zero,
        onWriteError: (failure, record, error) {
          throw StateError('diagnostic sink also down');
        },
      );
      final flushed = (sink..write(_record('a'))).flush();
      await expectLater(flushed, completes);
      expect(sink.bufferedCount, 1);
      expect(sink.failureCount, 1);
    });

    test(
      'the buffer stays bounded while records arrive during a failed drain',
      () async {
        final delegate = _SlowFailingSink();
        final sink = AsyncBufferedLogSink(
          delegate,
          maxBufferSize: 3,
          flushInterval: Duration.zero,
        );
        for (var i = 1; i <= 3; i++) {
          sink.write(_record('r$i'));
        }
        final drain = sink.flush();
        // The drain is parked inside the delegate's write; push more records.
        await Future<void>.delayed(Duration.zero);
        for (var i = 4; i <= 9; i++) {
          sink.write(_record('r$i'));
        }
        delegate.failNow();
        await drain;

        // Capacity is respected no matter how many records piled up.
        expect(sink.bufferedCount, lessThanOrEqualTo(3));
        expect(sink.droppedCount, greaterThan(0));
        expect(sink.failureCount, 1);
      },
    );
  });
}

/// Delegate that blocks every write until [release] is called, so tests can
/// observe what happens while a flush is in flight.
class _GatedDelegateSink implements LogSink {
  final Completer<void> _gate = Completer<void>();
  final List<LogRecord> writes = <LogRecord>[];
  bool closed = false;

  void release() {
    if (!_gate.isCompleted) _gate.complete();
  }

  @override
  Future<void> write(LogRecord record) async {
    await _gate.future;
    writes.add(record);
  }

  @override
  Future<void> flush() async {}

  @override
  Future<void> close() async {
    closed = true;
  }
}

/// Delegate that fails writes after [failAfter] successful records until
/// [recover] is called.
class _FailingDelegateSink implements LogSink {
  _FailingDelegateSink({this.failAfter = 0});

  final int failAfter;
  final List<LogRecord> writes = <LogRecord>[];
  bool _recovered = false;

  void recover() => _recovered = true;

  @override
  Future<void> write(LogRecord record) async {
    if (!_recovered && writes.length >= failAfter) {
      throw StateError('delegate down');
    }
    writes.add(record);
  }

  @override
  Future<void> flush() async {}

  @override
  Future<void> close() async {}
}

/// Delegate whose `close` throws, to prove close() reports delegate failures
/// instead of letting them escape the pipeline.
class _CloseFailingSink implements LogSink {
  final List<LogRecord> writes = <LogRecord>[];
  int closedAttempts = 0;

  @override
  Future<void> write(LogRecord record) async {
    writes.add(record);
  }

  @override
  Future<void> flush() async {}

  @override
  Future<void> close() async {
    closedAttempts++;
    throw StateError('close failed');
  }
}

/// Delegate that counts every attempt and always fails.
class _CountingFailingSink implements LogSink {
  int attempts = 0;

  @override
  Future<void> write(LogRecord record) async {
    attempts++;
    throw StateError('delegate down');
  }

  @override
  Future<void> flush() async {}

  @override
  Future<void> close() async {}
}

/// Delegate that parks on the first write until the test fails it, so the
/// buffer can be observed while a drain is in flight.
class _SlowFailingSink implements LogSink {
  final Completer<void> _gate = Completer<void>();

  void failNow() {
    if (!_gate.isCompleted) _gate.complete();
  }

  @override
  Future<void> write(LogRecord record) async {
    await _gate.future;
    throw StateError('delegate down');
  }

  @override
  Future<void> flush() async {}

  @override
  Future<void> close() async {}
}
