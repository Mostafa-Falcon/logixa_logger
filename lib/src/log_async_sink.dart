import 'dart:async';

import 'package:logixa_logger/src/log_async_utils.dart';
import 'package:logixa_logger/src/log_record.dart';
import 'package:logixa_logger/src/log_retry_policy.dart';
import 'package:logixa_logger/src/log_sink.dart';
import 'package:logixa_logger/src/log_sink_types.dart';

/// Async draining queue for sinks that write slowly (files, network, IO).
///
/// Unlike [LogSink] implementations that receive records directly, this sink
/// enqueues records synchronously on the hot path and drains them on a
/// configurable cadence so the caller is never blocked by IO.
///
/// Usage:
/// ```dart
/// final ui = AsyncBufferedLogSink(
///   RotatingFileLogSink('app.log'),
///   flushInterval: const Duration(milliseconds: 250),
/// );
/// final pipeline = LogPipeline(sinks: [ui]);
/// ```
///
/// Failures are observable: a failing delegate increments [failureCount],
/// updates [lastFailure] and [health], and is reported through [onWriteError]
/// and to the enclosing pipeline's `onSinkError`. Failed records are restored
/// to the front of the buffer (bounded by [maxBufferSize]) and retried.
class AsyncBufferedLogSink implements LogSink, LogSinkHealthReporter {
  /// Creates an async-buffered wrapper around a delegate sink.
  ///
  /// Throws [ArgumentError] when [maxBufferSize], [flushInterval], or
  /// [drainTimeout] are outside their valid ranges, so misconfiguration is
  /// caught in release builds too.
  AsyncBufferedLogSink(
    LogSink delegate, {
    this.maxBufferSize = 2048,
    this.flushInterval = const Duration(milliseconds: 500),
    this.flushOnEveryRecord = false,
    this.retryPolicy,
    this.onWriteError,
    this.drainTimeout,
  }) : _delegate = delegate {
    if (maxBufferSize <= 0) {
      throw ArgumentError.value(
        maxBufferSize,
        'maxBufferSize',
        'must be positive',
      );
    }
    if (flushInterval.isNegative) {
      throw ArgumentError.value(
        flushInterval,
        'flushInterval',
        'must not be negative',
      );
    }
    if (drainTimeout != null && drainTimeout!.isNegative) {
      throw ArgumentError.value(
        drainTimeout,
        'drainTimeout',
        'must not be negative',
      );
    }
  }

  final LogSink _delegate;

  /// Maximum buffered records held in memory before oldest entries are dropped.
  final int maxBufferSize;

  /// How often the delegate is flushed with the buffered records.
  final Duration flushInterval;

  /// When true, each record triggers an immediate flush of the batch.
  final bool flushOnEveryRecord;

  /// Retry policy applied inside one drain cycle. `null` means one attempt.
  final LogRetryPolicy? retryPolicy;

  /// Callback for hosts that use this sink without a pipeline.
  final LogSinkErrorHandler? onWriteError;

  /// Exposed to the pipeline through [LogSinkHealthReporter]; same callback
  /// as [onWriteError].
  @override
  LogSinkErrorHandler? get onUploadError => onWriteError;

  /// Maximum time [close] waits for the final drain (for example a delegate
  /// stuck on a hung write). `null` waits forever.
  final Duration? drainTimeout;

  final List<LogRecord> _buffer = <LogRecord>[];
  Timer? _timer;
  bool _closed = false;
  int _droppedCount = 0;
  int _writtenCount = 0;
  int _failureCount = 0;
  int _retryCount = 0;
  LogSinkFailure? _lastFailure;
  LogSinkHealth _health = LogSinkHealth.healthy;
  DateTime? _failingSince;

  /// The flush operation currently in flight, or `null` when the sink is idle.
  ///
  /// Every concurrent caller (timer tick, `flushOnEveryRecord`, `flush()`,
  /// `close()`) joins this single future instead of starting a second drain.
  /// Keeping the operation as a shared future is what makes `close()` safe
  /// while a timer-driven flush is still awaiting the delegate.
  Future<void>? _activeFlush;

  /// Records evicted because the buffer reached [maxBufferSize].
  int get droppedCount => _droppedCount;

  /// Records forwarded to the delegate so far.
  int get writtenCount => _writtenCount;

  /// Failed drain cycles so far.
  int get failureCount => _failureCount;

  /// Retry attempts (not first attempts) made after a failure.
  int get retryCount => _retryCount;

  /// The most recent delegate failure, or `null` when nothing has failed.
  @override
  LogSinkFailure? get lastFailure => _lastFailure;

  /// Whether [close] has been called.
  bool get isClosed => _closed;

  /// Records waiting to be written.
  int get bufferedCount => _buffer.length;

  /// Operational health derived from the latest drain outcomes.
  @override
  LogSinkHealth get health => _health;

  @override
  void write(LogRecord record) {
    if (_closed) return;
    if (_buffer.length >= maxBufferSize) {
      _buffer.removeAt(0);
      _droppedCount++;
    }
    _buffer.add(record);
    if (flushOnEveryRecord) {
      // Trigger a background flush; skip the periodic timer in this mode.
      unawaited(flush());
      return;
    }
    _ensureTimer();
  }

  void _ensureTimer() {
    if (_timer != null || flushInterval <= Duration.zero || _closed) return;
    _timer = Timer.periodic(flushInterval, (_) {
      if (_buffer.isNotEmpty) {
        unawaited(flush());
      }
    });
  }

  /// Drains buffered records into the delegate.
  ///
  /// Concurrent callers join the same in-flight drain. Never throws: delegate
  /// failures are counted, exposed through [lastFailure], reported through
  /// [onWriteError] and the pipeline, and the failed records stay buffered.
  @override
  Future<void> flush() {
    // Re-entrancy guard: a periodic timer tick, an unawaited flush started
    // from write(), or close() must never start a second concurrent drain over
    // _buffer. Instead of returning immediately (which let close() shut the
    // delegate down underneath an in-flight write), every caller awaits the
    // same in-flight operation and therefore observes its completion.
    final active = _activeFlush;
    if (active != null) return active;
    if (_buffer.isEmpty) return Future<void>.value();
    final operation = _drain();
    // Register before the drain can complete: when the delegate is synchronous
    // _drain() still yields at its first await, but the assignment must win the
    // race against a re-entrant flush()/close() from inside the delegate.
    _activeFlush = operation;
    return operation.whenComplete(() {
      // Only clear when this operation is still the registered one; a nested
      // flush started from inside the drain must not be clobbered.
      if (identical(_activeFlush, operation)) _activeFlush = null;
    });
  }

  /// Drains the buffer into the delegate, one record at a time, until empty.
  ///
  /// On the first delegate failure the failed and remaining records of the
  /// batch are put back at the front of the buffer (preserving order) and the
  /// drain stops; the next flush retries them. When [retryPolicy] allows
  /// multiple attempts, the drain retries with backoff before giving up. The
  /// buffer is never allowed to exceed [maxBufferSize]: when records that
  /// arrived while the batch was in flight push the restored prefix past the
  /// limit, the oldest entries are evicted and counted in [droppedCount].
  Future<void> _drain() async {
    while (_buffer.isNotEmpty) {
      final batch = List<LogRecord>.of(_buffer);
      _buffer.clear();
      final outcome = await _writeBatch(batch);
      if (outcome.written < batch.length) {
        // Put the failed and unwritten records back at the front of the
        // buffer, ahead of records that arrived while the batch was in
        // flight, so ordering stays stable. Already-written records are not
        // repeated.
        _buffer.insertAll(0, batch.sublist(outcome.written));
        _enforceCapacity();
        break;
      }
    }
  }

  /// Writes [batch] to the delegate, applying the retry policy.
  ///
  /// Returns how many leading records were written. On failure the rest of
  /// the batch is left for the caller to restore, and the failure is counted,
  /// stored in [lastFailure], and reported.
  Future<_DrainOutcome> _writeBatch(List<LogRecord> batch) async {
    final policy = retryPolicy;
    final maxAttempts = policy?.maxAttemptsPerFlush ?? 1;
    var written = 0;
    Object? lastError;
    StackTrace? lastStackTrace;
    for (var attempt = 1; attempt <= maxAttempts; attempt++) {
      if (attempt > 1) {
        _retryCount++;
        final delay = policy!.delayFor(
          attempt - 1,
          error: lastError,
          elapsedInCycle: _failingSince == null
              ? Duration.zero
              : DateTime.now().difference(_failingSince!),
        );
        if (delay > Duration.zero) await delayFor(delay);
      }
      try {
        for (var i = written; i < batch.length; i++) {
          await _delegate.write(batch[i]);
          written++;
          _writtenCount++;
        }
        _health = LogSinkHealth.healthy;
        _failingSince = null;
        return _DrainOutcome(written);
      } on Object catch (error, stackTrace) {
        lastError = error;
        lastStackTrace = stackTrace;
      }
    }
    final error = lastError ?? StateError('Delegate failed without an error');
    final stack = lastStackTrace ?? StackTrace.current;
    _failureCount++;
    _health = _writtenCount > 0 ? LogSinkHealth.degraded : LogSinkHealth.failed;
    _failingSince ??= DateTime.now();
    final failure = LogSinkFailure(
      sinkName: _delegateName,
      operation: 'write',
      error: error,
      stackTrace: stack,
      target: this,
    );
    _lastFailure = failure;
    final callback = onWriteError;
    if (callback != null) {
      try {
        callback(
          failure,
          written < batch.length ? batch[written] : null,
          error,
        );
      } on Object {
        // A faulty diagnostic callback must never break the drain.
      }
    }
    return _DrainOutcome(written);
  }

  /// Trims the oldest buffered records so the buffer never exceeds
  /// [maxBufferSize], even when a failed batch is restored on top of records
  /// that arrived during the write.
  void _enforceCapacity() {
    final overflow = _buffer.length - maxBufferSize;
    if (overflow > 0) {
      _buffer.removeRange(0, overflow);
      _droppedCount += overflow;
    }
  }

  String get _delegateName {
    final delegate = _delegate;
    if (delegate is NamedLogSink && delegate.name.isNotEmpty) {
      return delegate.name;
    }
    return _delegate.runtimeType.toString();
  }

  /// Joins any in-flight drain, drains the remaining records (honouring
  /// [retryPolicy]), then closes the delegate.
  ///
  /// Waits at most [drainTimeout] for the drain; when it elapses the delegate
  /// is still closed (so it cannot leak) and a `close` failure is recorded —
  /// the delegate may still be finishing its last write in the background.
  @override
  Future<void> close() async {
    _closed = true;
    _timer?.cancel();
    _timer = null;
    // Join any in-flight flush first so the delegate is never closed while a
    // write is still awaiting it, then drain whatever is left.
    final inFlight = _activeFlush;
    final pending = inFlight ?? flush();
    try {
      await awaitWithTimeout(pending, drainTimeout);
    } on TimeoutException catch (error, stackTrace) {
      _failureCount++;
      final failure = LogSinkFailure(
        sinkName: runtimeType.toString(),
        operation: 'close',
        error: error,
        stackTrace: stackTrace,
        target: this,
      );
      _lastFailure = failure;
      _health = LogSinkHealth.failed;
      final callback = onWriteError;
      if (callback != null) {
        try {
          callback(failure, null, error);
        } on Object {
          // Ignored: close must always complete.
        }
      }
    }
    try {
      await _delegate.close();
    } on Object catch (error, stackTrace) {
      // A delegate that throws while closing must not surface from close():
      // the pipeline closes every sink during teardown, and one broken
      // delegate would otherwise abort the shutdown of all the others. The
      // failure is recorded like a drain failure so health/lastFailure tell
      // the host what happened.
      _failureCount++;
      _health = LogSinkHealth.failed;
      final failure = LogSinkFailure(
        sinkName: _delegateName,
        operation: 'close',
        error: error,
        stackTrace: stackTrace,
        target: this,
      );
      _lastFailure = failure;
      final callback = onWriteError;
      if (callback != null) {
        try {
          callback(failure, null, error);
        } on Object {
          // Ignored: close must always complete.
        }
      }
    }
  }

  /// Accepts failures the pipeline isolated for this sink; see
  /// [LogSinkHealthReporter].
  @override
  void reportFailure(LogSinkFailure failure, [LogRecord? record]) {
    _lastFailure = failure;
    _health = _writtenCount > 0 ? LogSinkHealth.degraded : LogSinkHealth.failed;
    _failingSince ??= DateTime.now();
  }
}

/// Result of one batch write attempt cycle.
class _DrainOutcome {
  const _DrainOutcome(this.written);

  /// Number of leading records successfully written to the delegate.
  final int written;
}
