import 'dart:async';

import 'package:logixa_logger/src/log_record.dart';
import 'package:logixa_logger/src/log_sink.dart';

/// Async draining queue for sinks that write slowly (files, network, IO).
///
/// Unlike [LogSink] implementations that receive records directly, this sink
/// enqueues records synchronously on the hot path and drains them on a
/// configurable cadence so the caller is never blocked by IO.
///
/// Usage:
/// ```dart
/// final ui = AsyncBufferedLogSink(
///   delegate: RotatingFileLogSink('app.log'),
///   flushInterval: const Duration(milliseconds: 250),
/// );
/// final pipeline = LogPipeline(sinks: [ui]);
/// ```
class AsyncBufferedLogSink implements LogSink {
  /// Creates an async-buffered wrapper around a delegate sink.
  AsyncBufferedLogSink(
    LogSink delegate, {
    this.maxBufferSize = 2048,
    this.flushInterval = const Duration(milliseconds: 500),
    this.flushOnEveryRecord = false,
  }) : assert(maxBufferSize > 0, 'maxBufferSize must be positive'),
       _delegate = delegate;

  final LogSink _delegate;

  /// Maximum buffered records held in memory before oldest entries are dropped.
  final int maxBufferSize;

  /// How often the delegate is flushed with the buffered records.
  final Duration flushInterval;

  /// When true, each record triggers an immediate flush of the batch.
  final bool flushOnEveryRecord;

  final List<LogRecord> _buffer = <LogRecord>[];
  Timer? _timer;
  bool _closed = false;
  int _droppedCount = 0;
  int _writtenCount = 0;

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

  /// Records waiting to be written.
  int get bufferedCount => _buffer.length;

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
  /// drain stops; the next flush retries them. The buffer is never allowed to
  /// exceed [maxBufferSize]: when records that arrived while the batch was in
  /// flight push the restored prefix past the limit, the oldest entries are
  /// evicted and counted in [droppedCount].
  Future<void> _drain() async {
    while (_buffer.isNotEmpty) {
      final batch = List<LogRecord>.of(_buffer);
      _buffer.clear();
      var written = 0;
      try {
        for (final record in batch) {
          await _delegate.write(record);
          written++;
          _writtenCount++;
        }
      } on Object {
        // Preserve failed and unwritten records at the front of the buffer.
        _buffer.insertAll(0, batch.skip(written));
        _enforceCapacity();
        // If records arrived while the batch was draining, they now sit after
        // the restored ones so ordering stays stable. Stop and let the next
        // flush retry instead of spinning on a failing delegate.
        break;
      }
    }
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

  @override
  Future<void> close() async {
    _closed = true;
    _timer?.cancel();
    _timer = null;
    // Join any in-flight flush first so the delegate is never closed while a
    // write is still awaiting it, then drain whatever is left.
    final inFlight = _activeFlush;
    if (inFlight != null) {
      await inFlight;
    }
    await flush();
    await _delegate.close();
  }
}
