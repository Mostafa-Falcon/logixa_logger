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
  bool _flushing = false;
  int _droppedCount = 0;
  int _writtenCount = 0;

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
  Future<void> flush() async {
    // Re-entrancy guard: a periodic timer tick or an unawaited flush started
    // from write() must not start a second concurrent drain over _buffer.
    if (_flushing) return;
    _flushing = true;
    try {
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
          // If records arrived while the batch was draining, append new work
          // after the restored ones so ordering stays stable.
          break;
        }
      }
    } finally {
      _flushing = false;
    }
  }

  @override
  Future<void> close() async {
    _closed = true;
    _timer?.cancel();
    _timer = null;
    await flush();
    await _delegate.close();
  }
}
