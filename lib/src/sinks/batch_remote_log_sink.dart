import 'dart:async';
import 'dart:collection';

import 'package:logixa_logger/src/log_record.dart';
import 'package:logixa_logger/src/log_sink.dart';

/// Remote batch upload callback returning when the batch is accepted.
typedef RemoteLogUploader = Future<void> Function(List<LogRecord> batch);

/// Bounded offline-friendly [LogSink] that buffers logs and flushes them in
/// batches to a remote telemetry endpoint.
class BatchRemoteLogSink implements LogSink {
  /// Creates a batching remote telemetry sink.
  BatchRemoteLogSink({
    required this.uploader,
    this.batchSize = 25,
    this.maxBufferSize = 500,
    this.flushInterval = const Duration(seconds: 10),
  }) : assert(batchSize > 0, 'batchSize must be positive'),
       assert(maxBufferSize >= batchSize, 'maxBufferSize must be >= batchSize');

  /// Callback invoked with each batch of buffered records.
  final RemoteLogUploader uploader;

  /// Maximum records per remote upload call.
  final int batchSize;

  /// Maximum buffered records kept in memory when offline (oldest evicted).
  final int maxBufferSize;

  /// Periodic background flush interval; pass `Duration.zero` to disable timer.
  final Duration flushInterval;

  final ListQueue<LogRecord> _buffer = ListQueue<LogRecord>();
  Timer? _timer;
  Future<void>? _activeFlush;
  bool _closed = false;

  /// Number of records currently waiting to upload.
  int get bufferedCount => _buffer.length;

  @override
  void write(LogRecord record) {
    if (_closed) return;
    if (_buffer.length >= maxBufferSize) {
      _buffer.removeFirst();
    }
    _buffer.addLast(record);
    _ensureTimer();
    if (_buffer.length >= batchSize) {
      unawaited(flush());
    }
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
    final active = _activeFlush;
    if (active != null) return active;
    final future = _drain();
    _activeFlush = future;
    return future.whenComplete(() {
      _activeFlush = null;
    });
  }

  Future<void> _drain() async {
    while (_buffer.isNotEmpty) {
      final count = _buffer.length < batchSize ? _buffer.length : batchSize;
      // Capture the exact records being uploaded (by identity) so that a
      // concurrent `write()` that evicts from the front or appends to the
      // back while the uploader is in flight can never cause us to remove a
      // record that was not part of the uploaded batch.
      final batch = _buffer.take(count).toList();
      final batchIds = Set<LogRecord>.identity()..addAll(batch);
      try {
        await uploader(batch);
        // Remove only the records that were actually uploaded and are still
        // present. Anything evicted by overflow during the upload is already
        // gone, and newly appended records are left untouched for the next
        // batch.
        _buffer.removeWhere(batchIds.contains);
      } on Object {
        // Keep unsent records buffered for the next flush cycle.
        break;
      }
    }
  }

  @override
  Future<void> close() async {
    _closed = true;
    _timer?.cancel();
    _timer = null;
    await flush();
  }
}
