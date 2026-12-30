import 'dart:io';

import 'package:logixa_logger/src/log_async_utils.dart';
import 'package:logixa_logger/src/log_level.dart';
import 'package:logixa_logger/src/log_record.dart';
import 'package:logixa_logger/src/log_sink.dart';
import 'package:logixa_logger/src/log_sink_types.dart';

/// Size-based rotating file [LogSink] for native Dart/Flutter platforms.
///
/// Writes JSON lines (or formatted text) and rotates files (`path`, `path.1`,
/// ..., `path.<maxFiles - 1>`) so no file grows past [maxFileSizeBytes] (a
/// single record longer than the limit gets its own file).
///
/// Failure behaviour:
/// - A failed write never drops records: the lines of the failed batch are put
///   back at the front of the pending queue (oldest first) and retried by the
///   next write/flush. Queue capacity is capped so a dead disk cannot grow
///   memory without bound; the oldest lines are evicted and counted in
///   [droppedCount].
/// - A failed batch does not poison the queue: later writes keep being
///   attempted in order.
/// - Every failure increments [failureCount] and is exposed through
///   [lastFailure]; the pipeline routes it into `onSinkError`.
class RotatingFileLogSink implements LogSink, LogSinkHealthReporter {
  /// Creates a rotating file sink writing to [filePath].
  ///
  /// Throws [ArgumentError] when [maxFileSizeBytes], [maxFiles], or
  /// [maxPendingRecords] are outside their valid ranges, so misconfiguration
  /// is caught in release builds too.
  RotatingFileLogSink(
    this.filePath, {
    this.maxFileSizeBytes = 1024 * 1024,
    this.maxFiles = 3,
    this.jsonFormat = true,
    this.maxPendingRecords = 10000,
    this.onUploadError,
  }) {
    if (filePath.isEmpty) {
      throw ArgumentError.value(filePath, 'filePath', 'must not be empty');
    }
    if (maxFileSizeBytes <= 0) {
      throw ArgumentError.value(
        maxFileSizeBytes,
        'maxFileSizeBytes',
        'must be positive',
      );
    }
    if (maxFiles < 1) {
      throw ArgumentError.value(maxFiles, 'maxFiles', 'must be >= 1');
    }
    if (maxPendingRecords <= 0) {
      throw ArgumentError.value(
        maxPendingRecords,
        'maxPendingRecords',
        'must be positive',
      );
    }
  }

  /// Primary active log file path.
  final String filePath;

  /// Maximum file size in bytes before rotation occurs.
  final int maxFileSizeBytes;

  /// Total number of rotated archives retained (including the primary file).
  final int maxFiles;

  /// Whether to write JSON lines (`true`) or compact formatted text (`false`).
  final bool jsonFormat;

  /// Maximum lines retained while writes are failing; the oldest are evicted
  /// (and counted in [droppedCount]) beyond this bound.
  final int maxPendingRecords;

  /// Callback for hosts that use this sink without a pipeline.
  @override
  final LogSinkErrorHandler? onUploadError;

  final List<String> _pending = [];
  Future<void> _serial = Future<void>.value();
  final Map<String, int> _sizes = {};
  bool _closed = false;

  int _writtenCount = 0;
  int _failureCount = 0;
  int _droppedCount = 0;
  LogSinkFailure? _lastFailure;
  LogSinkHealth _health = LogSinkHealth.healthy;

  /// Lines successfully written to the active file so far.
  int get writtenCount => _writtenCount;

  /// Failed flush batches so far.
  int get failureCount => _failureCount;

  /// Lines evicted because the pending queue reached [maxPendingRecords].
  int get droppedCount => _droppedCount;

  /// Lines waiting to be written (including lines restored after a failure).
  int get pendingCount => _pending.length;

  /// The most recent write failure, or `null` when nothing has failed.
  @override
  LogSinkFailure? get lastFailure => _lastFailure;

  /// Whether [close] has been called.
  bool get isClosed => _closed;

  /// Operational health derived from the latest write outcomes.
  @override
  LogSinkHealth get health => _health;

  @override
  void write(LogRecord record) {
    if (_closed) return;
    _pending.add(jsonFormat ? record.toJsonLine() : record.formatLine());
    _enforcePendingCapacity();
    _enqueueFlush();
  }

  /// Waits until every line written so far has been written to disk.
  ///
  /// Never throws: write failures are isolated, recorded in [lastFailure],
  /// and reported through [onUploadError] / the pipeline. If the disk is still
  /// failing, the unsent lines stay in the queue (see [exportPendingLines]).
  @override
  Future<void> flush() {
    _enqueueFlush();
    return _serial;
  }

  /// Stops accepting new records and tries one final flush.
  ///
  /// Waits at most [drainTimeout] for the final write; on timeout a `close`
  /// failure is recorded and any remaining lines stay readable through
  /// [exportPendingLines]. A second `close()` simply waits for the first.
  @override
  Future<void> close({Duration? drainTimeout}) async {
    _closed = true;
    final flushing = flush();
    if (drainTimeout == null) return flushing;
    try {
      await awaitWithTimeout(flushing, drainTimeout);
    } on Object catch (error, stackTrace) {
      _recordFailure('close', error, stackTrace);
    }
  }

  /// A snapshot of the lines still waiting to be written, oldest first.
  ///
  /// Use after [close] (or while [health] is not [LogSinkHealth.healthy]) to
  /// persist or forward records that could not reach the disk.
  List<String> exportPendingLines() => List<String>.unmodifiable(_pending);

  @override
  void reportFailure(LogSinkFailure failure, [LogRecord? record]) {
    _lastFailure = failure;
    _health = LogSinkHealth.failed;
  }

  void _enqueueFlush() {
    // Chaining through a caught future keeps `_serial` alive: a failed write
    // must never poison the queue for later writes.
    _serial = _serial.then((_) => _flushBuffer());
  }

  void _enforcePendingCapacity() {
    final overflow = _pending.length - maxPendingRecords;
    if (overflow <= 0) return;
    _pending.removeRange(0, overflow);
    _droppedCount += overflow;
    // The dropped lines are lost by policy; keep the loss visible so the
    // health state explains why the queue is not backing up further.
    _recordFailure(
      'write',
      StateError('evicted $overflow pending line(s): disk unavailable'),
      StackTrace.current,
      countFailure: false,
    );
  }

  Future<void> _flushBuffer() async {
    if (_pending.isEmpty) return;
    // Take the batch by value. If the write fails, the lines are restored at
    // the front of the queue so nothing is lost and ordering is preserved
    // ahead of lines that arrived meanwhile.
    final batch = List<String>.from(_pending);
    _pending.clear();
    try {
      var start = 0;
      while (start < batch.length) {
        final file = _currentFile();
        final currentSize = _sizeOf(file);
        final remaining = maxFileSizeBytes - currentSize;
        final end = _nextChunkEnd(batch, start, remaining);
        if (currentSize > 0 && (remaining <= 0 || end == start)) {
          _rotate();
          continue;
        }
        final payload = '${batch.sublist(start, end).join('\n')}\n';
        await file.writeAsString(payload, mode: FileMode.append, flush: true);
        _sizes[file.path] = currentSize + payload.length;
        _writtenCount += end - start;
        start = end;
      }
      _health = LogSinkHealth.healthy;
    } on Object catch (error, stackTrace) {
      _pending.insertAll(0, batch);
      _enforcePendingCapacity();
      _recordFailure('write', error, stackTrace);
    }
  }

  /// Returns the index in [batch] where the next chunk that fits in
  /// [remaining] bytes ends; at least one line is always taken so a record
  /// longer than [maxFileSizeBytes] still makes progress (it gets a fresh
  /// file of its own).
  int _nextChunkEnd(List<String> batch, int start, int remaining) {
    var bytes = 0;
    var end = start;
    while (end < batch.length) {
      final lineBytes = batch[end].length + 1;
      if (bytes + lineBytes > remaining) break;
      bytes += lineBytes;
      end++;
    }
    return end == start ? start + 1 : end;
  }

  File _currentFile() {
    final file = File(filePath);
    file.parent.createSync(recursive: true);
    return file;
  }

  int _sizeOf(File file) {
    final cached = _sizes[file.path];
    if (cached != null) return cached;
    final length = file.existsSync() ? file.lengthSync() : 0;
    _sizes[file.path] = length;
    return length;
  }

  void _rotate() {
    for (var i = maxFiles - 1; i >= 1; i--) {
      final src = i == 1 ? File(filePath) : File('$filePath.${i - 1}');
      final dst = File('$filePath.$i');
      if (src.existsSync()) {
        if (dst.existsSync()) {
          dst.deleteSync();
        }
        src.renameSync(dst.path);
      }
    }
    if (maxFiles == 1) {
      final primary = File(filePath);
      if (primary.existsSync()) {
        primary.deleteSync();
      }
    }
    // Renames moved bytes between names: drop every cached size so the next
    // length lookup reflects reality.
    _sizes.clear();
  }

  void _recordFailure(
    String operation,
    Object error,
    StackTrace stackTrace, {
    bool countFailure = true,
    List<String>? lines,
  }) {
    if (countFailure) _failureCount++;
    _health = LogSinkHealth.failed;
    final failure = LogSinkFailure(
      sinkName: 'RotatingFileLogSink',
      operation: operation,
      error: error,
      stackTrace: stackTrace,
      target: this,
    );
    _lastFailure = failure;
    final record = lines == null ? null : _recordForLines(lines);
    final callback = onUploadError;
    if (callback != null) {
      try {
        callback(failure, record, error);
      } on Object {
        // A faulty diagnostic callback must never break the logging path.
      }
    }
  }

  /// Best-effort reconstruction of a record for a diagnostic callback; the
  /// original record objects are not kept once formatted to lines.
  LogRecord? _recordForLines(List<String> lines) {
    if (lines.isEmpty) return null;
    return LogRecord(
      timestamp: DateTime.now().toUtc(),
      level: LogLevel.error,
      module: 'RotatingFileLogSink',
      message: lines.first,
    );
  }
}
