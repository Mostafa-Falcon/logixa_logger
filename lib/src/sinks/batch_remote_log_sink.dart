import 'dart:async';
import 'dart:collection';

import 'package:logixa_logger/src/log_async_utils.dart';
import 'package:logixa_logger/src/log_record.dart';
import 'package:logixa_logger/src/log_retry_policy.dart';
import 'package:logixa_logger/src/log_sink.dart';
import 'package:logixa_logger/src/log_sink_types.dart';

/// Remote batch upload callback returning when the batch is accepted.
///
/// Throw (or return a future that fails) to signal a rejected upload: the
/// batch stays buffered and the sink reports the failure to its diagnostics.
typedef RemoteLogUploader = Future<void> Function(List<LogRecord> batch);

/// Bounded offline-friendly [LogSink] that buffers logs and flushes them in
/// batches to a remote telemetry endpoint.
///
/// Delivery failures are never silent: every rejected upload increments
/// [failureCount], is exposed through [lastFailure], flips [health] to
/// [LogSinkHealth.degraded] or [LogSinkHealth.failed], and is reported to the
/// enclosing pipeline through [LogSinkHealthReporter] so the host's
/// `onSinkError` callback sees it. A successful upload clears the health back
/// to [LogSinkHealth.healthy] and updates [lastSuccessfulUpload].
class BatchRemoteLogSink implements LogSink, LogSinkHealthReporter {
  /// Creates a batching remote telemetry sink.
  ///
  /// Throws [ArgumentError] when [batchSize], [maxBufferSize], or
  /// [flushInterval] are outside their valid ranges, so misconfiguration is
  /// caught in release builds too.
  BatchRemoteLogSink({
    required this.uploader,
    this.batchSize = 25,
    this.maxBufferSize = 500,
    this.flushInterval = const Duration(seconds: 10),
    this.retryPolicy,
    this.onUploadError,
  }) {
    if (batchSize <= 0) {
      throw ArgumentError.value(batchSize, 'batchSize', 'must be positive');
    }
    if (maxBufferSize < batchSize) {
      throw ArgumentError.value(
        maxBufferSize,
        'maxBufferSize',
        'must be greater than or equal to batchSize',
      );
    }
    if (flushInterval.isNegative) {
      throw ArgumentError.value(
        flushInterval,
        'flushInterval',
        'must not be negative',
      );
    }
  }

  /// Callback invoked with each batch of buffered records.
  final RemoteLogUploader uploader;

  /// Maximum records per remote upload call.
  final int batchSize;

  /// Maximum buffered records kept in memory when offline (oldest evicted).
  final int maxBufferSize;

  /// Periodic background flush interval; pass `Duration.zero` to disable timer.
  final Duration flushInterval;

  /// Retry policy applied inside one flush cycle.
  ///
  /// When `null`, a single attempt is made per flush cycle (the original
  /// behaviour). Use a policy with `maxAttemptsPerFlush > 1` to retry failed
  /// batches with backoff before giving up until the next cycle.
  final LogRetryPolicy? retryPolicy;

  /// Optional callback for hosts that use this sink directly, without a
  /// pipeline.
  ///
  /// When the sink is attached to a pipeline, failures reach the pipeline's
  /// `onSinkError` callback as well, so both observers stay in sync. Use the
  /// pipeline callback in that setup and leave this `null` to avoid counting
  /// the same failure twice.
  @override
  final LogSinkErrorHandler? onUploadError;

  final ListQueue<LogRecord> _buffer = ListQueue<LogRecord>();
  Timer? _timer;
  Future<void>? _activeFlush;
  bool _closed = false;

  int _failureCount = 0;
  int _successCount = 0;
  int _droppedCount = 0;
  int _retryCount = 0;
  LogSinkFailure? _lastFailure;
  DateTime? _lastSuccessfulUpload;
  LogSinkHealth _health = LogSinkHealth.healthy;
  DateTime? _failingSince;

  /// Number of records currently waiting to upload.
  int get bufferedCount => _buffer.length;

  /// Number of failed upload cycles since creation.
  int get failureCount => _failureCount;

  /// Number of successful upload calls since creation.
  int get successCount => _successCount;

  /// Number of records evicted because the buffer reached [maxBufferSize].
  int get droppedCount => _droppedCount;

  /// Number of retry attempts (not first attempts) made after a failure.
  int get retryCount => _retryCount;

  /// The most recent upload failure, or `null` when nothing has failed.
  @override
  LogSinkFailure? get lastFailure => _lastFailure;

  /// UTC timestamp of the last successful upload, or `null` before the first.
  DateTime? get lastSuccessfulUpload => _lastSuccessfulUpload;

  /// Whether [close] has been called.
  bool get isClosed => _closed;

  /// Operational health derived from the latest upload outcomes.
  @override
  LogSinkHealth get health => _health;

  @override
  void write(LogRecord record) {
    if (_closed) return;
    if (_buffer.length >= maxBufferSize) {
      _buffer.removeFirst();
      _droppedCount++;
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

  /// Uploads buffered records in [batchSize] chunks.
  ///
  /// Never throws: upload failures are counted, recorded in [lastFailure],
  /// and reported through [onUploadError] and to the enclosing pipeline.
  /// Returns when every batch has been uploaded or when the retry policy
  /// gives up for this cycle (the remaining records stay buffered for the
  /// next flush). Concurrent callers join the same in-flight flush.
  @override
  Future<void> flush() {
    final active = _activeFlush;
    if (active != null) return active;
    final future = _drain(phase: 'flush');
    _activeFlush = future;
    return future.whenComplete(() {
      if (identical(_activeFlush, future)) _activeFlush = null;
    });
  }

  Future<void> _drain({required String phase}) async {
    while (_buffer.isNotEmpty) {
      final count = _buffer.length < batchSize ? _buffer.length : batchSize;
      // Capture the exact records being uploaded (by identity) so that a
      // concurrent `write()` that evicts from the front or appends to the
      // back while the uploader is in flight can never cause us to remove a
      // record that was not part of the uploaded batch.
      final batch = _buffer.take(count).toList();
      final batchIds = Set<LogRecord>.identity()..addAll(batch);
      final policy = retryPolicy;
      final maxAttempts = policy?.maxAttemptsPerFlush ?? 1;
      var uploaded = false;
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
          await uploader(batch);
          uploaded = true;
          break;
        } on Object catch (error, stackTrace) {
          lastError = error;
          lastStackTrace = stackTrace;
        }
      }
      if (uploaded) {
        // Remove only the records that were actually uploaded and are still
        // present. Anything evicted by overflow during the upload is already
        // gone, and newly appended records are left untouched for the next
        // batch.
        _buffer.removeWhere(batchIds.contains);
        _successCount++;
        _lastSuccessfulUpload = DateTime.now().toUtc();
        _health = LogSinkHealth.healthy;
        _failingSince = null;
        continue;
      }
      // Keep unsent records buffered for the next flush cycle and make the
      // failure visible to the host.
      final error = lastError ?? StateError('Upload failed without an error');
      final stack = lastStackTrace ?? StackTrace.current;
      _failureCount++;
      _health = _successCount > 0
          ? LogSinkHealth.degraded
          : LogSinkHealth.failed;
      _failingSince ??= DateTime.now();
      final failure = LogSinkFailure(
        sinkName: 'BatchRemoteLogSink',
        operation: phase,
        error: error,
        stackTrace: stack,
        target: this,
      );
      _lastFailure = failure;
      final callback = onUploadError;
      if (callback != null) {
        _safeCall(() => callback(failure, batch.first, error));
      }
      break;
    }
  }

  /// Runs a diagnostic callback, swallowing any error it throws so a faulty
  /// callback can never break delivery.
  static void _safeCall(void Function() callback) {
    try {
      callback();
    } on Object {
      // Deliberately ignored: the sink must keep operating and never throw
      // from a callback owned by the host application.
    }
  }

  /// Releases the sink after attempting one final drain.
  ///
  /// Semantics:
  /// - The periodic timer is cancelled and new writes are ignored.
  /// - The final drain honours [retryPolicy] like any other flush.
  /// - If an upload is in flight (for example a hung socket) and
  ///   [drainTimeout] elapses, [close] returns after reporting a `close`
  ///   failure; every unsent record stays readable through
  ///   [exportBufferedRecords] so the host can ship it another way.
  /// - [close] never throws; failures are exposed through [lastFailure].
  @override
  Future<void> close({Duration? drainTimeout}) async {
    _closed = true;
    _timer?.cancel();
    _timer = null;
    final inFlight = _activeFlush;
    final drain = inFlight ?? _drain(phase: 'close');
    try {
      await awaitWithTimeout(drain, drainTimeout);
    } on TimeoutException catch (error, stackTrace) {
      _failureCount++;
      final failure = LogSinkFailure(
        sinkName: 'BatchRemoteLogSink',
        operation: 'close',
        error: error,
        stackTrace: stackTrace,
        target: this,
      );
      _lastFailure = failure;
      _health = LogSinkHealth.failed;
      final callback = onUploadError;
      if (callback != null) _safeCall(() => callback(failure, null, error));
    }
  }

  /// A snapshot of the records still waiting to upload, oldest first.
  ///
  /// Use this after [close] (or when [health] is not
  /// [LogSinkHealth.healthy]) to persist or ship the remaining records through
  /// another path. The sink keeps its own copy.
  List<LogRecord> exportBufferedRecords() =>
      List<LogRecord>.unmodifiable(_buffer);

  /// Adapts a failure discovered by a host callback (for example the
  /// `flush()` failure routed through `onSinkError`) into the sink's health
  /// state without incrementing [failureCount] a second time.
  ///
  /// The pipeline and `MultiLogSink` call this when they isolate a failure
  /// whose [LogSinkFailure.target] is this sink, so [health] and [lastFailure]
  /// also reflect failures that escaped the sink's own reporting path.
  void observeFailure(LogSinkFailure failure) {
    _lastFailure = failure;
    _health = _successCount > 0 ? LogSinkHealth.degraded : LogSinkHealth.failed;
    _failingSince ??= DateTime.now();
  }

  /// Records a failure that the pipeline isolated for this sink (for example
  /// a `flush()` that threw). Health flips to degraded/failed and the failure
  /// becomes [lastFailure], so the pipeline picks it up on its next pass.
  @override
  void reportFailure(LogSinkFailure failure, [LogRecord? record]) {
    observeFailure(failure);
  }
}
