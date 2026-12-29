import 'dart:async';
import 'dart:collection';

import 'package:logixa_logger/src/log_level.dart';
import 'package:logixa_logger/src/log_record.dart';
import 'package:logixa_logger/src/log_redactor.dart';
import 'package:logixa_logger/src/log_sink.dart';
import 'package:logixa_logger/src/log_sink_types.dart';
import 'package:logixa_logger/src/log_trace.dart';

/// Immutable snapshot of pipeline activity counters.
class LogPipelineStats {
  /// Creates an immutable counters snapshot.
  const LogPipelineStats({
    required this.accepted,
    required this.dropped,
    required this.failures,
    required this.sinkCount,
    required this.queued,
  });

  /// Total records accepted into the pipeline.
  final int accepted;

  /// Total records dropped due to queue overflow.
  final int dropped;

  /// Total sink write/flush/close failures isolated by the pipeline.
  final int failures;

  /// Number of registered sinks.
  final int sinkCount;

  /// Records currently waiting for dispatch.
  final int queued;

  @override
  String toString() =>
      'LogPipelineStats(accepted: $accepted, dropped: $dropped, '
      'failures: $failures, sinks: $sinkCount, queued: $queued)';
}

/// Non-blocking, bounded dispatcher routing redacted [LogRecord]s to sinks.
///
/// Guarantees:
/// - Callers never block on sink IO; records are queued and drained in
///   microtasks.
/// - The queue is bounded by [maxQueueSize]; overflow evicts the oldest record
///   and increments [droppedCount].
/// - A failing sink is isolated: it can never crash the host application.
class LogPipeline {
  /// Creates a logging pipeline with optional [sinks], [minLevel], [redactor],
  /// bounded [maxQueueSize], and optional drop/error callbacks.
  LogPipeline({
    List<LogSink>? sinks,
    this.minLevel = LogLevel.info,
    LogRedactor? redactor,
    this.maxQueueSize = 1024,
    this.onDroppedRecord,
    this.onSinkError,
  }) : assert(maxQueueSize > 0, 'maxQueueSize must be positive'),
       _sinks = List<LogSink>.from(sinks ?? const <LogSink>[]),
       _redactor = redactor ?? LogRedactor();

  /// Minimum severity accepted into the pipeline.
  final LogLevel minLevel;

  /// Maximum pending records in the non-blocking dispatch queue.
  final int maxQueueSize;

  /// Optional callback invoked whenever a record is evicted due to overflow.
  final void Function(LogRecord dropped)? onDroppedRecord;

  /// Optional callback invoked when a sink throws during write/flush/close.
  final LogSinkErrorHandler? onSinkError;

  final List<LogSink> _sinks;
  final LogRedactor _redactor;
  final ListQueue<LogRecord> _queue = ListQueue<LogRecord>();

  bool _draining = false;
  bool _closed = false;
  Completer<void>? _drainCompleter;
  int _droppedCount = 0;
  int _acceptedCount = 0;
  int _failureCount = 0;

  /// Number of records dropped because [maxQueueSize] was exceeded.
  int get droppedCount => _droppedCount;

  /// Number of records accepted into the pipeline.
  int get acceptedCount => _acceptedCount;

  /// Number of sink failures isolated by the pipeline.
  int get failureCount => _failureCount;

  /// Records currently waiting for dispatch.
  int get queuedCount => _queue.length;

  /// Whether [dispose] has begun.
  bool get isDisposed => _closed;

  /// Immutable counters snapshot.
  LogPipelineStats get stats => LogPipelineStats(
    accepted: _acceptedCount,
    dropped: _droppedCount,
    failures: _failureCount,
    sinkCount: _sinks.length,
    queued: _queue.length,
  );

  /// Registers an additional [sink] at runtime.
  void addSink(LogSink sink) {
    if (!_closed) _sinks.add(sink);
  }

  /// Removes a previously registered [sink]; returns whether it was present.
  bool removeSink(LogSink sink) => !_closed && _sinks.remove(sink);

  /// Creates a module-scoped [LogixaLogger] attached to this pipeline.
  LogixaLogger module(String name, {String? correlationId}) =>
      LogixaLogger._(this, moduleName: name, correlationId: correlationId);

  /// Creates a logger that reads its correlation id from the current zone
  /// under [correlationKey] — ideal for tracing async request flows.
  LogixaLogger moduleForZone(String name, {String correlationKey = 'lx.cid'}) {
    return LogixaLogger._(
      this,
      moduleName: name,
      zoneCorrelationKey: correlationKey,
    );
  }

  /// Enqueues [record] without blocking the caller; returns immediately.
  void submit(LogRecord record) {
    if (_closed || !record.level.meets(minLevel)) return;
    final safeRecord = lxTrace(
      'LxLog.submit',
      () => _redactor.redactRecord(record),
      args: <String, Object?>{'module': record.module},
    );
    if (_queue.length >= maxQueueSize) {
      final dropped = _queue.removeFirst();
      _droppedCount++;
      _safeInvoke(() => onDroppedRecord?.call(dropped));
    }
    _queue.addLast(safeRecord);
    _acceptedCount++;
    if (!_draining) {
      _draining = true;
      _drainCompleter = Completer<void>();
      scheduleMicrotask(_drain);
    }
  }

  Future<void> _drain() async {
    try {
      await lxTraceAsync('LxLog.drain', () async {
        while (_queue.isNotEmpty) {
          final record = _queue.removeFirst();
          for (final sink in _sinks) {
            try {
              await sink.write(record);
            } on Object catch (error, stackTrace) {
              _failureCount++;
              _report('write', sink, record, error, stackTrace);
            }
          }
        }
      });
    } finally {
      _draining = false;
      _drainCompleter?.complete();
      _drainCompleter = null;
    }
  }

  /// Waits for queued records to dispatch and flushes all sinks.
  Future<void> flush() async {
    final completer = _drainCompleter;
    if (completer != null) {
      await completer.future;
    }
    for (final sink in _sinks) {
      try {
        await sink.flush();
      } on Object catch (error, stackTrace) {
        _failureCount++;
        _report('flush', sink, null, error, stackTrace);
      }
    }
  }

  /// Flushes pending logs and closes every registered sink.
  Future<void> dispose() async {
    if (_closed) return;
    _closed = true;
    await flush();
    for (final sink in _sinks) {
      try {
        await sink.close();
      } on Object catch (error, stackTrace) {
        _failureCount++;
        _report('close', sink, null, error, stackTrace);
      }
    }
  }

  void _report(
    String operation,
    LogSink sink,
    LogRecord? record,
    Object error,
    StackTrace stackTrace,
  ) {
    _safeInvoke(
      () => onSinkError?.call(
        LogSinkFailure(
          sinkName: sink is NamedLogSink
              ? sink.name
              : sink.runtimeType.toString(),
          operation: operation,
          error: error,
          stackTrace: stackTrace,
        ),
        record,
        error,
      ),
    );
  }

  /// Runs a user-supplied diagnostic callback, swallowing any error it throws
  /// so a faulty callback can never break the logging path or leak an
  /// unhandled async error.
  static void _safeInvoke(void Function() callback) {
    try {
      callback();
    } on Object {
      // Deliberately ignored: the pipeline must keep draining and never throw
      // from a callback owned by the host application.
    }
  }
}

/// Module-scoped structured logger backed by a shared [LogPipeline].
class LogixaLogger {
  const LogixaLogger._(
    this._pipeline, {
    required this.moduleName,
    this.correlationId,
    this.zoneCorrelationKey,
  });

  final LogPipeline _pipeline;

  /// Logical module or subsystem identifier included in every emitted record.
  final String moduleName;

  /// Optional correlation ID bound to this logger instance.
  final String? correlationId;

  /// Zone key consulted when [correlationId] is null.
  final String? zoneCorrelationKey;

  /// Returns a derived logger bound to [correlationId].
  LogixaLogger withCorrelation(String correlationId) => LogixaLogger._(
    _pipeline,
    moduleName: moduleName,
    correlationId: correlationId,
  );

  /// Emits a structured log at [level].
  ///
  /// Disabled levels short-circuit before allocating a record, keeping them
  /// effectively free on hot paths.
  void log(
    LogLevel level,
    String message, {
    String? correlationId,
    Map<String, Object?> context = const <String, Object?>{},
    Object? error,
    StackTrace? stackTrace,
  }) {
    if (!level.meets(_pipeline.minLevel)) return;
    _pipeline.submit(
      LogRecord(
        timestamp: DateTime.now().toUtc(),
        level: level,
        module: moduleName,
        message: message,
        correlationId:
            correlationId ?? this.correlationId ?? _zoneCorrelation(),
        context: context,
        error: error,
        stackTrace: stackTrace,
      ),
    );
  }

  String? _zoneCorrelation() {
    final key = zoneCorrelationKey;
    if (key == null) return null;
    final value = Zone.current[key];
    return value is String && value.isNotEmpty ? value : null;
  }

  /// Logs at [LogLevel.trace].
  void trace(
    String message, {
    String? correlationId,
    Map<String, Object?> context = const <String, Object?>{},
  }) => log(
    LogLevel.trace,
    message,
    correlationId: correlationId,
    context: context,
  );

  /// Logs at [LogLevel.debug].
  void debug(
    String message, {
    String? correlationId,
    Map<String, Object?> context = const <String, Object?>{},
  }) => log(
    LogLevel.debug,
    message,
    correlationId: correlationId,
    context: context,
  );

  /// Logs at [LogLevel.info].
  void info(
    String message, {
    String? correlationId,
    Map<String, Object?> context = const <String, Object?>{},
  }) => log(
    LogLevel.info,
    message,
    correlationId: correlationId,
    context: context,
  );

  /// Logs at [LogLevel.warn].
  void warn(
    String message, {
    String? correlationId,
    Map<String, Object?> context = const <String, Object?>{},
    Object? error,
  }) => log(
    LogLevel.warn,
    message,
    correlationId: correlationId,
    context: context,
    error: error,
  );

  /// Logs at [LogLevel.error].
  void error(
    String message, {
    String? correlationId,
    Map<String, Object?> context = const <String, Object?>{},
    Object? error,
    StackTrace? stackTrace,
  }) => log(
    LogLevel.error,
    message,
    correlationId: correlationId,
    context: context,
    error: error,
    stackTrace: stackTrace,
  );

  /// Logs at [LogLevel.fatal].
  void fatal(
    String message, {
    String? correlationId,
    Map<String, Object?> context = const <String, Object?>{},
    Object? error,
    StackTrace? stackTrace,
  }) => log(
    LogLevel.fatal,
    message,
    correlationId: correlationId,
    context: context,
    error: error,
    stackTrace: stackTrace,
  );

  /// Times [operation] and logs completion at [level] with `elapsedUs`,
  /// rethrowing (after logging at error level) any failure.
  Future<T> traceAsync<T>(
    String label,
    Future<T> Function() operation, {
    LogLevel level = LogLevel.debug,
    Map<String, Object?> context = const <String, Object?>{},
  }) async {
    final stopwatch = Stopwatch()..start();
    try {
      final result = await operation();
      stopwatch.stop();
      log(
        level,
        '$label completed',
        context: <String, Object?>{
          ...context,
          'elapsedUs': stopwatch.elapsedMicroseconds,
        },
      );
      return result;
    } on Object catch (error, stackTrace) {
      stopwatch.stop();
      this.error(
        '$label failed',
        context: <String, Object?>{
          ...context,
          'elapsedUs': stopwatch.elapsedMicroseconds,
        },
        error: error,
        stackTrace: stackTrace,
      );
      rethrow;
    }
  }

  /// Measures and logs a synchronous [operation] the way [traceAsync] does.
  T traceSync<T>(
    String label,
    T Function() operation, {
    LogLevel level = LogLevel.debug,
    Map<String, Object?> context = const <String, Object?>{},
  }) {
    final stopwatch = Stopwatch()..start();
    try {
      final result = operation();
      stopwatch.stop();
      log(
        level,
        '$label completed',
        context: <String, Object?>{
          ...context,
          'elapsedUs': stopwatch.elapsedMicroseconds,
        },
      );
      return result;
    } on Object catch (error, stackTrace) {
      stopwatch.stop();
      this.error(
        '$label failed',
        context: <String, Object?>{
          ...context,
          'elapsedUs': stopwatch.elapsedMicroseconds,
        },
        error: error,
        stackTrace: stackTrace,
      );
      rethrow;
    }
  }
}
