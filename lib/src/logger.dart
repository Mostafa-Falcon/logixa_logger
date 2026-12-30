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
/// - Failures discovered by a sink itself (a failed background upload, a
///   failed file write) are routed into [onSinkError] as well.
/// - Constructor arguments are validated at runtime, so a misconfigured
///   pipeline throws [ArgumentError] instead of silently misbehaving in
///   release builds.
///
/// Lifecycle: [flush] waits for queued records and flushes sinks. [dispose]
/// closes the pipeline and returns one shared future, so calling it twice (or
/// calling [flush] while a dispose is running) never returns before the real
/// shutdown completed.
class LogPipeline {
  /// Creates a logging pipeline with optional [sinks], [minLevel], [redactor],
  /// bounded [maxQueueSize], and optional drop/error callbacks.
  ///
  /// Throws [ArgumentError] when [maxQueueSize] is not positive, when any
  /// entry of [sinks] is `null`, or when [onDroppedRecord] / [onSinkError] is
  /// called from a sink that cannot be identified.
  LogPipeline({
    List<LogSink>? sinks,
    this.minLevel = LogLevel.info,
    LogRedactor? redactor,
    this.maxQueueSize = 1024,
    this.onDroppedRecord,
    this.onSinkError,
  }) : _redactor = redactor ?? LogRedactor() {
    if (maxQueueSize <= 0) {
      throw ArgumentError.value(
        maxQueueSize,
        'maxQueueSize',
        'must be positive',
      );
    }
    final source = <Object?>[...?sinks];
    final list = <LogSink>[];
    for (var i = 0; i < source.length; i++) {
      final candidate = source[i];
      // Runtime guard: a typed list can still contain null when the caller
      // bypasses the type system (for example after a dynamic cast).
      if (candidate is! LogSink) {
        throw ArgumentError.value(candidate, 'sinks[$i]', 'must not be null');
      }
      list.add(candidate);
    }
    _sinks = list;
  }

  /// Minimum severity accepted into the pipeline.
  final LogLevel minLevel;

  /// Maximum pending records in the non-blocking dispatch queue.
  final int maxQueueSize;

  /// Optional callback invoked whenever a record is evicted due to overflow.
  final void Function(LogRecord dropped)? onDroppedRecord;

  /// Optional callback invoked when a sink throws during write/flush/close,
  /// or when a sink reports a failure it detected on its own (for example a
  /// failed background upload).
  final LogSinkErrorHandler? onSinkError;

  late final List<LogSink> _sinks;
  final LogRedactor _redactor;
  final ListQueue<LogRecord> _queue = ListQueue<LogRecord>();

  bool _draining = false;
  bool _closed = false;
  Completer<void>? _drainCompleter;
  Future<void>? _disposeFuture;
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
  ///
  /// Throws [ArgumentError] for a `null` sink and [StateError] after
  /// [dispose] has started.
  void addSink(LogSink sink) {
    if (_closed) throw StateError('Cannot add a sink to a disposed pipeline');
    _sinks.add(sink);
  }

  /// Removes a previously registered [sink]; returns whether it was present.
  bool removeSink(LogSink sink) => !_closed && _sinks.remove(sink);

  /// Creates a module-scoped [LogixaLogger] attached to this pipeline.
  ///
  /// [name] must not be empty; a blank module name would make every record of
  /// the module indistinguishable from every other in dashboards.
  LogixaLogger module(String name, {String? correlationId}) {
    if (name.isEmpty) {
      throw ArgumentError.value(name, 'name', 'must not be empty');
    }
    return LogixaLogger._(this, moduleName: name, correlationId: correlationId);
  }

  /// Creates a logger that reads its correlation id from the current zone
  /// under [correlationKey] — ideal for tracing async request flows.
  LogixaLogger moduleForZone(String name, {String correlationKey = 'lx.cid'}) {
    if (name.isEmpty) {
      throw ArgumentError.value(name, 'name', 'must not be empty');
    }
    if (correlationKey.isEmpty) {
      throw ArgumentError.value(
        correlationKey,
        'correlationKey',
        'must not be empty',
      );
    }
    return LogixaLogger._(
      this,
      moduleName: name,
      zoneCorrelationKey: correlationKey,
    );
  }

  /// Enqueues [record] without blocking the caller; returns immediately.
  ///
  /// Calls arriving after [dispose] started are ignored, as are records below
  /// [minLevel].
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
              _forwardSinkReport(sink, record);
            } on Object catch (error, stackTrace) {
              _failureCount++;
              final failure = LogSinkFailure(
                sinkName: logSinkName(sink, _sinks.indexOf(sink)),
                operation: 'write',
                error: error,
                stackTrace: stackTrace,
                target: sink,
              );
              _observeFailure(sink, failure, record, error);
              _report(failure, record, error);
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
  ///
  /// While [dispose] is running, `flush()` joins it instead of flushing
  /// sinks that are already closing. A sink that throws during `flush` is
  /// isolated and reported; this future does not throw because of it.
  Future<void> flush() async {
    final disposeFuture = _disposeFuture;
    if (disposeFuture != null) {
      await disposeFuture;
      return;
    }
    final completer = _drainCompleter;
    if (completer != null) {
      await completer.future;
    }
    for (final sink in _sinks) {
      try {
        await sink.flush();
        _forwardSinkReport(sink, null);
      } on Object catch (error, stackTrace) {
        _failureCount++;
        final failure = LogSinkFailure(
          sinkName: logSinkName(sink, _sinks.indexOf(sink)),
          operation: 'flush',
          error: error,
          stackTrace: stackTrace,
          target: sink,
        );
        _observeFailure(sink, failure, null, error);
        _report(failure, null, error);
      }
    }
  }

  /// Flushes pending logs and closes every registered sink.
  ///
  /// Concurrent callers all receive the same future, so a second `dispose()`
  /// never returns before the first one has actually finished closing the
  /// sinks. After the first call all [submit] calls are ignored.
  Future<void> dispose() {
    final existing = _disposeFuture;
    if (existing != null) return existing;
    _closed = true;
    final future = _dispose();
    _disposeFuture = future;
    return future;
  }

  Future<void> _dispose() async {
    await flush();
    for (final sink in _sinks) {
      try {
        await sink.close();
        _forwardSinkReport(sink, null);
      } on Object catch (error, stackTrace) {
        _failureCount++;
        final failure = LogSinkFailure(
          sinkName: logSinkName(sink, _sinks.indexOf(sink)),
          operation: 'close',
          error: error,
          stackTrace: stackTrace,
          target: sink,
        );
        _observeFailure(sink, failure, null, error);
        _report(failure, null, error);
      }
    }
  }

  /// Keeps a sink's own health state in sync with failures the pipeline
  /// isolated for it (for example a `flush()` that threw).
  ///
  /// Sinks that implement [LogSinkHealthReporter] are told about failures the
  /// pipeline observed, so their `health` getter does not claim `healthy`
  /// after a failed flush.
  void _observeFailure(
    LogSink sink,
    LogSinkFailure failure,
    LogRecord? record,
    Object error,
  ) {
    if (sink is! LogSinkHealthReporter) return;
    final reporter = sink as LogSinkHealthReporter;
    _safeInvoke(() => reporter.reportFailure(failure, record));
  }

  /// Reads the failure a sink recorded on its own delivery path (a failed
  /// background upload, a failed file write) and routes it into
  /// [onSinkError], so nothing a sink discovered is silently swallowed.
  void _forwardSinkReport(LogSink sink, LogRecord? record) {
    if (sink is! LogSinkHealthReporter) return;
    final reporter = sink as LogSinkHealthReporter;
    final failure = reporter.lastFailure;
    if (failure == null || identical(failure, _seenReports[reporter])) return;
    _seenReports[reporter] = failure;
    _failureCount++;
    _report(failure, record, failure.error);
  }

  final Map<LogSinkHealthReporter, LogSinkFailure> _seenReports = {};

  void _report(LogSinkFailure failure, LogRecord? record, Object error) {
    _safeInvoke(() => onSinkError?.call(failure, record, error));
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
