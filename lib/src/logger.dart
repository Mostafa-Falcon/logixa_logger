import 'dart:async';
import 'dart:collection';

import 'package:logixa_logger/src/log_level.dart';
import 'package:logixa_logger/src/log_record.dart';
import 'package:logixa_logger/src/log_redactor.dart';
import 'package:logixa_logger/src/log_sink.dart';

/// Non-blocking, bounded dispatcher routing redacted [LogRecord]s to sinks.
class LogPipeline {
  /// Creates a logging pipeline with optional [sinks], [minLevel], [redactor],
  /// and bounded [maxQueueSize].
  LogPipeline({
    List<LogSink>? sinks,
    this.minLevel = LogLevel.info,
    LogRedactor? redactor,
    this.maxQueueSize = 1024,
  }) : assert(maxQueueSize > 0, 'maxQueueSize must be positive'),
       _sinks = List<LogSink>.from(sinks ?? const <LogSink>[]),
       _redactor = redactor ?? LogRedactor();

  /// Minimum severity accepted into the pipeline.
  final LogLevel minLevel;

  /// Maximum pending records in the non-blocking dispatch queue.
  final int maxQueueSize;

  final List<LogSink> _sinks;
  final LogRedactor _redactor;
  final ListQueue<LogRecord> _queue = ListQueue<LogRecord>();

  bool _draining = false;
  bool _closed = false;
  Completer<void>? _drainCompleter;
  int _droppedCount = 0;

  /// Number of records dropped because [maxQueueSize] was exceeded.
  int get droppedCount => _droppedCount;

  /// Registers an additional [sink] at runtime.
  void addSink(LogSink sink) {
    if (!_closed) _sinks.add(sink);
  }

  /// Creates a module-scoped [LogixaLogger] attached to this pipeline.
  LogixaLogger module(String name, {String? correlationId}) =>
      LogixaLogger._(this, moduleName: name, correlationId: correlationId);

  /// Enqueues [record] without blocking the caller; returns immediately.
  void submit(LogRecord record) {
    if (_closed || !record.level.meets(minLevel)) return;
    final safeRecord = _redactor.redactRecord(record);
    if (_queue.length >= maxQueueSize) {
      _queue.removeFirst();
      _droppedCount++;
    }
    _queue.addLast(safeRecord);
    if (!_draining) {
      _draining = true;
      _drainCompleter = Completer<void>();
      scheduleMicrotask(_drain);
    }
  }

  Future<void> _drain() async {
    try {
      while (_queue.isNotEmpty) {
        final record = _queue.removeFirst();
        for (final sink in _sinks) {
          try {
            await sink.write(record);
          } on Object {
            // A failing sink must never crash application execution.
          }
        }
      }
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
      } on Object {
        // Ignore individual sink flush failures during shutdown.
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
      } on Object {
        // Ignore individual sink close errors.
      }
    }
  }
}

/// Module-scoped structured logger backed by a shared [LogPipeline].
class LogixaLogger {
  const LogixaLogger._(
    this._pipeline, {
    required this.moduleName,
    this.correlationId,
  });

  final LogPipeline _pipeline;

  /// Logical module or subsystem identifier included in every emitted record.
  final String moduleName;

  /// Optional correlation ID bound to this logger instance.
  final String? correlationId;

  /// Returns a derived logger bound to [correlationId].
  LogixaLogger withCorrelation(String correlationId) => LogixaLogger._(
    _pipeline,
    moduleName: moduleName,
    correlationId: correlationId,
  );

  /// Emits a structured log at [level].
  void log(
    LogLevel level,
    String message, {
    String? correlationId,
    Map<String, Object?> context = const <String, Object?>{},
    Object? error,
    StackTrace? stackTrace,
  }) {
    _pipeline.submit(
      LogRecord(
        timestamp: DateTime.now().toUtc(),
        level: level,
        module: moduleName,
        message: message,
        correlationId: correlationId ?? this.correlationId,
        context: context,
        error: error,
        stackTrace: stackTrace,
      ),
    );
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
}
