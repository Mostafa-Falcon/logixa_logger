import 'package:logixa_logger/src/log_level.dart';
import 'package:logixa_logger/src/log_record.dart';
import 'package:logixa_logger/src/logger.dart';

/// Adapts structured Logixa ecosystem events to a module-scoped
/// [LogixaLogger] without creating a dependency from those libraries to
/// `logixa_logger`.
///
/// Usage in a host application:
///
/// ```dart
/// final logger = LogPipeline(sinks: [ConsoleLogSink()]).module('sync');
/// final telemetry = LxTelemetryBridge(logger);
/// SyncTelemetry.onEvent = telemetry.record;
/// LxMathTelemetry.onEvent = telemetry.record;
/// ```
class LxTelemetryBridge {
  /// Creates a bridge writing into [logger].
  LxTelemetryBridge(this.logger, {this.minLevel = LogLevel.info});

  /// Destination module logger.
  final LogixaLogger logger;

  /// Records below this severity are ignored before any string formatting.
  final LogLevel minLevel;

  /// Forwards a pre-built [LogRecord], short-circuiting on [minLevel].
  void record(LogRecord record) {
    if (!record.level.meets(minLevel)) return;
    logger.log(
      record.level,
      record.message,
      correlationId: record.correlationId,
      context: record.context,
      error: record.error,
      stackTrace: record.stackTrace,
    );
  }

  /// Forwards a structured ecosystem event.
  ///
  /// [event] is the event name (for example `LxDBSync.syncFailed`), [level]
  /// the severity to record at, and [context] the structured payload produced
  /// by the emitting library's `toStructuredMap()`.
  void emit(
    String event, {
    LogLevel level = LogLevel.info,
    Map<String, Object?> context = const <String, Object?>{},
    Object? error,
    StackTrace? stackTrace,
    String? correlationId,
  }) {
    if (!level.meets(minLevel)) return;
    logger.log(
      level,
      event,
      correlationId: correlationId,
      context: context,
      error: error,
      stackTrace: stackTrace,
    );
  }
}
