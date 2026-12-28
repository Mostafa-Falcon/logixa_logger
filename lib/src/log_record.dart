import 'dart:convert';

import 'package:logixa_logger/src/log_level.dart';
import 'package:meta/meta.dart';

/// Immutable structured log entry emitted across the Logixa ecosystem.
@immutable
class LogRecord {
  /// Creates an immutable structured log record.
  const LogRecord({
    required this.timestamp,
    required this.level,
    required this.module,
    required this.message,
    this.correlationId,
    this.context = const <String, Object?>{},
    this.error,
    this.stackTrace,
  });

  /// UTC timestamp when the record was created.
  final DateTime timestamp;

  /// Severity level of the entry.
  final LogLevel level;

  /// Logical module or subsystem name (for example `'sync_engine'`).
  final String module;

  /// Human-readable log message (redacted before sink delivery).
  final String message;

  /// Optional correlation/request/pass identifier tracing related logs.
  final String? correlationId;

  /// Structured key-value metadata attached to this entry.
  final Map<String, Object?> context;

  /// Optional error string or object summary.
  final Object? error;

  /// Optional stack trace captured for failures.
  final StackTrace? stackTrace;

  /// Converts this record to a JSON-serializable map.
  Map<String, Object?> toJson() => {
    'timestamp': timestamp.toUtc().toIso8601String(),
    'level': level.label,
    'module': module,
    'message': message,
    if (correlationId != null) 'correlationId': correlationId,
    if (context.isNotEmpty) 'context': context,
    if (error != null) 'error': error.toString(),
    if (stackTrace != null) 'stackTrace': stackTrace.toString(),
  };

  /// Serializes this record as a single JSON line.
  String toJsonLine() => jsonEncode(toJson());

  /// Formats this record as a compact single-line human-readable string.
  String formatLine() {
    final buffer = StringBuffer()
      ..write(timestamp.toUtc().toIso8601String())
      ..write(' [')
      ..write(level.label)
      ..write('] ')
      ..write(module);
    if (correlationId != null && correlationId!.isNotEmpty) {
      buffer
        ..write(' (')
        ..write(correlationId)
        ..write(')');
    }
    buffer
      ..write(': ')
      ..write(message);
    if (context.isNotEmpty) {
      buffer
        ..write(' ')
        ..write(jsonEncode(context));
    }
    if (error != null) {
      buffer
        ..write(' | error=')
        ..write(error);
    }
    return buffer.toString();
  }
}
