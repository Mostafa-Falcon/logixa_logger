import 'package:logixa_logger/src/log_record.dart';

/// Structured serialization format for log records.
enum LogFormatter {
  /// Compact single-line human-readable text.
  compact,

  /// Single-line JSON object.
  json,
}

/// Configurable formatter turning a [LogRecord] into sink-ready text.
class LogRecordFormatter {
  /// Creates a formatter rendering records as [format].
  const LogRecordFormatter({
    this.format = LogFormatter.compact,
    this.includeLevel = true,
    this.includeModule = true,
    this.includeTimestamp = true,
    this.includeContext = true,
    this.timeFormat = _isoUtc,
  });

  /// Target output format.
  final LogFormatter format;

  /// Whether to include the severity tag.
  final bool includeLevel;

  /// Whether to include the module name.
  final bool includeModule;

  /// Whether to include an ISO-8601 timestamp prefix.
  final bool includeTimestamp;

  /// Whether to include the structured context map.
  final bool includeContext;

  /// Formatter applied to the record timestamp (defaults to ISO-8601 UTC).
  final String Function(DateTime timestamp) timeFormat;

  static String _isoUtc(DateTime value) => value.toUtc().toIso8601String();

  /// Renders [record] into a single sink line.
  String formatRecord(LogRecord record) {
    if (format == LogFormatter.json) {
      return record.toJsonLine();
    }
    final buffer = StringBuffer();
    if (includeTimestamp) {
      buffer
        ..write(timeFormat(record.timestamp))
        ..write(' ');
    }
    if (includeLevel) {
      buffer
        ..write('[')
        ..write(record.level.label)
        ..write('] ');
    }
    if (includeModule) {
      buffer
        ..write(record.module)
        ..write(' ');
    }
    if (record.correlationId != null && record.correlationId!.isNotEmpty) {
      buffer
        ..write('(')
        ..write(record.correlationId)
        ..write(') ');
    }
    buffer
      ..write(': ')
      ..write(record.message);
    if (includeContext && record.context.isNotEmpty) {
      buffer
        ..write(' ')
        ..write(record.context);
    }
    if (record.error != null) {
      buffer
        ..write(' | error=')
        ..write(record.error);
    }
    return buffer.toString();
  }
}
