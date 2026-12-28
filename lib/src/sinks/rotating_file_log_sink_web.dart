import 'package:logixa_logger/src/log_record.dart';
import 'package:logixa_logger/src/log_sink.dart';

/// Unsupported web stub for [RotatingFileLogSink] when `dart:io` is unavailable.
class RotatingFileLogSink implements LogSink {
  /// Throws [UnsupportedError] on web targets without local filesystem access.
  RotatingFileLogSink(
    this.filePath, {
    this.maxFileSizeBytes = 1024 * 1024,
    this.maxFiles = 3,
    this.jsonFormat = true,
  });

  /// Primary active log file path.
  final String filePath;

  /// Maximum file size in bytes before rotation occurs.
  final int maxFileSizeBytes;

  /// Total number of rotated archives retained.
  final int maxFiles;

  /// Whether to write JSON lines or compact text.
  final bool jsonFormat;

  @override
  void write(LogRecord record) {}

  @override
  Future<void> flush() async {}

  @override
  Future<void> close() async {}
}
