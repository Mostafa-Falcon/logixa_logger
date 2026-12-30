import 'package:logixa_logger/src/log_record.dart';
import 'package:logixa_logger/src/log_sink.dart';
import 'package:logixa_logger/src/log_sink_types.dart';

/// Web stub for [RotatingFileLogSink] when `dart:io` is unavailable.
///
/// Browsers have no local filesystem, so constructing this sink on web throws
/// [UnsupportedError] immediately. It used to silently accept and drop every
/// record, which made file logging look healthy while nothing was written.
///
/// On web use `ConsoleLogSink`, `MemoryLogSink`, or `BatchRemoteLogSink`
/// instead (for example `MultiLogSink([ConsoleLogSink(), BatchRemoteLogSink(...)])`).
class RotatingFileLogSink implements LogSink, LogSinkHealthReporter {
  /// Throws [UnsupportedError] on web targets without local filesystem access.
  RotatingFileLogSink(
    this.filePath, {
    this.maxFileSizeBytes = 1024 * 1024,
    this.maxFiles = 3,
    this.jsonFormat = true,
    this.maxPendingRecords = 10000,
    this.onUploadError,
  }) {
    throw UnsupportedError(
      'RotatingFileLogSink needs dart:io and cannot write files on the web. '
      'Use ConsoleLogSink, MemoryLogSink, or BatchRemoteLogSink instead.',
    );
  }

  /// Primary active log file path.
  final String filePath;

  /// Maximum file size in bytes before rotation occurs.
  final int maxFileSizeBytes;

  /// Total number of rotated archives retained.
  final int maxFiles;

  /// Whether to write JSON lines or compact text.
  final bool jsonFormat;

  /// Maximum lines retained while writes are failing.
  final int maxPendingRecords;

  /// Optional failure callback (never invoked on web).
  @override
  final LogSinkErrorHandler? onUploadError;

  @override
  LogSinkFailure? get lastFailure => null;

  @override
  LogSinkHealth get health => LogSinkHealth.failed;

  @override
  void write(LogRecord record) {
    throw UnsupportedError('RotatingFileLogSink is not supported on the web.');
  }

  @override
  Future<void> flush() async {
    throw UnsupportedError('RotatingFileLogSink is not supported on the web.');
  }

  @override
  Future<void> close({Duration? drainTimeout}) async {}

  @override
  void reportFailure(LogSinkFailure failure, [LogRecord? record]) {}
}
