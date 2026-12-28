import 'package:logixa_logger/src/log_record.dart';
import 'package:logixa_logger/src/log_sink.dart';

/// Function invoked when a sink fails to write, flush, or close.
typedef LogSinkErrorHandler = void Function(
  LogSinkFailure failure,
  LogRecord? record,
  Object error,
);

/// Describes a failure raised by a [LogSink] while the pipeline isolated it.
class LogSinkFailure {
  /// Creates a sink failure description.
  const LogSinkFailure({
    required this.sinkName,
    required this.operation,
    required this.error,
    this.stackTrace,
  });

  /// Human-readable sink identifier (its `name` when it exposes one).
  final String sinkName;

  /// Operation that failed: `write`, `flush`, or `close`.
  final String operation;

  /// Error thrown by the sink.
  final Object error;

  /// Stack trace captured when the failure occurred, when available.
  final StackTrace? stackTrace;

  @override
  String toString() => 'LogSinkFailure($sinkName.$operation: $error)';
}

/// Mixin supplying a no-op [flush] for sinks that write synchronously.
mixin SyncLogSink implements LogSink {
  @override
  Future<void> flush() async {}
}

/// Decoration mixin letting a sink expose [name] for diagnostics.
mixin NamedLogSink implements LogSink {
  /// Stable identifier reported in failure diagnostics.
  String get name;
}
