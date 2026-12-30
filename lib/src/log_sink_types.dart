import 'package:logixa_logger/src/log_record.dart';
import 'package:logixa_logger/src/log_sink.dart';

/// Function invoked when a sink fails to write, flush, or close.
typedef LogSinkErrorHandler = void Function(
  LogSinkFailure failure,
  LogRecord? record,
  Object error,
);

/// Operational health of a sink, as observed by its delivery attempts.
///
/// Sinks that buffer records (remote batches, async file writers) expose their
/// health through [LogSinkHealthReporter] so a host application can surface
/// degraded delivery without inspecting internal counters.
enum LogSinkHealth {
  /// The last delivery attempt succeeded (or no attempt finished yet).
  healthy,

  /// A recent delivery failed; records are still being retained for retry.
  degraded,

  /// Delivery is failing and retrying without success.
  failed,
}

/// Implemented by sinks that observe their own delivery failures.
///
/// The pipeline and `MultiLogSink` detect this interface and invoke
/// [reportFailure] for failures discovered *inside* a sink (for example a
/// background upload that failed long after `write()` returned). This is what
/// makes errors that would otherwise be swallowed by a buffering sink visible
/// to the host's `onSinkError` callback.
abstract interface class LogSinkHealthReporter {
  /// Optional inline diagnostic callback for hosts that use this sink
  /// directly (without a pipeline).
  ///
  /// When the sink is attached to a pipeline, failures reach the pipeline's
  /// `onSinkError` callback instead. Installing both is fine: the callback
  /// receives each failure that reaches the sink's own reporting path.
  ///
  /// Optional: sinks that do not expose an inline callback simply omit it.
  LogSinkErrorHandler? get onUploadError => null;

  /// Reports a failure discovered by this sink's own delivery path.
  ///
  /// Implementations must never throw from this method. Sinks call it when
  /// delivery fails outside the `write()`/`flush()` contract, for example a
  /// background upload. It also updates the sink's health state.
  void reportFailure(LogSinkFailure failure, [LogRecord? record]);

  /// The most recent failure this sink reported or observed, if any.
  ///
  /// The pipeline compares this getter to detect new failures a sink
  /// discovered on its own and forwards them to `onSinkError`.
  LogSinkFailure? get lastFailure;

  /// Current health of the sink.
  LogSinkHealth get health;
}

/// Describes a failure raised by a [LogSink] while the pipeline isolated it.
class LogSinkFailure {
  /// Creates a sink failure description.
  const LogSinkFailure({
    required this.sinkName,
    required this.operation,
    required this.error,
    this.stackTrace,
    this.target,
  });

  /// Human-readable sink identifier (its `name` when it exposes one).
  final String sinkName;

  /// Operation that failed: `write`, `flush`, `close`, `upload`, or `drain`.
  ///
  /// `write`, `flush`, and `close` are the pipeline contract operations;
  /// `upload` and `drain` are reported by sinks that deliver asynchronously
  /// in the background.
  final String operation;

  /// Error thrown by the sink.
  final Object error;

  /// Stack trace captured when the failure occurred, when available.
  final StackTrace? stackTrace;

  /// The sink instance that failed.
  ///
  /// Populated by the pipeline and `MultiLogSink` for failures that occurred
  /// during a pipeline operation. Nested fan-out sinks receive the failing
  /// child in this field, so the host can tell *which* destination broke even
  /// when several children share a runtime type.
  final LogSink? target;

  @override
  String toString() => 'LogSinkFailure($sinkName.$operation: $error)';
}

/// Resolves the human-readable name of a sink for diagnostics.
///
/// Prefers [NamedLogSink.name], and falls back to `sink-<n>` for the n-th
/// registration of a sink that exposes no name.
String logSinkName(LogSink sink, int ordinal) {
  if (sink is NamedLogSink && sink.name.isNotEmpty) return sink.name;
  return '${sink.runtimeType}-$ordinal';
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
