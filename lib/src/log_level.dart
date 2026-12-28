/// Severity levels for structured log records.
enum LogLevel implements Comparable<LogLevel> {
  /// Fine-grained diagnostic tracing.
  trace(0, 'TRACE'),

  /// Developer debugging information.
  debug(1, 'DEBUG'),

  /// Normal operational lifecycle events.
  info(2, 'INFO'),

  /// Unexpected or degraded condition that is recoverable.
  warn(3, 'WARN'),

  /// Operation failure requiring attention.
  error(4, 'ERROR'),

  /// Severe unrecoverable failure.
  fatal(5, 'FATAL');

  const LogLevel(this.severity, this.label);

  /// Numeric ordering weight (`0` for trace through `5` for fatal).
  final int severity;

  /// Uppercase short tag used in formatted logs.
  final String label;

  /// Whether this level meets or exceeds [minimum].
  bool meets(LogLevel minimum) => severity >= minimum.severity;

  @override
  int compareTo(LogLevel other) => severity.compareTo(other.severity);
}
