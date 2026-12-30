/// Retry policy for buffered sinks that deliver asynchronously.
///
/// The policy owns two responsibilities:
///
/// 1. **How many attempts to make** before reporting the batch as failed.
/// 2. **How long to wait between attempts** so a struggling destination is not
///    hammered in a tight loop.
///
/// Both the immediate retry count and the backoff window can be disabled, so
/// existing behaviour (one attempt per flush cycle) stays expressible without
/// a policy at all.
///
/// ```dart
/// const policy = LogRetryPolicy(
///   maxAttemptsPerFlush: 3,
///   baseDelay: Duration(milliseconds: 200),
///   maxDelay: Duration(seconds: 30),
/// );
/// ```
class LogRetryPolicy {
  /// Creates a retry policy.
  ///
  /// [maxAttemptsPerFlush] is the number of attempts a single `flush()` (or
  /// `close()` drain) may make before it gives up and leaves the records
  /// buffered for the next cycle. Must be at least 1.
  ///
  /// [baseDelay] is the delay before the first retry; each further retry
  /// doubles it until [maxDelay] is reached. Pass `Duration.zero` to retry
  /// immediately (useful in tests).
  ///
  /// [maxDelay] caps the exponential backoff window. It must be `>= baseDelay`.
  ///
  /// When [respectRetryAfter] is true, a `Retry-After` header found in the
  /// string form of an `uploader` error (for example `Retry-After: 5`) is
  /// honoured and takes precedence over the computed backoff.
  LogRetryPolicy({
    this.maxAttemptsPerFlush = 1,
    this.baseDelay = Duration.zero,
    this.maxDelay = const Duration(seconds: 30),
    this.respectRetryAfter = true,
  }) {
    if (maxAttemptsPerFlush < 1) {
      throw ArgumentError.value(
        maxAttemptsPerFlush,
        'maxAttemptsPerFlush',
        'must be at least 1',
      );
    }
    if (baseDelay.isNegative) {
      throw ArgumentError.value(baseDelay, 'baseDelay', 'must not be negative');
    }
    if (maxDelay.isNegative) {
      throw ArgumentError.value(maxDelay, 'maxDelay', 'must not be negative');
    }
    if (maxDelay < baseDelay) {
      throw ArgumentError.value(
        maxDelay,
        'maxDelay',
        'must be greater than or equal to baseDelay',
      );
    }
  }

  /// Maximum attempts a single flush may make before leaving records buffered.
  final int maxAttemptsPerFlush;

  /// Delay before the first retry; doubles on every subsequent retry.
  final Duration baseDelay;

  /// Upper bound for the exponential backoff window.
  final Duration maxDelay;

  /// Whether a `Retry-After` value in the error text overrides the backoff.
  final bool respectRetryAfter;

  static final RegExp _retryAfterPattern = RegExp(
    r'retry[-_ ]?after\s*[:=]\s*(\d+(?:\.\d+)?)\s*s?\b',
    caseSensitive: false,
  );

  /// Backoff before retry number [retry] (1-based) on a failing destination.
  ///
  /// Retry 1 waits [baseDelay], retry 2 waits twice that, and so on, capped at
  /// [maxDelay]. When [respectRetryAfter] is enabled and [error] describes a
  /// `Retry-After` in seconds, that value is used instead (capped at
  /// [maxDelay]).
  ///
  /// [elapsedInCycle] is how long the sink has been failing in the current
  /// retry cycle; it lets a `Retry-After` window be shared across attempts
  /// instead of restarting on every retry. Defaults to zero.
  Duration delayFor(
    int retry, {
    Object? error,
    Duration elapsedInCycle = Duration.zero,
  }) {
    if (retry < 1) {
      throw ArgumentError.value(retry, 'retry', 'must be at least 1');
    }
    if (respectRetryAfter) {
      final retryAfter = retryAfterFrom(error);
      if (retryAfter != null) {
        final remaining = retryAfter - elapsedInCycle;
        if (remaining > Duration.zero) {
          return remaining > maxDelay ? maxDelay : remaining;
        }
      }
    }
    if (baseDelay == Duration.zero) return Duration.zero;
    var delay = baseDelay;
    for (var i = 1; i < retry; i++) {
      delay *= 2;
      if (delay >= maxDelay) return maxDelay;
    }
    return delay > maxDelay ? maxDelay : delay;
  }

  /// Extracts a `Retry-After` duration, in seconds, from [error]'s text.
  ///
  /// Returns `null` when no value is found. Supports plain integers and
  /// fractions (`Retry-After: 2.5`).
  static Duration? retryAfterFrom(Object? error) {
    if (error == null) return null;
    final match = _retryAfterPattern.firstMatch(error.toString());
    if (match == null) return null;
    final seconds = double.tryParse(match.group(1)!);
    if (seconds == null || seconds.isNaN || seconds < 0) return null;
    return Duration(milliseconds: (seconds * 1000).round());
  }

  @override
  String toString() =>
      'LogRetryPolicy(maxAttemptsPerFlush: $maxAttemptsPerFlush, '
      'baseDelay: ${baseDelay.inMilliseconds}ms, '
      'maxDelay: ${maxDelay.inMilliseconds}ms, '
      'respectRetryAfter: $respectRetryAfter)';
}
