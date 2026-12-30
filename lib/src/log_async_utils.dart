import 'dart:async';

/// Bounds a future while still allowing the delegate to finish in the
/// background.
///
/// [TimeoutException] is thrown when [timeout] elapses first. A `null` or
/// non-positive [timeout] means "wait forever" and returns [future] as-is.
Future<T> awaitWithTimeout<T>(Future<T> future, Duration? timeout) {
  if (timeout == null || timeout <= Duration.zero) return future;
  return future.timeout(
    timeout,
    onTimeout: () => throw TimeoutException(
      'Operation timed out after ${timeout.inMilliseconds}ms',
      timeout,
    ),
  );
}

/// Returns a future that completes with `null` when [future] fails or times
/// out, and never propagates an error.
Future<void> settleQuietly(Future<void> future, Duration? timeout) async {
  try {
    await awaitWithTimeout(future, timeout);
  } on Object {
    // Deliberately ignored: the caller has already recorded the failure or is
    // intentionally not waiting for completion.
  }
}

/// Delays execution until [delay] elapses; a non-positive delay yields a
/// microtask instead of a timer.
Future<void> delayFor(Duration delay) {
  if (delay <= Duration.zero) return Future<void>.value();
  return Future<void>.delayed(delay);
}
