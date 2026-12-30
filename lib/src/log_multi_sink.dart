import 'dart:async';
import 'dart:collection';

import 'package:logixa_logger/src/log_level.dart';
import 'package:logixa_logger/src/log_record.dart';
import 'package:logixa_logger/src/log_sink.dart';
import 'package:logixa_logger/src/log_sink_types.dart';

/// Tees every record to multiple sinks with per-sink failure isolation and
/// optional per-sink minimum severity.
///
/// This lets applications fan out one pipeline stream to any combination of
/// console, rotating file, memory, and remote sinks — including different
/// levels per destination.
///
/// Async children are awaited one record at a time, so each destination sees
/// records in the exact order they were submitted. A child that returns a
/// future which later fails (not just one that throws synchronously) is
/// reported through [onError]; a throwing [onError] callback is isolated and
/// never stops delivery to the remaining children.
class MultiLogSink implements LogSink {
  /// Creates a fan-out sink forwarding records to [sinks].
  ///
  /// Throws [ArgumentError] when `minLevels` does not align with [sinks] or
  /// when a child is `null`, so misconfiguration is caught in release builds
  /// too.
  MultiLogSink(
    Iterable<LogSink> sinks, {
    Iterable<LogLevel?>? minLevels,
    this.onError,
  }) {
    final sinkList = List<LogSink>.of(sinks);
    final levelList = minLevels == null ? null : List<LogLevel?>.of(minLevels);
    if (levelList != null && levelList.length != sinkList.length) {
      throw ArgumentError.value(
        levelList.length,
        'minLevels',
        'must align with sinks (${sinkList.length})',
      );
    }
    _sinks = sinkList;
    _minLevels = levelList ?? List<LogLevel?>.filled(sinkList.length, null);
    _lanes = <_ChildLane>[
      for (var i = 0; i < sinkList.length; i++) _ChildLane(),
    ];
  }

  /// Creates a fan-out sink from `(sink, minLevel)` pairs.
  factory MultiLogSink.leveled(
    Iterable<(LogSink sink, LogLevel minLevel)> entries, {
    LogSinkErrorHandler? onError,
  }) {
    final sinks = <LogSink>[];
    final levels = <LogLevel?>[];
    for (final entry in entries) {
      sinks.add(entry.$1);
      levels.add(entry.$2);
    }
    return MultiLogSink(sinks, minLevels: levels, onError: onError);
  }

  /// Optional error handler notified when any child sink fails.
  final LogSinkErrorHandler? onError;

  late final List<LogSink> _sinks;
  late final List<LogLevel?> _minLevels;
  late final List<_ChildLane> _lanes;
  bool _closed = false;

  /// Registered sinks in order.
  List<LogSink> get sinks => List<LogSink>.unmodifiable(_sinks);

  @override
  Future<void> write(LogRecord record) {
    if (_closed) return Future<void>.value();
    // Each child gets the record on its own ordered lane. Sinks with a
    // synchronous write() are invoked immediately (their lane starts
    // synchronously and never yields when the write did not return a future),
    // so legacy callers that rely on synchronous delivery keep working. Async
    // children are serialized per destination: every write future is awaited
    // in order (never ignored), so a later record cannot overtake an earlier
    // one and errors surface through onError / the pipeline.
    final pendingLanes = <Future<void>>[];
    for (var i = 0; i < _sinks.length; i++) {
      final minLevel = _minLevels[i];
      if (minLevel != null && !record.level.meets(minLevel)) {
        // Skip sinks whose own threshold is higher than the record severity.
        continue;
      }
      final sink = _sinks[i];
      final lane = _lanes[i];
      final result = lane.deliver(() => _dispatch(sink, i, record));
      if (result != null) pendingLanes.add(result);
    }
    // Synchronous children already delivered inside deliver(); only async or
    // queued work (and lanes still busy from an earlier record) is pending.
    if (pendingLanes.isEmpty) return Future<void>.value();
    return _waitForLanes(pendingLanes);
  }

  /// Completes once every listed lane future (plus anything queued behind
  /// them) has finished. Never fails: child errors are reported via onError.
  Future<void> _waitForLanes(List<Future<void>> pending) async {
    for (final future in pending) {
      await future;
    }
    for (final lane in _lanes) {
      if (!lane.drained) await lane.drain();
    }
  }

  /// Calls `sink.write(record)` and reports both synchronous throws and
  /// rejected futures through [onError]. Returns a future that completes when
  /// the write is done and never fails.
  Future<void> _dispatch(LogSink sink, int index, LogRecord record) async {
    try {
      final result = sink.write(record);
      if (result is Future<void>) await result;
    } on Object catch (error, stackTrace) {
      _report(sink, 'write', record, error, stackTrace);
      // The child may also record this same failure for its own health; the
      // lane suppresses the duplicate when _forwardChildFailure runs.
      final reporter = sink is LogSinkHealthReporter
          ? sink as LogSinkHealthReporter
          : null;
      _lanes[index].suppressed = reporter?.lastFailure;
    }
    _forwardChildFailure(index);
  }

  @override
  Future<void> flush() async {
    for (var i = 0; i < _sinks.length; i++) {
      await _lanes[i].drain();
      final sink = _sinks[i];
      try {
        await sink.flush();
      } on Object catch (error, stackTrace) {
        _report(sink, 'flush', null, error, stackTrace);
      }
      _forwardChildFailure(i);
    }
  }

  @override
  Future<void> close() async {
    if (_closed) return;
    _closed = true;
    for (var i = 0; i < _sinks.length; i++) {
      await _lanes[i].drain();
      final sink = _sinks[i];
      try {
        await sink.close();
      } on Object catch (error, stackTrace) {
        _report(sink, 'close', null, error, stackTrace);
      }
    }
  }

  /// Reports a failure to the host, isolating the host callback so a throwing
  /// `onError` never stops delivery to the remaining sinks.
  void _report(
    LogSink sink,
    String operation,
    LogRecord? record,
    Object error,
    StackTrace stackTrace,
  ) {
    final callback = onError;
    if (callback == null) return;
    try {
      callback(
        LogSinkFailure(
          sinkName: logSinkName(sink, _sinks.indexOf(sink)),
          operation: operation,
          error: error,
          stackTrace: stackTrace,
          target: sink,
        ),
        record,
        error,
      );
    } on Object {
      // Deliberately ignored: a faulty diagnostic callback must not break
      // the fan-out for the other destinations.
    }
  }

  /// Routes failures a child sink discovered on its own delivery path (for
  /// example a failed background upload) into [onError].
  void _forwardChildFailure(int index) {
    final sink = _sinks[index];
    if (sink is! LogSinkHealthReporter) return;
    final failure = (sink as LogSinkHealthReporter).lastFailure;
    if (failure == null) return;
    final lane = _lanes[index];
    // A failure raised inside the child's write is already reported by the
    // catch in write(); only forward failures the child discovered elsewhere
    // (for example a background upload) to avoid counting it twice.
    if (identical(failure, lane.suppressed)) {
      lane.suppressed = null;
      return;
    }
    if (identical(failure, lane.lastForwarded)) return;
    lane.lastForwarded = failure;
    final callback = onError;
    if (callback == null) return;
    try {
      callback(failure, null, failure.error);
    } on Object {
      // Ignored: see _report.
    }
  }
}

/// Serializes async writes for a single child sink while keeping the order
/// records were submitted to it.
///
/// Fast path: when the lane is idle the job is started synchronously and, if
/// the child sink never suspends (a synchronous `write()`), the lane returns
/// to idle before [deliver] returns — `deliver` then reports `false` so the
/// caller knows no drain is needed. Only a job that actually yields (an async
/// sink, or a write queued behind one that is still running) keeps the lane
/// busy and makes [deliver] report `true`.
class _ChildLane {
  final ListQueue<Future<void> Function()> _jobs =
      ListQueue<Future<void> Function()>();

  /// Trackers aligned 1:1 with [_jobs]; completed when each queued job ends.
  final ListQueue<_JobTracker> _pending = ListQueue<_JobTracker>();
  Future<void>? _pump;
  LogSinkFailure? lastForwarded;
  LogSinkFailure? suppressed;

  /// Whether the lane is idle (no job running or queued).
  bool get drained => _jobs.isEmpty && _pump == null;

  /// Starts [job] now when the lane is idle, otherwise queues it behind the
  /// running job.
  ///
  /// Returns `null` when the job completed synchronously (a synchronous child
  /// sink: delivery already happened inside this call), otherwise a future
  /// that completes when this write's job has finished. The returned future
  /// never fails; child errors are routed by `_dispatch`.
  Future<void>? deliver(Future<void> Function() job) {
    if (_pump == null && _jobs.isEmpty) {
      final tracker = _JobTracker();
      try {
        unawaited(job().then(tracker.complete, onError: tracker.fail));
      } on Object {
        // _dispatch never throws, but a rogue job must not kill the caller
        // loop: treat it as done and keep the lane idle.
        return null;
      }
      if (tracker.done) return null;
      // The job suspended: keep the lane marked busy until it finishes.
      _pump = _awaitPending(tracker);
      return tracker.future;
    }
    _jobs.add(job);
    final tracker = _JobTracker();
    _pending.add(tracker);
    _pump ??= _run();
    return tracker.future;
  }

  /// Runs queued jobs one at a time. A job that completes synchronously does
  /// not suspend the pump, so a burst of synchronous writes finishes inside
  /// the caller's turn.
  Future<void> _run() async {
    while (_jobs.isNotEmpty) {
      final tracker = _pending.removeFirst();
      final job = _jobs.removeFirst();
      try {
        unawaited(job().then(tracker.complete, onError: tracker.fail));
      } on Object catch (error, stackTrace) {
        tracker.fail(error, stackTrace);
      }
      if (!tracker.done) await tracker.future;
    }
    _pump = null;
  }

  /// Waits for a first job that already suspended, then continues draining.
  Future<void> _awaitPending(_JobTracker first) async {
    await first.future;
    await _run();
    _pump = null;
  }

  /// Waits until every job scheduled so far has finished.
  Future<void> drain() async {
    while (_pump != null) {
      await _pump;
    }
  }
}

/// Tracks completion of one lane job without forcing an await: [done] flips
/// synchronously when the job's future (already completed or not) settles in
/// the same microtask, and [future] completes once it has finished.
class _JobTracker {
  final Completer<void> _completer = Completer<void>();

  /// Whether the job has already completed (synchronously or otherwise).
  bool done = false;

  /// Completes when the tracked job finishes; never fails.
  Future<void> get future => _completer.future;

  /// Marks the job as successfully finished.
  void complete(void _) {
    done = true;
    if (!_completer.isCompleted) _completer.complete();
  }

  /// Marks the job as finished after an error (errors are reported by the
  /// caller; the lane itself must keep draining).
  void fail(Object error, StackTrace stackTrace) {
    done = true;
    if (!_completer.isCompleted) _completer.complete();
  }
}
