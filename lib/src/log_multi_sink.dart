import 'dart:async';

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
class MultiLogSink implements LogSink {
  /// Creates a fan-out sink forwarding records to [sinks].
  MultiLogSink(
    Iterable<LogSink> sinks, {
    Iterable<LogLevel>? minLevels,
    this.onError,
  }) : assert(
         minLevels == null || minLevels.length == sinks.length,
         'minLevels must align with sinks',
       ),
       _sinks = List<LogSink>.of(sinks),
       _minLevels = minLevels == null
           ? List<LogLevel?>.filled(sinks.length, null, growable: true)
           : List<LogLevel?>.of(minLevels);

  /// Creates a fan-out sink from `(sink, minLevel)` pairs.
  factory MultiLogSink.leveled(
    Iterable<(LogSink sink, LogLevel minLevel)> entries, {
    LogSinkErrorHandler? onError,
  }) {
    final sinks = <LogSink>[];
    final levels = <LogLevel>[];
    for (final entry in entries) {
      sinks.add(entry.$1);
      levels.add(entry.$2);
    }
    return MultiLogSink(sinks, minLevels: levels, onError: onError);
  }

  /// Optional error handler notified when any child sink fails.
  final LogSinkErrorHandler? onError;

  final List<LogSink> _sinks;
  final List<LogLevel?> _minLevels;
  bool _closed = false;

  /// Registered sinks in order.
  List<LogSink> get sinks => List<LogSink>.unmodifiable(_sinks);

  @override
  void write(LogRecord record) {
    if (_closed) return;
    for (var i = 0; i < _sinks.length; i++) {
      final minLevel = _minLevels[i];
      if (minLevel != null && !record.level.meets(minLevel)) {
        // Skip sinks whose own threshold is higher than the record severity.
        continue;
      }
      try {
        _ignoreResult(_sinks[i].write(record));
      } on Object catch (error, stackTrace) {
        _report(_sinks[i], 'write', record, error, stackTrace);
      }
    }
  }

  @override
  Future<void> flush() async {
    for (final sink in _sinks) {
      try {
        await sink.flush();
      } on Object catch (error, stackTrace) {
        _report(sink, 'flush', null, error, stackTrace);
      }
    }
  }

  @override
  Future<void> close() async {
    _closed = true;
    for (final sink in _sinks) {
      try {
        await sink.close();
      } on Object catch (error, stackTrace) {
        _report(sink, 'close', null, error, stackTrace);
      }
    }
  }

  void _report(
    LogSink sink,
    String operation,
    LogRecord? record,
    Object error,
    StackTrace stackTrace,
  ) {
    onError?.call(
      LogSinkFailure(
        sinkName: sink is NamedLogSink
            ? sink.name
            : sink.runtimeType.toString(),
        operation: operation,
        error: error,
        stackTrace: stackTrace,
      ),
      record,
      error,
    );
  }

  /// Swallows synchronous results and prevents unhandled async errors from
  /// `write` implementations that return futures.
  static void _ignoreResult(FutureOr<void> result) {
    if (result is Future<void>) {
      result.ignore();
    }
  }
}
