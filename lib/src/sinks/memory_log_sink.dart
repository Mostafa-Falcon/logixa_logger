import 'dart:collection';

import 'package:logixa_logger/src/log_record.dart';
import 'package:logixa_logger/src/log_sink.dart';

/// Bounded in-memory ring-buffer [LogSink] for diagnostics and unit tests.
class MemoryLogSink implements LogSink {
  /// Creates a ring-buffer sink retaining at most [capacity] records.
  MemoryLogSink({this.capacity = 500}) {
    if (capacity <= 0) {
      throw ArgumentError.value(capacity, 'capacity', 'must be positive');
    }
  }

  /// Maximum number of retained records; oldest entries are evicted first.
  final int capacity;

  final ListQueue<LogRecord> _records = ListQueue<LogRecord>();
  bool _closed = false;

  /// Snapshot of retained records in chronological order.
  List<LogRecord> get records => List<LogRecord>.unmodifiable(_records);

  @override
  void write(LogRecord record) {
    if (_closed) return;
    if (_records.length >= capacity) {
      _records.removeFirst();
    }
    _records.addLast(record);
  }

  /// Removes all retained records.
  void clear() => _records.clear();

  @override
  Future<void> flush() async {}

  @override
  Future<void> close() async {
    _closed = true;
  }
}
