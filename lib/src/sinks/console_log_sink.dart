import 'package:logixa_logger/src/log_level.dart';
import 'package:logixa_logger/src/log_record.dart';
import 'package:logixa_logger/src/log_sink.dart';

/// Line writer callback (defaults to `print`).
typedef LogPrintWriter = void Function(String line);

/// Console [LogSink] with configurable JSON or compact text output.
class ConsoleLogSink implements LogSink {
  /// Creates a console sink.
  ConsoleLogSink({
    this.minLevel = LogLevel.trace,
    this.jsonFormat = false,
    LogPrintWriter? writer,
  }) : _writer = writer ?? _defaultPrint;

  /// Minimum severity emitted by this sink.
  final LogLevel minLevel;

  /// Whether to emit JSON lines instead of compact text.
  final bool jsonFormat;

  final LogPrintWriter _writer;
  bool _closed = false;

  static void _defaultPrint(String line) {
    // ConsoleLogSink defaults to stdout when no custom writer is injected.
    // ignore: avoid_print
    print(line);
  }

  @override
  void write(LogRecord record) {
    if (_closed || !record.level.meets(minLevel)) return;
    _writer(jsonFormat ? record.toJsonLine() : record.formatLine());
  }

  @override
  Future<void> flush() async {}

  @override
  Future<void> close() async {
    _closed = true;
  }
}
