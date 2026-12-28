import 'dart:io';

import 'package:logixa_logger/src/log_record.dart';
import 'package:logixa_logger/src/log_sink.dart';

/// Size-based rotating file [LogSink] for native Dart/Flutter platforms.
///
/// Writes JSON lines (or formatted text) and rotates files (`path`, `path.1`,
/// ..., `path.<maxFiles - 1>`) once [maxFileSizeBytes] is reached.
class RotatingFileLogSink implements LogSink {
  /// Creates a rotating file sink writing to [filePath].
  RotatingFileLogSink(
    this.filePath, {
    this.maxFileSizeBytes = 1024 * 1024,
    this.maxFiles = 3,
    this.jsonFormat = true,
  }) : assert(maxFileSizeBytes > 0, 'maxFileSizeBytes must be positive'),
       assert(maxFiles >= 1, 'maxFiles must be >= 1');

  /// Primary active log file path.
  final String filePath;

  /// Maximum file size in bytes before rotation occurs.
  final int maxFileSizeBytes;

  /// Total number of rotated archives retained (including the primary file).
  final int maxFiles;

  /// Whether to write JSON lines (`true`) or compact formatted text (`false`).
  final bool jsonFormat;

  final List<String> _pending = [];
  Future<void> _serial = Future<void>.value();
  bool _closed = false;

  @override
  void write(LogRecord record) {
    if (_closed) return;
    _pending.add(jsonFormat ? record.toJsonLine() : record.formatLine());
    _serial = _serial.then((_) => _flushBuffer());
  }

  @override
  Future<void> flush() => _serial = _serial.then((_) => _flushBuffer());

  @override
  Future<void> close() async {
    _closed = true;
    await flush();
  }

  Future<void> _flushBuffer() async {
    if (_pending.isEmpty) return;
    final lines = List<String>.from(_pending);
    _pending.clear();

    final file = File(filePath);
    file.parent.createSync(recursive: true);
    if (file.existsSync()) {
      final len = file.lengthSync();
      if (len >= maxFileSizeBytes) {
        _rotate();
      }
    }
    final payload = '${lines.join('\n')}\n';
    await file.writeAsString(payload, mode: FileMode.append, flush: true);
  }

  void _rotate() {
    for (var i = maxFiles - 1; i >= 1; i--) {
      final src = i == 1 ? File(filePath) : File('$filePath.${i - 1}');
      final dst = File('$filePath.$i');
      if (src.existsSync()) {
        if (dst.existsSync()) {
          dst.deleteSync();
        }
        src.renameSync(dst.path);
      }
    }
    if (maxFiles == 1) {
      final primary = File(filePath);
      if (primary.existsSync()) {
        primary.deleteSync();
      }
    }
  }
}
