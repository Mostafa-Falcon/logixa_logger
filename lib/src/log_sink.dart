import 'dart:async';

import 'package:logixa_logger/src/log_record.dart';

/// Destination transport receiving redacted [LogRecord] entries.
abstract interface class LogSink {
  /// Writes a single redacted [record].
  FutureOr<void> write(LogRecord record);

  /// Flushes any buffered entries to the underlying medium.
  Future<void> flush();

  /// Releases resources owned by this sink.
  Future<void> close();
}
