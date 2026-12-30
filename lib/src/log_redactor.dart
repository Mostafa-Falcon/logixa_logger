import 'package:logixa_logger/src/log_record.dart';

/// Privacy and security redactor applied before records reach any sink.
class LogRedactor {
  /// Creates a redactor with optional additional [sensitiveKeys].
  LogRedactor({Set<String>? sensitiveKeys, this.replacement = '[REDACTED]'})
    : _sensitiveKeys = {
        ...defaultSensitiveKeys,
        if (sensitiveKeys != null)
          for (final key in sensitiveKeys) _normalizeKey(key),
      };

  /// Default normalized field names redacted automatically.
  static const Set<String> defaultSensitiveKeys = {
    'password',
    'passphrase',
    'secret',
    'secretkey',
    'token',
    'accesstoken',
    'refreshtoken',
    'idtoken',
    'jwt',
    'apikey',
    'anonkey',
    'servicekey',
    'authorization',
    'cookie',
    'pin',
    'otp',
    'cvv',
    'ssn',
    'privatekey',
  };

  /// Placeholder string written in place of redacted secrets.
  final String replacement;
  final Set<String> _sensitiveKeys;

  static final RegExp _bearerPattern = RegExp(
    r'\b(Bearer|Basic)\s+[A-Za-z0-9\-._~+/]+=*',
    caseSensitive: false,
  );
  static final RegExp _jwtPattern = RegExp(
    r'\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b',
  );
  static final RegExp _inlineSecretPattern = RegExp(
    r'((?:password|passphrase|secret(?:[_ -]?key)?|token|access[_ -]?token|refresh[_ -]?token|id[_ -]?token|jwt|api[_-]?key|anon[_-]?key|service[_-]?key|authorization|cookie|pin|otp|cvv|ssn|private[_ -]?key)\s*[:=]\s*)(?:"[^"]*"|\x27[^\x27]*\x27|[^\s,;&]+)',
    caseSensitive: false,
  );
  // Hoisted out of `_normalizeKey` so key normalization does not allocate a
  // fresh `RegExp` on every field of every record (it runs on the hot path of
  // every log call).
  static final RegExp _nonAlphanumeric = RegExp('[^a-z0-9]');

  /// Returns a redacted copy of [record].
  ///
  /// Every free-form field is scrubbed: [LogRecord.message], the [LogRecord.context]
  /// values, the stringified [LogRecord.error], and the stringified
  /// [LogRecord.stackTrace] (stack frames can embed query strings or tokens in
  /// source URLs and error messages).
  LogRecord redactRecord(LogRecord record) {
    final redactedContext = _redactMap(record.context);
    final redactedError = record.error == null
        ? null
        : redactString(record.error.toString());
    final stackTrace = record.stackTrace;
    final redactedStackTrace = stackTrace == null
        ? null
        : StackTrace.fromString(redactString(stackTrace.toString()));
    return LogRecord(
      timestamp: record.timestamp,
      level: record.level,
      module: record.module,
      message: redactString(record.message),
      correlationId: record.correlationId,
      context: Map<String, Object?>.unmodifiable(redactedContext),
      error: redactedError,
      stackTrace: redactedStackTrace,
    );
  }

  /// Redacts bearer tokens, JWTs, and inline `key=value` secrets in [input].
  String redactString(String input) {
    if (input.isEmpty) return input;
    var out = input.replaceAllMapped(
      _bearerPattern,
      (m) => '${m.group(1)} $replacement',
    );
    out = out.replaceAll(_jwtPattern, replacement);
    out = out.replaceAllMapped(
      _inlineSecretPattern,
      (m) => '${m.group(1)}$replacement',
    );
    return out;
  }

  Map<String, Object?> _redactMap(Map<Object?, Object?> input) {
    if (input.isEmpty) return const <String, Object?>{};
    final output = <String, Object?>{};
    for (final entry in input.entries) {
      final key = entry.key.toString();
      if (_isSensitiveKey(key)) {
        output[key] = replacement;
      } else {
        output[key] = _redactValue(entry.value);
      }
    }
    return output;
  }

  Object? _redactValue(Object? value) {
    if (value == null || value is num || value is bool) return value;
    if (value is String) return redactString(value);
    if (value is Map) return _redactMap(value);
    if (value is Iterable) {
      return [for (final item in value) _redactValue(item)];
    }
    return redactString(value.toString());
  }

  bool _isSensitiveKey(String key) {
    final normalized = _normalizeKey(key);
    if (_sensitiveKeys.contains(normalized)) return true;
    for (final sensitive in _sensitiveKeys) {
      if (normalized.endsWith(sensitive)) {
        return true;
      }
    }
    return false;
  }

  static String _normalizeKey(String key) =>
      key.toLowerCase().replaceAll(_nonAlphanumeric, '');
}
