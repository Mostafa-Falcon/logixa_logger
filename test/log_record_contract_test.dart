// Contract tests for the structured log record wire format.
//
// `LogRecord.toJson()` is consumed by `BatchRemoteLogSink`, dashboards, and
// log processors outside this repository. These tests pin its shape so a
// rename or type change fails the build instead of silently breaking
// downstream consumers.
import 'dart:convert';

import 'package:logixa_logger/logixa_logger.dart';
import 'package:test/test.dart';

void main() {
  group('LogRecord JSON contract', () {
    final record = LogRecord(
      timestamp: DateTime.utc(2026, 1, 2, 3, 4, 5),
      level: LogLevel.warn,
      module: 'sync',
      message: 'retry scheduled',
      correlationId: 'req-42',
      context: const <String, Object?>{'table': 'notes', 'attempt': 2},
      error: StateError('boom'),
      stackTrace: StackTrace.current,
    );

    test('emits the documented field set', () {
      final json = record.toJson();

      expect(
        json.keys.toSet(),
        equals(<String>{
          'timestamp',
          'level',
          'module',
          'message',
          'correlationId',
          'context',
          'error',
          'stackTrace',
        }),
      );
    });

    test('timestamp is ISO-8601 in UTC', () {
      expect(record.toJson()['timestamp'], '2026-01-02T03:04:05.000Z');
    });

    test('level is the uppercase label', () {
      expect(record.toJson()['level'], 'WARN');
    });

    test('optional fields are omitted when unset', () {
      final minimal = LogRecord(
        // Full DateTime.utc constructor so no argument hits its default.
        timestamp: DateTime.utc(2026, 1, 1, 0, 0, 0, 0, 1),
        level: LogLevel.error,
        module: 'app',
        message: 'started',
      );
      expect(
        minimal.toJson().keys.toSet(),
        equals(<String>{'timestamp', 'level', 'module', 'message'}),
      );
    });

    test('toJsonLine is a single JSON object line', () {
      final line = record.toJsonLine();
      expect(line.contains('\n'), isFalse);
      final decoded = jsonDecode(line) as Map<String, Object?>;
      expect(decoded['module'], 'sync');
      expect(decoded['level'], 'WARN');
    });

    test('context values keep their JSON types', () {
      final json = record.toJson();
      final context = json['context']! as Map<String, Object?>;
      expect(context['table'], 'notes');
      expect(context['attempt'], 2);
    });
  });

  group('LogPipelineStats contract', () {
    test('toString exposes every counter in a stable order', () {
      const stats = LogPipelineStats(
        accepted: 4,
        dropped: 1,
        failures: 2,
        sinkCount: 3,
        queued: 0,
      );
      expect(
        stats.toString(),
        'LogPipelineStats(accepted: 4, dropped: 1, failures: 2, sinks: 3, '
        'queued: 0)',
      );
    });
  });
}
