import 'dart:io';

import 'package:logixa_logger/logixa_logger.dart';
import 'package:test/test.dart';

void main() {
  group('LogRedactor', () {
    test(
      'redacts sensitive map keys, nested values, JWTs, and Bearer tokens',
      () async {
        final memory = MemoryLogSink();
        final pipeline = LogPipeline(minLevel: LogLevel.trace, sinks: [memory]);
        addTearDown(pipeline.dispose);

        pipeline
            .module('auth', correlationId: 'req-42')
            .warn(
              'Login with Bearer eyJhbGciOiJIUzI1NiJ9.payload123.sig123456',
              context: const {
                'username': 'mostafa',
                'password': 'super-secret-password',
                'nested': {'userToken': 'tok-999', 'role': 'owner'},
                'notes': 'api_key=abc12345',
              },
              error:
                  'Auth failed for jwt=eyJhbGciOiJIUzI1NiJ9.aaaaaaaa.bbbbbbbb',
            );

        await pipeline.flush();
        expect(memory.records, hasLength(1));
        final rec = memory.records.single;
        expect(rec.correlationId, 'req-42');
        expect(rec.message, isNot(contains('eyJ')));
        expect(rec.message, contains('Bearer [REDACTED]'));
        expect(rec.context['username'], 'mostafa');
        expect(rec.context['password'], '[REDACTED]');
        final nested = rec.context['nested']! as Map<String, Object?>;
        expect(nested['userToken'], '[REDACTED]');
        expect(nested['role'], 'owner');
        expect(rec.context['notes'], 'api_key=[REDACTED]');
        expect(rec.error.toString(), isNot(contains('eyJ')));
      },
    );

    test('redacts quoted multi-word secrets and query-delimited secrets completely', () {
      final redactor = LogRedactor();
      final out = redactor.redactString(
        'password="my secret value" & token=\'tok with space\' & passphrase=alpha&ok=1',
      );
      expect(out, isNot(contains('my secret')));
      expect(out, isNot(contains('tok with space')));
      expect(out, isNot(contains('alpha')));
      expect(out, contains('password=[REDACTED]'));
      expect(out, contains('token=[REDACTED]'));
      expect(out, contains('passphrase=[REDACTED]'));
      expect(out, contains('ok=1'));
    });

    test('redacts every default sensitive key in free-form messages', () {
      final redactor = LogRedactor();
      final input = [
        'cookie=session_secret_123',
        'otp=123456',
        'private_key=some_private_value',
        'pin=1234',
        'cvv=987',
        'Authorization: "Bearer abc.def.ghi"',
        'Set-Cookie: sessionid=abc123; Path=/; HttpOnly',
        'https://example.test?token=tok_query_1&otp=654321&ok=yes',
      ].join(' | ');

      final out = redactor.redactString(input);
      for (final secret in [
        'session_secret_123',
        '123456',
        'some_private_value',
        '1234',
        '987',
        'abc.def.ghi',
        'sessionid=abc123',
        'tok_query_1',
        '654321',
      ]) {
        expect(out, isNot(contains(secret)), reason: secret);
      }
      expect(out, contains('ok=yes'));
    });
  });

  group('LogPipeline & Sinks', () {
    test('respects minLevel, bounded queue, and sink isolation', () async {
      final lines = <String>[];
      final memory = MemoryLogSink(capacity: 2);
      final pipeline = LogPipeline(
        maxQueueSize: 2,
        sinks: [
          _FailingSink(),
          ConsoleLogSink(writer: lines.add),
          memory,
        ],
      );
      addTearDown(pipeline.dispose);

      pipeline.module('sync_engine')
        ..debug('ignored')
        ..info('first')
        ..warn('second')
        ..error('third');

      await pipeline.flush();
      expect(pipeline.droppedCount, 1);
      expect(memory.records.map((r) => r.message).toList(), [
        'second',
        'third',
      ]);
      expect(lines, hasLength(2));
    });

    test(
      'RotatingFileLogSink rotates files once maxFileSizeBytes is exceeded',
      () async {
        final dir = await Directory.systemTemp.createTemp('logixa_rot_');
        addTearDown(() => dir.delete(recursive: true));
        final path = '${dir.path}${Platform.pathSeparator}app.log';
        final sink = RotatingFileLogSink(
          path,
          maxFileSizeBytes: 80,
          jsonFormat: false,
        );
        final pipeline = LogPipeline(sinks: [sink]);
        final log = pipeline.module('worker');

        for (var i = 0; i < 6; i++) {
          log.info(
            'Entry number $i with enough text to rotate log file cleanly',
          );
          await pipeline.flush();
        }
        await pipeline.dispose();

        expect(File(path).existsSync(), isTrue);
        expect(File('$path.1').existsSync(), isTrue);
      },
    );

    test('BatchRemoteLogSink buffers on failure and flushes in batches on recovery', () async {
      var fail = true;
      final sentBatches = <List<String>>[];
      final sink = BatchRemoteLogSink(
        batchSize: 2,
        maxBufferSize: 10,
        flushInterval: Duration.zero,
        uploader: (batch) async {
          if (fail) throw Exception('offline');
          sentBatches.add(batch.map((r) => r.message).toList());
        },
      );
      final pipeline = LogPipeline(sinks: [sink]);
      addTearDown(pipeline.dispose);
      pipeline.module('telemetry')
        ..info('m1')
        ..info('m2')
        ..info('m3');
      await pipeline.flush();
      expect(sink.bufferedCount, 3);
      expect(sentBatches, isEmpty);

      fail = false;
      await pipeline.flush();
      expect(sink.bufferedCount, 0);
      expect(sentBatches, [
        ['m1', 'm2'],
        ['m3'],
      ]);
    });
  });
}

class _FailingSink implements LogSink {
  @override
  void write(LogRecord record) => throw StateError('sink boom');

  @override
  Future<void> flush() async {}

  @override
  Future<void> close() async {}
}
