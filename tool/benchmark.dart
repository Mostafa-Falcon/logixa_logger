// Micro-benchmarks for the hot paths of logixa_logger.
//
// Run with: dart run tool/benchmark.dart
//
// ignore_for_file: avoid_print

//
// Measures:
// 1. Disabled-level emit (should short-circuit before allocation).
// 2. Enabled-level emit into a MemoryLogSink through the non-blocking pipeline.
// 3. End-to-end dispatch throughput (emit + drain).
import 'package:logixa_logger/logixa_logger.dart';

void main() async {
  const iterations = 100000;

  // 1. Filtered emit: pipeline minLevel is error, we emit info records.
  final filteredPipeline = LogPipeline(
    minLevel: LogLevel.error,
    sinks: [MemoryLogSink(capacity: 16)],
  );
  final filteredLog = filteredPipeline.module('bench');
  var sw = Stopwatch()..start();
  for (var i = 0; i < iterations; i++) {
    filteredLog.info('filtered $i');
  }
  sw.stop();
  print(
    'disabled-level emit     : ${_perOp(sw, iterations)} '
    '($iterations ops in ${sw.elapsedMilliseconds} ms)',
  );
  await filteredPipeline.dispose();

  // 2. Enabled emit (no sinks: measures record creation + queueing).
  final queueOnly = LogPipeline(
    minLevel: LogLevel.debug,
    maxQueueSize: 1 << 20,
  );
  final queueLog = queueOnly.module('bench');
  sw = Stopwatch()..start();
  for (var i = 0; i < iterations; i++) {
    queueLog.debug('queued $i', context: const {'n': 1});
  }
  sw.stop();
  print(
    'enabled emit (queue)    : ${_perOp(sw, iterations)} '
    '($iterations ops in ${sw.elapsedMilliseconds} ms)',
  );
  await queueOnly.dispose();

  // 3. End-to-end: emit + drain into a ring buffer.
  final memory = MemoryLogSink(capacity: 4096);
  final pipeline = LogPipeline(maxQueueSize: 1 << 20, sinks: [memory]);
  final log = pipeline.module('bench');
  const e2e = 20000;
  sw = Stopwatch()..start();
  for (var i = 0; i < e2e; i++) {
    log.info('end to end $i', context: const {'i': 1});
  }
  await pipeline.flush();
  sw.stop();
  print(
    'emit+drain (memory sink): ${_perOp(sw, e2e)} '
    '($e2e ops in ${sw.elapsedMilliseconds} ms)',
  );
  print('stats: ${pipeline.stats}');
  await pipeline.dispose();
}

String _perOp(Stopwatch sw, int ops) {
  final perOpUs = sw.elapsedMicroseconds / ops;
  return '${perOpUs.toStringAsFixed(2)} us/op';
}
