import assert from 'node:assert/strict';
import { binary, checkPin, js, json, reference, trace } from './reference.mjs';
checkPin();
const native = binary('scenario');
const readback = binary('readback');
const modes = ['full', 'summary', 'off'];
const { flowChart, FlowChartExecutor } = js;
function evidence(b) {
  return json({
    runtimeStageId: b.runtimeStageId,
    trace: b.trace,
    overwrite: b.overwrite ?? {},
    updates: b.updates ?? {},
  });
}
let count = 0;
for (const reads of modes)
  for (const writes of modes)
    for (const encoding of ['full', 'delta'])
      for (const prefix of [true, false])
        for (const nested_reads of [true, false]) {
          const capture = {
            reads,
            writes,
            nested_reads,
            sources: 0,
            evaluations: false,
            handoffs: false,
          };
          const request = { kind: 'profile', capture, prefix, encoding };
          const r = native(request);
          const chart = flowChart(
            'seed',
            (s) => {
              s.x = { inner: [{ n: 1 }] };
              s.list = [1];
            },
            'seed'
          )
            .addFunction(
              'use',
              (s) => {
                s.y = s.x.inner[0].n;
                s.list = [1, 2];
              },
              'use'
            )
            .build();
          const sink = reference('foottrace/write').memorySink();
          const executor = new FlowChartExecutor(chart, {
            sink,
            readTracking: reads,
            writeTracking: writes,
            commitValues: encoding,
            writeProvenance: prefix ? 'reads-prefix' : 'off',
            nestedReadTracking: nested_reads,
          });
          await executor.run({});
          const snapshot = executor.getSnapshot();
          assert.deepEqual(r.run.state, json(snapshot.sharedState));
          assert.deepEqual(
            r.run.record.commitLog.map(evidence),
            snapshot.commitLog.map(evidence),
            JSON.stringify(request)
          );
          assert.deepEqual(
            r.prefixes.slice(1),
            snapshot.commitLog.map((_, i) => json(trace.stateAt(snapshot, i).state))
          );
          for (const [mode, kind] of [
            [reads, 'read'],
            [writes, 'write'],
          ]) {
            const e = r.events.filter((x) => x.kind === kind);
            assert.equal(e.length === 0, mode === 'off');
            if (mode === 'summary') assert.ok(e.every((x) => x.data.observation.type));
          }
          const loaded = readback(sink.entries);
          assert.equal(loaded.complete, true);
          assert.deepEqual(loaded.logs[0].prefixes, r.prefixes);
          assert.deepEqual(loaded.logs[0].address, sink.entries[0].address);
          assert.deepEqual(loaded.logs[0].meta, sink.entries[0].meta);
          count++;
        }
console.log('PASS', count, 'capture profiles with both engines');
