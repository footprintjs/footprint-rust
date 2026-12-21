import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import assert from 'node:assert/strict';
import { binary, checkPin, js, json, spec, trace } from './reference.mjs';
checkPin();
const native = binary('scenario');
const { scenarios } = JSON.parse(readFileSync(join(spec, 'behavior.json')));
const { flowChart, FlowChartExecutor } = js;
const modes = { commitValues: 'delta', writeProvenance: 'reads-prefix' };
function chart(c) {
  if (c.kind === 'arithmetic')
    return flowChart(
      'triple',
      (s) => {
        s.triple = c.input * 3;
      },
      'triple'
    )
      .addFunction(
        'add',
        (s) => {
          s.add = s.triple + 3;
        },
        'add'
      )
      .build();
  if (c.kind === 'approval')
    return flowChart(
      'seed',
      (s) => {
        s.n = c.input;
      },
      'seed'
    )
      .addPausableFunction(
        'ask',
        {
          execute(s) {
            return { pause: true, data: { n: s.n } };
          },
          resume(s, v) {
            s.answer = v;
          },
        },
        'ask'
      )
      .build();
  if (c.kind === 'mount')
    return flowChart(
      'seed',
      (s) => {
        s.items = c.input;
      },
      'seed'
    )
      .addSubFlowChartNext(
        'child',
        flowChart(
          'patch',
          (s) => {
            s.items = c.patch;
          },
          'patch'
        ).build(),
        'child',
        { outputMapper: (s) => ({ items: s.items }), arrayMerge: c.policy }
      )
      .build();
  if (c.kind === 'failure')
    return flowChart(
      'seed',
      (s) => {
        s.n = 1;
      },
      'seed'
    )
      .addListOfFunction(
        [
          {
            id: 'a',
            name: 'a',
            fn: (s) => {
              s.partial = 1;
              throw Error('intentional');
            },
          },
          {
            id: 'b',
            name: 'b',
            fn: (s) => {
              s.ok = true;
            },
          },
        ],
        c.policy === 'default' ? undefined : { failFast: c.policy === 'strict' }
      )
      .addFunction(
        'join',
        (s) => {
          s.joined = true;
        },
        'join'
      )
      .build();
  throw Error(c.kind);
}
async function reference(c) {
  let executor = new FlowChartExecutor(chart(c), c.policy === 'default' ? {} : modes);
  const old = { error: console.error, info: console.info, warn: console.warn };
  let terminal = 'complete';
  try {
    if (c.kind === 'failure') console.info = console.warn = console.error = () => {};
    await executor.run({});
    if (executor.isPaused()) {
      let p = executor.getCheckpoint();
      assert.deepEqual(p.pauseData, { n: c.input });
      if (c.resume === 'restored') {
        p = json(p);
        executor = new FlowChartExecutor(chart(c), modes);
      }
      await executor.resume(p, c.answer);
    }
  } catch (e) {
    if (c.kind !== 'failure' || !e.message.includes('intentional')) throw e;
    terminal = 'failed';
  } finally {
    Object.assign(console, old);
  }
  const snap = executor.getSnapshot();
  if (c.policy === 'default') {
    assert.equal(snap.commitValues, 'full');
    assert.equal(snap.writeProvenance, 'off');
  }
  return {
    terminal,
    state: json(snap.sharedState),
    record: json({ initialState: snap.initialState, commitLog: snap.commitLog }),
  };
}
function prefixes(r) {
  const out = [r.initialState];
  for (let i = 0; i < r.commitLog.length; i++) {
    const p = trace.stateAt(r, i);
    assert.equal(p.skipped, undefined);
    out.push(json(p.state));
  }
  return out;
}
function verifyRun(r) {
  assert.deepEqual(prefixes(r.run.record), r.prefixes);
  assert.deepEqual(r.prefixes.at(-1), r.run.state);
  const loaded = trace.readStoredRecord(r.entries);
  assert.deepEqual(loaded.unread, []);
  for (const log of loaded.logs.values()) {
    assert.ok(log.complete);
    assert.deepEqual(log.gaps, []);
  }
  const root = loaded.root(r.entries.at(-1).address.logRunId);
  assert.deepEqual(prefixes(root.source()), r.prefixes);
}
let differences = 0;
for (const test of scenarios) {
  const { id, expected, terminal, ...c } = test;
  const ref = await reference(c);
  assert.deepEqual(prefixes(ref.record).at(-1), ref.state);
  for (const api of c.kind === 'arithmetic' ? ['flow', 'chart'] : ['flow']) {
    let baseline;
    for (const delivery of ['inline', 'worker']) {
      const request = { ...c, api, delivery };
      let actual = native(request);
      verifyRun(actual);
      if (c.resume === 'restored') {
        assert.equal(actual.terminal, 'paused');
        assert.deepEqual(actual.checkpoint.pauseData, { n: c.input });
        actual = native({ ...request, checkpoint: actual.checkpoint });
        verifyRun(actual);
      }
      assert.equal(actual.terminal, terminal?.rust ?? 'complete');
      assert.equal(ref.terminal, terminal?.js ?? 'complete');
      if (terminal) {
        assert.equal(actual.run.state.joined === true, actual.terminal === 'complete');
        assert.equal(ref.state.joined === true, ref.terminal === 'complete');
        if (actual.terminal === 'failed') assert.equal(actual.message, 'intentional');
        if (c.policy === 'best') assert.deepEqual(actual.run.state, ref.state);
      } else {
        assert.deepEqual(actual.run.state, ref.state, id + ' ' + api);
        const key = { arithmetic: 'add', approval: 'answer', mount: 'items' }[c.kind];
        assert.deepEqual(actual.run.state[key], expected);
        if (api === 'chart') assert.equal(actual.output, expected);
        if (c.kind === 'arithmetic') {
          const log = ref.record.commitLog;
          const writer = trace.findLastWriter(log, 'add');
          assert.equal(actual.writer, writer.runtimeStageId);
          const dag = trace.causalChain(
            log,
            writer.runtimeStageId,
            (id) =>
              log.find((b) => b.runtimeStageId === id)?.trace.flatMap((w) => w.readKeys ?? []) ??
              [],
            { edgeAttribution: 'per-write' }
          );
          assert.deepEqual(
            actual.history,
            trace
              .flattenCausalDAG(dag)
              .map((x) => x.runtimeStageId)
              .reverse()
          );
        }
        if (c.kind === 'mount')
          assert.equal(
            actual.run.record.commitLog[1].trace[0].verb,
            ref.record.commitLog[1].trace[0].verb
          );
      }
      if (c.kind !== 'failure') {
        const events = actual.events.map((e) => [e.runtimeStageId, e.kind]);
        if (baseline) assert.deepEqual(events, baseline);
        baseline = events;
      }
    }
    if (terminal?.rust !== terminal?.js) {
      differences++;
      console.log('KNOWN DEFAULT DIFFERENCE', id);
    } else console.log('PASS', id, api);
  }
}
console.log(scenarios.length, 'scenarios,', differences, 'documented default difference(s)');
