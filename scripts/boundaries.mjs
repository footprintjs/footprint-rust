import { binary, checkPin, runner, reference, trace, js, json, spec } from './reference.mjs';
import assert from 'node:assert/strict';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { readFileSync } from 'node:fs';
const { verify } = await import(pathToFileURL(join(runner, 'verify.mjs')));
const { flowChart, FlowChartExecutor, interrupt } = js;
checkPin();
const native = binary('scenario'),
  read = binary('readback');
const memory = reference('foottrace/write').memorySink;
const seed = () =>
  flowChart(
    'seed',
    (s) => {
      s.n = 0;
    },
    'seed'
  );
const loop = (b) =>
  b
    .addFunction(
      'check',
      (s) => {
        if (s.n >= 3) s.$break();
      },
      'check'
    )
    .loopTo('inc')
    .build();
const opt = { commitValues: 'delta', writeProvenance: 'reads-prefix' };
const quiet = async (f) => {
  const save = { error: console.error, warn: console.warn, info: console.info };
  try {
    console.warn = console.info = console.error = () => {};
    return await f();
  } finally {
    Object.assign(console, save);
  }
};
function inspect(entries) {
  const stored = trace.readStoredRecord(entries);
  assert.deepEqual(stored.unread, []);
  const loaded = read(entries);
  assert.equal(loaded.complete, true, JSON.stringify(loaded));
  const out = {};
  for (const log of stored.logs.values()) {
    const path = log.address.drillPath.join('|');
    const l = loaded.logs.find(
      (l) => l.address.drillPath.join('|') === path && l.address.logRunId === log.address.logRunId
    );
    assert.ok(log.complete);
    assert.deepEqual(log.gaps, []);
    const r = log.source();
    const prefixes = [
      r.initialState,
      ...r.commitLog.map((_, i) => json(trace.stateAt(r, i).state)),
    ];
    assert.deepEqual(prefixes, l.prefixes);
    out[path] = {
      outcome: l.outcome,
      prefixes,
      commits: r.commitLog.map((b) =>
        json({
          id: b.runtimeStageId,
          phase: b.phase,
          trace: b.trace,
          updates: b.updates ?? {},
          overwrite: b.overwrite ?? {},
        })
      ),
    };
  }
  return out;
}
const map = { outputMapper: (s) => ({ x: s.x }) };
const tree = flowChart(
  'seed',
  (s) => {
    s.n = 1;
  },
  'seed'
)
  .addSubFlowChartNext(
    'a',
    flowChart(
      'first',
      (s) => {
        s.n = 1;
      },
      'first'
    )
      .addSubFlowChartNext(
        'b',
        flowChart(
          'last',
          (s) => {
            s.x = 2;
          },
          'last'
        ).build(),
        'b',
        map
      )
      .build(),
    'a',
    map
  )
  .build();
const repeat = loop(
  seed().addSubFlowChartNext(
    'inc',
    flowChart(
      'step',
      (s) => {
        s.out = s.input + 1;
      },
      'step'
    ).build(),
    'inc',
    { inputMapper: (s) => ({ input: s.n }), outputMapper: (s) => ({ n: s.out }) }
  )
);
for (const [kind, chart] of Object.entries({ repeat, tree })) {
  const sink = memory();
  const e = new FlowChartExecutor(chart, { ...opt, sink });
  await e.run({});
  const rust = native({ kind });
  assert.deepEqual(inspect(rust.entries), inspect(sink.entries), kind);
  console.log('PASS both directions', kind);
}
for (const limit of [1, 2, 3]) {
  const f = loop(
    seed().addFunction(
      'inc',
      (s) => {
        s.n++;
      },
      'inc'
    )
  );
  const e = new FlowChartExecutor(f);
  let terminal = 'complete';
  try {
    await quiet(() => e.run({ maxIterations: limit }));
  } catch (err) {
    assert.match(err.message, /Maximum loop iterations/);
    terminal = 'failed';
  }
  const r = native({ kind: 'limits', limit, reference: true });
  assert.equal(r.terminal, terminal);
  assert.deepEqual(r.run.state, json(e.getSnapshot().sharedState));
  const own = native({ kind: 'limits', limit });
  assert.equal(own.run.state.n, limit);
}
console.log('PASS limits, counts differ by design');
for (const mode of ['report', 'fail']) {
  const adapter = memory();
  adapter.commit = () => {
    throw Error('write');
  };
  const e = new FlowChartExecutor(seed().build(), { sink: { adapter, onFailure: mode } });
  if (mode === 'fail')
    await assert.rejects(
      quiet(() => e.run({})),
      { name: 'RecordSinkError' }
    );
  else await quiet(() => e.run({}));
  assert.equal(e.getSnapshot().sink.failed, 1);
}
for (const commitValues of ['full', 'delta']) {
  const sink = memory();
  const e = new FlowChartExecutor(
    seed()
      .addFunction(
        'clear',
        (s) => {
          s.$delete('n');
        },
        'clear'
      )
      .build(),
    { commitValues, sink }
  );
  await e.run({});
  const r = e.getSnapshot();
  const b = r.commitLog[1];
  assert.equal(b.trace[0].verb, commitValues === 'full' ? 'set' : 'delete');
  assert.equal(Object.hasOwn(b.overwrite, 'n'), true);
  assert.equal(b.overwrite.n, undefined);
  assert.deepEqual(json(trace.stateAt(r, 1).state), {});
  if (commitValues === 'delta') inspect(sink.entries);
  else {
    const loaded = read({ full: sink.entries });
    assert.ok(loaded.complete);
    assert.deepEqual(loaded.logs[0].prefixes.at(-1), {});
  }
}
for (const cross of [false, true]) {
  const sink = memory();
  const make = () =>
    new FlowChartExecutor(
      seed()
        .addPausableFunction(
          'ask',
          {
            execute() {
              return { pause: true, data: { q: true } };
            },
            resume(s, v) {
              s.answer = v;
            },
          },
          'ask'
        )
        .build(),
      { ...opt, sink }
    );
  let e = make();
  await e.run({});
  const checkpoint = e.getCheckpoint();
  if (cross) e = make();
  await e.resume(cross ? json(checkpoint) : checkpoint, 'yes');
  const stored = read(sink.entries);
  assert.ok(stored.complete);
  assert.equal(stored.logs.length, cross ? 2 : 1);
  const done = stored.logs.find((l) => l.outcome === 'ok');
  assert.deepEqual(done.prefixes.at(-1), { n: 0, answer: 'yes' });
  if (!cross) assert.deepEqual(done.pauses, [2]);
  for (const log of trace.readStoredRecord(sink.entries).logs.values()) assert.ok(log.complete);
}
console.log('PASS JS same-owner and new-owner pause logs');
const sink = memory();
const withRetry = seed()
  .addFunction(
    'attempt',
    (s) => {
      if (s.$attempt().attempt === 1) throw Error('failure');
      s.ok = true;
    },
    'attempt'
  )
  .retry({ attempts: 2 })
  .build();
await new FlowChartExecutor(withRetry, { sink }).run({});
const loaded = read(sink.entries);
assert.ok(loaded.complete);
assert.equal(loaded.logs[0].notes.length, 2);
console.log('PASS JS sink errors, attempt notes and live delete controls');
const fixture = JSON.parse(readFileSync(join(spec, 'cases/fork-join.json')));
const bad = json(fixture.expect);
bad.children = {};
bad.record.commitLog.splice(2, 0, bad.record.commitLog.pop());
assert.throws(() => verify(bad, fixture), /recorded writes/);
const corrupt = json(fixture.expect);
corrupt.children = {};
corrupt.record.commitLog[0].overwrite.answer = 88;
assert.throws(() => verify(corrupt, fixture), /recorded writes/);
console.log('PASS verifier rejects early join and damaged write');
const testing = reference('footprintjs/testing');
for (const [limitation, reason] of Object.entries(testing.PAUSE_LIMITATIONS)) {
  await assert.rejects(
    async () =>
      testing.runScenario({
        mode: 'cross',
        limitation,
        maxPauses: 2,
        answer: () => true,
        acceptPause: () => true,
        fresh: () => assert.fail('unavailable arm'),
      }),
    { reason, code: 'scenario-unavailable' }
  );
  console.log('UNAVAILABLE', limitation, reason);
}
const child = () =>
  flowChart(
    'ask',
    (s) => {
      s.answer = interrupt(s, { reason: 'q' });
    },
    'ask'
  ).build();
for (const kind of ['items', 'lazy', 'branch', 'resumed']) {
  let f = seed();
  if (kind === 'lazy')
    f = f.addLazySubFlowChartNext('sub', child, 'sub', {
      outputMapper: (s) => ({ answer: s.answer }),
    });
  if (kind === 'items')
    f = f.addParallelForEach('each', 'each', {
      items: () => [1, 2],
      maxBranches: 2,
      into: 'out',
      branch: child,
    });
  if (kind === 'branch')
    f = f.addListOfFunction([
      {
        name: 'a',
        id: 'a',
        fn: (s) => {
          s.answer = interrupt(s, { reason: 'q' });
        },
      },
      {
        name: 'b',
        id: 'b',
        fn: (s) => {
          s.done = true;
        },
      },
    ]);
  if (kind === 'resumed')
    f = f
      .addFunction(
        'pause',
        (s) => {
          s.answer = interrupt(s, { reason: 'q' });
        },
        'pause'
      )
      .addListOfFunction([
        {
          name: 'a',
          id: 'a',
          fn: () => {
            throw Error('first');
          },
        },
        {
          name: 'b',
          id: 'b',
          fn: (s) => {
            s.done = true;
          },
        },
      ]);
  const e = new FlowChartExecutor(
    f
      .addFunction(
        'join',
        (s) => {
          s.joined = true;
        },
        'join'
      )
      .build()
  );
  await e.run({});
  assert.ok(e.isPaused());
  const resume = () => quiet(() => e.resume(e.getCheckpoint(), 'yes'));
  if (['lazy', 'items'].includes(kind)) await assert.rejects(resume(), /not found/);
  else {
    await resume();
    const s = e.getSnapshot().sharedState;
    assert.equal(s.answer, 'yes');
    assert.ok(s.joined && s.runs.b.done);
  }
}
console.log('Observed four native JS pause probes');
