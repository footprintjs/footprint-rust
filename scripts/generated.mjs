import { binary, checkPin, runner, trace, json, js } from './reference.mjs';
import { join } from 'node:path';
import { writeFileSync } from 'node:fs';
import { isDeepStrictEqual as same } from 'node:util';
import { pathToFileURL } from 'node:url';
import assert from 'node:assert/strict';
const { execute } = await import(pathToFileURL(join(runner, 'execute.mjs')));
checkPin();
const rust = binary('chart');
function generate(seed) {
  let state = seed;
  function rand(n) {
    state = (Math.imul(1664525, state) + 1013904223) >>> 0;
    return state % n;
  }
  const set = (key, value) => ({ op: 'set', key, value });
  const chart = [
    {
      id: 'start',
      ops: [
        set('items', [1]),
        set('box', { v: { v: 1, w: 2 } }),
        set('n', rand(5)),
        set('x', null),
      ],
    },
  ];
  for (let i = 0; i < 4; i++) {
    const ops = [];
    const count = 1 + rand(5);
    for (let j = 0; j < count; j++) {
      let k = rand(11);
      let n = rand(5);
      ops.push(
        [
          set('x', null),
          set('n', n),
          { op: 'append', key: 'items', value: [n, n] },
          set('items', [n]),
          { op: 'merge', key: 'box', value: { v: { v: n } } },
          { op: 'delete', key: 'x' },
          set('box', { v: { w: n } }),
          set('x', n),
          { op: 'add', key: 'n', from: 'n', value: 1 },
          { op: 'append', key: 'items', value: [[n]] },
          set('x', [n]),
        ][k]
      );
    }
    chart.push({ id: 's' + i, ops });
  }
  const branch = (id, n) => ({ id, ops: [set('picked', n)] });
  chart.push({
    id: 'pick',
    decide: [{ key: 'n', gte: 3, then: 'high' }],
    fallback: 'low',
    branches: [branch('high', 1), branch('low', 0)],
  });
  if (seed % 2 === 0)
    chart.push(
      { fork: [branch('a', 1), branch('b', 2)] },
      { id: 'join', ops: [set('done', true)] }
    );
  return chart;
}
function replay(r) {
  return r.record.commitLog.map((_, i) => json(trace.stateAt(r.record, i).state));
}
async function difference(chart, seed) {
  let js = await execute(chart, seed % 4 === 0 ? 'a' : 'b'),
    rs = rust(chart);
  let left = replay(js),
    right = replay(rs);
  if (!same(left.at(-1), json(js.state)))
    return { kind: 'JS replay', state: js.state, replayed: left.at(-1) };
  if (!same(right.at(-1), rs.state))
    return { kind: 'Rust replay', state: rs.state, replayed: right.at(-1) };
  if (!same(rs.state, json(js.state))) return { kind: 'final', js: js.state, rs: rs.state };
  let end = chart.findIndex((x) => x.fork);
  if (end < 0) end = chart.length + 1;
  if (!same(left.slice(0, end), right.slice(0, end)))
    return { kind: 'prefix', index: left.findIndex((x, i) => !same(x, right[i])) };
  if (chart.some((s) => s.fork))
    for (const r of [js, rs]) assert.match(r.record.commitLog.at(-1).runtimeStageId, /^join#/);
}
async function minimize(chart, seed, kind) {
  for (let i = chart.length - 1; i > 0; i--) {
    let next = chart.toSpliced(i, 1);
    if ((await difference(next, seed))?.kind === kind) {
      chart = next;
      continue;
    }
    if (!chart[i].ops) continue;
    for (let j = chart[i].ops.length - 1; j >= 0; j--) {
      next = structuredClone(chart);
      next[i].ops.splice(j, 1);
      if ((await difference(next, seed))?.kind === kind) chart = next;
    }
  }
  return chart;
}
for (const id of ['seed', 'bad/name', 'bad#2']) {
  const invalid = [
    { id: 'seed', ops: [] },
    { id, ops: [] },
  ];
  await assert.rejects(execute(invalid), /collision|reserved/);
  assert.throws(() => rust(invalid), /duplicate|invalid/);
}
console.log('PASS three malformed graph controls');
const scenario = binary('scenario');
for (let seed = 1; seed <= 12; seed++) {
  const input = seed - 7,
    answer = [null, true, false, 'ok'][seed % 4];
  const token = 'failure-canary-' + seed;
  const failed = scenario({ kind: 'masked-failure', input: token });
  const mode = seed % 2 ? 'full' : 'delta';
  let calls = 0;
  const failure = new js.FlowChartExecutor(
    js.flowChart('seed', (s) => { calls++; s.token = token; }, 'seed')
      .addFunction('fail', () => { throw Error('intentional'); }, 'fail')
      .addFunction('after', () => { throw Error('unexpected successor'); }, 'after').build(),
    {commitValues:mode}
  );
  failure.setRedactionPolicy({keys:['token']});
  const save = { warn:console.warn, info:console.info, error:console.error };
  try {
    console.warn = console.info = console.error = () => {};
    await assert.rejects(failure.run({}), /intentional/);
  } finally { Object.assign(console,save); }
  const masked = failure.getSnapshot({redact:true});
  assert.equal(calls,1);
  assert.equal(failed.terminal,'failed');
  assert.equal(failed.run.state.token,token);
  assert.equal(failed.run.record.commitLog.filter(b=>b.runtimeStageId.startsWith('seed#')).length,1);
  for (const data of [failed.events,failed.entries,failed.run.record,masked.commitLog]) {
    assert.ok(!JSON.stringify(data).includes(token),'mask at seed ' + seed);
  }
  assert.deepEqual(json(trace.stateAt(masked,masked.commitLog.length-1).state), failed.prefixes.at(-1));
  const run = scenario({ kind: 'approval', input, answer, resume: 'live' });
  const f = js
    .flowChart(
      'seed',
      (s) => {
        s.n = input;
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
  const e = new js.FlowChartExecutor(f, { commitValues: 'delta', writeProvenance: 'reads-prefix' });
  await e.run({});
  await e.resume(e.getCheckpoint(), answer);
  assert.deepEqual(run.run.state, json(e.getSnapshot().sharedState), 'approval seed ' + seed);
  const child = { id: 'inner', ops: [{ op: 'set', key: 'x', value: input }] };
  const nested = [
    { id: 'seed', ops: [{ op: 'set', key: 'seed', value: input }] },
    {
      id: 'outer',
      input: { arg: 'seed' },
      output: { x: 'x' },
      subflow: [
        child,
        {
          fork: [
            { id: 'a', ops: [{ op: 'set', key: 'k', value: 1 }] },
            { id: 'b', ops: [{ op: 'set', key: 'k', value: 2 }] },
          ],
        },
      ],
    },
  ];
  const nativeNested = () => rust({ qualified: true, chart: nested });
  const terminalJs = await execute(nested);
  const terminalRs = nativeNested();
  assert.equal(terminalJs.state.x, undefined);
  assert.deepEqual(json(terminalJs.state),terminalRs.state);
  assert.deepEqual(json(terminalJs.children.outer.state),terminalRs.children.outer.state);
  assert.equal(terminalRs.children.outer.state.x,input);
  assert.deepEqual(json(trace.stateAt(terminalRs.record, terminalRs.record.commitLog.length-1).state),terminalRs.state);
  nested[1].subflow.push({ id: 'end', ops: [] });
  const nestedJs = await execute(nested);
  const nestedRs = nativeNested();
  assert.deepEqual(json(nestedJs.state), nestedRs.state);
  assert.deepEqual(json(nestedJs.children.outer.state), nestedRs.children.outer.state);
}
console.log('PASS 12 masked failures, 12 generated approvals and 12 nested forks with an explicit join');
console.log('PASS 12 terminal fork output mappers and child state controls');
const seen = new Set();
const cases = Number(process.env.CASES ?? 64);
assert.ok(Number.isSafeInteger(cases) && cases >= 64);
for (let seed = 1; seed <= cases; seed++) {
  const chart = generate(seed);
  const diff = await difference(chart, seed);
  if (diff && !seen.has(diff.kind)) {
    seen.add(diff.kind);
    const reduced = await minimize(chart, seed, diff.kind);
    const failure = { seed, reduced, ...(await difference(reduced, seed)) };
    console.error(JSON.stringify(failure));
    if (process.env.G05_EVIDENCE)
      writeFileSync(join(process.env.G05_EVIDENCE, 'seed-' + seed + '.json'),
        JSON.stringify(failure, null, 2) + '\n');
  }
}
assert.equal(seen.size, 0);
console.log('PASS generated seeds 1–' + (process.env.CASES ?? 64));
