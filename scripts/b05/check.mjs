// Compare with the first published JS-03 fix without moving the shared suite's pin.
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { binary, json } from '../reference.mjs';
const require = createRequire(import.meta.url);
const { flowChart, FlowChartExecutor } = require('footprintjs');
const { memorySink } = require('foottrace/write');
const { readStoredRecord, stateAt } = require('foottrace');
assert.equal(require('footprintjs/package.json').version, '15.4.0');
assert.equal(require('foottrace/package.json').version, '4.2.0');
const native = binary('fail_fast');

async function reference(fast, mode) {
  const sink = memorySink();
  const ready = Promise.withResolvers();
  const held = Promise.withResolvers();
  const finished = Promise.withResolvers();
  const flow = flowChart('seed', s => { s.n = 1; }, 'seed')
    .addListOfFunction([
      { id: 'slow', name: 'slow', fn: async s => {
        s.before = 1;
        ready.resolve();
        await held.promise;
        try { s.after = 2; finished.resolve(false); }
        catch { finished.resolve(true); }
      } },
      { id: 'bad', name: 'bad', fn: async s => {
        await ready.promise;
        s.bad = 'partial';
        throw Error('boom');
      } },
    ], { failFast: fast })
    .addFunction('join', s => { s.joined = true; }, 'join').build();
  const executor = new FlowChartExecutor(flow, { sink, commitValues: mode });
  let error = null;
  const saved = { warn: console.warn, error: console.error, info: console.info };
  const timer = setTimeout(() => { throw Error('held sibling blocked settlement'); }, 5000);
  try {
    console.warn = console.error = console.info = () => {};
    if (!fast) held.resolve();
    try { await executor.run({}); } catch (e) { error = e.message; }
    const state = json(executor.getSnapshot().sharedState);
    const entries = json(sink.entries);
    held.resolve();
    const refused = await finished.promise;
    await new Promise(resolve => setImmediate(resolve));
    assert.deepEqual(json(executor.getSnapshot().sharedState), state);
    assert.deepEqual(json(sink.entries), entries);
    return { state, error, entries, refused,
      at: fast ? executor.getFailureContext()?.stage?.runtimeStageId : null };
  } finally {
    clearTimeout(timer);
    held.resolve();
    Object.assign(console, saved);
  }
}

function verify({ entries, ...actual }, fast) {
  const end = entries.at(-1);
  assert.equal(end.kind, 'closed');
  assert.equal(entries.filter(e => e.kind === 'closed').length, 1);
  const log = readStoredRecord(entries).root(end.address.logRunId);
  assert.ok(log.complete);
  assert.equal(end.commits, log.commitLog.length);
  assert.deepEqual(json(stateAt(log.source(), end.commits).state), actual.state);
  assert.equal(actual.error, fast ? 'boom' : null);
  assert.equal(actual.refused, fast);
  if (fast) assert.match(actual.at, /^bad#/);
  assert.deepEqual(actual.state, { n: 1,
    runs: { slow: fast ? { before: 1 } : { before: 1, after: 2 }, bad: { bad: 'partial' } },
    ...(!fast && { joined: true }) });
  return actual;
}
for (const mode of ['full', 'delta']) {
  for (const fast of [true, false]) {
    const expected = verify(await reference(fast, mode), fast);
    assert.deepEqual(verify(native({ fast, mode }), fast), expected);
  }
}
console.log('PASS B05 FootPrintJS 15.4.0 full and delta, fail-fast and best effort');
