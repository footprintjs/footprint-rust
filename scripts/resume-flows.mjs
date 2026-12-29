// Exercise the same charts through the public testing helper and direct execution.
import assert from 'node:assert/strict';
import { js } from './reference.mjs';
const { flowChart, FlowChartExecutor, interrupt } = js;

export function make(kind, failFast) {
  const child = () => flowChart('ask', s => { s.answer = interrupt(s,'q'); }, 'ask').build();
  const map = { outputMapper: s => ({ answer:s.answer }) };
  let f = flowChart('seed', s => { s.n = 0; if (kind === 'items') s.items = [1,2]; }, 'seed');
  if (kind === 'lazy') f = f.addLazySubFlowChartNext('sub', child, 'sub', map);
  else if (kind === 'eager') f = f.addSubFlowChartNext('sub', child(), 'sub', map);
  else if (kind === 'items') f = f.addParallelForEach('each', 'each', {
    items: s => s.items, maxBranches:2, into:'out', branch:child,
  });
  else {
    if (kind === 'before') f.addFunction('review', s => { s.answer = interrupt(s,'q'); }, 'review');
    f.addListOfFunction([
      { id:'a', name:'a', fn: s => {
        if (['branch','throw'].includes(kind)) { s.before = 1; s.answer = interrupt(s,'q'); }
        if (kind !== 'branch') throw Error('boom');
      } },
      { id:'b', name:'b', fn:s => { s.done = true; } },
    ], { failFast });
  }
  return new FlowChartExecutor(f.addFunction('join', s => { s.joined = true; }, 'join').build());
}

export function verifyResume(kind, fast, { pauses, error, state }) {
  assert.equal(pauses, kind === 'items' ? 2 : kind === 'direct' ? 0 : 1);
  assert.equal(error, fast ? 'boom' : null);
  assert.equal(state.n, 0);
  if (fast) assert.ok(!Object.hasOwn(state, 'joined'));
  else assert.equal(state.joined, true);
  if (kind === 'lazy' || kind === 'eager') {
    assert.deepEqual(state, { n:0, answer:'yes', joined:true });
  } else if (kind === 'items') {
    assert.deepEqual(state, { n:0, items:[1,2], joined:true, out:[
      { item:1, index:0, answer:'yes' }, { item:2, index:1, answer:'yes' },
    ] });
  } else {
    if (kind === 'before') assert.equal(state.answer, 'yes');
    if (kind === 'branch' || kind === 'throw') {
      assert.ok(!Object.hasOwn(state, 'answer') && !Object.hasOwn(state, 'before'));
      assert.deepEqual(state.runs.a, { before:1, answer:'yes' });
    }
    // A fail-fast sibling may have completed before cancellation.
    if (!fast) assert.equal(state.runs.b.done, true);
  }
}
