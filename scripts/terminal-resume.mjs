// JS-06. A terminal fork or selector returns its branch table even across a pause.
import assert from 'node:assert/strict';
import { checkPin, js, json } from './reference.mjs';

checkPin();
const { flowChart, FlowChartExecutor, interrupt } = js;

async function run(commitValues, selector, pause, reload, join = false) {
  let finishedCalls = 0;
  function make() {
    const ask = (s, at) => {
      if (pause === at) interrupt(s, 'q');
    };
    let child = flowChart('seed', s => { s.x = 7; ask(s, 'before'); }, 'seed');
    const a = s => { ask(s, 'inside'); };
    const b = s => {
      finishedCalls++;
      s.k = 2;
      return { kept: 42 };
    };
    if (selector) {
      child = child.addSelectorFunction('pick', () => ['a', 'b'], 'pick')
        .addFunctionBranch('a', 'a', a).addFunctionBranch('b', 'b', b).end();
    } else {
      child.addListOfFunction([{ id: 'a', name: 'a', fn: a }, { id: 'b', name: 'b', fn: b }]);
    }
    if (join) child.addFunction('join', () => {}, 'join');
    const parent = flowChart('start', () => {}, 'start')
      .addSubFlowChartNext('outer', child.build(), 'outer', {
        outputMapper: out => ({ keys: Object.keys(out).sort(), value: out['outer/b'] ?? null }),
      }).build();
    return new FlowChartExecutor(parent, { commitValues });
  }

  let executor = make();
  await executor.run({});
  assert.equal(executor.isPaused(), pause !== 'none');
  if (executor.isPaused()) {
    assert.equal(finishedCalls, pause === 'inside' ? 1 : 0);
    const checkpoint = executor.getCheckpoint();
    if (reload) executor = make();
    await executor.resume(reload ? json(checkpoint) : checkpoint, 'yes');
  }
  assert.equal(executor.isPaused(), false);
  assert.equal(finishedCalls, 1, 'a finished sibling must not run twice');
  const snapshot = executor.getSnapshot();
  assert.deepEqual(json(snapshot.subflowResults.outer.treeContext.globalContext),
    { x: 7, runs: { 'outer/b': { k: 2 } } });
  return json(snapshot.sharedState);
}

let cases = 0;
for (const mode of ['full', 'delta']) {
  for (const selector of [false, true]) {
    const direct = await run(mode, selector, 'none', false);
    assert.deepEqual(direct, { keys: ['outer/a', 'outer/b'], value: { id: 'outer/b', result: { kept: 42 }, isError: false } });
    for (const reload of [false, true]) {
      assert.deepEqual(await run(mode, selector, 'before', reload), direct);
      assert.deepEqual(await run(mode, selector, 'inside', reload, true),
        { keys: ['runs', 'x'], value: null });
      assert.deepEqual(await run(mode, selector, 'inside', reload), direct);
      cases++;
    }
  }
}
console.log('PASS JS-06', cases, 'terminal resumes with a saved sibling value and no repeat execution');
