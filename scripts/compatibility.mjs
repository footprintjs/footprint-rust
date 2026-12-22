// The reference runner supplies all packages. Native code gets only case inputs.
import assert from 'node:assert/strict';
import { binary, checkPin, js, json, reference, trace } from './reference.mjs';
checkPin();
const native = binary('compatibility');
const { flowChart, FlowChartExecutor, decide, interrupt } = js;
const { controlDepRecorder } = reference('footprintjs/trace');
const modes = ['full', 'delta'];
async function quiet(fn) {
  const saved = { info: console.info, warn: console.warn, error: console.error };
  try {
    console.info = console.warn = console.error = () => {};
    return await fn();
  } finally { Object.assign(console, saved); }
}

for (const mode of modes) {
  for (const target of ['typo', 'yes', 'default', 'miss']) {
    const miss = target === 'miss';
    const ctrl = controlDepRecorder();
    const chart = flowChart('seed', s => { s.n = 1; }, 'seed')
      .addDeciderFunction('choose', s => decide(s, [
        { when: { n: { gte: miss ? 4 : 0 } }, then: miss ? 'yes' : target, label: 'match' },
      ], 'default'), 'choose')
      .addFunctionBranch('yes', 'yes', s => { s.picked = 'yes'; })
      .addFunctionBranch('default', 'default', s => { s.picked = 'default'; }).end().build();
    const executor = new FlowChartExecutor(chart, { commitValues: mode });
    executor.attachCombinedRecorder(ctrl);
    await quiet(() => executor.run({}));
    const referenceRow = ctrl.getDecisions()[0];
    const rust = native({ kind: 'decision', case: target, mode });
    const expected = target === 'yes' ? 'yes' : 'default';
    assert.equal(executor.getSnapshot().sharedState.picked, expected);
    assert.equal(rust.picked, expected);
    for (const key of ['chosen', 'ruleLabel', 'defaultLabel', 'fellBack', 'returned'])
      assert.equal(rust[key], referenceRow[key], target + ' ' + key);
    assert.equal(rust.ruleLabel, target === 'typo' || miss ? undefined : 'match');
    assert.equal(rust.fellBack === true, target === 'typo');
    assert.equal(rust.rules[0].matched, !miss);
  }
}
console.log('PASS H02 8 decision controls including unknown and explicitly selected default branches');

function normalize(absent) {
  if (!absent) return null;
  if (absent.elsewhere) absent.elsewhere.sort((a,b) => a.path.localeCompare(b.path));
  return absent;
}
for (const mode of modes) {
  for (const kind of ['missing', 'fork', 'old', 'cleared', 'redacted', 'off']) {
    const chart = flowChart('seed', s => {
      s.present = null;
      if (kind === 'cleared' || kind === 'old') s.lost = 5;
    }, 'seed');
    if (kind === 'fork') chart.addListOfFunction([
      { id: 'a', name: 'a', fn: s => { s.lost = 9; } },
      { id: 'b', name: 'b', fn: s => { s.lost = 10; } },
    ]);
    if (kind === 'old') chart.addFunction('erase', s => { s.$delete('lost'); }, 'erase');
    chart.addFunction('probe', s => {
      if (kind === 'cleared') s.$delete('lost');
      const a = s.lost, b = s.present, c = s.never;
      s.verdict = a ?? b ?? c ?? 42;
    }, 'probe');
    const e = new FlowChartExecutor(chart.build(), {
      commitValues: mode, writeProvenance: 'reads-prefix', ...(kind === 'off' && { readTracking: 'off' }),
    });
    if (kind === 'redacted') e.setRedactionPolicy({ keys: ['lost'] });
    await e.run({});
    const snap = e.getSnapshot(kind === 'redacted' ? { redact: true } : undefined);
    const probe = snap.commitLog.at(-1).runtimeStageId;
    const absent = snapshot => normalize(trace.causalChain(snapshot.commitLog, probe,
      trace.keysReadFromExecutionTree(snapshot.executionTree).lookup).absentReads);
    const live = absent(snap);
    const rust = native({ kind: 'reads', case: kind, mode });
    assert.deepEqual(json(snap.sharedState), rust.state);
    assert.deepEqual(normalize(rust.absent), live, mode + ' ' + kind);
    assert.deepEqual(live?.keys, kind === 'off' ? undefined :
      ['cleared','redacted'].includes(kind) ? ['never'] : ['lost','never']);
    if (kind === 'fork') assert.equal(live.elsewhere.length, 2);
    assert.deepEqual(absent(json(snap)), live);
  }
}
console.log('PASS H02 12 absent-read controls including null, deletes, masking, fork namespaces and tracking off');

for (const mode of modes) {
  for (const kind of ['fork', 'failed', 'one', 'empty', 'both', 'join']) {
    let child = flowChart('first', s => { s.x = 7; }, 'first');
    const a = s => { s.k = 1; if (kind === 'failed') throw Error('expected'); };
    const b = s => { s.k = 2; };
    const selected = kind === 'empty' ? [] : kind === 'one' ? ['a'] : ['a','b'];
    if (['one','empty','both'].includes(kind)) {
      child = child.addSelectorFunction('pick', () => selected, 'pick')
        .addFunctionBranch('a','a',a).addFunctionBranch('b','b',b).end();
    } else {
      child.addListOfFunction([{ id:'a', name:'a', fn:a }, { id:'b', name:'b', fn:b }], { failFast:false });
    }
    if (kind === 'join') child.addFunction('end', () => {}, 'end');
    let seen;
    const chart = flowChart('seed', s => { s.x = 10; }, 'seed')
      .addSubFlowChartNext('outer', child.build(), 'outer', {
        outputMapper: out => { seen = json(out); return { x: out.x }; },
      }).build();
    const e = new FlowChartExecutor(chart, { commitValues: mode });
    await quiet(() => e.run({}));
    const r = e.getSnapshot();
    const rust = native({ kind:'terminal', case:kind, mode });
    assert.deepEqual(rust, { seen, state:json(r.sharedState), child:json(r.subflowResults.outer.treeContext.globalContext) }, kind);
    assert.deepEqual(json(trace.stateAt(r,r.commitLog.length-1).state),rust.state);
    assert.deepEqual(rust.state, kind === 'join' ? { x:7 } : {});
    assert.equal(rust.child.x,7);
    if (kind !== 'join') assert.deepEqual(Object.keys(seen).sort(), selected.map(key => 'outer/' + key));
  }
}
console.log('PASS H03 12 terminal fork, selector, failure and join mapper controls');

function make(kind, failFast) {
  const child = () => flowChart('ask', s => { s.answer = interrupt(s,'q'); }, 'ask').build();
  const map = { outputMapper: s => ({ answer:s.answer }) };
  let f = flowChart('seed', s => { s.n = 0; }, 'seed');
  if (kind === 'lazy') f = f.addLazySubFlowChartNext('sub', child, 'sub', map);
  else if (kind === 'eager') f = f.addSubFlowChartNext('sub', child(), 'sub', map);
  else if (kind === 'items') f = f.addParallelForEach('each', 'each', {
    items: () => [1,2], maxBranches:2, into:'out', branch:child,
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
async function resume(kind, fast, cross) {
  let e = make(kind,fast), pauses = 0, error = null;
  try {
    await e.run({});
    while (e.isPaused()) {
      if (++pauses > 2) throw Error('unexpected repeated pause');
      let cp = e.getCheckpoint();
      if (cross) { e = make(kind,fast); cp = json(cp); }
      await e.resume(cp,'yes');
    }
  } catch (err) { error = err.message; }
  return { error, pauses, state:json(e.getSnapshot().sharedState) };
}
for (const cross of [false,true]) {
  for (const kind of ['lazy','eager','items','branch','throw','direct','before']) {
    for (const fast of ['throw','direct','before'].includes(kind) ? [true,false] : [false]) {
      const jsRun = await quiet(() => resume(kind, fast, cross));
      const rs = native({ kind:'resume',case:kind,fast,cross });
      assert.equal(jsRun.pauses, kind === 'direct' ? 0 : 1);
      assert.equal(rs.pauses, kind === 'items' ? 2 : kind === 'direct' ? 0 : 1);
      if (kind === 'lazy' || kind === 'items') {
        assert.match(jsRun.error, kind === 'items' ? /each~0\/ask.*not found/ : /sub\/ask.*not found/);
        if (kind === 'items') {
          assert.equal(rs.error, null);
          assert.equal(rs.state.joined, true);
          assert.deepEqual(rs.state.out, [
            { item:1, index:0, answer:'yes' }, { item:2, index:1, answer:'yes' },
          ]);
        } else {
          assert.equal(rs.error,null);
          assert.deepEqual(rs.state,{ n:0, answer:'yes', joined:true });
        }
        continue;
      }
      if (kind === 'eager') {
        assert.deepEqual(jsRun,rs);
        assert.deepEqual(rs.state,{ n:0, answer:'yes', joined:true });
        continue;
      }
      const jsFails = fast || kind === 'throw';
      assert.equal(jsRun.error,jsFails ? 'boom' : null);
      assert.equal(rs.error,fast ? 'boom' : null);
      assert.equal(jsRun.state.joined === true,!jsFails);
      assert.equal(rs.state.joined === true,!fast);
      if (kind === 'branch' || kind === 'throw') {
        assert.equal(jsRun.state.answer,'yes');
        assert.equal(jsRun.state.runs.a.answer,undefined);
        assert.equal(rs.state.answer,undefined);
        assert.deepEqual(rs.state.runs.a,{before:1,answer:'yes'});
      }
      if (!fast) {
        assert.equal(rs.state.runs.b.done,true);
        assert.equal(jsRun.state.runs.b.done,true);
      }
    }
  }
}
console.log('PASS H04 20 direct probes with controls, including live and JSON resume. Four known limitations remain.');
