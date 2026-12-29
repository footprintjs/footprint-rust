// Compare explicit refusal with a corrected answer. Each native call starts
// a new process. No writer receives the answers in advance or another engine's save.
import assert from 'node:assert/strict';
import { binary, checkPin, js, json, trace } from './reference.mjs';

checkPin();
const native = binary('refusal');
const { flowChart, FlowChartExecutor, interrupt, refuseAnswer } = js;

async function javascript({ kind, save, answer }) {
  let reviews = 0, siblings = 0, joins = 0;
  const ask = s => {
    const reply = interrupt(s,'review');
    reviews++;
    if (reply.by !== 'assigned') refuseAnswer(s,Error('wrong_reviewer'));
    s.approved = reply.value;
  };
  const child = () => flowChart('ask',ask,'ask').build();
  const other = s => { siblings++; s.done = true; };
  let f = flowChart('seed',s => { s.items = [1]; },'seed');
  switch (kind) {
    case 'root': f = f.addFunction('ask',ask,'ask'); break;
    case 'retry':
      f = f.addFunction('ask',ask,'ask').retry({attempts:3}).catchError({into:'problem'});
      break;
    case 'lazy':
      f = f.addLazySubFlowChartNext('sub',child,'sub',{outputMapper:s => ({approved:s.approved})});
      break;
    case 'batch':
      f = f.addParallelForEach('each','each',{items:s => s.items,into:'out',maxBranches:1,branch:child});
      break;
    case 'fork':
      f.addListOfFunction([{id:'a',name:'a',fn:ask},{id:'b',name:'b',fn:other}],{failFast:false});
      break;
    case 'selector':
      f = f.addSelectorFunction('pick',() => ['a','b'],'pick')
        .addFunctionBranch('a','a',ask).addFunctionBranch('b','b',other).end();
      break;
    default: assert.fail('unknown chart');
  }
  const e = new FlowChartExecutor(f.addFunction('join',s => { joins++; s.joined = true; },'join').build(),
    {commitValues:'delta',writeProvenance:'reads-prefix'});
  let output;
  if (save) {
    try { await e.resume(save,answer); }
    catch (err) { output = {error:err.message,save}; }
  } else {
    await e.run({});
    assert.ok(e.isPaused());
    const wait = e.getCheckpoint();
    output = {prompt:wait.pauseData,save:json(wait)};
  }
  if (!output) {
    assert.ok(!e.isPaused());
    const snap = e.getSnapshot();
    output = {state:json(snap.sharedState),record:snap};
  }
  return {...output,calls:[reviews,siblings,joins]};
}

async function compare(run,kind) {
  const branch = ['fork','selector'].includes(kind);
  const {prompt,save,calls} = await run({kind});
  assert.equal(prompt,'review');
  assert.deepEqual(calls,[0,Number(branch),0]);
  const refused = await run({kind,save:json(save),answer:{by:'other',value:true}});
  assert.equal(refused.error,'wrong_reviewer');
  assert.deepEqual(refused.calls,[1,0,0]);
  assert.deepEqual(refused.save,save);
  const states = [];
  for (const value of [false,null,true]) {
    const out = await run({kind,save:json(save),answer:{by:'assigned',value}});
    assert.deepEqual(out.calls,[1,0,1]);
    const fields = branch ? {runs:{a:{approved:value},b:{done:true}}} :
      kind === 'batch' ? {out:[{item:1,index:0,approved:value}]} : {approved:value};
    assert.deepEqual(out.state,{items:[1],...fields,joined:true});
    const replay = trace.stateAt(out.record,out.record.commitLog.length-1);
    assert.equal(replay.skipped,undefined);
    assert.deepEqual(json(replay.state),out.state);
    states.push(out.state);
  }
  return states;
}

const saved = {error:console.error,warn:console.warn,info:console.info};
try {
  // Expected refusal diagnostics may contain stacks. Assert the returned errors directly.
  console.error = console.warn = console.info = () => {};
  for (const kind of ['root','fork','selector','retry','lazy','batch']) {
    assert.deepEqual(await compare(native,kind),await compare(javascript,kind),kind);
  }
} finally { Object.assign(console,saved); }
console.log('PASS 18 corrected answers after refusal on six JS and Rust charts');
