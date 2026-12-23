// Published-package controls for the native Phase M tests.
import assert from 'node:assert/strict';
import {checkPin, js, trace} from './reference.mjs';
checkPin();
const {flowChart, FlowChartExecutor, interrupt} = js;
const {stateAt} = trace;
const turn = () => new Promise(resolve => setImmediate(resolve));
const plain = value => JSON.parse(JSON.stringify(value));
const saved = {error:console.error,warn:console.warn,info:console.info};
const timeout = setTimeout(() => { throw Error('Probe timed out'); },30000);
let tests = 0;
try {
  console.error=console.warn=console.info=()=>{};
  for (const commitValues of ['full','delta']) {
    const executor = c => new FlowChartExecutor(c.build(), {commitValues});
    const pass = name => console.log('PASS',++tests,commitValues,name);
    const child=flowChart('run',s=>{s.value=42;},'run').build();
    const parent = () => flowChart('start',()=>{},'start');
    const paused=flowChart('enter',()=>{},'enter')
      .addSubFlowChartNext('inner',child,'inner')
      .addFunction('waiting',s=>{s.response=interrupt(s,'ready?');},'waiting').build();
    const waiting=executor(parent().addSubFlowChartNext('outer',paused,'outer'));
    await waiting.run({});
    assert.equal(waiting.isPaused(),true);
    const pending=waiting.getSnapshot().subflowResults;
    assert.equal(pending['outer/inner'].treeContext.globalContext.value,42);
    assert.equal(pending.outer,undefined);
    pass('finished inner visible during pause, waiting outer has no result');
    await waiting.resume(waiting.getCheckpoint(),'yes');
    const done=waiting.getSnapshot().subflowResults;
    assert.equal(waiting.isPaused(),false);
    assert.equal(done['outer/inner'].treeContext.globalContext.value,42);
    assert.equal(done.outer.treeContext.globalContext.response,'yes');
    pass('both results visible after same-executor resume');

    const fails = () => parent().addFunction('reject',()=>{throw Error('recoverable');},'reject');
    await assert.rejects(executor(fails()).run({}),/recoverable/);
    pass('uncaught failure rejects');
    const caught=executor(fails().catchError({into:'problem'})
      .addFunction('continue',s=>{s.reason=s.problem.message;},'continue'));
    await caught.run({});
    const state=caught.getSnapshot().sharedState;
    assert.deepEqual(plain(state.problem), {
      message:'recoverable', name:'Error', category:'unknown', stageId:'reject', caughtBy:'reject'
    });
    assert.equal(state.reason,'recoverable');
    const snap=caught.getSnapshot();
    assert.equal(stateAt(snap,snap.commitLog.length-1).state.problem.message,'recoverable');
    pass('catchError continues and preserves the error for replay');
    const mapper=executor(parent().addSubFlowChartNext('outer',child,'outer',{
      outputMapper:async o=>({leak:o.value})
    }).catchError({into:'failure'}).addFunction('after',s=>{s.after=true;},'after'));
    await mapper.run({});
    const result=mapper.getSnapshot().sharedState;
    assert.match(result.failure.message,/promise|async/i);
    assert.equal(result.after,true);
    assert.equal(result.leak,undefined);
    pass('catchError on mount handles async mapper without partially writing state');

    let loads=0;
    const lazy=executor(parent().addLazySubFlowChartNext('late',async()=>{
      loads++;
      await turn();
      return child;
    },'late',{outputMapper:out=>({answer:out.value})}));
    assert.equal(loads,0);
    await lazy.run({});
    assert.equal(loads,1);
    assert.equal(lazy.getSnapshot().sharedState.answer,42);
    pass('lazy async resolver loads on demand');

    let running=0,peak=0;
    const started=[],completed=[];
    const gate=Promise.withResolvers();
    const batch=executor(parent().addParallelForEach('items','items',{
      items:()=>[2,4,6,8],maxBranches:4,concurrency:2,into:'out',failFast:true,
      branch:(_,i)=>flowChart('work',async s=>{
        started.push(i);
        peak=Math.max(peak,++running);
        if(i===0)await gate.promise;
        if(i===1){await turn(); gate.resolve();}
        s.val=s.item*2;
        completed.push(i);
        running--;
      },'work').build()
    }));
    await batch.run({});
    assert.equal(peak,2);
    assert.deepEqual(started,[0,1,2,3]);
    assert.ok(completed.indexOf(1)<completed.indexOf(0));
    assert.deepEqual(plain(batch.getSnapshot().sharedState.out).map(r=>r.val),[4,8,12,16]);
    pass('per-batch concurrency and input order under inverted completion');
    const visited=[];
    const stop=executor(parent().addParallelForEach('items','items',{
      items:()=>[2,4,6,8],maxBranches:4,concurrency:1,into:'out',failFast:true,
      branch:(_,i)=>flowChart('work',()=>{visited.push(i);throw Error('stop');},'work').build()
    }));
    await assert.rejects(stop.run({}),/stop/);
    assert.deepEqual(visited,[0]);
    pass('failFast prevents queued items from starting');

    const failingChild=flowChart('work',()=>{throw Error('oops');},'work').build();
    const nested=executor(parent().addSubFlowChartNext('mount',failingChild,'mount')
      .catchError({into:'problem'}));
    await nested.run({});
    const problem=nested.getSnapshot().sharedState.problem;
    assert.equal(problem.stageId,'mount/work');
    assert.equal(problem.caughtBy,'mount');
    pass('failed child and recovering mount have separate identities');

    const caughtBatch=executor(parent().addParallelForEach('each','each',{
      items:()=>[1,2],maxBranches:2,concurrency:1,into:'out',failFast:true,branch:()=>failingChild
    }).catchError({into:'problem'}));
    await caughtBatch.run({});
    const failed=caughtBatch.getSnapshot().sharedState;
    assert.equal(failed.problem.stageId,'each~0/work');
    assert.equal(failed.problem.caughtBy,'each');
    assert.equal(failed.out,undefined);
    pass('failed batch keeps its origin without publishing partial results');

    const broken=executor(parent().addSubFlowChartNext('outer',child,'outer',{
      outputMapper:()=>{throw Error('mapper');}
    }));
    await assert.rejects(broken.run({}),/mapper/);
    const snapshot=broken.getSnapshot();
    assert.match(snapshot.commitLog.at(-1).runtimeStageId,/^outer#/);
    assert.deepEqual(snapshot.commitLog.at(-1).trace,[]);
    assert.equal(snapshot.subflowResults.outer.treeContext.globalContext.value,42);
    pass('failed mapping closes empty parent commit and keeps completed child');

    let lap=0;
    const seen=[];
    const loop=executor(flowChart('start',()=>{if(++lap>2) throw Error('two visits');},'start')
      .addFunction('attempt',s=>{s.partial=lap;if(lap===1)throw Error('oops');},'attempt')
      .catchError({into:'issue'}).addFunction('other',()=>{},'other').catchError({into:'issue'})
      .addFunction('read',s=>{seen.push([s.partial,s.issue?.caughtBy]);},'read')
      .addParallelForEach('each','each',{
        items:()=>[1,2],maxBranches:2,concurrency:1,into:'out',
        branch:()=>{const visit=lap;return flowChart('run',s=>{s.visit=visit;},'run').build();}
      }).loopTo('start'));
    await assert.rejects(loop.run({}),/two visits/);
    assert.deepEqual(seen,[[1,'attempt'],[2,undefined]]);
    assert.deepEqual(plain(loop.getSnapshot().sharedState.out).map(x=>x.visit),[2,2]);
    pass('batch loop rebuilds charts and only the owner clears its error');
  }
} finally {
  clearTimeout(timeout);
  Object.assign(console,saved);
}
assert.equal(tests,24);
console.log('PASS M 24 release controls across full and delta');
