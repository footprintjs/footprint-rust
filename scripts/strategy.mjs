// Only checkpoint bytes cross the process boundary. A failed or incompatible
// attempt must leave the previous checkpoint available to the host.
import assert from 'node:assert/strict';
import {binary, checkPin, trace, json} from './reference.mjs';
checkPin();
const run = binary('strategy');
let resumes = 0;
for (const encoding of ['full','delta']) {
  for (const answer of [true,false]) {
    let checkpoint;
    for (let start=0;start<1000;start+=250) {
      if (start===500) {
        const wrong = run({encoding,checkpoint,group:100});
        assert.match(wrong.error,/chart mismatch/);
        assert.equal(wrong.range,null);
        const failed = run({encoding,checkpoint,fail_at:start});
        assert.match(failed.error,/simulated worker failure/);
        assert.equal(failed.range,null);
      }
      const leg = run({encoding,checkpoint,group:start===500 ? 250 : undefined});
      assert.deepEqual(leg.range,[start,start+250]);
      if (start>0) resumes++;
      checkpoint = leg.checkpoint;
      const parsed = JSON.parse(checkpoint);
      const root = parsed.frames[0].run;
      assert.equal(root.state.summary.processed,start+250);
      assert.deepEqual(json(trace.stateAt(root.record,root.record.commitLog.length-1).state),root.state);
      assert.ok(Buffer.byteLength(checkpoint)<32768);
      if (start<750) {
        assert.equal(leg.question.kind,'workload');
        assert.deepEqual(leg.question.plan,{batched:250});
        assert.equal(leg.question.next,start+250);
      } else assert.deepEqual(leg.question,{id:'approve',count:503});
    }
    const changed = run({encoding,checkpoint,group:100,answer});
    assert.match(changed.error,/chart mismatch/);
    const result = run({encoding,checkpoint,answer});
    assert.equal(result.range,null);
    assert.deepEqual(result.state,{summary:{processed:1000,reviewCount:503},approved:answer,
      decision:answer?'accepted':'rejected'});
    assert.deepEqual(json(trace.stateAt(result.record,result.record.commitLog.length-1).state),result.state);
    assert.equal(result.record.commitLog.filter(c=>c.runtimeStageId.startsWith('finish#')).length,1);
  }
}
assert.equal(resumes,12);
console.log('PASS P 12 range resumes, 4 approvals or rejections, 4 failed workers, 8 changed plans');
