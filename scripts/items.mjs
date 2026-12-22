// Each call to binary()'s runner starts a separate native process. Only the
// saved checkpoint, answer and encoding cross the process boundary.
import assert from 'node:assert/strict';
import { binary, checkPin, trace } from './reference.mjs';
checkPin();
const run = binary('item_recovery');
const approvals = [7, 301, 999];
for (const encoding of ['full', 'delta']) {
  let leg = run({ encoding });
  assert.deepEqual(leg.counts, [1000, 1000, 0]);
  const expected = Array.from({ length: 1000 }, (_, i) => 2 * i);
  for (const i of approvals) {
    const cp = leg.checkpoint;
    assert.equal(cp.version, 3);
    assert.equal(cp.pausedStageId, 'each~' + i + '/review');
    assert.equal(cp.pauseData, i);
    assert.equal(Object.keys(cp.frames[0].run.children).length, 997 + approvals.indexOf(i));
    expected[i] = 10000 + i;
    leg = run({ encoding, checkpoint: cp, answer: expected[i] });
    assert.deepEqual(leg.counts, [1, 0, i === approvals.at(-1) ? 1000 : 0]);
  }
  assert.equal(leg.state.done, true);
  assert.deepEqual(leg.state.scores, expected);
  const log = leg.record.commitLog;
  assert.equal(log.filter(b => b.runtimeStageId.startsWith('each#')).length, 1);
  assert.deepEqual(trace.stateAt(leg.record, log.length - 1).state, leg.state);
}
console.log('PASS I02 1000 items, 997 finished before resume, 3 fresh processes per encoding, Foottrace replay');
