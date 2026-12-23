// Each Rust leg runs in a new OS process. JS uses a fresh executor and a
// JSON round trip. Compare outcomes while keeping each native save format.
import assert from 'node:assert/strict';
import { binary, checkPin, js, json, trace } from './reference.mjs';

checkPin();
const rust = binary('image_review');
const id = dataset => dataset === 'clear' ? 'synthetic-clear-v1' : 'synthetic-tiles-v1';
const summary = dataset => ({processed: 1000, reviewCount: dataset === 'clear' ? 0 : 503});
const expected = (dataset, approved) => ({
  batchId: id(dataset), summary: summary(dataset), approved, decision: approved ? 'accepted' : 'rejected',
});
const replay = record => json(trace.stateAt(record, record.commitLog.length - 1).state);
const calls = leg => [leg.batches, leg.tiles, leg.finishes];

function inspect(run) {
  const child = run.children.score;
  assert.deepEqual(Object.keys(run.children), ['score']);
  assert.deepEqual(replay(run.record), run.state);
  assert.deepEqual(replay(child.record), child.state);
  assert.deepEqual(Object.keys(child.state).sort(), ['chartRecord', 'source', 'summary']);
  assert.equal(child.state.source, run.state.batchId);
  assert.deepEqual(child.state.summary, run.state.summary);
  assert.deepEqual(replay(child.state.chartRecord), {tiles: 1000, counts: run.state.summary});
}

function checkCompact(value) {
  if (Array.isArray(value)) assert.ok(value.length < 256, 'unexpected bulk array');
  if (typeof value === 'string') assert.ok(value.length < 256, 'unexpected large string');
  if (value && typeof value === 'object') Object.values(value).forEach(checkCompact);
}

async function reference(dataset, commitValues, direct, checkpoint, answer) {
  let batches = 0, tiles = 0, finishes = 0;
  const child = js.flowChart('count', async s => {
    batches++;
    assert.equal(checkpoint, undefined, 'JS rescored the input');
    assert.equal(s.source, id(dataset));
    let reviewCount = 0;
    for (let i = 0; i < 1000; i++) {
      const pixels = Uint8Array.from({length: 256}, (_, j) => dataset === 'clear' ? 255 : (i + j) % 251);
      const bright = pixels.reduce((n, pixel) => n + Number(pixel > 127), 0);
      if (bright < 125) reviewCount++;
      tiles++;
    }
    s.counts = {processed: tiles, reviewCount};
  }, 'count').build();
  const flow = js.flowChart('load', s => { s.batchId = id(dataset); }, 'load')
    .addSubFlowChartNext('score', child, 'score', {
      inputMapper: s => ({source: s.batchId}),
      outputMapper: result => ({summary: result.counts}),
    })
    .addFunction('review', s => {
      s.approved = !s.summary.reviewCount || (direct ?? js.interrupt(s, {id: 'approve', count: s.summary.reviewCount}));
    }, 'review')
    .addFunction('finish', s => {
      finishes++;
      s.decision = s.approved ? 'accepted' : 'rejected';
    }, 'finish').build();
  const executor = new js.FlowChartExecutor(flow, {commitValues});
  if (checkpoint) await executor.resume(json(checkpoint), answer);
  else await executor.run({});
  const snapshot = executor.getSnapshot();
  const state = json(snapshot.sharedState);
  assert.deepEqual(replay(snapshot), state);
  return {state, batches, tiles, finishes, point: executor.isPaused() ? executor.getCheckpoint() : null};
}

for (const encoding of ['full', 'delta']) {
  const request = {dataset: 'mixed', encoding};
  for (const answer of [true, false]) {
    const paused = rust(request);
    const jsPaused = await reference('mixed', encoding);
    const saved = JSON.parse(paused.checkpoint);
    assert.ok(Buffer.byteLength(paused.checkpoint) < 32 * 1024);
    checkCompact(saved);
    assert.deepEqual(saved.pauseData, {id: 'approve', count: 503});
    const before = saved.frames[0].run;
    inspect(before);
    assert.ok(jsPaused.point);
    assert.deepEqual(before.state, jsPaused.state);
    for (const leg of [paused, jsPaused]) assert.deepEqual(calls(leg), [1, 1000, 0]);

    const resumed = rust({...request, checkpoint: paused.checkpoint, answer});
    const jsResumed = await reference('mixed', encoding, undefined, jsPaused.point, answer);
    const direct = rust({...request, answer});
    const jsDirect = await reference('mixed', encoding, answer);
    for (const leg of [resumed, jsResumed]) assert.deepEqual(calls(leg), [0, 0, 1]);
    for (const leg of [direct, jsDirect]) assert.deepEqual(calls(leg), [1, 1000, 1]);
    assert.deepEqual(resumed.run.children, before.children);
    for (const leg of [direct, resumed]) inspect(leg.run);
    for (const state of [direct.run.state, resumed.run.state, jsDirect.state, jsResumed.state])
      assert.deepEqual(state, expected('mixed', answer));
    assert.equal(jsResumed.point, null);
  }
  const clear = rust({dataset: 'clear', encoding});
  const jsClear = await reference('clear', encoding);
  inspect(clear.run);
  for (const leg of [clear, jsClear]) assert.deepEqual(calls(leg), [1, 1000, 1]);
  assert.deepEqual(clear.run.state, expected('clear', true));
  assert.deepEqual(jsClear.state, clear.run.state);
}
console.log('PASS O 4 fresh Rust resumes, 2 automatic approvals, 3 replay layers, JS outcomes');
