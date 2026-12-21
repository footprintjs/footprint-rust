import { js } from './reference.mjs';
import assert from 'node:assert/strict';
const mode = process.argv[2] ?? 'delta';
const data = Array.from({ length: 512 }, (_, i) => i);
const chart = js
  .flowChart(
    'seed',
    (s) => {
      s.data = data.slice();
    },
    'seed'
  )
  .addFunction(
    'extend',
    (s) => {
      s.data.push(512);
    },
    'extend'
  )
  .addFunction(
    'sum',
    (s) => {
      s.total = s.data.reduce((a, b) => a + b, 0);
    },
    'sum'
  )
  .build();
const times = [];
let bytes;
for (let i = 0; i < 550; i++) {
  const start = performance.now();
  const e = new js.FlowChartExecutor(chart, { commitValues: mode });
  await e.run({});
  if (i >= 50) times.push((performance.now() - start) * 1000);
  if (!i) {
    const { sharedState, initialState, commitLog } = e.getSnapshot();
    assert.equal(sharedState.total, 131328);
    bytes = Buffer.byteLength(JSON.stringify({ initialState, commitLog }));
  }
}
times.sort((a, b) => a - b);
console.log(
  JSON.stringify({
    engine: 'JS',
    mode,
    medianUs: times[249],
    p95Us: times[474],
    runsPerSecond: Math.floor(500e6 / times.reduce((a, b) => a + b, 0)),
    bytes,
  })
);
