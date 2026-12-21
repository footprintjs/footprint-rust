// Compare independent, hand-written Rust flows with live JS execution.
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { join, resolve } from 'node:path';
const root = fileURLToPath(new URL('../', import.meta.url));
const spec = resolve(process.env.FOOTPRINT_SPEC ?? join(root, '../footprint-spec'));
const require = createRequire(join(spec, 'runners/typescript/package.json'));
const {
  flowChart,
  FlowChartExecutor,
  select,
  decide,
  interrupt,
  listMounts,
  derive,
  ref,
  decideFromFacts,
  decisionRecord,
} = require('footprintjs');
const { stateAt, readStoredRecord } = require('foottrace');
assert.equal(require('footprintjs/package.json').version, '15.3.0');
const seed = () =>
  flowChart(
    'seed',
    (s) => {
      s.n = 2;
    },
    'seed'
  );
const finish = (b) =>
  b.addFunction(
    'end',
    (s) => {
      s.done = true;
    },
    'end'
  );
function selection(limit) {
  return finish(
    seed()
      .addSelectorFunction(
        'pick',
        (s) =>
          select(s, [
            { when: { n: { gte: limit } }, then: 'a' },
            { when: { n: { gte: limit - 1 } }, then: 'b' },
          ]),
        'pick'
      )
      .addFunctionBranch('a', 'a', (s) => {
        s.val = 1;
      })
      .addFunctionBranch('b', 'b', (s) => {
        s.val = 2;
      })
      .end()
  );
}
const tokens = [];
const derived = () =>
  flowChart(
    'seed',
    (s) => {
      s.n = 2;
      s.min = 1;
    },
    'seed'
  ).addFunction(
    'test',
    (s) => {
      derive(s, 'enough', { n: { gte: ref('min') } });
    },
    'test'
  );
const flows = {
  'child-args': seed().addSubFlowChartNext(
    'calc',
    flowChart(
      'inner',
      (s) => {
        s.args = s.$getArgs();
        s.other = s.base;
      },
      'inner'
    ).build(),
    'calc',
    { inputMapper: (s) => ({ base: s.n }), outputMapper: (s) => ({ out: s.other }) }
  ),
  derive: derived(),
  'derive-hidden': derived(),
  mounted: finish(
    seed().addSubFlowChartNext(
      'calc',
      flowChart(
        'plus',
        (s) => {
          s.value = s.base + 1;
        },
        'plus'
      ).build(),
      'calc',
      { inputMapper: (s) => ({ base: s.n }), outputMapper: (s) => ({ sum: s.value }) }
    )
  ),
  interrupt: finish(
    seed().addFunction(
      'review',
      (s) => {
        s.amount = 5;
        s.approved = interrupt(s, { reason: 'ok?' });
      },
      'review'
    )
  ),
  'no-op': flowChart(
    'seed',
    (s) => {
      s.n = 2;
      s.a = { k: 1 };
      s.x = [1];
      s.y = [{ v: 1 }];
    },
    'seed'
  ).addFunction(
    'edit',
    (s) => {
      s.n = 2;
      s.a = { k: 1 };
      s.x = [1];
      s.$update('y', [{ v: 1 }]);
      s.$delete('missing');
    },
    'edit'
  ),
  schema: seed().contract({ input: { type: 'object' }, output: { type: 'object' } }),
  bounded: seed()
    .retry({ attempts: 3, timeoutMs: 500, backoffMs: 5 })
    .addFunction(
      'work',
      (s) => {
        s.done = true;
      },
      'work'
    )
    .retry({ attempts: 1, timeoutMs: 300 })
    .budget(2000),
  input: flowChart(
    'get',
    (s) => {
      s.a = s.$getArgs().x;
      s.b = s.$getEnv().y;
    },
    'get'
  ).tag('mark'),
  selector: selection(2),
  'single-selector': selection(3),
  'empty-selector': selection(4),
  decision: seed()
    .addDeciderFunction(
      'route',
      (s) => decide(s, [{ when: { n: { in: [1, 2] } }, then: 'ok' }], 'no'),
      'route'
    )
    .addFunctionBranch('ok', 'ok', (s) => {
      s.yes = true;
    })
    .addFunctionBranch('no', 'no', (s) => {
      s.yes = false;
    })
    .end(),
  retry: seed()
    .addFunction(
      'try',
      (s) => {
        s.attempt = s.$attempt().attempt;
        if (s.attempt === 1) {
          s.discard = true;
          throw Error('retry');
        }
      },
      'try'
    )
    .retry({ attempts: 2 }),
  call: seed().addFunction(
    'call',
    async (s) => {
      s.answer = await s.$call(
        'read',
        (c) => {
          if (c.attempt === 1) throw Error('again');
          return 42;
        },
        { attempts: 2 }
      );
    },
    'call'
  ),
  stream: seed().addStreamingFunction(
    'ask',
    (s, _, emit) => {
      emit('a');
      emit('b');
      s.answer = 'ab';
    },
    'ask',
    'reply'
  ),
  pause: finish(
    seed().addPausableFunction(
      'wait',
      {
        execute(s) {
          s.before = 1;
          return { pause: true, data: 'ready' };
        },
        resume(s, v) {
          s.chosen = v;
        },
      },
      'wait'
    )
  ),
  arrays: flowChart(
    'load',
    (s) => {
      s.obj = { a: [1, 2] };
      s.list = [1, 1];
    },
    'load'
  ).addFunction(
    'edit',
    (s) => {
      s.$update('obj', { a: [1, 3, 3] });
      s.$update('list', [1, 2, 2]);
    },
    'edit'
  ),
  failure: finish(
    seed().addListOfFunction([
      {
        id: 'a',
        name: 'a',
        fn: (s) => {
          s.partial = 1;
          throw Error('expected');
        },
      },
      {
        id: 'b',
        name: 'b',
        fn: (s) => {
          s.ok = true;
        },
      },
    ])
  ),
  'early-break': finish(
    seed().addFunction(
      'stop',
      (s) => {
        s.exit = true;
        s.$break('done');
      },
      'stop'
    )
  ),
  redacted: seed().addFunction(
    'hide',
    (s) => {
      s.$setValue('token', 'example', true);
    },
    'hide'
  ),
  lazy: finish(
    seed().addLazySubFlowChartNext(
      'calc',
      () =>
        flowChart(
          'plus',
          (s) => {
            s.value = s.base + 1;
          },
          'plus'
        ).build(),
      'calc',
      { inputMapper: (s) => ({ base: s.n }), outputMapper: (s) => ({ sum: s.value }) }
    )
  ),
  items: finish(
    flowChart(
      'load',
      (s) => {
        s.list = [1, 2, 3];
      },
      'load'
    ).addParallelForEach('each', 'each', {
      items: (s) => s.list,
      maxBranches: 2,
      into: 'out',
      branch: () =>
        flowChart(
          'work',
          (s) => {
            s.answer = s.item * 2;
          },
          'work'
        ).build(),
    })
  ),
};
const native = JSON.parse(
  execFileSync(
    'cargo',
    ['run', '--locked', '--quiet', '--example', 'parity', '--', ...Object.keys(flows)],
    { cwd: root, encoding: 'utf8' }
  )
);
const json = (value) => JSON.parse(JSON.stringify(value));
function comparable(record, branches) {
  const log = json(record.commitLog);
  for (const entry of log) {
    for (const key of ['idx', 'stageId', 'stage']) delete entry[key];
    for (const key of ['overwrite', 'updates', 'redactedPaths'])
      if (!Object.keys(entry[key] ?? {}).length) delete entry[key];
  }
  const rank = (b) => branches.indexOf(b.runtimeStageId.split('#')[0]);
  const start = log.findIndex((b) => rank(b) >= 0);
  if (start !== -1) {
    let end = start;
    while (end < log.length && rank(log[end]) >= 0) end++;
    log.splice(start, end - start, ...log.slice(start, end).sort((a, b) => rank(a) - rank(b)));
  }
  return { initialState: record.initialState, commitLog: log };
}
function compare(actual, state, record, branches = []) {
  assert.deepEqual(actual.state, json(state));
  function history(source) {
    const states = [source.initialState];
    for (let i = 0; i < source.commitLog.length; i++) {
      const replay = stateAt(json(source), i);
      assert.equal(replay.skipped, undefined);
      states.push(json(replay.state));
    }
    return states;
  }
  assert.deepEqual(history(actual.record), actual.prefixes);
  if (!branches.length) assert.deepEqual(history(record), actual.prefixes);
  else history(record);
  for (const source of [actual.record, record]) {
    const replay = stateAt(json(source), source.commitLog.length - 1);
    assert.equal(replay.skipped, undefined);
    assert.deepEqual(json(replay.state), actual.state);
  }
  assert.deepEqual(comparable(actual.record, branches), comparable(record, branches));
}
const facts = [2, 10, 0].map((n) => {
  const d = decideFromFacts(
    [
      { when: { n: { gt: 4 } }, then: 'big', label: 'gt4' },
      { when: { n: { in: [1, 2] } }, then: 'yes' },
    ],
    { n },
    'no'
  );
  return [d, decisionRecord(d.evidence)];
});
assert.deepEqual(native.facts, json(facts));
console.log('PASS 3 standalone decisions with redacted evidence');
let passed = 0;
for (const [name, builder] of Object.entries(flows)) {
  const report = console.error,
    warn = console.warn,
    info = console.info;
  try {
    const built = builder.build();
    const exe = new FlowChartExecutor(built, {
      commitValues: 'delta',
      writeProvenance: 'reads-prefix',
      streamHandlers: { onToken: (_, token) => tokens.push(token) },
    });
    if (name === 'derive-hidden') exe.setRedactionPolicy({ keys: ['n'] });
    if (name === 'redacted') exe.setRedactionPolicy({ keys: ['token'] });
    if (name === 'failure') console.info = console.warn = console.error = () => {}; // JS logs this deliberately failing sibling.
    await exe.run(
      name === 'child-args'
        ? { input: { q: 1 } }
        : name === 'input'
        ? { input: { x: 5 }, env: { y: 'west' } }
        : {}
    );
    const question = exe.getCheckpoint()?.pauseData ?? null;
    if (exe.isPaused()) await exe.resume(exe.getCheckpoint(), 'yes');
    const snapshot = exe.getSnapshot({ redact: name !== 'derive' });
    const rust = native[name];
    assert.deepEqual(
      rust.metadata,
      json({
        spec: builder.toSpec(),
        mounts: listMounts(built),
        mcp: built.toMCPTool(),
        openapi: built.toOpenAPI(),
        budget: built.timeBudget(),
      })
    );
    assert.deepEqual(rust.question, question);
    assert.deepEqual(rust.tokens, name === 'stream' ? tokens : []);
    const siblings =
      name === 'items'
        ? ['each~0', 'each~1']
        : ['selector', 'failure'].includes(name)
        ? ['a', 'b']
        : [];
    compare(rust, snapshot.sharedState, snapshot, siblings);
    const results = snapshot.subflowResults ?? {};
    const paths = Object.keys(results).filter(
      (k) =>
        !k.includes('#') ||
        (results[k].treeContext !== results[k.split('#')[0]]?.treeContext &&
          JSON.stringify(results[k].treeContext.history) !==
            JSON.stringify(results[k.split('#')[0]]?.treeContext.history))
    );
    assert.deepEqual(Object.keys(rust.children).sort(), paths.sort());
    for (const path of paths) {
      const ctx = snapshot.subflowResults[path].treeContext;
      compare(rust.children[path], ctx.globalContext, {
        initialState: ctx.initialState,
        commitLog: ctx.history,
      });
    }
    const stored = readStoredRecord(rust.entries);
    assert.deepEqual(stored.unread, []);
    const session = rust.entries.at(-1).address.logRunId;
    for (const log of stored.logs.values()) {
      assert.ok(log.complete, 'incomplete log ' + JSON.stringify(log.address));
      assert.deepEqual(log.gaps, []);
      const saved = stateAt(log.source(), log.commitLog.length - 1);
      assert.equal(saved.skipped, undefined);
      if (log.address.logRunId !== session) continue;
      const stage = log.address.drillPath.at(-1)?.split('#')[0];
      assert.deepEqual(json(saved.state), stage ? rust.children[stage].state : rust.state);
    }
    assert.ok(stored.root(session));
    ++passed;
    console.log('PASS', name);
  } catch (e) {
    report('FAIL', name, e.message);
    process.exitCode = 1;
  } finally {
    console.error = report;
    console.warn = warn;
    console.info = info;
  }
}
console.log(`${passed}/${Object.keys(flows).length} live comparisons`);

const inspection = JSON.parse(
  execFileSync('cargo', ['run', '--locked', '--quiet', '--example', 'inspection'], {
    cwd: root,
    encoding: 'utf8',
  })
);
const replay = stateAt(inspection, inspection.commitLog.length - 1);
assert.equal(replay.skipped, undefined);
assert.deepEqual(json(replay.state), {
  load: ['sample-1', 1048576],
  runs: { mean: { value: 127.5 }, clipped: { value: 4096 } },
  summarize: { mean: 127.5, clipped: 4096 },
  review: { Review: { clipped: 4096 } },
});
console.log('PASS typed Rust chart replay through Foottrace');
