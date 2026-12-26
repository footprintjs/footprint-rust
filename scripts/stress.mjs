// Reuse built binaries. Stop on the first hang, panic or failed assertion.
import { execFileSync } from 'node:child_process';
import { root } from './reference.mjs';
const rounds = Number(process.env.ROUNDS ?? 20);
const tests = ['footprint_rs', 'phase_m', 'phase_n', 'phase_o', 'phase_p', 'phase_q', 'phase_r', 'phase_s', 'typed_api', 'answer_refusal', 'scale', 'checkpoints', 'checkpoint_recovery', 'items', 'compatibility', 'fail_fast', 'recovery', 'edges', 'observability', 'storage'];
const build = execFileSync(
  'cargo',
  [
    'test',
    '--locked',
    '--offline',
    '--no-run',
    '--message-format=json',
    '--lib',
    ...tests.slice(1).flatMap((t) => ['--test', t]),
  ],
  { cwd: root, encoding: 'utf8' }
);
const results = build
  .trim()
  .split('\n')
  .map(JSON.parse)
  .filter((r) => r.executable && tests.includes(r.target.name));
if (results.length !== tests.length || !Number.isSafeInteger(rounds) || rounds < 1)
  throw Error('missing stress binaries or rounds');
for (let i = 0; i < rounds; i++)
  for (const test of results)
    execFileSync(test.executable, ['--quiet'], {
      timeout: 15000,
      stdio: ['ignore', 'pipe', 'inherit'],
    });
console.log('PASS', rounds, 'rounds across', tests.join(', '));
