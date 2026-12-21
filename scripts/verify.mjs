// Run on the same cases and through the same Foottrace verifier as TypeScript.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readdirSync, readFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const root = dirname(dirname(fileURLToPath(import.meta.url)));
const spec = resolve(process.env.FOOTPRINT_SPEC ?? join(root, '../footprint-spec'));
const cases = join(spec, 'cases');
const { verify } = await import(pathToFileURL(join(spec, 'runners/typescript/verify.mjs')));
const files = readdirSync(cases).filter(f => f.endsWith('.json')).sort();
assert.ok(files.length, 'no shared cases');
const build = execFileSync('cargo', ['build', '--locked', '--example', 'chart', '--message-format=json'],
  { cwd: root, encoding: 'utf8' });
const binary = build.trim().split('\n').map(line => JSON.parse(line))
  .find(row => row.target?.name === 'chart' && row.executable)?.executable;
assert.ok(binary, 'missing chart executable');
let passed = 0;
for (const file of files) {
  const fixture = JSON.parse(readFileSync(join(cases, file), 'utf8'));
  try {
    const output = execFileSync(binary, [], { encoding: 'utf8', input: JSON.stringify(fixture.chart) });
    verify(JSON.parse(output), fixture);
    console.log('PASS', file);
    passed++;
  } catch (err) {
    console.error('FAIL', file, err);
    process.exitCode = 1;
  }
}
console.log(`${passed}/${files.length} Rust records passed the shared verifier and Foottrace replay.`);
