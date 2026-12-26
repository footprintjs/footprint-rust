import { createRequire } from 'node:module';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { join, resolve } from 'node:path';
import { readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import assert from 'node:assert/strict';
export const root = fileURLToPath(new URL('../', import.meta.url));
export const spec = resolve(process.env.FOOTPRINT_SPEC ?? join(root, '../footprint-spec'));
export const runner = join(spec, 'runners/typescript');
export const reference = createRequire(join(runner, 'package.json'));
export const json = (v) => JSON.parse(JSON.stringify(v));
export const js = reference('footprintjs');
export const trace = reference('foottrace');

function digest(dir, files) {
  const h = createHash('sha256');
  for (const f of files.sort())
    h.update(f)
      .update('\0')
      .update(readFileSync(join(dir, f), 'utf8').replaceAll('\r\n', '\n'))
      .update('\0');
  return h.digest('hex');
}
function declarations(dir) {
  const files = readdirSync(dir, { recursive: true })
    .filter((f) => f.endsWith('.d.ts'))
    .map((f) => f.replaceAll('\\', '/'));
  assert.ok(files.length > 0);
  return { files: files.length, sha256: digest(dir, files) };
}
const { load } = await import(pathToFileURL(join(runner, 'bundle.mjs')));
function inventory() {
  const contract = load(spec);
  const pkg = reference('footprintjs/package.json');
  const base = join(runner, 'node_modules/footprintjs');
  const modules = {};
  for (const [key, value] of Object.entries(pkg.exports)) {
    if (key === './package.json') continue;
    const names =
      key === './zod'
        ? Array.from(
            readFileSync(join(base, value.require.default), 'utf8').matchAll(
              /Object\.defineProperty\(exports, "([^"]+)", \{ enumerable: true/g
            ),
            (m) => m[1]
          )
        : Object.keys(reference('footprintjs' + key.slice(1)));
    assert.ok(names.length);
    modules[key] = names.sort();
  }
  const cases = readdirSync(join(spec, 'cases'))
    .filter((f) => f.endsWith('.json'))
    .map((f) => 'cases/' + f);
  return {
    js: pkg.version,
    foottrace: reference('foottrace/package.json').version,
    contract: { version: contract.manifest.version, sha256: contract.digest },
    referenceFiles: digest(spec, [
      ...cases,
      'schema.json',
      'behavior.json',
      'runners/typescript/package-lock.json',
      'runners/typescript/execute.mjs',
      'runners/typescript/native.mjs',
      'runners/typescript/verify.mjs',
    ]),
    declarations: declarations(join(base, 'dist/types')),
    readerDeclarations: declarations(join(runner, 'node_modules/foottrace/dist/types')),
    modules,
    scopeMethods: [...reference('footprintjs/advanced').SCOPE_METHOD_NAMES].sort(),
    defaults: reference('footprintjs/advanced').DEFAULT_RUN_POLICY,
  };
}
export function checkPin() {
  const actual = inventory();
  const path = join(root, 'scripts/reference-lock.json');
  if (process.argv.includes('--update-pin'))
    writeFileSync(path, JSON.stringify(actual, null, 2) + '\n');
  assert.deepEqual(
    actual,
    JSON.parse(readFileSync(path, 'utf8')),
    'Reference drift. Review the API and case changes before updating the pin.'
  );
  console.log(
    'PASS reference',
    actual.js,
    actual.foottrace,
    Object.keys(actual.modules).length,
    'entry points',
    Object.values(actual.modules).flat().length,
    'exports',
    'contract', actual.contract.version
  );
}
export function binary(example) {
  const build = execFileSync(
    'cargo',
    ['build', '--locked', '--example', example, '--message-format=json'],
    { cwd: root, encoding: 'utf8' }
  );
  const bin = build
    .trim()
    .split('\n')
    .map(JSON.parse)
    .find((r) => r.target?.name === example && r.executable)?.executable;
  assert.ok(bin);
  return (data) =>
    JSON.parse(
      execFileSync(bin, [], {
        input: JSON.stringify(data),
        encoding: 'utf8',
        stdio: ['pipe', 'pipe', 'pipe'],
        maxBuffer: 64 * 1024 * 1024,
      })
    );
}
if (process.argv[1] === fileURLToPath(import.meta.url)) checkPin();
