// Run on the target host. Keep a readable log and a machine-readable result
// even when one suite fails. All dependencies must already have been fetched.
import { execFileSync, spawn } from 'node:child_process';
import { createWriteStream, mkdirSync, writeFileSync } from 'node:fs';
import { arch, platform, release } from 'node:os';
import { resolve, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
const dir = resolve(process.env.G05_EVIDENCE || join(root, 'target', 'g05'));
mkdirSync(dir, { recursive: true });
const env = { ...process.env, CARGO_NET_OFFLINE: 'true', G05_EVIDENCE: dir };
const report = {
  platform: platform(), arch: arch(), kernel: release(), node: process.version,
  commit: env.GITHUB_SHA ?? null, status: 'failed', suites: [],
};
function command(bin, args) {
  return execFileSync(bin, args, { encoding: 'utf8', cwd: root, env }).trim();
}
async function suite(name, args = ['scripts/' + name + '.mjs']) {
  const log = createWriteStream(join(dir, name + '.log'));
  const child = spawn(process.execPath, args, {
    cwd: root, env, stdio: ['ignore', 'pipe', 'pipe'],
  });
  const summaries = [];
  let partial = '';
  child.stdout.on('data', data => {
    log.write(data);
    process.stdout.write(data);
    const lines = (partial + data.toString()).split(/\r?\n/);
    partial = lines.pop();
    summaries.push(...lines.filter(line =>
      /^(PASS (\d+ (Rust checks|rounds|corrected answers|capture|masked|terminal fork)|generated seeds|checkpoint recovery|B05 |S |R |Q |P |O |N typed batch |M 24 |H0[234] |I02 |K04 |L03 |L04 |JS-06 |reference |pinned)|\d+\/\d+ |UNAVAILABLE |KNOWN |# (pass|skipped) |\d+ scenarios)/.test(line)
    ));
  });
  child.stderr.on('data', data => { log.write(data); process.stderr.write(data); });
  const exit = await new Promise((done, fail) => {
    child.on('error', fail);
    child.on('close', done);
  });
  await new Promise(done => log.end(done));
  report.suites.push({ name, exit, summaries });
  if (exit !== 0) throw Error(name + ' failed with status ' + exit);
}
try {
  const info = command('rustc', ['-vV']);
  console.log(info);
  report.rust = /^release: (.+)$/m.exec(info)?.[1];
  report.host = /^host: (.+)$/m.exec(info)?.[1];
  report.cargo = command('cargo', ['-V']);
  if (!report.host || !report.rust) throw Error('Missing Rust host or version');
  if (env.G05_RUST && env.G05_RUST !== report.rust) throw Error('Wrong Rust toolchain');
  if (env.G05_HOST && env.G05_HOST !== report.host) throw Error('Wrong native host');
  if (env.CARGO_BUILD_TARGET && env.CARGO_BUILD_TARGET !== report.host)
    throw Error('Cross-compilation cannot count as native execution');
  for (const name of ['check', 'stress']) await suite(name);
  const spec = resolve(env.FOOTPRINT_SPEC ?? join(root, '../footprint-spec'));
  await suite('contract', [join(spec,'runners/typescript/run.mjs'),root,join(dir,'contract')]);
  report.status = 'passed';
} catch (error) {
  report.error = error.message;
  process.exitCode = 1;
} finally {
  writeFileSync(join(dir, 'result.json'), JSON.stringify(report, null, 2) + '\n');
  console.log('G05', report.platform, report.host, report.rust, report.status, report.error ?? '');
}
