// Local verification for the pinned sibling repositories. No publishing or network calls.
import { execFileSync } from 'node:child_process';

import assert from 'node:assert/strict';
import { checkPin, reference, root, runner, trace } from './reference.mjs';
function run(bin, args, cwd = root) {
  const out = execFileSync(bin, args, {
    cwd,
    stdio: ['ignore', 'pipe', 'inherit'],
    encoding: 'utf8',
    maxBuffer: 16 * 1024 * 1024,
  });
  process.stdout.write(out);
  return out;
}
checkPin();
run('cargo', ['fmt', '--all', '--check']);
run('cargo', ['clippy', '--locked', '--offline', '--all-targets', '--', '-D', 'warnings']);
for (const extra of [[], ['--release']]) {
  const result = run('cargo', ['test', '--offline', '--locked', ...extra]);
  const counts = [
    ...result.matchAll(
      /test result: ok\. (\d+) passed; (\d+) failed; (\d+) ignored; (\d+) measured; (\d+) filtered out/g
    ),
  ];
  assert.ok(counts.length);
  assert.ok(counts.every(([, , ...rest]) => rest.every((x) => Number(x) === 0)));
  const total = counts.reduce((n, m) => n + Number(m[1]), 0);
  assert.ok(total >= 260, 'Rust test inventory shrank');
  assert.match(result, /wrong_reviewer_leaves_the_original_question_open \.\.\. ok/);
  assert.match(result, /first_refusal_drains_active_workers_and_skips_the_queue \.\.\. ok/);
  assert.match(result, /another_answer_does_not_allocate_an_index_entry_per_finished_sibling \.\.\. ok/);
  assert.match(result, /completed_siblings_accept_reordered_paths_and_keep_exact_saved_bytes \.\.\. ok/);
  assert.match(result, /public_builders_compose_and_replay_after_lazy_item_failure \.\.\. ok/);
  assert.match(result, /batch_cap_respects_run_limit_and_stops_queued_work \.\.\. ok/);
  assert.match(result, /retry_keeps_only_final_writes_and_error_in_one_commit \.\.\. ok/);
  assert.match(result, /pending_resolver_obeys_deadline_and_cancellation \.\.\. ok/);
  assert.match(result, /l04_restart_uses_only_latest_and_base \.\.\. ok/);
  assert.match(result, /ordered_slots_move_each_input_once_even_if_the_first_worker_finishes_late \.\.\. ok/);
  assert.match(result, /typed_recovery_uses_the_original_pixels_while_only_counts_replay \.\.\. ok/);
  assert.match(result, /projected_batch_and_typed_recovery_keep_the_original_buffers \.\.\. ok/);
  assert.match(result, /direct_run_errors_share_the_named_stage_recovery_policy \.\.\. ok/);
  assert.match(result, /saved_review_replays_three_records_without_scoring_again \.\.\. ok/);
  assert.match(result, /changed_plan_is_rejected_before_any_more_work \.\.\. ok/);
  assert.match(result, /workload_controls_match_independent_counts_and_replay \.\.\. ok/);
  assert.match(result, /recovery_rejects_a_different_plan_then_replays_with_the_original \.\.\. ok/);
  console.log('PASS Q 4 workloads, 8 modes and changed-plan recovery', extra.length ? 'release' : 'debug');
  assert.match(result, /same_four_threads_handle_repeated_calls_and_join_on_drop \.\.\. ok/);
  assert.match(result, /saved_ranges_cross_worker_strategies_in_both_directions \.\.\. ok/);
  assert.match(result, /error_and_panic_drain_siblings_before_pool_reuse \.\.\. ok/);
  assert.match(result, /simultaneous_submissions_keep_separate_replies \.\.\. ok/);
  console.log('PASS R pool reuse, shutdown, errors, concurrent callers and recovery', extra.length ? 'release' : 'debug');
  assert.match(result, /flat_verification_does_not_materialize_replaced_arrays \.\.\. ok/);
  assert.match(result, /short_logs_and_single_writes_keep_compact_storage \.\.\. ok/);
  assert.match(result, /validation_matches_replay_for_valid_and_malformed_bundles \.\.\. ok/);
  assert.match(result, /single_pending_mapper_edit_survives_a_child_pause \.\.\. ok/);
  console.log('PASS S compact writes, replay validation, allocation limit and child resume', extra.length ? 'release' : 'debug');
  assert.match(result, /saved_mapper_edits_keep_null_delete_and_user_objects_distinct \.\.\. ok/);
  assert.match(result, /ambiguous_legacy_edits_stop_before_resume \.\.\. ok/);
  assert.match(result, /long_linear_checkpoints_load_resume_and_reject_changed_charts \.\.\. ok/);
  assert.match(result, /long_item_charts_survive_a_saved_batch_pause \.\.\. ok/);
  console.log('PASS checkpoint recovery, pending edits, legacy saves and long charts', extra.length ? 'release' : 'debug');
  console.log('PASS', total, 'Rust checks', extra.length ? 'release' : 'debug');
}
for (const encoding of ['full', 'delta']) {
  const [pixels, summary, projected] = ['pixels', 'summary', 'projected'].map(mode => JSON.parse(run('cargo', [
    'run', '--locked', '--offline', '--release', '--example', 'tile_records', '--', mode, encoding,
  ])));
  assert.equal(summary.tiles, 32);
  assert.equal(new Set(summary.scores).size, 32);
  assert.deepEqual(summary.scores, pixels.scores);
  assert.ok(summary.bytes * 20 <= pixels.bytes);
  assert.deepEqual(trace.stateAt(summary.summaryRecord, 0).state.batch, summary.scores);
  assert.deepEqual(projected.summaryRecord, summary.summaryRecord);
  assert.equal(projected.bytes, summary.bytes);
  assert.deepEqual(trace.stateAt(projected.summaryRecord, 0).state.batch, pixels.scores);
  console.log('PASS N typed batch', encoding, pixels.bytes, summary.bytes, 'projected', projected.bytes);
}
console.log('PASS L03 retained children allocation check');
const large = JSON.parse(run('cargo', [
  'run', '--locked', '--offline', '--release', '--example', 'scale', '--', '10000', '100', 'delta',
]));
assert.deepEqual([large.size, large.questions, large.mode], [10000, 100, 'delta']);
assert.ok(large.total_bytes > large.largest_bytes && large.largest_bytes > 0);
console.log('PASS K04 10000 ordered results, 100 saved resumes and parent replay');
const l04 = JSON.parse(run('cargo', [
  'run', '--locked', '--offline', '--release', '--example', 'scale', '--', '10000', '100', 'delta', 'compare',
]));
assert.deepEqual([l04.control.bases, l04.incremental.bases, l04.incremental.updates], [100, 1, 99]);
assert.ok(l04.incremental.written * 10 <= l04.control.written);
assert.ok(l04.incremental.read + l04.incremental.written < l04.control.read + l04.control.written);
console.log('PASS L04 100 exact restores, bytes written', l04.control.written, l04.incremental.written);
const upstream = run(process.execPath, ['--test', '--test-reporter=tap', '*.test.mjs'], runner);
assert.ok(Number(upstream.match(/# pass (\d+)\b/)?.[1]) >= 44, 'Shared test inventory shrank');
for (const kind of ['lazy-child','parallel-items','branch-write','branch-failure']) {
  for (const mode of ['live','restart']) {
    assert.match(upstream, new RegExp('^ok [0-9]+ - resume-' + kind + ' ' + mode + '$', 'm'));
  }
}
assert.match(upstream, /^ok [0-9]+ - the probe can link shared and per-crate Cargo outputs on every host$/m);
assert.match(upstream, /# skipped 0\b/);
for (const [name, pattern] of [
  ['v16', /PASS M 24 release controls/],
  ['b05/check', /^PASS B05 FootPrintJS (\S+) full and delta, fail-fast and best effort$/m],
  ['refusal', /PASS 18 corrected answers after refusal/],
  ['terminal-resume', /PASS JS-06 8 terminal resumes/],
  ['verify', /9\/9 Rust/],
  ['parity', /23\/23 live/],
  ['scenarios', /11 scenarios, 1 documented/],
  ['profiles', /PASS 72 capture/],
  ['boundaries', /PASS 8 JS helper resumes/],
  ['compatibility', /PASS H04 20 direct probes/],
  ['strategy', /PASS P 12 range resumes, 4 approvals or rejections, 4 failed workers, 8 changed plans/],
  ['composition', /PASS O 4 fresh Rust resumes, 2 automatic approvals, 3 replay layers, JS outcomes/],
  ['items', /PASS I02 1000 items/],
  ['generated', /PASS generated/],
]) {
  const result = run(process.execPath, ['scripts/' + name + '.mjs']);
  assert.match(result, pattern);
  if (name === 'b05/check') {
    assert.equal(result.match(pattern)[1], reference('footprintjs/package.json').version);
  }
  if (name === 'compatibility') {
    assert.match(result, /PASS H02 8 decision/);
    assert.match(result, /PASS H02 12 absent-read/);
    assert.match(result, /PASS H03 12 terminal/);
  }
  if (name === 'generated') assert.match(result, /PASS 12 terminal fork output mappers/);
  assert.equal((result.match(/^UNAVAILABLE /gm) ?? []).length, 0);
}
console.log('PASS pinned local verification. Known JS defects are reported separately.');
