---
name: update-pecron-upstream
description: Review new commits from the Python pecron-monitor upstream against this Rust repository's README parity baseline, track and implement needed changes in GUR, then update the baseline and verify the pushed commit in GitHub Actions.
---

# Update Rust parity from Python upstream

Use this skill when asked to review or port newer behavior from
[`attractify-logan/pecron-monitor`](https://github.com/attractify-logan/pecron-monitor)
into this Rust repository. The complete upstream repository is separate from
this checkout. Its source is not the Rust repository's Git remote named
`upstream`.

## Establish the comparison range

1. Read the full Python commit SHA and link from the parity paragraph in
   `README.md`. Treat that SHA as the last fully reviewed baseline, not as a
   claim that every upstream feature is identical.
2. Inspect `git status --short --branch` and preserve existing edits. Never
   merge, reset, or check out the Python repository into this worktree. Fetch
   its current `main` into `FETCH_HEAD` without merging:

   ```sh
   git fetch https://github.com/attractify-logan/pecron-monitor.git main
   git rev-parse FETCH_HEAD
   ```

3. Confirm the README SHA exists in the Python repository and is an ancestor of
   the fetched tip. If the baseline is missing, unrelated, or newer than the
   tip, stop and report the mismatch instead of guessing a range. If the tip
   equals the baseline, report that there are no new upstream commits.
4. Inspect the complete range in chronological order. Use `git log`, the
   per-commit patches and tests, and the aggregate diff. Record every commit's
   SHA, changed files, behavior, regression coverage, and disposition. Do not
   rely on release notes alone; release/version bumps are checkpoints, not
   behavior.

   ```sh
   PYCRON_BASELINE_SHA='paste-the-full-sha-from-README-here'
   git log --reverse --format='%H %s' "${PYCRON_BASELINE_SHA}..FETCH_HEAD"
   git diff --stat "${PYCRON_BASELINE_SHA}..FETCH_HEAD"
   git diff "${PYCRON_BASELINE_SHA}..FETCH_HEAD"
   ```

## Plan and track the work in GUR

Before porting code, search GUR for the same repository and commit range.
Reuse or extend an existing open epic when it already covers the range. Avoid
duplicate epics and tasks.

For a new range, create a GUR epic that names the baseline and fetched tip.
Create child tasks for each meaningful behavior change, plus release-marker
checkpoint tasks when they help establish cumulative coverage. Each child must
name upstream source commits and tests, Rust starting points, intended behavior,
and concrete verification. Create dependency edges for real technical
prerequisites and cumulative release order; do not serialize unrelated tasks.
Make every range child block epic closure.

Create a README baseline task that depends on every behavior and checkpoint
task. It must be the final documentation change in the range. Add a final
publish/CI closeout task that depends on the README task and also blocks epic
closure. The closeout records the pushed commit SHA and GitHub Actions run, and
cannot close until every required job is green. If the range already has a
README task but no publish/CI closeout task, add the missing closeout and link
the dependencies.

If GUR is unavailable, keep a clear local task list and report that the GUR
epic could not be filed; do not claim it was filed.

## Compare and implement

For every upstream commit, inspect the current Rust implementation and existing
contracts before changing code. Port only behavior that is missing or
incorrect. When Rust intentionally differs, record the reason and a test or
other evidence in the relevant GUR task. Keep the README baseline at its old
SHA until all commits in the range have a reviewed disposition.

Use fixtures, fake peers, and hardware-free tests. Do not require live Pecron
devices or credentials. Add focused regression coverage for any behavior that
is ported, then run the relevant checks for the touched code. Before closeout,
run the repository's full CI-equivalent checks from `.github/workflows/ci.yml`,
including formatting, locked all-feature checks/tests, lint, package and
platform-specific build checks where available. Address failures before
proceeding.

## Update the reference and close out

After every range child and release checkpoint is verified, close the README
task by changing only the parity reference to the exact full SHA at the fetched
tip. Make the visible SHA and linked GitHub commit URL agree. Keep the existing
experimental notice and avoid implying complete parity beyond what the review
supports. Preserve earlier SHAs in historical notes. Run the project's
Markdown link checker and confirm the reference resolves to the intended
upstream commit.

Commit and push only when the current request authorizes publication. Stage
only files belonging to this parity update; preserve all unrelated working-tree
changes. Record the commit SHA and pushed branch. Inspect the GitHub Actions run
for that exact SHA and wait for every required job in the repository's CI
workflow to finish successfully. If a required job fails, track and fix the
cause, push the correction, and verify the resulting run. Close the GUR
publish/CI task and epic only after the README reference, pushed commit, and
green Actions run are verified.

## Report

Summarize the compared SHA range, ported behavior and intentional divergences,
tests/checks run, GUR epic and closeout task IDs, README reference, pushed SHA,
and GitHub Actions result. Clearly identify any pending or unavailable check.
