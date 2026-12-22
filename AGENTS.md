# Repository guidance

## Review updates from the Python upstream

When asked to update Rust behavior against the Python parity reference, use
[`update-pecron-upstream`](skills/update-pecron-upstream/SKILL.md). Treat the
full commit SHA in the README as the last completely reviewed baseline. Fetch
`attractify-logan/pecron-monitor` separately and compare its current `main`
with that baseline; do not merge the Python repository into this Rust checkout
or confuse it with the Rust repository's `upstream` remote.

Track the review in GUR before porting behavior. Use one epic for the complete
upstream range, child tasks for behavior changes and release checkpoints, and
dependencies for actual implementation prerequisites and cumulative release
order. The README baseline task must wait for every range task. A final
closeout task must depend on the README task and record the pushed commit and
green GitHub Actions run before the epic can close. Search GUR first and extend
an existing epic for the same baseline instead of creating duplicates.

Keep the README reference unchanged until every upstream commit has a verified
disposition and its required checks pass. Preserve unrelated working-tree
changes; stage only files belonging to this parity update. See the skill for
the complete procedure and verification requirements.
