# Engineering backlog

Agreed follow-up work that is important but deferred. Completed work belongs in
`CHANGELOG.md`. Rewritten on 9 November 2026: entries about the pre-lead task pipeline
(work-item discussion, the per-task planner, discussion intake states) and items fixed
since were removed; they remain in Git history. On 23 November 2026 chunked independent
review (`review/partitions.py`) and progress-aware repair (`workflows/recovery_policy.py`)
were found already built and removed here.

## Operations and security

- `codex-b` and `codex-c` point at home directories the executor cannot read. To use them in
  Vuzol, each needs its own login under `/var/lib/vuzol-provider-state/<id>`. Never copy a
  personal Codex home: two refresh owners break the login.
- Codex subscription quota (percent used, reset time) is not accounted. Codex calls are
  recorded at a flat minimum cost.
- Coding steps of Codex profiles cannot run on a remote node: their OAuth home must stay with
  one refresh owner. Pi coding can (`execution.nodes[].provider_parallelism`).

- Git 2.43 (production) refuses a local `ls-remote` of a repository owned by someone else;
  Git 2.49+ no longer checks ownership in upload-pack. The worktree guard test asserts that
  only where the installed Git does. Before a host Git upgrade, decide whether the copy of a
  source repository needs its own ownership check.

## Leads

- Leads have no MCP tools: Pi has no MCP client. Assistant and Codex workers do.

## Product ideas (owner, not scheduled)

- Leads create repositories in the owner's GitHub account and publish there. Access (token
  scope, per-repository, private by default) must be designed with the owner first.
- A Vuzol project whose lead builds connectors that other leads request, with a catalog and a
  way to hand it API keys.
- Assistant v2: proactive, gathers information itself and suggests work.
- Monitor sources that need credentials: X. (Gmail and Calendar are the assistant's,
  `vuzol.cli.google_login`.)

## Review and repair

### Agent efficiency

Built: every coding worker gets six short rules with its task (batched reconnaissance, bounded
reads, one dependency preflight, stopping once checks are green, no polling, no unchanged retry of a
failed command), and `execution.efficiency.measured` counts the waste of each CLI attempt. In a lead
turn an identical read is answered with a hint instead of being run again, and
`lead.turn_efficiency` logs rounds, reads, suppressed duplicates, tokens and wall time.

Left: a recorded baseline of both events, so that each later prompt or harness change is compared
and not assumed useful.

### Evaluation corpus for leads and planners

Built: `vuzol-lead-eval` with its 20-case corpus, and 18 cases from real requests in
`evals/realistic18.json` with their runner `evals/realistic18.py`. Both use the production requests
and contracts, and replay recorded answers.

Left: the owner's review of the reference decompositions (both corpora are
`awaiting_owner_review`), and a recorded baseline of the current models, three repeats per case, to
compare cheaper ones with.
