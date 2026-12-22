# caiq — Queue

<!-- ccid:security:begin (rendered by ccid render; do not edit by hand) -->
**Security and dependencies:** watched by Renovate (with OSV vulnerability alerts); an update is merged only when its tests pass. See the [security policy](SECURITY.md).
<!-- ccid:security:end -->

Letter `q` (Queue) of `corbet-ai/cai`.

An order that finds its offers exhausted, or its lanes busy, is not dropped. It
waits in `queue.jsonl` and is claimed again when it is due.

This queue holds waits for AI capacity only. Work items, what they depend on and
how they land are the ledger of `cida`; jobs are `caij`'s journal; a slot is
`cais`'s. `caiq` runs nothing and watches nothing: a caller claims.

## Commands

```sh
caiq --queue q.jsonl enqueue --id q-1 --job-id job-1 --kind act --zone public --type this-tier-wait
caiq --queue q.jsonl list --json
caiq --queue q.jsonl peek
caiq --queue q.jsonl claim --json
caiq --queue q.jsonl release --id q-1 --reason retry_escalate
caiq --queue q.jsonl cancel --id q-1
caiq --queue q.jsonl reconcile --id q-1 --plan plan.json
caiq --queue q.jsonl reconcile --jobs jobs.jsonl
```

With `--jobs <caij journal>`, `enqueue` takes only a job that is there and
unfinished; what is not given comes from it, and `--zone` may only be stricter than
the job's. A zone nobody names is `confidential`. A job has one entry at a time: a claimed one waits again by `release`.

Exit `0` ok, `1` error or nothing due, `2` usage.

## The journal

One whole entry per line, the last line of an entry wins. Lines are appended
under `queue.jsonl.lock`; a change that reads first also holds `queue.jsonl.txn`,
so two callers never claim one entry. A line a writer never finished is set
aside; a whole line that is no entry stops the command, because skipping it
would drop a job.

## Order and waking

A claim takes, of the waiting entries that are due: the highest
`escalation_level`, then the highest `priority`, then the longest queued.

An entry with `earliest_wakeup_at` is due from that time. Without one it is due
at once, except `lanes_busy`: a lane frees at no known time, so it waits until
something wakes it. A claimed entry stays `dispatched`; it comes back through a
release, and a release for `retry_escalate` raises its level. No offer is kept,
not even the one `cail` names on escalation: offers change while an entry waits,
so only `escalation_level` is kept and the offer is chosen fresh at the claim.

## Reconciling

`reconcile --plan` takes what `caim match --json` says now for an entry's order
(`caim` reads the slots of `cais`). `take` or `upgrade` wakes it. `wait` with a
reset time sets that time; `wait` without one makes it a lane wait. With no
eligible offer the entry is left as it is, for its caller to cancel or retry.

`reconcile --jobs` ends the waits of jobs that have ended: `cancelled` for a
cancelled job, `expired` for one that landed, was fixed or failed. Nothing else
expires: an entry is never dropped for its age.

## Licence

LGPL-3.0-only WITH LGPL-3.0-linking-exception (see `LICENSE` and `LICENSES/`).
