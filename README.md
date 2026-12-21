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
release, and a release for `retry_escalate` raises its level.

## Licence

LGPL-3.0-only WITH LGPL-3.0-linking-exception (see `LICENSE` and `LICENSES/`).
