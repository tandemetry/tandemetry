# ADR-009: Line-level rework from diff hunks

- Status: Accepted
- Date: 2026-12-12

## Context
The week-5 audit ([2026-12-12](../audits/2026-12-12.md), finding 1) measured `rework_rate` near
1.0 on ordinary repositories: rework counted any later change to the same file, and shared files
(a router, a settings module) are touched by most pull requests, so the metric could not tell agent
work from human work. Ignoring lock files, Markdown and `docs/` helped, but the public report needs
a definition that holds on code. GitHub's `/pulls/{n}/files`, which backfill and the normalizer
already call, returns each file's unified diff (`patch`); we dropped it. Metrics stay
deterministic (ADR-003) and are recomputed on read (ADR-005, ADR-006).

## Decision
A merge event keeps, per file, the line ranges its diff changed: `old_ranges` (removed lines, in
the old file) and `new_ranges` (added lines, in the new file). Ranges are runs of `-`/`+` lines
without context between them, not hunk headers, whose context lines would make neighbouring edits
overlap. A side without lines is the gap before line `q`, stored as `start=q, end=q-1`. Only line
numbers are stored, never the diff text. Ranges are unknown (`null`) for events stored before this
change, for files GitHub sends without a patch (binary, too large) and for malformed patches; a
renamed or copied file without a patch and without line changes has empty ranges.

A merged pull request P is reworked when a later change L that is not a revert, within 14 days
after P, has an `old_ranges` range overlapping one of P's `new_ranges` on the same path
(`p.start <= l.end AND l.start <= p.end`, inclusive): L edited lines P wrote. Editing the line
right after P's block or inserting next to it is not rework; inserting inside it is. When either
side's ranges are unknown, the file-level rule applies: any change to the file reworks P. Direct
pushes carry no diff and stay file-level. Of several stored versions of one merge, the newest
(`ingested_at`) is read, so re-running backfill upgrades history without a schema migration; the
event id does not depend on the files and stays the same.

`docs/` and `*.md` stay in the built-in ignore list: ticking a roadmap checkbox edits the line the
earlier pull request wrote, so prose churn is real line overlap. Markdown-first repositories set
`TANDEMETRY_REWORK__REPLACE_BUILT_IN_IGNORES=true` with their own list instead.

## Consequences
- + Rework separates edits of the same code from work that merely shares a file.
- + No extra GitHub API calls; deterministic and replayable from stored events.
- − Line numbers are those of the pull request's diff (merge base to head), not of the merge
  commit, and drift when another change lands on the file between P and L: some overlaps are missed
  or found one block off.
- − A file renamed and edited by L is matched on its new path while L's old lines belong to the
  old path: that rework is missed (undercount, never overcount).
- − Very large pull requests (no patch) and direct pushes are file-level, which leans towards
  rework for them.
- − The rework window is a moving frame per path: each change reads the changes of its file in the
  next 14 days (not one pass); ignored paths such as lock files are dropped before it. If reads
  get slow, the refreshable materialized view of ADR-005 is the way out.
- − New events carry fields older consumers reject: upgrade `consume` and `attribute` before
  `normalize` and `backfill`.
- Rejected: `git blame` — needs a clone or one API call per file and commit, is not available from
  webhooks and cannot be replayed from events; hunk header ranges — context lines make adjacent
  edits overlap; fetching per-commit diffs for direct pushes — one API call per commit, a later
  decision if pushes matter; dropping `docs/` and `*.md` from the defaults — checkbox edits are
  line overlap; a self-join on path — pairs every change of a file with its whole history.
