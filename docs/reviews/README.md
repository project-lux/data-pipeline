# Reviews: what was done, and what is left to do

Nothing here describes how the code works: that is the rest of `docs/`.
This directory holds the work that reviews, audits, plans and questions
found.

| | |
|---|---|
| [to-do-2027-01-02/](to-do-2027-01-02/) | Every open item, one file per kind: `bugs`, `security`, `enhancements`, `structure` (refactors for a better structure or architecture), `performance`, `web` (on hold while the web UI is rethought), `datasets` (new sources), `cleanup` (dead code, stale comments), `testing`, `operations` (servers and AWS), `docs`, `github-issues` (issues to close or comment on) and `other`. Each entry says what the code does now, what to do, what it needs, and Rob's decision or the decision awaited. |
| [done/](done/) | Completed items, as short records: what was wrong and which PR fixed it. One file per source: `security`, `bugs`, `structure`, `architecture` and `issues` (the assessment of 2026-12-25), `earlier-reviews` (the reviews before it), and `docs` (plans and reports that were in `docs/`). |
| [done/declined.md](done/declined.md) | Items Rob decided against, and what the reviews looked at and chose not to propose. |

The to-do directory was made on 2027-01-02 from the reviews, audits, plans
and questions that were in `docs/` until then: the assessment of
2026-12-25, `outstanding.md` (which had collected the comment audit `CA-`,
code problems `CP-`, duplication `DUP-`, the structure review `STRUCT-`,
performance `PERF-`, determinism `DET-`, the build comparison `BCR-`,
incremental updates `INC-`, the warning survey `WS-`, the devbox install
`DEV-` and `to-do.txt` `TODO-`), and the open questions to Rob. Every item
was checked against `main` at PR #755. Code comments and commits cite
items by these ids.

## Working with the entries

- No item is implemented without Rob's approval. An entry's Status says
  whether it has it.
- The PR that does an item moves it from `to-do-2027-01-02/` to `done/`
  as a short record (what, and which PR), in the same PR. A part done
  leaves the rest in to-do under the same id, with a "Remaining" line on
  the done record.
- An item Rob declines moves to `done/declined.md` with Rob's decision.
- A new review finding goes straight into the right to-do file as an
  entry in the same form: every id, Status, Priority, what it needs, then
  what the code does now (`file:line` and the symbol), what to do, the
  tests and the risk. No separate review documents in `docs/`.
