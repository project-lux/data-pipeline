# Reviews

Code reviews of the pipeline, and the one list of work they left open.
Nothing here describes how the code works: that is the rest of `docs/`
(`codebase.md`, `modules.md`).

| | |
|---|---|
| [outstanding.md](outstanding.md) | Every piece of open work from the reviews, audits, plans and to-do lists that used to be in `docs/`, each tested against the code on 2026-12-25. An entry per item, by area, with a summary table and one list of the decisions waiting for Rob. Ids (`DUP-3.2`, `STRUCT-A2b`, `CP-9`, ...) map onto the old documents' own. |
| [assessment-2026-12-25/](assessment-2026-12-25/README.md) | The assessment of 2026-12-25: security, bugs, structure, architecture and the open issues, as proposals with tasks. Its `README.md` is the index. It refers to `outstanding.md` by id where it builds on earlier work. |

## A new review

- A review goes in `docs/reviews/<name>-<date>/` (several files, with a
  `README.md` as its index) or `docs/reviews/<name>-<date>.md` (one file).
  Not in `docs/` itself.
- Give every item an id, and say for each what the code does now
  (`file:line` and a symbol), what to do, and what it needs: a later reader
  has only the item.
- When an item is done, the PR that does it removes the item. Nothing is
  ticked or struck through.
- When a review's items are all done, or the ones left have been moved to
  `outstanding.md`, the review is deleted. What it found that explains the
  code belongs in `docs/modules.md` or `docs/codebase.md` by then.
- An item moved to `outstanding.md` keeps its id behind a prefix for the
  review, so references to it still resolve, and is listed in that file's
  prefix table.
