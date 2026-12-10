---
status: active
topic: reader coverage and upstream issue trackers
as-of: 2026-12-09 · America/Chicago
read-when: starting reader work or finding the evidence for a reported failure
superseded-by: —
---

# Reader coverage

Start with the [design document](../../docs/design.md) for the boundary between
parsing and fetching.
[`FileReader` and `Fetcher`](../../src/rootfilespec/reader.py) drive reads. The
bootstrap classes describe container records and the RNTuple anchor; RNTuple
envelopes and page locators live in
[`rntuple/`](../../src/rootfilespec/rntuple). The
[fixture notes](fixture-evidence.md) show how to distinguish a file-open failure
from an envelope or page-read failure.

## Where to pick up an investigation

| Observation                                                       | Where to start                                                                                                                                                                                                                                                                       |
| ----------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| A real ROOT file fails to open or a class cannot be read          | [Corpus tracker #9](https://github.com/nsmith-/rootfilespec/issues/9) ties remaining types to example files. For a directory key-list failure, [#17](https://github.com/nsmith-/rootfilespec/issues/17) names a file with a readable key list and an inconsistent outer key address. |
| A bootstrap record disagrees with its specified layout            | [Bootstrap review #66](https://github.com/nsmith-/rootfilespec/issues/66) groups format-level issues. Use its linked issue for the affected record, the pinned specification and an independently established byte range or value.                                                   |
| A file contains a reduced-precision floating-point member         | [Double32 support #41](https://github.com/nsmith-/rootfilespec/issues/41) lists example inputs. Check which reader entry point fails before attributing the failure to RNTuple data.                                                                                                 |
| A cluster appears to have two active representations of one field | [#164](https://github.com/nsmith-/rootfilespec/issues/164) has an in-memory page-list reproduction at 0.1.0. A serialized-file witness is a separate check.                                                                                                                          |
| An RNTuple payload spans several keys                             | [#152](https://github.com/nsmith-/rootfilespec/issues/152) tracks `fMaxKeySize` chunking. Check the fixture revision available on the branch before relying on a later upstream example.                                                                                             |

[Contributor instructions](../../AGENTS.md) describe the fixture checkout, issue
conventions and checks before a PR.
