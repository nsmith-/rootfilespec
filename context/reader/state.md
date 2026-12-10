---
status: active
topic: where to start when a file won't read, and the upstream issue trackers
as-of: 2026-12-10 · UTC
read-when: starting reader work or finding the evidence for a reported failure
superseded-by: —
---

# Where to start when a file won't read

First check which entry point failed.
[`open_path()`](../../src/rootfilespec/reader.py) builds the file's StreamerInfo
context before it reads any RNTuple anchor, so a type it can't handle yet fails
there first. A `Fetcher` on `BOOTSTRAP_CONTEXT` reads only the bootstrap
classes;
[`test_bootstrap_only_equals_reader`](../../tests/test_rntuple_fetching.py)
checks that both paths read the same RNTuple metadata from the fixtures. Note
that reading the metadata doesn't read every page or object in the file.

## Where to pick up an investigation

| Observation                                                       | Where to start                                                                                                                                                                                                                                                                       |
| ----------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| A real ROOT file fails to open or a class cannot be read          | [Corpus tracker #9](https://github.com/nsmith-/rootfilespec/issues/9) ties remaining types to example files. For a directory key-list failure, [#17](https://github.com/nsmith-/rootfilespec/issues/17) names a file with a readable key list and an inconsistent outer key address. |
| A bootstrap record disagrees with its specified layout            | [Bootstrap review #66](https://github.com/nsmith-/rootfilespec/issues/66) groups format-level issues. Use the sub-issue for that record, and check the bytes against the pinned spec and a fixture's `case.toml`, not against this parser.                                           |
| A file contains a reduced-precision floating-point member         | [Double32 support #41](https://github.com/nsmith-/rootfilespec/issues/41) lists example inputs. Check which entry point fails (above) before blaming the RNTuple data.                                                                                                               |
| A cluster appears to have two active representations of one field | [#164](https://github.com/nsmith-/rootfilespec/issues/164) reproduces it at 0.1.0 by editing a corpus file's page list in memory. That shows a missing check after parsing; no file with this layout was written or read.                                                            |
| An RNTuple payload spans several keys                             | [#152](https://github.com/nsmith-/rootfilespec/issues/152) tracks `fMaxKeySize` chunking. The pinned `reference/root-io-spec` (`d1618ad`) has no fixture for it yet.                                                                                                                 |

[Contributor instructions](../../AGENTS.md) describe the fixture checkout, issue
conventions and checks before a PR.
