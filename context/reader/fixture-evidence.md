---
status: reference
topic: reader entry points and versioned RNTuple fixture evidence
as-of: 2026-12-09 · America/Chicago
read-when: investigating reader failures or stored page checksums
superseded-by: —
---

# Reading an RNTuple at rootfilespec 0.1.0

These examples describe
[the 0.1.0 release](https://github.com/nsmith-/rootfilespec/tree/v0.1.0).
Initialize the pinned `reference/root-io-spec` submodule to run the fixture
tests.

## Opening the file and assembling the envelopes

[`open_path()`](../../src/rootfilespec/reader.py) constructs a file reader with
the file's StreamerInfo context. A failure constructing that context can occur
before an RNTuple anchor is read.
[`test_bootstrap_only_equals_reader`](../../tests/test_rntuple_fetching.py)
checks a different path: a `Fetcher` using `BOOTSTRAP_CONTEXT` can assemble
matching RNTuple metadata on the fixtures exercised by the test. Record which
path you used when reporting coverage. A successful metadata read alone
establishes neither whole-file reader coverage nor payload integrity.

## Reading exactly the bytes stored for a page

For an in-file page in this release, `pageDescription.locator.size` is the
stored payload length.
[`pageDescription.page_locator.size`](../../src/rootfilespec/rntuple/pagelocations.py)
includes eight more bytes when a checksum follows it. A reader that needs the
exact bytes for copying can fetch that full range once and verify it before
using the original buffer. The parsed `RPage.page` contains the payload; the
parsed checksum is a separate value.
[Upstream API discussion #167](https://github.com/nsmith-/rootfilespec/issues/167)

On `anchor.root`,
[`test_page_with_checksum`](../../tests/test_page_checksums.py) checks the page
at offset 550. Its 12 payload bytes occupy offsets 550–561, and its
little-endian XXH3-64 checksum occupies offsets 562–569. The complete stored
range is 20 bytes. The same module checks a corrupt payload, a wrong-length
buffer and a page without a checksum. The checksum covers the stored payload,
including any compression.

## Recording a regression

[The fixture suite](../../tests/test_spec_fixtures.py) associates each expected
failure with an issue, an exception class and a diagnostic. Check the fixture's
documented bytes or values independently of the parser. For a fix, exercise the
affected public entry point, assert the decoded value or precise range, and
update the expected outcome. Merely opening a file does not exercise every
object or page it contains.
