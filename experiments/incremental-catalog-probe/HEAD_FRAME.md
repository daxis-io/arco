# Fixture-only physical HEAD envelope

This is an opt-in physical encoding experiment, not production admission or a
migration protocol. `Authority::new` continues using JSON. An isolated fixture
may explicitly use `Authority::new_framed_fixture` for every reader and writer.
The caller must supply an isolated storage root. Both modes use the existing
HEAD key under that supplied root and reject the other mode without fallback.
The constructor is not a namespace admission guard: isolation is the fixture
caller's responsibility, not a property inferred from a root-name prefix.
The unpublished crate is not connected to production authority routing.
Initialization never overwrites an existing selection. Do not switch modes on
an existing root or treat the format-9 capability marker as codec selection.

## Wire contract

All byte lengths below are bytes, not Unicode character counts.

1. Eight exact ASCII bytes `ARCOHF01` (including physical version `01`).
2. Four bytes containing the unsigned metadata length in big-endian order.
3. Exactly that many canonical UTF-8 JSON metadata bytes.
4. Raw canonical inline page bytes concatenated in ascending digest-key order.

Metadata has these fields in this order:

```text
{"head":<logical HEAD with inline:{}>,"pages":{<digest>:{"offset":N,"bytes":N},...}}
```

The logical HEAD retains its existing field order: `format`, `scope`, `current`,
`recent`, `inline`, `packs`, optional `archive`. Nested token/reference structs
retain their existing field order. `pages` is a map sorted by lowercase
64-character hexadecimal digest. Span field order is `offset`, `bytes`.
Offsets are relative to the beginning of the raw page payload, not the object.
Offsets begin at zero and increase contiguously in digest order. Spans must be
nonempty and consume the payload exactly. No gaps, overlaps, padding, aliases,
trailing data or nonempty nested `head.inline` are permitted. An empty `pages`
map requires an empty payload.

Canonical metadata uses the existing serde JSON encoding: no insignificant
whitespace, ordered struct fields and map keys, decimal unsigned integers in
their shortest form, and the encoder's UTF-8 string escaping. Decode parses
into the exact structs and requires re-encoding to match the original bytes.
Duplicate/unknown keys, reordered fields, equivalent number/string spellings,
and unsupported versions fail closed. Independent Python/Rust vectors pin the
actual bytes, including Unicode, binary values, tombstones and V4 structure.
The structural V4 vector does not represent a complete stored archive.

Both encoding and decoding independently enforce:

| Bound | Maximum |
|---|---:|
| Complete physical HEAD |256 KiB |
| Canonical metadata |64 KiB |
| One raw page span |64 KiB |
| Reconstructed canonical legacy JSON HEAD |256 KiB |

The logical bound remains unchanged even when framing could fit more data.
The separate metadata bound can reject a candidate sooner. Oversized candidates
require maintenance or backpressure; the experiment does not raise tail caps.
Bounds and span coverage are checked before slicing each span. A malformed
frame cannot trigger an unbounded allocation or a fallback to another codec.

## Logical and integrity boundaries

The frame copies existing canonical page bytes. It changes no page codec,
digest domain, state root, token, receipt, intent, pack or checkpoint format.
Round-tripping one selected HEAD preserves every logical byte and stored token;
it never recomputes logical IDs. Separately executed JSON/framed histories need
not have equal IDs: the existing logical-ID calculation includes the selected
physical CAS version. The experiment does not redefine that contract.

Frame validation checks physical structure. Selected pages still pass the
existing digest/length and parent-reference checks in `index::decode`. An
unselected corrupt page does not become authenticated merely because its frame
was structurally valid. Existing scope/inventory checks run after physical
decode. Missing/corrupt required evidence fails through the existing reader.

The first implementation intentionally reconstructs the legacy in-memory
base64 map eagerly at pin time. Only page decoding/authentication remains lazy.
Encoding retains one conservative legacy-size serialization inside the frame
encoder; the publication caller does not repeat it. This still does extra CPU
and allocation work; it is a physical-body experiment, not a CPU optimization
or latency result. A raw-page sidecar would be a separate change with source
precedence, cache, render and accounting requirements.

## Qualification and interpretation

`head_frame::inspect` consumes already captured bytes. It compares JSON and
framed encodings of that same HEAD, verifies canonical round-trip equivalence,
and charges all header/directory metadata. It makes no storage/cache changes
and authenticates no external content. The diagnostic runs outside mutation
Work and timing; explicit captures are supplemental I/O.

The local test executes separate 48-write complete-record lanes with 100
preloaded schemas, an untimed seed and packing after every two writes. Combined
maintenance checkpoints at the existing four-pack cap. It verifies immediate
fresh reads, then reopens every retained revision after maintenance and checks
all four records, receipt expiry and byte-identical original-result retries.
All foreground and maintenance request/body bytes are charged. Supplemental
capture/read/retry checks are separately charged and reconciled with backend
totals. Codec mismatch, stale writers, failed submission, lost commit/pack
responses and raw-page corruption have separate adverse tests.

Run the focused fixture and independent vectors:

```sh
python3 -B experiments/incremental-catalog-probe/vectors/check_head_frame.py
ARCO_HEAD_FRAME_REPORT=/tmp/head-frame.json cargo shared test --locked \
  --manifest-path experiments/incremental-catalog-probe/Cargo.toml --test head_frame
```

Memory fixtures and localhost transport prove neither S3 performance nor the
20 ms goal. No page deltas, retention-policy changes, reclamation, indexed
production StateToken issuance or production traffic are enabled by this codec.

### Encoding CPU diagnostic

The ignored `head_frame::tests::framed_publication_cpu` test now belongs to the
shared engine crate. Run it with `cargo shared test --locked --release
-p arco-indexed-state --lib head_frame::tests::framed_publication_cpu -- --ignored --exact`.
It compares the frozen
pre-optimization publication caller with the current caller in one release
process. Each uses the same frame encoder and validates the same inventory;
only the redundant full logical-HEAD serialization is removed. A regular test
checks byte identity and rejection messages for JSON/framed inputs. Existing
format vectors and logical/physical limits remain mandatory.

The diagnostic uses empty-inline and 32/96-row synthetic HEADs, 100 warmup
pairs, then 20 blocks of 250 encodes per arm with alternating order. Fixture
construction, result comparison and report writing are outside the timers.
`ARCO_HEAD_ENCODE_CPU_REPORT` retains all raw blocks. Hosted runner noise and
these synthetic inputs limit generalization; no timing threshold is a test
assertion. This is encoding CPU wall time, not durable ACK latency or a complete
catalog benchmark. One logical-size serialization, the clone/clear of inline
metadata, base64 reconstruction and page work remain hardening/performance
candidates. Measure their share before changing representation or ownership.
