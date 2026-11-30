# Bounded invocation observation: independent actual contracts

The design is [invocation-stage-observation.md](../../docs/architecture/invocation-stage-observation.md).
This directory contains two distinct experiments. Both preserve original SDK
identities, raw HTTP/S3 replies, source and executable hashes, and independent
SQLite reconstruction. Observer arithmetic alone cannot prove an ACK or a commit.

The implementation is initially **NOT_RUN**. Unit inputs and negative projections
are synthetic checker tests, never additional actual executions. A completed run
first produces `OBSERVED_NOT_AUDITED`; only its independent reader can report
`PASSED`. Original failures stay in their first evidence directory. Neither runner
retries a failed experiment, changes its deadlines, or sends a replacement SQL.

## Same-binary observation overhead matrix

`run.py` executes eight fresh cells. For each of 12/s and 32/s the fixed order is
off-1, on-1, on-2, off-2. Group commit stays enabled at cap8 in every cell. The
unchanged equal-seed workload uses 256 seeded rows at 4/s, a 32-second offered
load, and its original SQL, random witnesses, settlement, transport, output,
cache, deadlines and resource ceilings. `data_intake=80` remains the original
configuration; the derived limit for this one tenant is **40**.

Two original runner/spec/byte-reader contexts are initialized before any child
process starts. No live module is patched. The original probe and all original
closures, request denominators, HEAD conditions, native images, resource ownership
and lifecycle checks remain active. `adapter.py` explicitly versions the full
cell-audit orchestration because the original config reader accepts exactly two
lifecycle fields. It validates the complete three-field configuration, including
the boolean switch and its launch SHA, without deleting fields from a projection.

The original lifecycle endpoint still finds the first quiescent seed/load
boundary, within its original eight-poll limit at each boundary. Immediately after
each selected boundary there is exactly one invocation GET: **2 per cell, 16 for
the matrix**. Disabled arms require 404; enabled arms require a structurally valid,
quiescent and complete 200. All responses are original hash-addressed bytes.
Each added request has a two-second timeout and a 65536-byte body ceiling; each
cell adds at most 131072 response bytes and an 8192-byte ledger. These remain
inside the original raw and matrix budgets and original seed/load deadlines.

The independent reader checks both snapshots, all fixed labels and canonical
u64 decimal strings, returned/censored histograms, distinct reached roots,
monotonic differences and the additive exclusive partition. Ordinary errors
count as returned; incomplete or active observations cannot support performance
attribution. It binds single roots and group attempts to original lifecycle
invocations, and binds PUT/readback/CAS counts to original S3 requests when all
non-ACK load outcomes are the original pre-invocation intake rejections. An
unresolved preflight/store failure fails that exact attribution; it is never
turned into an invented wire attempt. Zero group observations and zero ACK offer
windows are valid outcomes. Ratios with missing/zero denominators stay unavailable.

Reports retain original and within-window ACKs, success/control p99, S3 calls and
bytes per ACK, total S3 traffic, resources, terminal CPU usage and all original
failures. Extra diagnostic transport is reported separately and is not subtracted
from original business outcomes. The experiment measures incremental observation
cost in the same binary; it imposes no improvement requirement and establishes no
statistical significance or production SLO.

The original startup reserve remains **26GiB**, with a **24GiB** matrix ceiling
and **2GiB** free reserve. A host with only about 20.96GB total disk cannot execute
this matrix. The full matrix is wired to CI; local limits must not be lowered to
obtain a result.

## Small real-S3 fault contract

`fault_run.py` independently uses the original small group profile, **cap4**, and
SeaweedFS with two 64MiB volumes. This does not replace the cap8 overhead matrix
or the original group/native/HTTP/S3 regression contracts.

There are exactly **13 original SQL identities**, **37 business POSTs**, and
**32 diagnostic GETs**. The original group SDK probe retains all original inputs
and nondeterministic results. Its seed accounts for create/activate/execute;
resume accounts for status/takeover/activate. Every hidden helper POST is included
in the fixed 37 denominator. The offered commands are in `fault_spec.py`.

| Original identity | Case | Required original outcome |
| --- | --- | --- |
| 1 | Seed tables and random row | ACK |
| 11 | Hold original HEAD conditional PUT | ACK after release |
| 12 | Hold original immutable PUT | ACK after release |
| 13 | Observe first PUT key, then hold that exact readback GET | ACK after release |
| 14 | Duplicate INSERT 11 | ENGINE |
| 20 | Hold fresh HEAD GET while four normal queue slots fill | ACK |
| 31–34 | One actual four-member group; hold nonce34 HEAD PUT | Four ACKs after release |
| 39 | One overflow request while the actor is held | BACKPRESSURE |
| 41 | Suppress original fresh HEAD GET before forwarding | UNKNOWN |
| 51 | Suppress HTTP reply after service accepted the transaction | UNKNOWN |

The final outcomes are 9 original ACKs, 1 ENGINE, 1 BACKPRESSURE, 2 UNKNOWN.
After SIGKILL, the private cache is deleted and the same binary starts under a
new worker identity. All 13 identities are looked up; 14, 39 and 41 are cancelled
and looked up again. The durable final state is 10 committed and 3 cancelled.
The oracle reconstructs the authoritative SQLite image, checks `integrity_check`
and compares random values against original stored replies without replaying SQL.

Each of the 16 named boundaries issues invocation then lifecycle once, with no
poll. Every GET request/response interval is also bound to the original HTTP and
S3 traces: a new business POST or object request inside any of the 32 intervals
fails the audit even if all observation counters stayed unchanged.
The held snapshots prove the active gauge and absence of partial exported
stages. Only quiescent closed differences bind leaf time to the exact relay
serial/key/nonce/condition and actual hold interval. Ordinary SQL/S3 errors return
a root; four group members still count as one group root. Fresh restart and
post-settlement invocation snapshots must both remain entirely zero because
lookup/control/activation do not create the write roots covered by this version.

| Ceiling | Fixed value |
| --- | --- |
| Whole run / original SDK command | 600s / 35s |
| Gate / worker startup / shutdown / kill wait | 10s / 20s / 15s / 10s |
| S3 attempts / history rows / history bytes | 5000 / 20000 / 128MiB |
| Events rows / bytes | 10000 / 16MiB |
| Business POST protection / audited denominator | 256 / exactly 37 |
| Diagnostic response / per-endpoint total / combined ledger | 65536B / 1MiB / 64KiB |
| Original HTTP/S3 body / each child log | 4MiB / 1MiB |
| Evidence / backend / startup free / runtime free reserve | 1GiB / 256MiB / 4GiB / 2GiB |
| Resource samples / target interval / maximum gap or span | 6001 / 100ms / 1000ms |

Trace limits are enforced before appending a row. Disk/log observation samples at
100ms. Each original sample records its start/end time, allocated evidence/backend
bytes, free space and all existing owned child-log sizes in the same event ledger.
The oracle checks every sample, complete child-log inventory, start/stop coverage
and the 1000ms maximum gap/span, then independently recomputes the summary. A final
sample follows the observer stop request and covers all owned process exits. There
are at most 6000 regular samples plus that final sample; each valid sample is at
most 559 encoded bytes, so the maximum 3,354,559 bytes and 6005 sample/lifecycle
events remain within the original event budgets. Sampling is not a kernel quota
and may miss transient overshoot. Failure preserves the private backend/cache for investigation with
credentials remaining private. Gates must form their causal witness on the first
fixed request sequence; additional overflow requests or diagnostic retries would
change the experiment and are rejected.

## Verification commands

Run independent units first:

```sh
python3 -B -m unittest discover -s experiments/invocation-stages -p 'test_*.py' -v
```

After the design and every fixture source have been committed, use the existing
formal builder. It binds the complete production source and SDK to one release
binary. Do not set unit-coverage environment variables for actual runs.

```sh
python3 -B experiments/object-service/build.py \
  --target-dir /absolute/formal-release --evidence /absolute/formal-build
python3 -B experiments/invocation-stages/fault_run.py \
  --binary /absolute/formal-release/release/scapd \
  --build-record /absolute/formal-build/build.json \
  --weed /absolute/weed --node /absolute/node --evidence /absolute/new-fault-evidence
python3 -B experiments/invocation-stages/fault_controls.py /absolute/new-fault-evidence
```

For a host satisfying the full original matrix reserve, use `run.py` followed by
`controls.py` with the same arguments. Each controls entry performs one complete
original audit before its directed counterfactual projections and unchanged
positive recheck. CI has separate `matrix-v1` and `fault-v1` jobs, with original
failure artifacts retained in both cases. AWS Standard, cross-AZ behavior,
long-duration cost and production throughput remain **NOT_RUN** here.
