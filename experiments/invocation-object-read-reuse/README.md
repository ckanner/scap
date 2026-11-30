# Invocation object read reuse v1

This is the versioned acceptance fixture for the optional, default-off
[R2 candidate](../../docs/architecture/invocation-object-read-reuse.md).
**Actual matrix and candidate-on fault execution: NOT_RUN.** Unit counterexamples
in this directory are synthetic checker inputs and are never actual S3 evidence.

## Fixed experiment

`matrix-v1` runs one binary through eight fresh, independent cells. Each rate,
12/s and 32/s, has the fixed order off-1 → on-1 → on-2 → off-2. The one varying
field is `execution.invocation_object_read_reuse`. Both arms enable R1 invocation
observation, use group commit cap 8, and have the same 128 MiB result-memory
configuration. The candidate has no tunable cache budget: 32 entries, a 258,048 B
arena and 4,096 B metadata reserve, with fill-first admission and no eviction.

Every cell retains the original 256 seed INSERTs at 4/s and 32-second load.
There are 5,632 offered load INSERTs, 2,048 seed INSERTs and eight original DDL
transactions in the full matrix. All original status requests, recovery and
settlement calls, business payload bytes, request identities, deadlines and
resource limits remain unchanged. The per-tenant intake is 40 (80 total).
Observation adds exactly the original two invocation GETs per cell, both HTTP
200; its endpoint has no candidate-specific polling or hit counter.

`fault-v1` enables the candidate in the unchanged R1 timed S3 fault contract:
13 SQL transactions, 37 business POSTs, 16 boundaries with both diagnostic
endpoints (32 GETs), 600 seconds total and 10 seconds maximum per original gate.
Original command deadlines remain 35 seconds. Fresh HEAD, immutable PUT, its
exact readback and group HEAD gates all retain their original raw requests,
condition headers, hold intervals and ACK ordering. The original crash,
settlement, queue rejection and ordinary SQL/S3 error cases remain mandatory.

Both profiles preserve all original disk, inode, process, byte, queue and time
budgets. The matrix still requires 26 GiB free at startup and has a 24 GiB evidence
ceiling; the small fault retains its 4 GiB startup reserve and 1 GiB total evidence
ceiling. Neither profile automatically reruns a failed attempt.

## Boundaries of adaptation and independent audit

`spec.py` versions the complete configuration; `adapter.py` validates every
captured configuration field, including both execution fields. No field is
deleted to make a candidate configuration look like an old configuration.
`shared.py` binds the original equal-seed Cell, SDK, relay, native audit and
resource observer statically before any child process starts. Its source archive
includes the complete old and new fixture files. The service build receipt and
independent build inventory include every new production Rust source, manifests,
lockfile, SDK source and `scap-observe` source.

`oracle.py` retains the complete original full-byte workload, HEAD/ETag, ACK,
immutable closure, native SQLite reconstruction, lifecycle and resource audit.
It applies the unchanged R1 stage parser and quiescent cohort accounting in both
arms. Ordinary successful stage return includes ordinary operation errors;
incomplete or censored samples cannot become performance attribution.

Additional checks use original relay bytes, independently of internal counters:

- Every immutable PUT has its own immediately following object GET, whose exact
  response bytes equal the original PUT body. Readbacks are never shared between
  PUTs, including create-only conflicts.
- Each load HEAD publication has a distinct successful Manifest GET after its
  last new immutable dependency and before its HEAD PUT. A PUT readback or an
  after-publication GET cannot substitute for that final check. This check uses
  the frozen single-Scope serialized writer workload; it is not a general
  cross-Scope concurrency assertion.
- For the declared all-ACK-or-front-door-intake load, actual GET attempts equal
  observed Execute `object_read` plus `immutable_readback` calls plus one fresh
  HEAD per accepted status. An unresolved store/control failure rejects that
  exact denominator instead of silently assigning it a guessed I/O count.
- Both baseline/end invocation bodies remain bound by original SHA and byte
  length. Extra diagnostic calls and S3 access in the diagnostic gap fail.
  All 32 fault diagnostic windows separately reject new business POST or object
  requests during either diagnostic endpoint, even with unchanged counters.

`controls.py` retains the original source, budget, ACK, conditional PUT,
lifecycle, resource and R1 counterexamples. It adds wrong/coerced/erased candidate
config, missing exact readback and missing final Manifest GET projections.
Unchanged originals are revalidated as positive controls; no actual requests are
issued by controls. Publication controls select the load prefix first, otherwise
the already-verified 256-INSERT seed prefix when load has no publications. Their
report records this choice; load metrics and success denominators remain the
original load values. `fault_*` statically bind the full original R1 fault runner,
oracle and controls to the complete candidate configuration, without replacing
their functions at runtime. The auditor imports no producer or process runner.

## Commands and evidence status

Pure fixture units, including all inherited R1 fault, resource and stage tests:

```sh
python3 -B -m unittest discover -s experiments/invocation-object-read-reuse -p 'test_*.py' -v
```

After the production gates pass and the whole candidate source is frozen, build
once using the unchanged formal build entry point. The following commands are
the actual entry points; this README does not assert that they have run:

```sh
python3 -B experiments/object-service/build.py \
  --target-dir "$R2_TARGET" --evidence "$R2_BUILD"
python3 -B experiments/invocation-object-read-reuse/run.py \
  --binary "$R2_TARGET/release/scapd" --build-record "$R2_BUILD/build.json" \
  --weed "$R2_WEED" --node "$R2_NODE" --evidence "$R2_MATRIX"
python3 -B experiments/invocation-object-read-reuse/controls.py "$R2_MATRIX"
python3 -B experiments/invocation-object-read-reuse/fault_run.py \
  --binary "$R2_TARGET/release/scapd" --build-record "$R2_BUILD/build.json" \
  --weed "$R2_WEED" --node "$R2_NODE" --evidence "$R2_FAULT"
python3 -B experiments/invocation-object-read-reuse/fault_controls.py "$R2_FAULT"
```

CI wires both profiles into `next-runtime.yml`, while keeping the original R1
and other contract jobs. A completed producer says `OBSERVED_NOT_AUDITED`; only
the independent full-byte audit and directed controls can establish `PASSED`.
All original failures, build source, tool SHA, raw histories and resource samples
are retained. AWS Standard and a production SLO remain `NOT_RUN`.

Reports keep every cell and its original success denominator. They compare
actual GET/PUT/readback counts and bytes, original ACK and within-window ACK,
latency and stage time. A zero denominator is unavailable, never a zero-cost
success. The exploratory LRU upper bound is not a measured candidate hit rate;
this implementation neither fills from PUT readback nor evicts old entries.
Correctness alone does not establish a speedup or authorize changing the default.
