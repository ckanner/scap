# Continuous history: independent H0 model

Status: **MODEL ONLY; production not implemented; actual NOT_RUN**. The source
baseline is `57a9e4d`. Future HEAD11 production depends on the separately reviewed
HEAD10 continuous-maintenance implementation. This directory does not start S3,
SQLite, the worker, an SDK client, or an experiment relay.

The contract is [continuous-recovery-history](../../docs/architecture/continuous-recovery-history.md).
`spec.py` fixes the three-level bounded ring layout, complete object-envelope byte
limits, and incremental/stand-alone I/O bounds. `model.py` uses flat logical
publications and ghost true event times, independently of any future Rust codec.
Its counterexamples cover original-condition fencing, batch boundaries, history
roots in COPY/GC, S1 V2 admission, clock intervals and the latest-publication read
barrier. Expired ring slots remain bounded metadata and are **not** data-root
retention edges.

Run locally:

```sh
cd experiments/object-history-runtime
python3 -m unittest -v test_model
python3 check_model.py
```

The first command checks the model and its budget deductions. The second emits
the exact finite-state counts, named negative-control results, source SHA-256,
and `actual: NOT_RUN`. A passing finite model is neither Rust unit coverage nor
evidence of S3 durability, native recovery, throughput, real clock qualification,
or arbitrary-time PITR. No physical runtime fixture or actual budget is authorized
by this H0 directory. H2–H5 require their own design-first actual contract and
original request/response evidence before execution.
