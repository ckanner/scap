"""HEAD11 H0 design constants. This is not a production codec or an actual run."""

from __future__ import annotations

import json
from dataclasses import dataclass

VERSION = "object-history-model-v1"
BASELINE = "57a9e4d"
SCOPE = "INDEPENDENT_FINITE_MODEL_ONLY"
ACTUAL = "NOT_RUN"
HEAD_FORMAT = 11
REQUIRES_HEAD_FORMAT = 10
U64_MAX = (1 << 64) - 1
MAX_PAGES = (1 << 32) - 2
PAGE_BYTES = 4096
CAPACITIES = tuple(1 << bits for bits in range(6, 17))
LEAF_SLOTS = 32
BRANCH_CHILDREN = 32
ROOT_CHILDREN = 64
GROUP_MEMBERS = 64
ENTRY_BYTES = 1536
LEAF_BYTES = 64 * 1024
BRANCH_BYTES = 32 * 1024
ROOT_BYTES = 32 * 1024
OBJECT_FRAME_BYTES = 20
HEAD_BYTES = 256 * 1024
HISTORY_SLOT_BYTES = 4096
DESCRIPTOR_BYTES = 16 * 1024
TIME_SOURCE_BYTES = 256

# A data-path allowance is incremental to the unchanged native/data/result/
# request-index path. A stand-alone allowance includes its fresh HEAD and its
# original CAS or final unchanged-HEAD authorization barrier. One *additional*
# exact HEAD GET is reserved for the existing physical-fault classification.
IO = {
    "enable": {"head_get": 1, "manifest_get": 1, "put": 3,
               "readback_get": 3, "head_cas": 1},
    "append_incremental": {"get": 6, "put": 6, "readback_get": 6},
    "point": {"head_get": 2, "index_get": 3},
    "trim": {"head_get": 1, "index_get": 18, "head_cas": 1},
    "seal_history": {"head_get": 1, "head_cas": 1},
    "abandon": {"head_get": 1, "head_cas": 1},
    "time_seal": {"head_get": 1, "index_get": 3, "put": 3,
                  "readback_get": 3, "head_cas": 1},
    "utc_select": {"head_get": 2, "index_get": 28},
    "physical_fault_head_get": 1,
}


class ContractError(ValueError):
    """A design-contract violation, separate from a model implementation bug."""


def require(ok: bool, reason: str) -> None:
    if not ok:
        raise ContractError(reason)


def checked_add(left: int, right: int) -> int:
    require(type(left) is int and type(right) is int, "INTEGER_TYPE")
    require(0 <= left <= U64_MAX and 0 <= right <= U64_MAX, "INTEGER_RANGE")
    require(left <= U64_MAX - right, "INTEGER_OVERFLOW")
    return left + right


def capacity(value: int) -> int:
    require(type(value) is int and value in CAPACITIES, "CAPACITY")
    return value


def canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=True, allow_nan=False).encode("ascii")


@dataclass(frozen=True)
class Layout:
    capacity: int
    leaves: int
    branches: int
    roots: int
    nodes: int
    reserved_index_bytes: int


def layout(value: int) -> Layout:
    value = capacity(value)
    leaves = value // LEAF_SLOTS
    branches = (leaves + BRANCH_CHILDREN - 1) // BRANCH_CHILDREN
    return Layout(value, leaves, branches, 1, leaves + branches + 1,
                  leaves * LEAF_BYTES + branches * BRANCH_BYTES + ROOT_BYTES)


def coordinates(sequence: int, value: int) -> tuple[int, int, int]:
    value = capacity(value)
    require(type(sequence) is int and 0 <= sequence <= U64_MAX, "SEQUENCE_RANGE")
    slot = sequence & (value - 1)
    return slot >> 10, slot >> 5, slot & 31


def append_nodes(first: int, members: int, value: int) -> tuple[int, int, int]:
    capacity(value)
    require(type(members) is int and 1 <= members <= GROUP_MEMBERS, "GROUP_SIZE")
    checked_add(first, members - 1)
    paths = [coordinates(first + offset, value) for offset in range(members)]
    return len({path[1] for path in paths}), len({path[0] for path in paths}), 1


def maximum_sample() -> dict:
    return {"source_digest": "f" * 64, "epoch": U64_MAX, "token": "f" * 64,
            "lower_ns": U64_MAX, "upper_ns": U64_MAX}


def maximum_entry() -> dict:
    # All scalar wire widths are maximal. This is a byte-size bound, not a
    # claim that the equal lower/upper values form a live runtime transaction.
    return {
        "sequence": U64_MAX, "data_root": "f" * 64, "page_count": MAX_PAGES,
        "source_revision": U64_MAX,
        "provenance": {"kind": "commit", "request_digest": "f" * 64,
                       "receipt_digest": "f" * 64},
        "publication": {"first_sequence": U64_MAX, "last_sequence": U64_MAX,
                        "head_serial": U64_MAX, "members_digest": "f" * 64},
        "time": {
            "kind": "sealed", "before": maximum_sample(), "after": maximum_sample(),
            "accepted": {"head_serial": U64_MAX, "head_hash": "f" * 64,
                         "etag_digest": "f" * 64, "index_root": "f" * 64,
                         "publication_digest": "f" * 64},
        },
    }


def maximum_summary(slots: int, node_bytes: int, nodes: int) -> dict:
    return {"count": slots, "min_sequence": U64_MAX, "max_sequence": U64_MAX,
            "gross_bytes": slots * MAX_PAGES * PAGE_BYTES,
            "encoded_bytes": node_bytes, "nodes": nodes, "publications": slots,
            "open_publications": slots, "unavailable_publications": slots,
            "minimum_upper_ns": U64_MAX, "maximum_lower_ns": U64_MAX}


def envelope(node: str, items: list[dict], coordinate: int) -> dict:
    return {
        "format": 2,
        "scope": {name: U64_MAX for name in
                  ("deployment", "tenant", "database", "incarnation", "generation")},
        "payload": {"kind": "history_index", "value": {
            "version": 1, "epoch": U64_MAX, "capacity": CAPACITIES[-1],
            "node": node, "coordinate": coordinate,
            "entries" if node == "leaf" else "children": items,
        }},
    }


def wire_size_bounds() -> dict[str, int]:
    leaf = envelope("leaf", [maximum_entry()] * LEAF_SLOTS, 2047)
    leaf_summary = maximum_summary(LEAF_SLOTS, LEAF_BYTES, 1)
    branch = envelope("branch", [
        {"coordinate": 2047, "hash": "f" * 64, "summary": leaf_summary}
    ] * BRANCH_CHILDREN, 63)
    branch_summary = maximum_summary(LEAF_SLOTS * BRANCH_CHILDREN,
                                    BRANCH_CHILDREN * LEAF_BYTES + BRANCH_BYTES,
                                    BRANCH_CHILDREN + 1)
    root = envelope("root", [
        {"coordinate": 63, "hash": "f" * 64, "summary": branch_summary}
    ] * ROOT_CHILDREN, 0)
    result = {
        "entry": len(canonical(maximum_entry())),
        "leaf": OBJECT_FRAME_BYTES + len(canonical(leaf)),
        "branch": OBJECT_FRAME_BYTES + len(canonical(branch)),
        "root": OBJECT_FRAME_BYTES + len(canonical(root)),
    }
    source = {"source_digest": "f" * 64, "epoch": U64_MAX, "profile_digest": "f" * 64}
    publication = maximum_entry()["publication"]
    slot = {
        "version": 1, "epoch": U64_MAX, "policy_digest": "f" * 64,
        "limits": {"capacity": CAPACITIES[-1],
                   "reserved_index_bytes": layout(CAPACITIES[-1]).reserved_index_bytes,
                   "max_gross_logical_bytes": CAPACITIES[-1] * MAX_PAGES * PAGE_BYTES},
        "first_sequence": U64_MAX, "last_sequence": U64_MAX,
        "first_publication": publication, "last_publication": publication,
        "index_root": "f" * 64, "entries": CAPACITIES[-1],
        "encoded_bytes": layout(CAPACITIES[-1]).reserved_index_bytes,
        "gross_logical_bytes": CAPACITIES[-1] * MAX_PAGES * PAGE_BYTES,
        "time_source": source,
        "time_coverage": {"open_publications": CAPACITIES[-1],
                          "sealed_publications": CAPACITIES[-1],
                          "unavailable_publications": CAPACITIES[-1]},
        "phase": "active",
    }
    result["time_source"] = len(canonical(source))
    result["history_slot"] = len(canonical(slot))
    require(result["entry"] <= ENTRY_BYTES, "ENTRY_ENVELOPE_BUDGET")
    require(result["leaf"] <= LEAF_BYTES, "LEAF_ENVELOPE_BUDGET")
    require(result["branch"] <= BRANCH_BYTES, "BRANCH_ENVELOPE_BUDGET")
    require(result["root"] <= ROOT_BYTES, "ROOT_ENVELOPE_BUDGET")
    require(result["time_source"] <= TIME_SOURCE_BYTES, "TIME_SOURCE_BUDGET")
    require(result["history_slot"] <= HISTORY_SLOT_BYTES, "HISTORY_SLOT_BUDGET")
    return result
