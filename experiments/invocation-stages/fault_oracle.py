#!/usr/bin/env python3
"""Independent original HTTP/S3/SQLite and invocation timing fault audit."""
from collections import Counter, defaultdict
import argparse
import hashlib
import json
from pathlib import Path
import signal
import sqlite3
import tempfile

import fault_shared
import fault_spec as spec
import shared
import stages

wire, protocol, original = fault_shared.wire, fault_shared.protocol, fault_shared.original_audit
b64, committed, equal, fingerprint, head5_profile, moment = (getattr(wire, name) for name in
    ('b64', 'committed', 'equal', 'fingerprint', 'head5_profile', 'moment'))
object_versions, parse, require, result, service_startups = (getattr(wire, name) for name in
    ('object_versions', 'parse', 'require', 'result', 'service_startups'))
numbered, original_s3_exchanges = fault_shared.owner.numbered, fault_shared.owner.original_s3_exchanges
one, original_bytes, client_moment, linearize = (getattr(original, name) for name in
    ('one', 'original_bytes', 'client_moment', 'linearize'))
COMMANDS, ORIGINALS, SCOPE, SEED_SQL, HEAD, PREFIX, WORKERS, PROFILE = (getattr(spec, name) for name in
    ('COMMANDS', 'ORIGINALS', 'SCOPE', 'SEED_SQL', 'HEAD', 'PREFIX', 'WORKERS', 'PROFILE'))
PHASES, BASES, EXPECTED_GROUP_SIZES = spec.PHASES, spec.BASES, spec.EXPECTED_GROUP_SIZES
OwnedChildren = fault_shared.build_audit.OwnedChildren


def lost_reply_fault(events, request, response, suppressed):
    """The named drop must bind the original handler before it selects rules.

    The relay selects at request entry and observes its successful service
    response before recording fault entry and suppressing client delivery.
    A late rule or a different handler is not evidence of that response loss.
    """
    armed = one(events, "fault_armed", id="lost_member_reply")
    entered = one(events, "fault_entered", id="lost_member_reply")
    require(moment(armed) < moment(request), "lost reply fault was not armed before original request")
    require(type(entered.get("http_serial")) is int and entered["http_serial"] == request["http_serial"],
            "lost reply fault bound another HTTP request")
    require(moment(response) < moment(entered) < moment(suppressed),
            "lost reply fault entry was not after response and before suppression")
    require(suppressed.get("id") == "lost_member_reply", "lost reply suppression fault identity changed")
    require(suppressed.get("reason") == "explicit_response_loss", "lost reply suppression reason changed")


def http(events, ledger, probe):
    configuration = one(events, "configuration")
    groups = defaultdict(list)
    for row in events:
        if "http_serial" in row and row["event"].startswith("http_"):
            groups[row["http_serial"]].append(row)
    count = sum(entry["http"] for entry in COMMANDS)
    require(sorted(groups) == list(range(1, count + 1)), "original HTTP denominator changed")
    calls, by_command = {}, defaultdict(list)
    sdk_ids = set()
    for serial, rows in groups.items():
        request = one(rows, "http_request")
        forward = one(rows, "http_forwarded")
        response = one(rows, "http_response")
        require(moment(request) < moment(forward) < moment(response), "HTTP lifecycle reordered")
        for row in rows:
            for key in ("worker", "command", "method", "path", "request_body", "request_sha256", "credential_sha256"):
                equal(row[key], request[key], "HTTP original identity changed")
        require(request["method"] == "POST" and request["path"] == "/v1"
                and request["credential_sha256"] == configuration["credential_sha256"]
                and response["origin"] == "service", "HTTP route/authentication/origin changed")
        raw = original_bytes(request, "request_body", "request_sha256")
        reply_raw = original_bytes(response, "response_body", "response_sha256")
        body, reply = parse(raw), parse(reply_raw)
        equal(body["scope"], SCOPE, "HTTP full scope changed")
        require(body["version"] == 1, "HTTP version changed")
        matching = [row for row in ledger if row["event"] == "http_request" and row["phase"] == request["command"]
                    and row["body_sha256"] == request["request_sha256"]]
        require(len(matching) == 1, "missing/duplicate exact SDK POST")
        sdk_request = matching[0]
        require(sdk_request["call_id"] not in sdk_ids, "one SDK POST counted twice")
        sdk_ids.add(sdk_request["call_id"])
        equal(original_bytes(sdk_request, "body", "body_sha256"), raw, "SDK request differs from HTTP")
        require(sdk_request["url"] == configuration["endpoints"][request["worker"]]
                and client_moment(sdk_request) < moment(request), "SDK dispatch route/clock changed")
        if request["command"] == "http_response_loss":
            suppressed = one(rows, "http_response_suppressed")
            terminal = one(ledger, "http_transport_error", call_id=sdk_request["call_id"])
            require(len(rows) == 4 and response["suppressed"] is True and response["status"] == 200
                    and moment(response) < moment(suppressed) < client_moment(terminal), "lost reply was not actual accepted-response loss")
            lost_reply_fault(events, request, response, suppressed)
        else:
            delivered = one(rows, "http_delivered")
            require(len(rows) == 4 and not response["suppressed"] and moment(response) < moment(delivered),
                    "HTTP delivery missing or fabricated")
            for key in ("status", "response_body", "response_sha256", "origin", "suppressed"):
                equal(delivered[key], response[key], "HTTP delivery changed")
            terminal = one(ledger, "http_response", call_id=sdk_request["call_id"])
            equal(original_bytes(terminal, "body", "body_sha256"), reply_raw, "SDK received another result")
            require(terminal["status"] == response["status"] and moment(response) < client_moment(terminal),
                    "SDK response preceded actual service reply")
        calls[serial] = {"request": request, "response": response, "body": body, "reply": reply}
        by_command[request["command"]].append(serial)
    require(len([row for row in ledger if row["event"] == "http_request"]) == count
            and len([row for row in ledger if row["event"] in ("http_response", "http_transport_error")]) == count,
            "extra SDK POST or terminal outcome")
    require(set(by_command) == {entry["id"] for entry in COMMANDS}, "HTTP command set changed")
    require(len([row for row in probe if row["event"] == "command_finished"]) == len(COMMANDS)
            and not any(row["event"] == "command_failed" for row in probe), "SDK command completion denominator")
    originals = {}
    for spec in COMMANDS:
        name, serials = spec["id"], by_command[spec["id"]]
        require(len(serials) == spec["http"], "SDK replayed or omitted an original request")
        start, finish = one(probe, "command_started", command=name), one(probe, "command_finished", command=name)
        require(finish["outcome"] == spec.get("error", "ok") and finish["attempts"] == spec["http"],
                "SDK outcome differs from fixed command")
        require(moment(one(events, "command_sent", command=name)) < client_moment(start), "SDK preceded offered input")
        operations = {"seed": ["create", "activate", "execute"], "resume": ["status", "takeover", "activate"],
                      "duplicate": ["execute"]}.get(spec["operation"], [spec["operation"]])
        require([calls[n]["body"]["operation"] for n in serials] == operations, "actual operation differs from fixed workload")
        for serial in serials:
            call = calls[serial]
            body, reply, response = call["body"], call["reply"], call["response"]
            require(call["request"]["worker"] == spec.get("worker", "primary")
                    and client_moment(start) < moment(call["request"]) < moment(response) < client_moment(finish),
                    "command route or original interval changed")
            if body["operation"] in ("execute", "lookup", "cancel"):
                reference = next(entry for entry in COMMANDS if entry["id"] == spec["original"]) if "original" in spec else spec
                sql = SEED_SQL if reference["operation"] == "seed" else reference["sql"]
                statements = [{"sql": text, "params": []} for text in sql]
                expected_id = "1" if reference["operation"] == "seed" else reference["request_id"]
                equal(body["request"], {"epoch": "1", "id": expected_id, "principal": "11",
                    "fingerprint": fingerprint(statements)}, "original full identity/fingerprint changed")
                if body["operation"] == "execute":
                    equal(body["statements"], statements, "original SQL changed")
            expected_error = spec.get("error")
            if expected_error and (expected_error != "UNKNOWN" or name == "s3_blackhole"):
                require(reply["ok"] is False and reply["error"]["code"] == expected_error and response["status"] != 200,
                        "failed independent request was acknowledged")
                continue
            require(reply["ok"] is True and response["status"] == 200, "successful original request rejected")
            if body["operation"] == "execute":
                raw_result, statements = committed(reply["value"])
                equal(reply["value"]["receipt"]["request"], body["request"], "receipt belongs to another request")
                if spec["operation"] == "duplicate":
                    equal(reply["value"], originals[spec["original"]]["value"], "duplicate SQL replayed its original result")
                else:
                    originals[name] = {"value": reply["value"], "raw": raw_result, "statements": statements, "call": serial}
            elif body["operation"] == "lookup":
                require(reply["value"]["state"] == spec["state"], "lookup outcome lost a group member/barrier")
                if spec["state"] == "committed":
                    equal(reply["value"], originals[spec["original"]]["value"], "lookup replayed non-deterministic SQL")
            elif body["operation"] == "cancel":
                require(reply["value"]["state"] == "cancelled", "cancel did not install a barrier")
    require(set(originals) == set(ORIGINALS), "original committed result denominator changed")
    return calls, by_command, originals


def publication(previous, candidate, before, after):
    """A +k exception requires exactly k new original committed records.

    Every ordinary control remains +1. Existing entries and all protected
    authority fields must survive unchanged; a final-state count is not proof.
    """
    old, new = before["entries"], after["entries"]
    require(set(old) <= set(new), "group removed retained identities")
    for identifier in old:
        equal(old[identifier], new[identifier], "group rewrote a retained identity")
    added = [identifier for identifier in new if identifier not in old]
    count = candidate["sequence"] - previous["sequence"]
    if count:
        require(1 <= count <= 4 and len(added) == count, "logical group width differs from fresh identities")
        require(all(new[identifier]["outcome"]["state"] == "committed" for identifier in added),
                "group replaced a cancellation barrier")
        members = sorted((after["stored"][identifier] for identifier in added), key=lambda row: row["metadata"]["sequence"])
        for offset, member in enumerate(members, 1):
            value = member["metadata"]
            require(value["sequence"] == previous["sequence"] + offset
                    and value["transition"]["revision"] == previous["revision"] + offset,
                    "member sequence/revision is not its independent transaction")
        last = members[-1]["metadata"]
        allowed = dict(previous, revision=previous["revision"] + count, sequence=previous["sequence"] + count,
            head_serial=previous["head_serial"] + count, transition=last["transition"],
            data_root=last["data_root"], windows=candidate["windows"])
        equal(candidate, allowed, "group changed protected authority or final member root")
        return members
    require(candidate["revision"] == previous["revision"] + 1
            and candidate["head_serial"] == previous["head_serial"] + 1, "ordinary control did not advance exactly once")
    if added:
        require(len(added) == 1 and added[0] in (14, 39, 41) and new[added[0]]["outcome"]["state"] == "cancelled", "unplanned control identity")
        allowed = dict(previous, revision=candidate["revision"], head_serial=candidate["head_serial"],
                       transition={"revision": candidate["revision"], "nonce": added[0]}, windows=candidate["windows"])
    else:
        require(candidate["transition"]["nonce"] in (2, 2001, 2002), "unplanned owner control")
        allowed = dict(previous, revision=candidate["revision"], head_serial=candidate["head_serial"],
            transition=candidate["transition"], active=candidate["active"],
            owner_epoch=candidate["owner_epoch"], owner_instance=candidate["owner_instance"])
        if candidate["transition"]["nonce"] == 2001:
            require(candidate["owner_epoch"] == previous["owner_epoch"] + 1 and not candidate["active"]
                    and candidate["owner_instance"] == 9202, "takeover owner binding changed")
        else:
            require(candidate["active"] and not previous["active"]
                    and candidate["owner_epoch"] == previous["owner_epoch"]
                    and candidate["owner_instance"] == previous["owner_instance"], "activation changed owner identity")
    equal(candidate, allowed, "ordinary control changed protected group data")
    return []


def authority(events, history, calls, by_command, originals):
    configuration = one(events, "configuration")
    net = original_s3_exchanges(history, phases={"setup", "seed", "restart", "lookup", *PHASES},
        blackhole_phases={"s3_blackhole"}, startups=service_startups(events, workers=WORKERS),
        endpoints=configuration["s3_endpoints"], access_key_sha256=configuration["access_key_sha256"])
    requests, responses = net["requests"], net["responses"]
    missing = set(requests) - set(responses)
    suppressed = one(events, "s3_request_suppressed", id="s3_blackhole")
    require(missing == {suppressed["request_serial"]}, "incomplete original S3 exchange")
    failed = calls[by_command["s3_blackhole"][0]]
    lost = requests[suppressed["request_serial"]]
    require(lost["method"] == "GET" and lost["path"] == HEAD
            and moment(failed["request"]) < moment(lost) < moment(failed["response"]),
            "S3 blackhole did not bind original failed invocation")
    objects, created, readbacks = {}, {}, defaultdict(list)
    immutable = {serial: row for serial, row in requests.items() if row["path"] != HEAD}
    immutable_report = object_versions(immutable, {serial: responses[serial] for serial in immutable})
    for serial, request in immutable.items():
        response = responses[serial]
        require(request["path"].startswith(PREFIX), "S3 escaped the fixed database")
        if request["method"] == "PUT" and response["status"] == 200:
            require(request["if_none_match"] == "*", "immutable object was overwritten")
            objects[request["path"]] = b64(request["request_body"])
            created[request["path"]] = serial
        if request["method"] == "GET" and response["status"] == 200:
            readbacks[request["path"]].append(serial)
    heads = {serial: request for serial, request in requests.items() if request["path"] == HEAD and serial in responses}
    versions, candidates, proofs = {}, {}, {}
    for serial, request in heads.items():
        if request["method"] == "PUT":
            candidate = head5_profile(parse(b64(request["request_body"])))
            candidates[serial] = candidate
            proofs[serial] = protocol.closure(objects, candidate)
            for key in proofs[serial]["dependencies"]:
                require(key in created and moment(responses[created[key]]) < moment(request)
                        and any(moment(responses[created[key]]) < moment(requests[read])
                                and moment(responses[read]) < moment(request) for read in readbacks[key]),
                        "HEAD preceded dependency persistence and exact readback")
            if responses[serial]["status"] == 200:
                require(responses[serial]["etag"] not in versions, "HEAD ETag reused")
                versions[responses[serial]["etag"]] = serial
    roots = [serial for serial in versions.values() if heads[serial]["if_none_match"] == "*"]
    require(len(roots) == 1, "HEAD conditional root denominator")
    root = roots[0]
    require(candidates[root]["revision"] == candidates[root]["head_serial"] == 1
            and candidates[root]["sequence"] == 0 and not proofs[root]["entries"], "initial authority changed")
    edges, successors, accepted_members, group_sizes = set(), {}, {}, defaultdict(list)
    rejected = []
    for serial, request in heads.items():
        response = responses[serial]
        if request["method"] == "GET":
            if response["status"] == 404:
                edges.add((serial, root))
            else:
                origin = versions.get(response["etag"])
                require(origin is not None, "HEAD GET omitted its original accepted version")
                equal(b64(response["response_body"]), b64(heads[origin]["request_body"]), "HEAD body/ETag pair changed")
                edges.add((origin, serial))
            continue
        if request["if_none_match"] == "*":
            require(serial == root and response["status"] == 200, "unplanned second HEAD creation")
            continue
        previous = versions.get(request["if_match"])
        require(previous is not None and previous != serial, "CAS has no original accepted predecessor")
        members = publication(candidates[previous], candidates[serial], proofs[previous], proofs[serial])
        active_calls = []
        if members:
            for member in members:
                intermediate, _ = protocol.data(objects, member["metadata"]["data_root"])
                for key in intermediate:
                    require(key in created and moment(responses[created[key]]) < moment(request)
                            and any(moment(responses[created[key]]) < moment(requests[read])
                                    and moment(responses[read]) < moment(request) for read in readbacks[key]),
                            "member root preceded dependency persistence and exact readback")
                native = member["metadata"]["request"]
                matches = [number for number, call in calls.items() if call["body"]["operation"] == "execute"
                    and call["request"]["command"] != "duplicate_a"
                    and call["body"]["request"] == {key: str(value) if key != "fingerprint" else value for key, value in native.items()}]
                require(len(matches) == 1, "group member has no unique original SQL request")
                active_calls += matches
        else:
            active_calls = [number for number, call in calls.items() if call["body"]["operation"] in ("activate", "takeover", "cancel")
                and moment(call["request"]) < moment(request) < moment(call["response"])]
            require(len(active_calls) == 1, "control CAS has no unique original request")
        lower = max(moment(calls[number]["request"]) for number in active_calls)
        upper = min(moment(calls[number]["response"]) for number in active_calls)
        require(lower < moment(request) < moment(response) < upper, "group CAS escaped a member's original interval")
        witnesses = [other for other, get in heads.items() if get["method"] == "GET" and get["worker"] == request["worker"]
            and responses[other]["status"] == 200 and responses[other]["etag"] == request["if_match"]
            and lower < moment(get) < moment(responses[other]) < moment(request)]
        require(witnesses, "group reused an ETag without its original in-attempt exact GET")
        if members:
            manifest = PREFIX + candidates[serial]["data_root"]
            require(any(lower < moment(requests[read]) < moment(responses[read]) < moment(request)
                        for read in readbacks[manifest]), "group omitted the final authoritative manifest GET")
        if response["status"] == 200:
            require(previous not in successors, "two accepted HEADs consumed one original ETag")
            successors[previous] = serial
            edges.add((previous, serial))
            for member in members:
                identifier = member["metadata"]["request"]["id"]
                require(identifier not in accepted_members, "SQL identity committed twice")
                accepted_members[identifier] = (serial, member)
            if len(members) > 1:
                group_sizes[request["phase"]].append(len(members))
        else:
            raise ValueError("unplanned rejected HEAD candidate")
    for serial, request in heads.items():
        if request["method"] == "GET" and responses[serial]["status"] == 200:
            previous = versions[responses[serial]["etag"]]
            if previous in successors:
                edges.add((serial, successors[previous]))
    current, visited = root, set()
    while current is not None and current not in visited:
        visited.add(current)
        last = current
        current = successors.get(current)
    require(current is None and visited == set(versions.values()), "disconnected/cyclic accepted HEAD chain")
    linearize(requests, responses, set(heads), edges)
    equal(dict(group_sizes), EXPECTED_GROUP_SIZES, "actual independent group boundaries changed")
    for name, original in originals.items():
        receipt = original["value"]["receipt"]
        serial, stored = accepted_members[int(receipt["request"]["id"])]
        protocol.receipt_matches(receipt, original["raw"], stored)
        require(moment(responses[serial]) < moment(calls[original["call"]]["response"]), "ACK preceded accepted group CAS")
    final = proofs[last]
    require(set(accepted_members) == {int(item["value"]["receipt"]["request"]["id"]) for item in originals.values()},
            "accepted SQL has no original result witness")
    require(set(final["entries"]) == {1, 11, 12, 13, 14, 20, 31, 32, 33, 34, 39, 41, 51}
            and all(final["entries"][number]["outcome"]["state"] == "cancelled" for number in (14, 39, 41)),
            "final cancellation/identity denominator changed")
    return {"net": net, "final": final, "accepted_heads": len(versions), "accepted_members": accepted_members,
            "group_sizes": dict(group_sizes), "immutable": immutable_report, "heads": heads, "candidates": candidates}


def inventory(events, history, ledger, probe):
    allowed = {
        'events': {'run_started', 'redirect_sink_started', 'backend_started', 'configuration', 'empty_cache',
            'service_started', 'service_ready', 'readiness_probe', 'probe_started', 'command_sent', 'fault_armed',
            'fault_entered', 'fault_released', 'http_request', 'http_forwarded', 'http_response', 'http_delivered',
            'http_response_suppressed', 's3_request_suppressed', 'diagnostic_boundary', 'crash_requested',
            'service_stopped', 'cache_discarded', 'shutdown_requested', 'probe_stopped', 'cache_cleaned',
            'proxy_stopped', 'backend_stopped', 'resource_observer_started', 'resource_sample',
            'resource_observer_stop_requested', 'resource_observer_stopped', 'resource_sample_summary'},
        'history': {'phase_started', 'object_request', 'object_forwarded', 'object_response',
                    'object_response_delivered', 'transport_fault_observed'},
        'ledger': {'client_process_hello', 'http_request', 'http_response', 'http_transport_error'},
        'probe': {'command_started', 'command_finished'}}
    for name, rows in (('events', events), ('history', history), ('ledger', ledger), ('probe', probe)):
        require(all(row['event'] in allowed[name] for row in rows), 'unexpected event kind: ' + name)
    numbered(events)
    numbered(history)
    expected = Counter(item['id'] for item in COMMANDS)
    require(Counter(row['command'] for row in events if row['event'] == 'command_sent') == expected,
            'offered command inventory changed')
    for event in ('command_started', 'command_finished'):
        require(Counter(row['command'] for row in probe if row['event'] == event) == expected,
                'SDK command inventory changed')
    require(Counter(row['phase'] for row in ledger if row['event'] == 'client_process_hello') == expected,
            'SDK command inventory changed')
    require([row['phase'] for row in history if row['event'] == 'phase_started'] == list(PHASES),
            'fault phase inventory changed')
    for name in expected:
        begin, end = one(probe, 'command_started', command=name), one(probe, 'command_finished', command=name)
        require(0 < client_moment(end) - client_moment(begin) <= spec.DEADLINES['command_seconds'] * 10**9,
                'original command exceeded fixed deadline')
    require(len([row for row in events if row['event'] == 'http_request']) == spec.BOUNDS['actual_http_posts'],
            'fixed 37 POST denominator changed')


def gates(events, history, calls, by_command):
    requests = {row['request_serial']: row for row in history if row['event'] == 'object_request'}
    responses = {row['request_serial']: row for row in history if row['event'] == 'object_response'}
    preparation = one(events, 'fault_entered', id='readback_prepare')
    prepared = requests[preparation['request_serial']]
    rules = {
        'head_put': {'channel': 's3', 'worker': 'primary', 'method': 'PUT', 'path': HEAD, 'nonce': '11', 'kind': 'hold'},
        'immutable_put': {'channel': 's3', 'worker': 'primary', 'method': 'PUT', 'kind': 'hold'},
        'readback_prepare': {'channel': 's3', 'worker': 'primary', 'method': 'PUT', 'kind': 'hold'},
        'immutable_readback': {'channel': 's3', 'worker': 'primary', 'method': 'GET', 'path': prepared['path'], 'kind': 'hold'},
        'queue_gate': {'channel': 's3', 'worker': 'primary', 'method': 'GET', 'path': HEAD, 'kind': 'hold'},
        'group_head': {'channel': 's3', 'worker': 'primary', 'method': 'PUT', 'path': HEAD, 'nonce': '34', 'kind': 'hold'},
        's3_blackhole': {'channel': 's3', 'worker': 'primary', 'method': 'GET', 'path': HEAD, 'kind': 'blackhole'},
        'lost_member_reply': {'channel': 'http', 'worker': 'primary', 'command': 'http_response_loss', 'kind': 'drop'}}
    expected_fields = {'schema', 'sequence', 'event', 'monotonic_ns', 'id'}
    holds = {}
    for event in ('fault_armed', 'fault_entered', 'fault_released'):
        selected = [row for row in events if row['event'] == event]
        wanted = {name for name, rule in rules.items() if event != 'fault_released' or rule['kind'] == 'hold'}
        require(len(selected) == len(wanted) and {row['id'] for row in selected} == wanted,
                'fault inventory changed')
        if event == 'fault_armed':
            for row in selected:
                equal({key: value for key, value in row.items() if key not in expected_fields}, rules[row['id']],
                      'fault rule changed')
    for name, command in (('head_put', 'head_hold'), ('immutable_put', 'immutable_put_hold'),
                           ('readback_prepare', 'immutable_readback_hold'), ('immutable_readback', 'immutable_readback_hold'),
                           ('queue_gate', 'group_blocker'), ('group_head', 'group_34')):
        arm, entered, release = (one(events, label, id=name) for label in ('fault_armed', 'fault_entered', 'fault_released'))
        serial = entered['request_serial']
        require(release['request_serial'] == serial, 'fault released another original serial')
        request, response = requests[serial], responses[serial]
        for key in ('method', 'path', 'worker'):
            if key in rules[name]:
                equal(request[key], rules[name][key], 'fault matched another original request')
        if name in ('immutable_put', 'readback_prepare'):
            require(request['path'].startswith(PREFIX) and request['if_none_match'] == '*' and request['if_match'] is None,
                    'immutable gate did not bind conditional create')
        if name in ('head_put', 'group_head'):
            require(request['if_match'] is not None and request['if_none_match'] is None
                    and str(parse(b64(request['request_body']))['transition']['nonce']) == rules[name]['nonce'],
                    'HEAD gate did not bind original CAS/nonce')
        forwarded = one(history, 'object_forwarded', request_serial=serial)
        fault = one(history, 'transport_fault_observed', request_serial=serial)
        call = calls[by_command[command][0]]
        require(fault['stage'] == 'before_forward' and fault['mode'] == 'hold'
                and moment(arm) < moment(request) <= moment(entered) < moment(fault) < moment(release)
                < moment(forwarded) < moment(response) < moment(call['response']), 'held relay ordering changed')
        duration = moment(release) - moment(entered)
        require(0 < duration <= spec.DEADLINES['gate_seconds'] * 10**9, 'gate exceeded fixed deadline')
        require(moment(call['request']) < moment(request), 'held request escaped original SQL interval')
        holds[name] = {'request_serial': serial, 'path': request['path'], 'if_match': request['if_match'],
                       'if_none_match': request['if_none_match'], 'held_ns': duration,
                       'entered_ns': moment(entered), 'released_ns': moment(release)}
    readback = requests[holds['immutable_readback']['request_serial']]
    require(readback['path'] == prepared['path'] and readback['request_bytes'] == 0
            and moment(responses[preparation['request_serial']]) < moment(readback), 'readback is not exact original PUT key')
    queue = holds['queue_gate']
    overflow = calls[by_command['overflow'][0]]
    require(queue['entered_ns'] < moment(overflow['request']) < moment(overflow['response']) < queue['released_ns'],
            'queue overflow did not witness held actor')
    for name in ('group_31', 'group_32', 'group_33', 'group_34'):
        call = calls[by_command[name][0]]
        forwarded = one(events, 'http_forwarded', http_serial=by_command[name][0])
        require(queue['entered_ns'] < moment(call['request']) < moment(forwarded)
                < moment(overflow['request']) < queue['released_ns'] < holds['group_head']['released_ns']
                < moment(call['response']), 'four members did not occupy original held queue')
    return holds


def zero(value):
    if isinstance(value, dict):
        return all(zero(item) for item in value.values())
    if isinstance(value, list):
        return all(zero(item) for item in value)
    return type(value) is int and value == 0


def diagnostic_isolation(events, history, request_ns, response_ns):
    """Both endpoints observe a quiescent or already-held original operation."""
    require(not any(row['event'] == 'http_request' and request_ns <= moment(row) <= response_ns
                    for row in events), 'diagnostic window issued business POST')
    require(not any(row['event'] == 'object_request' and request_ns <= moment(row) <= response_ns
                    for row in history), 'diagnostic window issued S3 request')


def diagnostics(evidence, events, history, rows, holds):
    require(len(rows) == spec.BOUNDS['diagnostic_gets'], 'fault diagnostic GET denominator')
    equal([row['attempt'] for row in rows], list(range(1, 33)), 'fault diagnostic attempt order')
    equal([(row['boundary'], row['kind']) for row in rows],
          [(name, kind) for name in spec.BOUNDARIES for kind in ('invocation', 'lifecycle')],
          'fault diagnostic boundary order')
    require(len([row for row in events if row['event'] == 'diagnostic_boundary']) == 32,
            'fault diagnostic marker denominator')
    configurations = {worker: parse((evidence / (worker + '-config.json')).read_bytes()) for worker in WORKERS}
    total = {'invocation': 0, 'lifecycle': 0}
    parsed, windows, previous = {}, {}, 0
    for row in rows:
        worker = 'restarted' if row['boundary'] in ('fresh_restart', 'after_settlement') else 'primary'
        kind, config = row['kind'], configurations[worker]
        require(row['event'] == 'diagnostic_response' and row['status'] == 200
                and row['worker'] == worker and row['content_type'] == 'application/json', 'fault diagnostic status/worker')
        equal(row['request'], {'method': 'GET', 'url': 'http://' + config['listen'] + '/diagnostics/' + kind,
               'token_sha256': config['lifecycle_diagnostics']['token_sha256']}, 'fault diagnostic auth/URL')
        require(type(row['request_ns']) is type(row['response_ns']) is int and previous < row['request_ns']
                < row['response_ns'] <= row['request_ns'] + spec.DEADLINES['diagnostic_seconds'] * 10**9,
                'fault diagnostic clock/deadline')
        previous = row['response_ns']
        diagnostic_isolation(events, history, row['request_ns'], row['response_ns'])
        body = shared.reader(True).raw(evidence, row['response'])
        require(len(body) <= spec.BOUNDS['diagnostic_response_bytes'], 'fault diagnostic body budget')
        total[kind] += len(body)
        marker = one(events, 'diagnostic_boundary', boundary=row['boundary'], kind=kind)
        equal({key: marker[key] for key in ('attempt', 'response', 'response_ns', 'worker')},
              {key: row[key] for key in ('attempt', 'response', 'response_ns', 'worker')}, 'fault diagnostic marker source')
        require(row['response_ns'] <= moment(marker), 'fault diagnostic marker clock')
        start, stop = one(events, 'service_ready', worker=worker), one(events, 'service_stopped', worker=worker)
        require(moment(start) < row['request_ns'] < row['response_ns'] < moment(stop), 'fault diagnostic owned lifetime')
        parsed.setdefault(row['boundary'], {})[kind] = (
            stages.parse(parse(body)) if kind == 'invocation' else shared.lifecycle.parse(parse(body)))
        windows.setdefault(row['boundary'], {})[kind] = row
    require(all(value <= spec.BOUNDS['diagnostic_endpoint_bytes'] for value in total.values())
            and sum(total.values()) <= spec.BOUNDS['diagnostic_bytes'], 'fault diagnostic total byte budget')
    return timing_semantics(parsed, windows, holds, total)


def timing_semantics(parsed, windows, holds, total):
    """Decoded semantic check shared with explicitly labelled negative projections."""
    expected = [(1, 1, 0, 0, 0, 0), (2, 1, 1, 0, 0, 0), (2, 2, 0, 0, 0, 0),
                (3, 2, 1, 0, 0, 0), (3, 3, 0, 0, 0, 0), (4, 3, 1, 0, 0, 0), (4, 4, 0, 0, 0, 0),
                (5, 5, 0, 0, 0, 0), (6, 5, 1, 0, 0, 0), (6, 6, 0, 1, 0, 1),
                (6, 6, 0, 1, 1, 0), (7, 7, 0, 1, 1, 0), (8, 8, 0, 1, 1, 0), (8, 8, 0, 1, 1, 0),
                (0, 0, 0, 0, 0, 0), (0, 0, 0, 0, 0, 0)]
    for name, counts in zip(spec.BOUNDARIES, expected):
        value, lifecycle = parsed[name]['invocation'], parsed[name]['lifecycle']
        equal(tuple(value[cohort][key] for cohort in ('single_execute', 'group_attempt')
                    for key in ('started', 'returned', 'active')), counts, 'fault root prefix denominator')
        require(all(item['incomplete'] == 0 and all(stage['censored'] == 0 for stage in item['stages'].values())
                    for item in value.values()), 'ordinary errors were censored/incomplete')
        if name in ('fresh_restart', 'after_settlement'):
            require(zero(value), 'cold process inherited ephemeral observation')
        else:
            require(value['group_attempt']['started'] == lifecycle['groups']['attempts']
                    and value['single_execute']['returned'] + lifecycle['groups']['consumed'] + 1
                    == lifecycle['lanes']['data']['intervals']['invocation']['completed'],
                    'fault lifecycle invocation denominator')
    for before, held, cohort in (('seed_end', 'head_held', 'single_execute'), ('head_end', 'put_held', 'single_execute'),
            ('put_end', 'readback_held', 'single_execute'), ('sql_error_end', 'queue_held', 'single_execute'),
            ('queue_held', 'group_head_held', 'group_attempt')):
        old, active = parsed[before]['invocation'][cohort], parsed[held]['invocation'][cohort]
        equal({key: value for key, value in old.items() if key not in ('started', 'active')},
              {key: value for key, value in active.items() if key not in ('started', 'active')},
              'active root exported unfinished stage prefix')
    durations = []
    for gate, before, held, after, cohort, stage in (
            ('head_put', 'seed_end', 'head_held', 'head_end', 'single_execute', 'head_cas'),
            ('immutable_put', 'head_end', 'put_held', 'put_end', 'single_execute', 'immutable_put'),
            ('immutable_readback', 'put_end', 'readback_held', 'readback_end', 'single_execute', 'immutable_readback'),
            ('queue_gate', 'sql_error_end', 'queue_held', 'group_end', 'single_execute', 'object_read'),
            ('group_head', 'sql_error_end', 'group_head_held', 'group_end', 'group_attempt', 'head_cas')):
        record = holds[gate]
        window = windows[held]
        require(record['entered_ns'] < window['invocation']['request_ns']
                < window['lifecycle']['response_ns'] < record['released_ns'], 'held diagnostic escaped gate')
        old = parsed[before]['invocation'][cohort]['stages'][stage]
        new = parsed[after]['invocation'][cohort]['stages'][stage]
        stages.complete(parsed[before]['invocation'])
        stages.complete(parsed[after]['invocation'])
        elapsed = new['returned_inclusive_ns'] - old['returned_inclusive_ns']
        require(new['returned'] > old['returned'] and elapsed >= record['held_ns'],
                'stage omitted original relay hold duration')
        durations.append({'gate': gate, 'cohort': cohort, 'stage': stage, 'held_ns': record['held_ns'],
                          'stage_returned_inclusive_delta_ns': elapsed, 'original_request_serial': record['request_serial']})
    for before, after in zip(spec.BOUNDARIES[:13], spec.BOUNDARIES[1:14]):
        # Gauges may decrease; every exported closed counter/bucket must not.
        for cohort in ('single_execute', 'group_attempt'):
            old = parsed[before]['invocation'][cohort]
            new = parsed[after]['invocation'][cohort]
            stages.subtract({key: value for key, value in old.items() if key != 'active'},
                            {key: value for key, value in new.items() if key != 'active'})
    equal(parsed['response_loss_end']['invocation'], parsed['before_crash']['invocation'],
          'diagnostic access changed observation counters')
    for before, after, sql in (('readback_end', 'sql_error_end', 1), ('group_end', 's3_error_end', 0)):
        old = parsed[before]['invocation']['single_execute']['stages']
        new = parsed[after]['invocation']['single_execute']['stages']
        require(new['head_cas']['calls'] == old['head_cas']['calls']
                and new['native_sql']['calls'] - old['native_sql']['calls'] == sql,
                'failed attempt reached an unexecuted stage')
    group = parsed['group_end']['invocation']['group_attempt']
    require(group['stages']['native_sql']['calls'] == 4
            and group['stages']['native_sql']['reached_invocations'] == 1
            and group['stages']['head_cas']['calls'] == 1, 'group timing duplicated per-member root')
    return {'get_attempts': 32, 'response_bytes_by_endpoint': total, 'held_stage_durations': durations,
            'single_execute_returned': 8, 'group_attempt_returned': 1, 'group_members': 4,
            'cold_observation_zero': True}


def owned(events):
    children = OwnedChildren()
    for worker in WORKERS:
        start, stop = one(events, 'service_started', worker=worker), one(events, 'service_stopped', worker=worker)
        require(start['identity'] == stop['identity'] and stop['usage']['available'] is True
                and stop['usage']['source'] == 'kernel_wait4_owned_child'
                and stop['status'] == (-signal.SIGKILL if worker == 'primary' else 0), 'owned service exit missing')
        require(one(events, 'empty_cache', worker=worker)['entries'] == [], 'worker reused a private cache')
        require(moment(one(events, 'service_ready', worker=worker)) - start['spawn_requested_ns']
                <= spec.DEADLINES['startup_seconds'] * 10**9, 'worker startup exceeded deadline')
        children.register(start['identity'], moment(stop))
    discarded = one(events, 'cache_discarded', worker='primary')
    require(discarded['files'] and discarded['exists'] is False
            and moment(discarded) < moment(one(events, 'service_started', worker='restarted')), 'cold recovery reused crashed cache')
    require(one(events, 'cache_cleaned', worker='restarted')['entries'] == []
            and one(events, 'proxy_stopped')['errors'] == [], 'owned cleanup failed')
    start, stop = one(events, 'probe_started'), one(events, 'probe_stopped')
    require(start['identity'] == stop['identity'] and stop['status'] == 0
            and stop['usage']['available'] is True, 'SDK process exit missing')
    children.register(start['identity'], moment(stop))
    first, last = one(events, 'backend_started'), one(events, 'backend_stopped')
    require(len(first['identities']) == len(last['processes']) == 4, 'backend process denominator')
    for identity in first['identities']:
        stopped = [row for row in last['processes'] if row['role'] == identity['role']]
        require(len(stopped) == 1, 'backend child exit missing')
        row = stopped[0]
        equal({key: row[key] for key in identity}, identity, 'backend identity changed')
        require(row['wait_status'] == -signal.SIGKILL and row['kernel_usage']['available'] is True, 'backend not reaped')
        children.register(identity, moment(last))


def resource_samples(events):
    """Recompute resource acceptance from every original sample, never its summary."""
    started = one(events, 'resource_observer_started')
    requested = one(events, 'resource_observer_stop_requested')
    stopped = one(events, 'resource_observer_stopped')
    summary = one(events, 'resource_sample_summary')
    samples = [row for row in events if row['event'] == 'resource_sample']
    require(2 <= len(samples) <= spec.BOUNDS['resource_samples'], 'resource sample denominator')
    equal([row['sample'] for row in samples], list(range(1, len(samples) + 1)), 'resource sample denominator')
    equal([row['final'] for row in samples], [False] * (len(samples) - 1) + [True], 'resource final sample denominator')
    require(started['target_interval_ms'] == spec.BOUNDS['sample_interval_ms']
            and started['maximum_gap_ms'] == spec.BOUNDS['sample_max_gap_ms'], 'resource fixed schedule')
    ceiling = spec.BOUNDS['sample_max_gap_ms'] * 10**6
    require(moment(started) < samples[0]['sample_started_ns'] <= moment(started) + ceiling,
            'resource sample start coverage')
    require(moment(requested) <= samples[-1]['sample_started_ns'] <= moment(requested) + ceiling
            and samples[-1]['sample_completed_ns'] <= moment(samples[-1]) < moment(stopped)
            <= samples[-1]['sample_completed_ns'] + ceiling
            and stopped['final_sample'] == len(samples) and moment(stopped) < moment(summary),
            'resource sample tail coverage')
    observed_events = [row for row in events if row['event'] in
        ('backend_started', 'backend_stopped', 'service_started', 'service_stopped', 'probe_started', 'probe_stopped')]
    require(observed_events and all(moment(started) < moment(row) < moment(requested) for row in observed_events),
            'resource owned process coverage')
    backend = one(events, 'backend_started')
    log_starts = {f"backend/{row['role']}.private.log": moment(backend) for row in backend['identities']}
    log_starts.update({row['worker'] + '.log': moment(row) for row in events if row['event'] == 'service_started'})
    log_starts['probe.stderr.log'] = moment(one(events, 'probe_started'))
    require(set(log_starts) == {'backend/master.private.log', 'backend/volume.private.log', 'backend/filer.private.log',
        'backend/s3.private.log', 'primary.log', 'restarted.log', 'probe.stderr.log'}, 'resource child log inventory')
    peaks, max_gap, previous, previous_completed = {}, 0, None, None
    fields = {'schema', 'sequence', 'event', 'monotonic_ns', 'sample', 'sample_started_ns', 'sample_completed_ns',
              'evidence_bytes', 'backend_bytes', 'free_bytes', 'child_logs', 'final'}
    previous_logs = {}
    for row in samples:
        require(set(row) == fields, 'resource sample fields')
        require(all(type(row[key]) is int and 0 <= row[key] < 2**64 for key in
                    ('sample', 'sample_started_ns', 'sample_completed_ns', 'evidence_bytes', 'backend_bytes', 'free_bytes')),
                'resource sample integer')
        begin, end = row['sample_started_ns'], row['sample_completed_ns']
        require(0 < begin <= end <= moment(row) and end - begin <= ceiling, 'resource sample span')
        if previous is not None:
            gap = begin - previous
            require(0 < gap <= ceiling and begin > previous_completed, 'resource sample gap')
            if not row['final']:
                require(begin - previous_completed >= spec.BOUNDS['sample_interval_ms'] * 10**6,
                        'resource sample fixed interval')
            max_gap = max(max_gap, gap)
        previous, previous_completed = begin, end
        require(row['evidence_bytes'] <= spec.BOUNDS['evidence_bytes']
                and row['backend_bytes'] <= spec.BOUNDS['backend_bytes']
                and row['free_bytes'] >= spec.BOUNDS['minimum_free_bytes'], 'resource original sample ceiling')
        logs = row['child_logs']
        require(type(logs) is dict and set(logs) <= set(log_starts)
                and all(type(size) is int and 0 <= size <= spec.BOUNDS['child_log_bytes'] for size in logs.values()),
                'resource original child log bound')
        require(all(path in logs for path, first in log_starts.items() if first < begin),
                'resource live child log missing')
        require(all(path in logs and logs[path] >= size for path, size in previous_logs.items()),
                'resource child log regression')
        for path, size in logs.items():
            peaks[path] = max(peaks.get(path, 0), size)
        previous_logs = logs
    expected = {'samples': len(samples), 'target_interval_ms': spec.BOUNDS['sample_interval_ms'],
        'max_gap_ns': max_gap, 'peak_evidence_bytes': max(row['evidence_bytes'] for row in samples),
        'peak_backend_bytes': max(row['backend_bytes'] for row in samples),
        'minimum_free_bytes': min(row['free_bytes'] for row in samples),
        'final_evidence_bytes': samples[-1]['evidence_bytes'], 'final_backend_bytes': samples[-1]['backend_bytes'],
        'peak_child_log_bytes': peaks, 'errors': [], 'hard_cap': False}
    equal({key: value for key, value in summary.items() if key not in ('schema', 'sequence', 'event', 'monotonic_ns')},
          expected, 'resource summary differs from original samples')
    return {**expected, 'maximum_sample_span_ns': max(row['sample_completed_ns'] - row['sample_started_ns'] for row in samples),
            'original_samples_verified': len(samples), 'first_sample_ns': samples[0]['sample_started_ns'],
            'last_sample_ns': samples[-1]['sample_completed_ns']}


def originals_and_image(calls, by_command, acknowledgements, proof, inputs, originals, lookups):
    expected_inputs = {item['id'] for item in spec.ORIGINAL_COMMANDS}
    require(len(inputs) == 13 and {row['command'] for row in inputs} == expected_inputs, 'saved SQL input denominator')
    for row in inputs:
        call = calls[by_command[row['command']][-1]]
        tracked = parse(row['input']) if isinstance(row['input'], str) else row['input']
        for key in ('scope', 'request', 'statements'):
            equal(tracked[key], call['body'][key], 'saved original input changed')
        require(client_moment(row) < moment(call['request']), 'input saved after dispatch')
    require(len(originals) == 9 and {row['command'] for row in originals} == set(ORIGINALS) - {'http_response_loss'},
            'original ACK denominator')
    for row in originals:
        original = acknowledgements[row['command']]
        equal(row['receipt'], original['value']['receipt'], 'original receipt changed')
        equal(b64(row['raw']), original['raw'], 'original random result changed')
    require(len(lookups) == 10 and {row['original'] for row in lookups} == set(ORIGINALS), 'cold lookup denominator')
    for row in lookups:
        original = acknowledgements[row['original']]
        equal(row['receipt'], original['value']['receipt'], 'cold original receipt changed')
        equal(b64(row['raw']), original['raw'], 'cold lookup replayed random SQL')
    require(acknowledgements['group_blocker']['statements'][0]['rows'] == [[20]], 'blocker SQL result changed')
    random_rows = {}
    for original in acknowledgements.values():
        for statement in original['statements']:
            if statement['columns'] == ['n', 'nonce']:
                for identifier, nonce in statement['rows']:
                    require(identifier not in random_rows, 'original insertion repeated')
                    random_rows[identifier] = nonce
    require(sorted(random_rows) == spec.FINAL_ROWS, 'original committed rows changed')
    expected = [[number, random_rows[number]] for number in spec.FINAL_ROWS]
    with tempfile.TemporaryDirectory(prefix='scap-invocation-audit-') as temporary:
        image = Path(temporary) / 'authoritative.sqlite'
        image.write_bytes(proof['final']['image'])
        database = sqlite3.connect(image.as_uri() + '?mode=ro&immutable=1', uri=True)
        try:
            equal(database.execute('PRAGMA integrity_check').fetchall(), [('ok',)], 'authoritative image corrupt')
            equal([list(row) for row in database.execute('SELECT n,nonce FROM witness ORDER BY n')], expected,
                  'cold image differs from original random results')
            require(database.execute('SELECT * FROM child').fetchall() == []
                    and database.execute('SELECT * FROM parent').fetchall() == [], 'unplanned native mutation')
        finally:
            database.close()
        equal(image.read_bytes(), proof['final']['image'], 'independent audit changed original image')


def verify_source(evidence, events):
    source = original.verify_source(evidence, events)
    manifest = parse((evidence / 'source.json').read_bytes())
    for path in shared.fixture_files():
        require(manifest.get(path.relative_to(shared.ROOT).as_posix()) == hashlib.sha256(path.read_bytes()).hexdigest(),
                'invocation fixture source changed')
    configuration = one(events, 'configuration')
    require(configuration['diagnostic_sha256'] != configuration['credential_sha256'], 'diagnostic credential not independent')
    for worker in WORKERS:
        value = parse((evidence / (worker + '-config.json')).read_bytes())
        start = one(events, 'service_started', worker=worker)
        port = int(value['listen'].rsplit(':', 1)[1])
        equal(value, spec.configuration(worker, port, start['cache_directory'], configuration['s3_endpoints'][worker],
            configuration['credential_sha256'], configuration['diagnostic_sha256']), 'full frozen invocation config changed')
    return source


def ledger(path, rows, size):
    require(path.is_file() and not path.is_symlink() and path.stat().st_size <= size, 'fault ledger byte budget')
    value = original.read(path)
    require(len(value) <= rows, 'fault ledger row budget')
    return value


def verify(evidence):
    evidence = Path(evidence)
    equal(parse((evidence / 'plan.json').read_bytes()), spec.plan(), 'frozen invocation fault plan changed')
    report = parse((evidence / 'result.json').read_bytes())
    require(report['status'] == 'OBSERVED_NOT_AUDITED' and report['profile'] == spec.NAME
            and report['cleanup_errors'] == []
            and report['final_free_bytes'] >= spec.BOUNDS['minimum_free_bytes']
            and report['aws_standard'] == report['production_slo'] == 'NOT_RUN'
            and 0 < report['finished_ns'] - report['started_ns'] <= spec.DEADLINES['run_seconds'] * 10**9,
            'fault run completion/deadline')
    events = ledger(evidence / 'events.jsonl', spec.BOUNDS['events_rows'], spec.BOUNDS['events_bytes'])
    history = ledger(evidence / 'history.jsonl', spec.BOUNDS['history_rows'], spec.BOUNDS['history_bytes'])
    names = ('http-client-ledger.jsonl', 'probe.jsonl', 'original-inputs.jsonl', 'original-results.jsonl', 'original-lookups.jsonl')
    # These finite ledgers all remain within the total evidence cap; each row is
    # independently enumerated below, so no unknown surplus is ignored.
    client, probe, inputs, originals, lookups = [ledger(evidence / name, spec.BOUNDS['events_rows'],
                                                     spec.BOUNDS['events_bytes']) for name in names]
    diagnostic = ledger(evidence / 'diagnostics.jsonl', spec.BOUNDS['diagnostic_gets'],
                        spec.BOUNDS['diagnostic_ledger_bytes'])
    source = verify_source(evidence, events)
    inventory(events, history, client, probe)
    calls, by_command, acknowledgements = http(events, client, probe)
    held = gates(events, history, calls, by_command)
    proof = authority(events, history, calls, by_command, acknowledgements)
    require(len(proof['net']['physical_requests']) <= spec.BOUNDS['s3_requests'], 'fault S3 request budget')
    originals_and_image(calls, by_command, acknowledgements, proof, inputs, originals, lookups)
    observation = diagnostics(evidence, events, history, diagnostic, held)
    owned(events)
    sampled = resource_samples(events)
    require(one(events, 'run_started')['startup_free_bytes'] >= spec.BOUNDS['startup_free_bytes'], 'fault startup reserve')
    allocated = 0
    for path in evidence.rglob('*'):
        require(not path.is_symlink(), 'fault evidence symlink')
        allocated += path.stat().st_blocks * 512
    require(allocated <= spec.BOUNDS['evidence_bytes'], 'fault final evidence budget')
    return {'status': 'PASSED', 'profile': spec.NAME, 'source': source, 'original_sql': 13,
            'http_posts': 37, 'original_acks': 9, 'engine': 1, 'backpressure': 1, 'unknown': 2,
            'durable_committed': 10, 'durable_cancelled': 3, 'cold_lookup_committed': 10,
            'group_sizes': proof['group_sizes'], 'invocation': observation, 's3_requests': len(proof['net']['physical_requests']),
            'resources': sampled, 'evidence_allocated_bytes': allocated,
            'interpretation': 'Fixed local S3 cases only; disk sampling can miss transient overshoot. Original group faults remain a separate regression.',
            'aws_standard': 'NOT_RUN', 'production_slo': 'NOT_RUN'}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('evidence', type=Path)
    print(json.dumps(verify(parser.parse_args().evidence), sort_keys=True, indent=2))
