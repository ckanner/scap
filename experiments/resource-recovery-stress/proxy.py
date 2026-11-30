"""Bounded transparent S3 TCP capture, with distinct release and discard cuts."""
from __future__ import annotations

import http.client
import http.server
import threading
import time

import spec
from evidence import require


class Gate:
    def __init__(self, name, method, path, cut):
        require(cut in ('before_forward', 'after_response'), 'unknown transport cut')
        self.name, self.method, self.path, self.cut = name, method, path, cut
        self.arrived = threading.Event()
        self.resolved = threading.Event()
        self.discarded = False
        self.request_serial = None


class Proxy:
    def __init__(self, backend_port, raw, trace):
        self.backend_port, self.raw, self.trace = backend_port, raw, trace
        self.lock = threading.Lock()
        self.serial = 0
        self.phase = 'startup'
        self.gates = []
        self.errors = []
        self.objects = {}
        owner = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def log_message(self, *_):
                pass

            def do_GET(self):
                self.observe()

            def do_PUT(self):
                self.observe()

            def observe(self):
                try:
                    self.exchange()
                except (BrokenPipeError, ConnectionResetError):
                    owner.trace.emit('client_disconnected', phase=owner.phase)
                except BaseException as error:
                    with owner.lock:
                        owner.errors.append(type(error).__name__ + ': ' + str(error))
                    owner.trace.emit('proxy_failure', phase=owner.phase,
                                     error_type=type(error).__name__, detail=str(error))
                    self.close_connection = True

            def exchange(self):
                require('transfer-encoding' not in self.headers, 'unplanned chunked S3 request')
                length = int(self.headers.get('Content-Length', '0'))
                require(0 <= length <= spec.BOUNDS['body_bytes'], 'S3 original request size')
                self.connection.settimeout(spec.DEADLINES['s3_ms'] / 1000)
                payload = self.rfile.read(length)
                require(len(payload) == length, 'truncated original S3 request')
                with owner.lock:
                    require(owner.serial < spec.BOUNDS['s3_requests'], 'S3 request count bound')
                    owner.serial += 1
                    serial, phase = owner.serial, owner.phase
                    matched = [gate for gate in owner.gates if gate.request_serial is None
                               and gate.method == self.command and gate.path == self.path]
                    require(len(matched) <= 1, 'ambiguous original transport gate')
                    gate = matched[0] if matched else None
                    if gate is not None:
                        gate.request_serial = serial
                common = {'request_serial': serial, 'phase': phase, 'method': self.command,
                          'path': self.path, 'request': owner.raw.save(payload),
                          'if_match': self.headers.get('If-Match'),
                          'if_none_match': self.headers.get('If-None-Match'),
                          'content_sha256': self.headers.get('x-amz-content-sha256'),
                          'signed': self.headers.get('Authorization', '').startswith('AWS4-HMAC-SHA256 ')}
                owner.trace.emit('request', **common)
                if gate is not None and gate.cut == 'before_forward' and not self.hold(gate, common):
                    return
                upstream = http.client.HTTPConnection('127.0.0.1', owner.backend_port,
                                                       timeout=spec.DEADLINES['s3_ms'] / 1000)
                try:
                    upstream.putrequest(self.command, self.path, skip_host=True, skip_accept_encoding=True)
                    for name, value in self.headers.items():
                        upstream.putheader(name, value)
                    upstream.endheaders(payload)
                    owner.trace.emit('forwarded', **common)
                    response = upstream.getresponse()
                    body = response.read(spec.BOUNDS['body_bytes'] + 1)
                    require(len(body) <= spec.BOUNDS['body_bytes'], 'S3 original response size')
                    observed = {'status': response.status, 'response': owner.raw.save(body),
                                'etag': response.getheader('ETag')}
                    owner.trace.emit('response', **common, **observed)
                    if response.status == 200:
                        with owner.lock:
                            owner.objects[self.path] = common['request'] if self.command == 'PUT' else observed['response']
                    if gate is not None and gate.cut == 'after_response':
                        require(response.status == 200, 'HEAD after-response cut requires actual upstream 200')
                        if not self.hold(gate, common):
                            return
                    self.send_response_only(response.status)
                    for name, value in response.getheaders():
                        if name.lower() not in ('connection', 'content-length', 'transfer-encoding'):
                            self.send_header(name, value)
                    self.send_header('Content-Length', str(len(body)))
                    self.send_header('Connection', 'close')
                    self.end_headers()
                    self.wfile.write(body)
                    self.wfile.flush()
                    owner.trace.emit('delivered', **common, **observed)
                finally:
                    upstream.close()

            def hold(self, gate, common):
                owner.trace.emit('gate_arrived', gate=gate.name, cut=gate.cut, **common)
                gate.arrived.set()
                require(gate.resolved.wait(spec.DEADLINES['gate_hold_ms'] / 1000),
                        'fixed actual gate deadline')
                if gate.discarded:
                    owner.trace.emit('discarded', gate=gate.name, **common)
                    self.close_connection = True
                    try:
                        self.connection.shutdown(2)
                    except OSError:
                        pass
                    return False
                return True

        class Server(http.server.ThreadingHTTPServer):
            daemon_threads = False

            def __init__(self):
                self.permits = threading.BoundedSemaphore(spec.BOUNDS['handlers'])
                super().__init__(('127.0.0.1', 0), Handler)

            def process_request(self, request, address):
                if not self.permits.acquire(blocking=False):
                    owner.errors.append('proxy handler capacity exceeded')
                    self.shutdown_request(request)
                    return
                try:
                    super().process_request(request, address)
                except BaseException:
                    self.permits.release()
                    raise

            def process_request_thread(self, request, address):
                try:
                    super().process_request_thread(request, address)
                finally:
                    self.permits.release()

        self.server = Server()
        self.endpoint = f'http://127.0.0.1:{self.server.server_port}'
        self.thread = threading.Thread(target=self.server.serve_forever, name='recovery-s3-proxy')
        self.thread.start()

    def set_phase(self, value):
        with self.lock:
            self.phase = value
        self.trace.emit('phase', phase=value)

    def arm(self, name, method, path, cut='before_forward'):
        with self.lock:
            require(len(self.gates) < 128, 'gate record count bound')
            require(not any(gate.name == name for gate in self.gates), 'reused gate name')
            gate = Gate(name, method, path, cut)
            self.gates.append(gate)
        self.trace.emit('gate_armed', gate=name, method=method, path=path, cut=cut,
                        hold_ms=spec.DEADLINES['gate_hold_ms'])
        return gate

    def wait(self, gate):
        require(gate.arrived.wait(spec.DEADLINES['gate_arrival_ms'] / 1000),
                'actual signed request did not arrive at gate ' + gate.name)
        require(not self.errors, repr(self.errors))

    def resolve(self, gate, *, discard=False):
        require(not gate.resolved.is_set(), 'gate resolved twice')
        gate.discarded = discard
        self.trace.emit('gate_discarded' if discard else 'gate_released', gate=gate.name,
                        request_serial=gate.request_serial, cut=gate.cut)
        gate.resolved.set()

    def close(self):
        # Teardown never publishes a candidate which was held before forwarding.
        for gate in self.gates:
            if not gate.resolved.is_set():
                self.resolve(gate, discard=True)
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)
        require(not self.thread.is_alive(), 'proxy thread did not exit')

    def first_chunk(self, head_path):
        """Select from actual captured bytes; no object creation or authority lookup."""
        import json
        head = json.loads(self.raw.read(self.objects[head_path]))
        scope = head['scope']
        generation = head['storage']['active_generation']
        prefix = (f"/scap-test/scap-object/v1/{scope['deployment']}/{scope['tenant']}/"
                  f"{scope['database']}/inc/{scope['incarnation']}/gen/{scope['generation']}/"
                  f'storage/{generation}/objects/')
        current = head['data_root']
        for _ in range(16):
            path = prefix + current
            body = self.raw.read(self.objects[path])
            require(body[:8] == b'SCAPOBJ2' and len(body) >= 20, 'captured object magic')
            size = int.from_bytes(body[8:12], 'little')
            require(size <= len(body) - 20, 'captured object metadata size')
            payload = json.loads(body[20:20 + size])['payload']
            if payload['kind'] == 'chunk':
                return path
            if payload['kind'] == 'manifest':
                current = payload['value']['root']
            elif payload['kind'] == 'node':
                current = payload['value']['children'][0]
            else:
                raise ValueError('unexpected captured data tree node')
        raise ValueError('captured data tree depth bound')
