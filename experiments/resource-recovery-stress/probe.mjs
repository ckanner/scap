/** Actual public SDK calls and original bytes. No SQL fingerprint or recovery implementation. */
import { AsyncLocalStorage } from 'node:async_hooks';
import { createHash, randomBytes } from 'node:crypto';
import { closeSync, existsSync, fsyncSync, mkdirSync, openSync, readFileSync, rmdirSync,
  statSync, writeFileSync, writeSync } from 'node:fs';
import { createInterface } from 'node:readline';
import { pathToFileURL } from 'node:url';
import { isDeepStrictEqual } from 'node:util';

const [configPath, evidence] = process.argv.slice(2);
if (!configPath || !evidence) throw new Error('private configuration and new evidence required');
const configuration = JSON.parse(readFileSync(configPath, 'utf8'));
const plan = JSON.parse(readFileSync(evidence + '/plan.json', 'utf8'));
const { Client, CatalogueClient } = await import(pathToFileURL(configuration.source_root + '/sdk/node/src/client.js'));
const context = new AsyncLocalStorage();
const sha = (raw) => createHash('sha256').update(raw).digest('hex');
const now = () => process.hrtime.bigint().toString();
const issued = new Set();
const intents = new Map();
const preparedSnapshots = new Map();
const pending = new Set();
const fetchPending = new Set();
let serial = 0;

function append(file, value) {
  if (++serial > plan.bounds.trace_rows) throw new Error('SDK event count bound');
  const fd = openSync(evidence + '/' + file, 'a', 0o600);
  try {
    const raw = Buffer.from(JSON.stringify({ serial, monotonic_ns: now(), wall_ns: String(Date.now() * 1e6), ...value }) + '\n');
    if (statSync(evidence + '/' + file).size + raw.length > plan.bounds.trace_bytes)
      throw new Error('SDK original trace byte budget');
    writeSync(fd, raw);
    fsyncSync(fd);
  } finally { closeSync(fd); }
}

function save(raw) {
  if (raw.length > plan.bounds.body_bytes) throw new Error('original SDK body bound');
  const checksum = sha(raw), file = 'raw/' + checksum, path = evidence + '/' + file;
  const lock = evidence + '/raw-lock', until = Date.now() + 10000;
  for (;;) {
    try { mkdirSync(lock, { mode: 0o700 }); break; }
    catch (error) {
      if (error.code !== 'EEXIST' || Date.now() >= until) throw error;
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 5);
    }
  }
  try {
    if (!existsSync(path)) {
      const budgetPath = evidence + '/raw-budget', used = Number(readFileSync(budgetPath, 'utf8'));
      if (!Number.isSafeInteger(used) || used < 0 || used + raw.length > plan.bounds.raw_bytes)
        throw new Error('original SDK evidence reservation bound');
      let fd = openSync(budgetPath, 'w', 0o600);
      try { writeFileSync(fd, String(used + raw.length) + '\n'); fsyncSync(fd); }
      finally { closeSync(fd); }
      fd = openSync(path, 'wx', 0o600);
      try { writeFileSync(fd, raw); fsyncSync(fd); }
      finally { closeSync(fd); }
    }
    if (statSync(path).size !== raw.length) throw new Error('raw original body changed');
  } finally { rmdirSync(lock); }
  return { file, bytes: raw.length, sha256: checksum };
}

function read(description) {
  if (description.file !== 'raw/' + description.sha256) throw new Error('original object path');
  const raw = readFileSync(evidence + '/' + description.file);
  if (raw.length !== description.bytes || sha(raw) !== description.sha256) throw new Error('original object bytes');
  return raw;
}

function typed(value) {
  if (typeof value === 'bigint') return { integer: value.toString() };
  if (Buffer.isBuffer(value) || value instanceof Uint8Array)
    return { blob: { bytes: value.byteLength, sha256: sha(value) } };
  if (Array.isArray(value)) return value.map(typed);
  if (value !== null && typeof value === 'object')
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, typed(item)]));
  return value;
}

const intentFile = evidence + '/intents.jsonl';
if (existsSync(intentFile)) {
  for (const line of readFileSync(intentFile, 'utf8').trim().split('\n')) {
    const value = JSON.parse(line);
    if (intents.has(value.id)) throw new Error('original identity duplicated');
    intents.set(value.id, value);
  }
}

function capturedFetch(url, options) {
  const task = captureExchange(url, options);
  fetchPending.add(task);
  task.then(() => fetchPending.delete(task), () => fetchPending.delete(task));
  return task;
}

async function captureExchange(url, options) {
  const call = context.getStore();
  if (!call || ++call.posts !== 1) throw new Error('unbound or repeated original POST');
  const headers = new Headers(options.headers);
  append('sdk.jsonl', { event: 'http_request', id: call.id, endpoint: String(url),
    scope: call.scope, principal: call.principal, method: options.method,
    redirect: options.redirect, admission: headers.get('x-scap-admission'),
    token_sha256: sha(configuration.tokens[call.scope.tenant]),
    request: save(Buffer.from(options.body)) });
  try {
    const response = await globalThis.fetch(url, options);
    const body = Buffer.from(await response.arrayBuffer());
    append('sdk.jsonl', { event: 'http_response', id: call.id, status: response.status,
      content_type: response.headers.get('content-type'), response: save(body), complete: true });
    return new Response(body, { status: response.status, headers: response.headers });
  } catch (error) {
    append('sdk.jsonl', { event: 'http_error', id: call.id, error_name: error.name });
    throw error;
  }
}

function client(command, catalogue = false) {
  const scope = command.scope;
  const principal = configuration.principals[scope.tenant];
  const common = { endpoint: command.endpoint + (catalogue ? '/v1/catalogue' : '/v1'),
    token: configuration.tokens[scope.tenant], fetch: capturedFetch,
    timeoutMs: plan.deadlines.client_ms, recoveryTimeoutMs: plan.deadlines.client_recovery_ms,
    maxRequestBytes: plan.admission.max_body_bytes, maxResponseBytes: plan.bounds.body_bytes,
    allowInsecureHttp: true };
  return catalogue ? new CatalogueClient({ ...common, deployment: scope.deployment,
    tenant: scope.tenant, principal }) : new Client({ ...common, scope, principal });
}

function original(command, target) {
  const saved = intents.get(command.original);
  if (!saved) throw new Error('unknown original Request');
  return target.restore(read(saved.serialized).toString('utf8'));
}

function statements(command) {
  if (command.kind === 'schema')
    return [{ sql: 'CREATE TABLE recovery_rows(id INTEGER PRIMARY KEY,payload BLOB NOT NULL)', parameters: [] }];
  if (command.kind === 'bulk' || command.kind === 'hot' || command.kind === 'update') {
    const count = command.kind === 'bulk' ? plan.seed.batch_rows : 1;
    const size = command.kind === 'hot' ? 4096 : plan.seed.blob_bytes;
    const first = command.first ?? 0, parameters = [], values = [], changes = [];
    for (let offset = 0; offset < count; offset++) {
      const id = first + offset, payload = randomBytes(size);
      changes.push({ id, bytes: size, sha256: sha(payload) });
      parameters.push(BigInt(id), payload);
      values.push('(?,?)');
    }
    const sql = command.kind === 'update' ? 'UPDATE recovery_rows SET payload=? WHERE id=?' :
      'INSERT INTO recovery_rows(id,payload) VALUES' + values.join(',');
    const args = command.kind === 'update' ? [parameters[1], parameters[0]] : parameters;
    append('inputs.jsonl', { event: 'input_before_prepare', id: command.id, scope: command.scope,
      request_id: command.request_id, kind: command.kind, changes });
    return [{ sql, parameters: args }, { sql: 'SELECT random() AS original_witness', parameters: [] }];
  }
  if (command.kind === 'rows')
    return [{ sql: 'SELECT id,payload FROM recovery_rows WHERE id>=? AND id<? ORDER BY id',
      parameters: [BigInt(command.first), BigInt(command.last)] }];
  if (command.kind === 'counts')
    return [{ sql: 'SELECT count(*) AS n,coalesce(sum(id),0) AS total FROM recovery_rows', parameters: [] }];
  throw new Error('unplanned SQL workload');
}

async function invoke(command) {
  if (typeof command.id !== 'string' || issued.has(command.id) || issued.size >= plan.bounds.sdk_calls)
    throw new Error('duplicate or unbounded original command');
  issued.add(command.id);
  const principal = configuration.principals[command.scope.tenant];
  return context.run({ id: command.id, scope: command.scope, principal, posts: 0 }, async () => {
    append('sdk.jsonl', { event: 'call_started', id: command.id, command });
    const database = client(command), options = command.timeout_ms ? { timeoutMs: command.timeout_ms } : {};
    let value;
    try {
      switch (command.operation) {
        case 'create': value = await database.create({ nonce: command.nonce }, options); break;
        case 'activate': value = await database.activate(command.input, options); break;
        case 'takeover': value = await database.takeover(command.input, options); break;
        case 'status': value = await database.status(options); break;
        case 'open': value = await database.open(options); break;
        case 'query': value = await database.query(statements(command), options); break;
        case 'execute': {
          if (intents.has(command.id)) throw new Error('business SQL would be executed again');
          const intent = database.prepare(statements(command), { epoch: '1', id: command.request_id });
          const saved = { event: 'original_intent_saved', id: command.id, scope: command.scope,
            principal, serialized: save(Buffer.from(database.save(intent))) };
          append('intents.jsonl', saved); intents.set(command.id, saved);
          value = await database.execute(database.restore(read(saved.serialized).toString('utf8')), options);
          break;
        }
        case 'lookup': value = await database.lookup(original(command, database), options); break;
        case 'cancel': value = await database.cancel(original(command, database), options); break;
        case 'compact_begin': value = await database.compactBegin(command.input, options); break;
        case 'compact_copy': value = await database.compactCopy(command.input, options); break;
        case 'compact_abort': value = await database.compactAbort(command.input, options); break;
        case 'snapshot_prepare': {
          const saved = database.prepareSnapshotInput(command.input);
          append('management-intents.jsonl', { id: command.id, operation: command.operation,
            serialized: save(Buffer.from(database.saveSnapshotInput(saved))) });
          if (preparedSnapshots.size !== 0) throw new Error('fixed workload has one original snapshot preparation');
          value = await database.snapshotPrepare(saved, options);
          preparedSnapshots.set(value.reference.descriptor_hash, value); break;
        }
        case 'snapshot_capture': {
          const prepared = preparedSnapshots.get(command.prepared.reference.descriptor_hash);
          if (!prepared || !isDeepStrictEqual(typed(prepared), command.prepared))
            throw new Error('snapshot capture differs from the original SDK preparation');
          value = await database.snapshotCapture(prepared, options); break;
        }
        case 'prepare_restore': {
          const catalogue = client(command, true);
          const saved = catalogue.prepareIntent({ operation: 'prepare_restore', ...command.input });
          const serialized = save(Buffer.from(catalogue.saveIntent(saved)));
          append('management-intents.jsonl', { id: command.id, operation: command.operation, serialized });
          value = await catalogue.submit(catalogue.restoreIntent(read(serialized).toString('utf8')), options); break;
        }
        case 'resume_restore': value = await client(command, true).resumeRestore(command.reference, options); break;
        default: throw new Error('unplanned SDK operation');
      }
      const result = { id: command.id, ok: true, value: typed(value), posts: context.getStore().posts };
      if (value?.state === 'committed') {
        const originalId = command.original ?? command.id;
        append('acks.jsonl', { event: 'original_committed_observed', id: command.id,
          original: originalId, receipt: value.receipt, encoded_result: save(Buffer.from(value.rawResult)) });
      }
      if (command.operation === 'query' && command.kind === 'rows')
        append('rows.jsonl', { event: 'original_rows', id: command.id, scope: command.scope,
          first: command.first, last: command.last, rows: typed(value.statements[0].rows) });
      append('sdk.jsonl', { event: 'call_finished', ...result });
      return result;
    } catch (error) {
      const result = { id: command.id, ok: false, posts: context.getStore().posts,
        error: { name: error.name, code: error.code ?? null, outcome: error.outcome ?? null,
          receipt: error.receipt ?? null, message: error.message } };
      append('sdk.jsonl', { event: 'call_finished', ...result });
      return result;
    }
  });
}

const input = createInterface({ input: process.stdin, terminal: false });
for await (const line of input) {
  if (Buffer.byteLength(line) > 1024 * 1024) throw new Error('probe command bound');
  const command = JSON.parse(line);
  const operation = invoke(command).then((value) => process.stdout.write(JSON.stringify(value) + '\n'));
  pending.add(operation);
  operation.finally(() => pending.delete(operation));
  if (pending.size > plan.bounds.sdk_parallel) throw new Error('probe concurrent command bound');
}
await Promise.all(pending);
await Promise.allSettled(fetchPending);
