// Writes, then reads, against the leader over gRPC.
import grpc from 'k6/net/grpc';
import encoding from 'k6/encoding';
import exec from 'k6/execution';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const TARGET = __ENV.TARGET || 'localhost:9090';
const PROTO_DIR = __ENV.PROTO_DIR || '/proto';
const VUS = Number(__ENV.VUS || 32);
const SECONDS = Number(__ENV.SECONDS || 30);
const KEYS = 1000;
const VALUE = encoding.b64encode('x'.repeat(100));

const client = new grpc.Client();
client.load([PROTO_DIR], 'vaultkv.proto');

const ok = { writes: new Counter('writes_ok'), reads: new Counter('reads_ok') };

export const options = {
  scenarios: {
    writes: { executor: 'constant-vus', exec: 'write', vus: VUS, duration: `${SECONDS}s` },
    reads: {
      executor: 'constant-vus', exec: 'read', vus: VUS, duration: `${SECONDS}s`,
      startTime: `${SECONDS + 5}s`,
    },
  },
  // Listing a tagged metric here makes k6 report it separately
  thresholds: {
    checks: ['rate==1'],
    'grpc_req_duration{scenario:writes}': ['p(99)>=0'],
    'grpc_req_duration{scenario:reads}': ['p(99)>=0'],
  },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
};

function connect() {
  client.connect(TARGET, { plaintext: true });
}

function key(i) {
  return encoding.b64encode(`key-${i}`);
}

function call(method, request) {
  return client.invoke(`vaultkv.v1.KeyValue/${method}`, request);
}

export function setup() {
  connect();
  for (let i = 0; i < KEYS; i++) {
    const res = call('Put', { key: key(i), value: VALUE });
    if (res.status !== grpc.StatusOK) {
      throw new Error(`could not seed data: ${JSON.stringify(res.error)}`);
    }
  }
  client.close();
}

function run(name, method, request, succeeded) {
  if (exec.vu.iterationInScenario === 0) {
    connect(); // one connection per virtual user, reused afterwards
  }
  const res = call(method, request);
  if (check(res, { [`${name} succeeded`]: succeeded })) {
    ok[name].add(1);
  }
}

function randomKey() {
  return key(Math.floor(Math.random() * KEYS));
}

export function write() {
  run('writes', 'Put', { key: randomKey(), value: VALUE }, (r) => r.status === grpc.StatusOK);
}

export function read() {
  run('reads', 'Get', { key: randomKey() },
    (r) => r.status === grpc.StatusOK && r.message.found);
}

export function handleSummary(data) {
  const line = (name) => {
    const count = data.metrics[`${name}_ok`]?.values.count || 0;
    const t = data.metrics[`grpc_req_duration{scenario:${name}}`].values;
    return `${name.padEnd(7)} ${Math.round(count / SECONDS)} req/s   ` +
      `p50 ${t.med.toFixed(1)} ms   p95 ${t['p(95)'].toFixed(1)} ms   p99 ${t['p(99)'].toFixed(1)} ms`;
  };
  const checks = data.metrics.checks.values;
  return {
    stdout: `\n${VUS} virtual users, ${SECONDS}s each\n${line('writes')}\n${line('reads')}\n` +
      `failed requests: ${checks.fails}\n`,
  };
}
