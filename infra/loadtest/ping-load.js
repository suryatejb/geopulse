import http from 'k6/http';
import exec from 'k6/execution';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const rate = Number(__ENV.RATE || 200);
const duration = __ENV.DURATION || '30s';
const url = __ENV.API_URL || 'http://geopulse-api.geopulse.svc.cluster.local:8000/api/v1/pings';
const timeout = __ENV.TIMEOUT || '10s';
const runId = __ENV.TEST_RUN_ID || 'local';
const maxVUs = Number(__ENV.MAX_VUS || 3000);
// VEHICLES > 0 (the EKS load test): ping number i of the run (k6's iteration number,
// unique and counted from 0 across all VUs) belongs to vehicle i % VEHICLES with
// sequence number floor(i / VEHICLES) + 1. With VEHICLES = RATE every vehicle sends one
// ping a second, as in the project plan, and the exact set of pings sent is known from
// the iteration count alone. VEHICLES = 0 (the kind runs): one vehicle per VU, as before.
const vehicles = Number(__ENV.VEHICLES || 0);
// LOG_FAILURES=1: print "FAILED <iteration> <status>" for each ping that was not
// accepted, so the zero-loss check knows which pings the API refused or did not answer.
// At most MAX_FAILURE_LINES_PER_VU lines per VU; after that one FAILED_LOG_TRUNCATED line.
const logFailures = __ENV.LOG_FAILURES === '1';
const maxFailureLines = Number(__ENV.MAX_FAILURE_LINES_PER_VU || 200);

const acceptedPings = new Counter('accepted_pings');
const failedPings = new Counter('failed_pings');
let failureLines = 0;

export const options = {
  scenarios: {
    load: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration,
      preAllocatedVUs: Math.min(Math.max(Math.floor(rate / 4), 50), 1500, maxVUs),
      maxVUs,
    },
  },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
};

function vehicleAndSequence(iteration) {
  if (vehicles > 0) {
    return [iteration % vehicles, Math.floor(iteration / vehicles) + 1];
  }
  return [__VU, __ITER + 1];
}

export default function () {
  const iteration = exec.scenario.iterationInTest;
  const [vehicle, sequence] = vehicleAndSequence(iteration);
  const body = JSON.stringify({
    vehicle_id: `vehicle-${runId}-${String(vehicle).padStart(5, '0')}`,
    sequence_number: sequence,
    latitude: 40.7 + Math.random() * 0.1,
    longitude: -74.02 + Math.random() * 0.12,
    speed_kmh: Math.random() * 80,
    recorded_at: new Date().toISOString(),
  });
  const response = http.post(url, body, {
    headers: { 'Content-Type': 'application/json' },
    timeout,
  });
  const accepted = response.status === 200 || response.status === 201 || response.status === 202;
  check(response, { accepted: () => accepted });
  if (accepted) {
    acceptedPings.add(1);
    return;
  }
  failedPings.add(1);
  if (!logFailures) return;
  if (failureLines < maxFailureLines) {
    console.log(`FAILED ${iteration} ${response.status}`);
  } else if (failureLines === maxFailureLines) {
    console.log('FAILED_LOG_TRUNCATED');
  }
  failureLines += 1;
}

function metric(data, name, key) {
  const m = data.metrics[name];
  return m && m.values[key] !== undefined ? m.values[key] : 0;
}

export function handleSummary(data) {
  const result = {
    run_id: runId,
    target_rate: rate,
    vehicles,
    iterations: metric(data, 'iterations', 'count'),
    requests: metric(data, 'http_reqs', 'count'),
    accepted: metric(data, 'accepted_pings', 'count'),
    failed: metric(data, 'failed_pings', 'count'),
    achieved_per_s: Number(metric(data, 'http_reqs', 'rate').toFixed(1)),
    failed_ratio: Number(metric(data, 'http_req_failed', 'rate').toFixed(4)),
    dropped: metric(data, 'dropped_iterations', 'count'),
    p50_ms: Number(metric(data, 'http_req_duration', 'med').toFixed(1)),
    p95_ms: Number(metric(data, 'http_req_duration', 'p(95)').toFixed(1)),
    p99_ms: Number(metric(data, 'http_req_duration', 'p(99)').toFixed(1)),
    max_ms: Number(metric(data, 'http_req_duration', 'max').toFixed(1)),
    max_vus: metric(data, 'vus_max', 'max'),
  };
  return { stdout: `RESULT ${JSON.stringify(result)}\n` };
}
