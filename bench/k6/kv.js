import http from 'k6/http';
import exec from 'k6/execution';
import { Counter, Rate } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:7890';
const READ_PCT = Number(__ENV.READ_PCT || 95);
const KEYS = Number(__ENV.KEYS || 10000);
const VALUE_SIZE = Number(__ENV.VALUE_SIZE || 100);
const ZIPF_S = Number(__ENV.ZIPF_S || 0.99);
const P99_MS = Number(__ENV.P99_MS || 50);
const MODE = __ENV.MODE || 'ramp';
const PRELOAD = (__ENV.PRELOAD || '1') !== '0';
// Direct mode: comma-separated node base URLs. Each key goes to NODE_URLS[FNV-1a(key) % count],
// so a key always hits the same node, and BASE_URL (cp) gets no requests.
const NODE_URLS = (__ENV.NODE_URLS || '').split(',').filter(Boolean);

// set / get: like instructor-provided/kv_bench.py, one phase per run. set writes key_0..key_{KEYS-1}
// once each, get reads each once and checks its value; VUS workers share the keys. Run set, then
// get, and read throughput and average latency per phase.
// step: one constant-arrival-rate run at RATE. closed: VUS virtual users, each sends its next
// request when the last one returns, for DURATION. ramp: START_RATE to MAX_RATE in STAGES steps,
// each ramped over RAMP and held for HOLD, aborted by the thresholds at saturation.
const RATE = Number(__ENV.RATE || 1000);
const VUS = Number(__ENV.VUS || 8);
const DURATION = __ENV.DURATION || '20s';
const START_RATE = Number(__ENV.START_RATE || 1000);
const MAX_RATE = Number(__ENV.MAX_RATE || 100000);
const STAGES = Number(__ENV.STAGES || 10);
const RAMP = __ENV.RAMP || '5s';
const HOLD = __ENV.HOLD || '15s';

const peak = MODE === 'step' ? RATE : MAX_RATE;
// VUs that k6 must start mid-run make it drop iterations, so preallocate for stalls of ~20 ms.
const PRE_VUS = Number(__ENV.PRE_VUS || Math.max(50, Math.ceil(peak / 50)));
const MAX_VUS = Math.max(PRE_VUS, Number(__ENV.MAX_VUS || Math.max(200, Math.ceil(peak / 20))));

const stages = [];
for (let i = 1; i <= STAGES; i++) {
  const target = Math.round(START_RATE * Math.pow(MAX_RATE / START_RATE, i / STAGES));
  stages.push({ target, duration: RAMP }, { target, duration: HOLD });
}

const arrival = { timeUnit: '1s', preAllocatedVUs: PRE_VUS, maxVUs: MAX_VUS };
const scenarios = {
  step: { executor: 'constant-arrival-rate', rate: RATE, duration: DURATION, ...arrival },
  closed: { executor: 'constant-vus', vus: VUS, duration: DURATION },
  ramp: { executor: 'ramping-arrival-rate', startRate: START_RATE, stages, ...arrival },
  set: { executor: 'shared-iterations', vus: VUS, iterations: KEYS, maxDuration: '30m' },
  get: { executor: 'shared-iterations', vus: VUS, iterations: KEYS, maxDuration: '30m' },
};
const PHASES = MODE === 'set' || MODE === 'get';

const abort = (threshold) => ({ threshold, abortOnFail: true, delayAbortEval: '5s' });

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'min', 'med', 'p(95)', 'p(99)', 'max'],
  setupTimeout: '120s',
  scenarios: {
    main: scenarios[MODE],
  },
  thresholds: {
    'http_req_failed{phase:main}': [abort('rate<0.01')],
    'http_req_duration{phase:main}': [abort(`p(99)<${P99_MS}`)],
    'http_req_duration{op:read}': [`p(99)<${P99_MS}`],
    'http_req_duration{op:write}': [`p(99)<${P99_MS}`],
    'http_req_failed{op:read}': ['rate<0.01'],
    'http_req_failed{op:write}': ['rate<0.01'],
    // A GET that answers 200 with another value than the key's own is a correctness bug.
    wrong_body: ['count<1'],
  },
};

// Rank r is drawn with weight 1/r^ZIPF_S, so key_0 is the hottest.
const cdf = new Float64Array(KEYS);
let total = 0;
for (let r = 0; r < KEYS; r++) {
  total += 1 / Math.pow(r + 1, ZIPF_S);
  cdf[r] = total;
}
for (let r = 0; r < KEYS; r++) {
  cdf[r] /= total;
}

// 32-bit FNV-1a of the key string.
function fnv1a(s) {
  let h = 0x811c9dc5;
  for (let i = 0; i < s.length; i++) {
    h ^= s.charCodeAt(i);
    h = Math.imul(h, 0x01000193);
  }
  return h >>> 0;
}

// Base URL per key rank; one small array per VU, so the hash is not computed per request.
const nodeOf = new Uint8Array(KEYS);
for (let r = 0; NODE_URLS.length && r < KEYS; r++) {
  nodeOf[r] = fnv1a(`key_${r}`) % NODE_URLS.length;
}
const baseFor = NODE_URLS.length ? (r) => NODE_URLS[nodeOf[r]] : () => BASE_URL;

function zipfRank() {
  const u = Math.random();
  let lo = 0;
  let hi = KEYS - 1;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (cdf[mid] < u) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

// Each key has its own value, "<rank>:" padded with x to VALUE_SIZE, so a GET can check that it got
// this key's value and not another key's. Every write of a key writes the same value, so the check
// is exact even with concurrent writers.
const PAD = 'x'.repeat(VALUE_SIZE);
const valueFor = (r) => `${r}:${PAD}`.slice(0, Math.max(VALUE_SIZE, String(r).length + 1));
const bodyFor = (r) => JSON.stringify({ value: valueFor(r) });

// wrong_body: GETs with status 200 and a body other than {"value":"<the key's value>"}.
// body_ok: share of 200 GETs with the right body. Each VU logs its first few wrong bodies.
const wrongBody = new Counter('wrong_body');
const bodyOk = new Rate('body_ok');
const MAX_LOGGED = 3;
let logged = 0;
const postParams = (tags) => ({ headers: { 'Content-Type': 'application/json' }, tags });

export function setup() {
  if (!PRELOAD || PHASES) {
    return;
  }
  // One plain POST per key, no http.batch: every request the bench sends is a single GET or POST.
  const params = postParams({ op: 'preload', name: 'kv' });
  for (let k = 0; k < KEYS; k++) {
    const res = http.post(`${baseFor(k)}/key_${k}`, bodyFor(k), params);
    if (res.status !== 200) {
      throw new Error(`preload POST ${res.url}: status ${res.status}`);
    }
  }
}

const readParams = { responseType: 'text', tags: { op: 'read', phase: 'main', name: 'kv' } };
const writeParams = postParams({ op: 'write', phase: 'main', name: 'kv' });

/** GET url and count a 200 whose body is not key r's value. */
function getAndCheck(url, r) {
  const res = http.get(url, readParams);
  if (res.status === 200) {
    const ok = res.body === bodyFor(r);
    bodyOk.add(ok);
    if (!ok) {
      wrongBody.add(1);
      if (logged++ < MAX_LOGGED) {
        console.warn(`wrong body for key_${r}: got ${String(res.body).slice(0, 80)}`);
      }
    }
  }
}

export default function () {
  if (PHASES) {
    // Each key once: the shared iteration number is the key.
    const k = exec.scenario.iterationInTest;
    const url = `${baseFor(k)}/key_${k}`;
    if (MODE === 'set') {
      http.post(url, bodyFor(k), writeParams);
    } else {
      getAndCheck(url, k);
    }
    return;
  }
  const r = zipfRank();
  const url = `${baseFor(r)}/key_${r}`;
  if (Math.random() * 100 < READ_PCT) {
    getAndCheck(url, r);
  } else {
    http.post(url, bodyFor(r), writeParams);
  }
}

export function handleSummary(data) {
  const out = { stdout: `k6 summary: ${__ENV.SUMMARY_PATH || '(no SUMMARY_PATH)'}\n` };
  if (__ENV.SUMMARY_PATH) {
    out[__ENV.SUMMARY_PATH] = JSON.stringify(data, null, 2);
  }
  return out;
}
