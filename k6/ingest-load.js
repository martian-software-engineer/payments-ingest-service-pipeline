import http from 'k6/http';
import { check } from 'k6';

const GATEWAY_URL = __ENV.GATEWAY_URL || 'http://localhost:8080/events';
const RATE = Number(__ENV.RATE || 2000);
const DURATION = __ENV.DURATION || '5m';
const HOT_ACCOUNT = __ENV.HOT_ACCOUNT || 'merchant-001';
const HOT_SHARE = Number(__ENV.HOT_SHARE || 0.3);
const COLD_ACCOUNTS = Number(__ENV.COLD_ACCOUNTS || 500);

export const options = {
  scenarios: {
    ingest: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 200,
      maxVUs: 1000,
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
  },
};

function pickAccount() {
  if (Math.random() < HOT_SHARE) return HOT_ACCOUNT;
  const n = 1 + Math.floor(Math.random() * COLD_ACCOUNTS);
  return `acct-${String(n).padStart(4, '0')}`;
}

export default function () {
  const payload = JSON.stringify({
    account_id: pickAccount(),
    amount: Math.round((Math.random() * 200 - 50) * 100) / 100,
  });
  const res = http.post(GATEWAY_URL, payload, { headers: { 'Content-Type': 'application/json' } });
  check(res, { accepted: (r) => r.status === 202 });
}
