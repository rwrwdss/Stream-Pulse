import http from 'k6/http';
import { check } from 'k6';

const baseURL = __ENV.INGESTION_URL || 'http://localhost:8080';
const maxRate = Number(__ENV.K6_MAX_RATE || 2000);

export const options = {
	discardResponseBodies: true,
	scenarios: {
		heartbeat_rps: {
			executor: 'ramping-arrival-rate',
			startRate: 100,
			timeUnit: '1s',
			preAllocatedVUs: 100,
			maxVUs: 1000,
			stages: [
				{ duration: '30s', target: 500 },
				{ duration: '1m', target: 1000 },
				{ duration: '30s', target: maxRate },
				{ duration: '1m', target: maxRate },
				{ duration: '30s', target: 0 },
			],
		},
	},
	thresholds: {
		http_req_duration: ['p(99)<50'],
		http_req_failed: ['rate<0.01'],
	},
};

export default function () {
	const payload = JSON.stringify({
		stream_id: 'stream-1',
		viewer_id: `viewer-${__VU}-${__ITER}`,
	});

	const res = http.post(`${baseURL}/api/v1/heartbeat`, payload, {
		headers: { 'Content-Type': 'application/json' },
	});

	check(res, {
		'status is 202': (r) => r.status === 202,
	});
}
