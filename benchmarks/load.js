import http from 'k6/http';
import exec from 'k6/execution';
import { sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const url = __ENV.ACCUGATE_URL || 'http://127.0.0.1:9091';
const mode = __ENV.MODE || 'mixed';
const rate = Number(__ENV.RPS || 250);
const batchCount = Number(__ENV.BATCHES || 400);
const duration = __ENV.DURATION || '15s';
const batchSize = 100;

if (!['hot', 'cardinality', 'mixed'].includes(mode)) throw new Error('MODE must be hot, cardinality, or mixed');
if (!Number.isInteger(rate) || rate < 1) throw new Error('RPS must be a positive integer');
if (!Number.isInteger(batchCount) || batchCount < 1 || batchCount > 499) throw new Error('BATCHES must be between 1 and 499');

const accepted = new Counter('accepted_samples');
const rejected = new Counter('rejected_pushes');
const failedScrapes = new Counter('failed_scrapes');
const pushLatency = new Trend('push_latency_ms', true);
const scrapeLatency = new Trend('scrape_latency_ms', true);
const rss = new Trend('process_rss_bytes');

export const options = {
    summaryTrendStats: ['avg', 'p(99)', 'max'],
    scenarios: {
        pushes: {
            executor: 'constant-arrival-rate',
            rate,
            timeUnit: '1s',
            duration,
            preAllocatedVUs: 24,
            maxVUs: 64,
            gracefulStop: '5s',
            exec: 'push',
        },
        scrapes: {
            executor: 'constant-vus',
            vus: 1,
            duration,
            gracefulStop: '5s',
            exec: 'scrape',
        },
    },
};

function post(group, token, offset) {
    let body = '# HELP records_processed_total Records processed.\n# TYPE records_processed_total counter\n';
    for (let i = 0; i < batchSize; i++) {
        body += 'records_processed_total{slot="' + (offset * batchSize + i) + '",team="benchmark"} 1\n';
    }
    return http.post(url + '/api/v1/groups/' + group + '/push', body, {
        headers: {
            Authorization: 'Bearer ' + token,
            'Content-Type': 'text/plain; version=0.0.4',
        },
        timeout: '5s',
        responseType: 'none',
    });
}

export function setup() {
    if (mode !== 'mixed') return;
    for (let i = 0; i < batchCount; i++) {
        const response = post('ci-pipelines', __ENV.CI_TOKEN, i);
        if (response.status !== 204) throw new Error('could not seed the scrape group: HTTP ' + response.status);
    }
}

export function push() {
    const offset = mode === 'cardinality' ? exec.scenario.iterationInTest % batchCount : 0;
    const response = post('batch-jobs', __ENV.BATCH_TOKEN, offset);
    pushLatency.add(response.timings.duration);
    accepted.add(response.status === 204 ? batchSize : 0);
    rejected.add(response.status === 204 ? 0 : 1);
}

export function scrape() {
    const group = mode === 'mixed' ? 'ci-pipelines' : 'batch-jobs';
    const params = { headers: { Authorization: 'Bearer ' + __ENV.SCRAPE_TOKEN }, timeout: '5s' };
    const response = http.get(url + '/metrics/' + group, { ...params, responseType: 'none' });
    scrapeLatency.add(response.timings.duration);
    failedScrapes.add(response.status === 200 ? 0 : 1);
    const self = http.get(url + '/metrics', params);
    const memory = self.status === 200 && /^process_resident_memory_bytes ([\d.eE+-]+)$/m.exec(self.body);
    if (memory) rss.add(Number(memory[1]));
    sleep(1);
}
