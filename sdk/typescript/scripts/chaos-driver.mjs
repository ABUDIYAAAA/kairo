import { KairoClient, KeyNotFoundError, NoLeaderError, VersionMismatchError, MaxRetriesExceededError } from '../dist/index.js';

function getArg(name, fallback = '') {
  const idx = process.argv.indexOf(name);
  if (idx >= 0 && idx + 1 < process.argv.length) {
    return process.argv[idx + 1];
  }
  return fallback;
}

const endpoints = getArg('--endpoints').split(',').map((s) => s.trim()).filter(Boolean);
const username = getArg('--user', 'kairo');
const password = getArg('--pass', 'kairo-secret');
const workers = Math.max(1, Number(getArg('--workers', '50')));
const numKeys = Math.max(1, Number(getArg('--keys', '500')));
const durationMs = Math.max(200, Number(getArg('--duration-ms', '5000')));
const retryAttempts = Math.max(1, Number(getArg('--retries', '5')));

const client = new KairoClient({
  endpoints,
  username,
  password,
  requestTimeoutMs: 1000,
  retryAttempts,
  retryBackoffMs: 5,
});

const metrics = {
  total_attempts: 0,
  successful_ops: 0,
  failed_ops: 0,
  puts: 0,
  updates: 0,
  linear_gets: 0,
  stale_gets: 0,
  batch_gets: 0,
  batch_puts: 0,
  deletes: 0,
  scans: 0,
  watch_events: 0,
  err_no_leader: 0,
  err_network: 0,
  err_occ: 0,
  err_other: 0,
  latencies_ns: [],
  raw_attempts: 0,
  absorbed_failures: 0,
};

function recordErr(err) {
  metrics.failed_ops++;
  if (err instanceof NoLeaderError) {
    metrics.err_no_leader++;
  } else if (err instanceof VersionMismatchError || err instanceof MaxRetriesExceededError) {
    metrics.err_occ++;
  } else {
    const msg = String(err?.message ?? err).toLowerCase();
    if (msg.includes('timeout') || msg.includes('timed out') || msg.includes('econnrefused') || msg.includes('closed') || msg.includes('network')) {
      metrics.err_network++;
    } else {
      metrics.err_other++;
    }
  }
}

const deadline = Date.now() + durationMs;
const watchController = new AbortController();
const watchStream = client.watch('bench-key-', { prefix: true, signal: watchController.signal });

const watchTask = (async () => {
  try {
    for await (const _ev of watchStream) {
      metrics.watch_events++;
    }
  } catch {
    // Watch aborted on shutdown
  }
})();

async function runWorker(workerId) {
  let opIndex = 0;
  const localLats = [];

  while (Date.now() < deadline) {
    opIndex++;
    const keyIdx = (workerId * 10 + opIndex) % numKeys;
    const key = `bench-key-${keyIdx}`;
    const sample = (opIndex + workerId) % 20 === 0;
    const t0 = sample ? process.hrtime.bigint() : 0n;

    metrics.total_attempts++;
    try {
      const mod = opIndex % 40;
      if (mod === 0) {
        await client.update(
          key,
          (cur) => (cur ? cur.value + '+' : '1'),
          { maxRetries: 5, backoffMs: 1 },
        );
        metrics.successful_ops++;
        metrics.updates++;
      } else if (mod === 1 || mod === 21) {
        await client.put(key, `ts-${workerId}-${opIndex}`);
        metrics.successful_ops++;
        metrics.puts++;
      } else if (mod === 2) {
        await client.batchPut([
          { key: `ephem-ts-${workerId}-a`, value: `v-${opIndex}` },
          { key: `ephem-ts-${workerId}-b`, value: `v-${opIndex}` },
        ]);
        metrics.successful_ops++;
        metrics.batch_puts++;
      } else if (mod === 3) {
        try {
          await client.delete(`ephem-ts-${workerId}-a`);
        } catch (err) {
          if (!(err instanceof KeyNotFoundError)) throw err;
        }
        metrics.successful_ops++;
        metrics.deletes++;
      } else if (mod === 4) {
        await client.prefixScan(`ephem-ts-${workerId}-`);
        metrics.successful_ops++;
        metrics.scans++;
      } else if (mod === 5 || mod === 25) {
        await client.batchGet(
          [
            `bench-key-${keyIdx}`,
            `bench-key-${(keyIdx + 1) % numKeys}`,
            `bench-key-${(keyIdx + 2) % numKeys}`,
            `bench-key-${(keyIdx + 3) % numKeys}`,
          ],
          { stale: true },
        );
        metrics.successful_ops++;
        metrics.batch_gets++;
      } else if (mod === 6 || mod === 7 || mod === 26 || mod === 27) {
        await client.get(key);
        metrics.successful_ops++;
        metrics.linear_gets++;
      } else {
        await client.get(key, { stale: true });
        metrics.successful_ops++;
        metrics.stale_gets++;
      }
    } catch (err) {
      recordErr(err);
    }

    if (sample && localLats.length < 5000) {
      localLats.push(Number(process.hrtime.bigint() - t0));
    }
  }

  return localLats;
}

const progressInterval = setInterval(() => {
  process.stderr.write(`PROGRESS ${metrics.successful_ops} ${metrics.failed_ops}\n`);
}, 200);

const workerResults = await Promise.all(
  Array.from({ length: workers }, (_, w) => runWorker(w)),
);
clearInterval(progressInterval);
process.stderr.write(`PROGRESS ${metrics.successful_ops} ${metrics.failed_ops}\n`);
for (const arr of workerResults) {
  for (const v of arr) {
    metrics.latencies_ns.push(v);
  }
}

watchController.abort();
await watchTask;
const st = client.stats();
metrics.raw_attempts = st.rawHttpAttempts;
metrics.absorbed_failures = st.absorbedFailures;
client.close();

process.stdout.write(JSON.stringify(metrics) + '\n');
