import { execFileSync } from 'node:child_process';
import { createServer } from 'node:net';
import { KairoClient } from '../../src/index.js';

export const KAIRO_IMAGE = process.env.KAIRO_DOCKER_IMAGE ?? 'abudiyaaaa/kairo:latest';

let pulled = false;

/**
 * Pulls the latest Kairo image from Docker Hub (once per process unless forced).
 */
export function pullKairoImage(force = false): void {
  if (pulled && !force) return;
  execFileSync('docker', ['pull', KAIRO_IMAGE], { stdio: 'inherit' });
  pulled = true;
}

export interface KairoContainerHandle {
  containerId: string;
  endpoint: string;
  stop: () => void;
}

export interface StartContainerOptions {
  maxMemory?: string;
  evictionPolicy?: 'reject' | 'lru';
  pull?: boolean;
}

/**
 * Starts a fresh single-node Kairo container from Docker Hub (`abudiyaaaa/kairo:latest`)
 * and waits until Raft elects it as Leader.
 */
export async function startKairoContainer(
  options: StartContainerOptions = {},
): Promise<KairoContainerHandle> {
  if (options.pull) {
    pullKairoImage();
  }

  const args = [
    'run',
    '-d',
    '--rm',
    '-p',
    '127.0.0.1:0:9000',
    KAIRO_IMAGE,
    '-id',
    '1',
    '-cluster-size',
    '1',
    '-addr',
    '0.0.0.0:8000',
    '-client-addr',
    '0.0.0.0:9000',
    '-log-level',
    'error',
  ];

  if (options.maxMemory) {
    args.push('-max-memory', options.maxMemory);
  }
  if (options.evictionPolicy) {
    args.push('-eviction-policy', options.evictionPolicy);
  }

  const containerId = execFileSync('docker', args, { encoding: 'utf8' }).trim();

  const stop = () => {
    try {
      execFileSync('docker', ['rm', '-f', containerId], { stdio: 'pipe' });
    } catch {
      // Container already stopped/removed
    }
  };

  try {
    const portMapping = execFileSync('docker', ['port', containerId, '9000/tcp'], {
      encoding: 'utf8',
    })
      .trim()
      .split('\n')[0]!;
    const hostPort = portMapping.split(':').pop()!;
    const endpoint = `http://127.0.0.1:${hostPort}`;

    const probe = new KairoClient({
      endpoints: [endpoint],
      requestTimeoutMs: 2_000,
      retryAttempts: 1,
    });

    const deadline = Date.now() + 15_000;
    try {
      while (Date.now() < deadline) {
        try {
          const st = await probe.cluster.status();
          if (st.role === 'Leader') {
            return { containerId, endpoint, stop };
          }
        } catch {
          // Container still booting / electing leader
        }
        await new Promise((r) => setTimeout(r, 150));
      }
      throw new Error(`Timed out waiting for Kairo container ${containerId} to elect Leader`);
    } finally {
      probe.close();
    }
  } catch (err) {
    stop();
    throw err;
  }
}

/**
 * Returns an unused localhost port (immediately closed) for testing real
 * connection-refused failover behavior without mocking `fetch`.
 */
export async function getClosedLocalPort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = createServer();
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      if (!addr || typeof addr === 'string') {
        srv.close();
        reject(new Error('failed to allocate closed port'));
        return;
      }
      const { port } = addr;
      srv.close(() => resolve(port));
    });
    srv.on('error', reject);
  });
}

/**
 * Returns the shared test endpoint started by `tests/global-setup.ts`.
 */
export function getTestEndpoint(): string {
  const ep = process.env.KAIRO_TEST_ENDPOINT;
  if (!ep) {
    throw new Error('KAIRO_TEST_ENDPOINT is not set; ensure Vitest globalSetup ran');
  }
  return ep;
}
