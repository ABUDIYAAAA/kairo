import { describe, expect, it } from 'vitest';
import {
  DEFAULT_PASSWORD,
  DEFAULT_PROTOCOL,
  DEFAULT_PROXY_PORT,
  DEFAULT_USERNAME,
  encodeBase64Utf8,
  resolveConfig,
} from '../src/config.js';
import { BadRequestError } from '../src/errors.js';
import { EndpointPool } from '../src/pool.js';

describe('resolveConfig', () => {
  it('throws BadRequestError when endpoints are missing or empty', () => {
    expect(() => resolveConfig({ endpoints: [] })).toThrow(BadRequestError);
    expect(() => resolveConfig({ endpoints: ['   '] })).toThrow(BadRequestError);
  });

  it('parses kairo:// and kairos:// schemes with embedded credentials and default port', () => {
    const resolved = resolveConfig({
      endpoints: [
        'kairo://alice:s3cr3t@127.0.0.1:8999/',
        'kairos://kairo.prod.internal',
        '10.0.0.5:9001',
      ],
    });

    expect(resolved.endpoints).toEqual([
      'http://127.0.0.1:8999',
      `https://kairo.prod.internal:${DEFAULT_PROXY_PORT}`,
      'http://10.0.0.5:9001',
    ]);
    expect(resolved.username).toBe('alice');
    expect(resolved.password).toBe('s3cr3t');
    expect(resolved.authHeader).toBe(`Basic ${encodeBase64Utf8('alice:s3cr3t')}`);
    expect(resolved.protocol).toBe(DEFAULT_PROTOCOL);
  });

  it('applies default credentials when neither config nor URI provides them', () => {
    const resolved = resolveConfig({
      endpoints: ['http://127.0.0.1:9001'],
    });
    expect(resolved.username).toBe(DEFAULT_USERNAME);
    expect(resolved.password).toBe(DEFAULT_PASSWORD);
    expect(resolved.authHeader).toBe(
      `Basic ${encodeBase64Utf8(`${DEFAULT_USERNAME}:${DEFAULT_PASSWORD}`)}`,
    );
  });

  it('prefers explicit config username/password over URI credentials', () => {
    const resolved = resolveConfig({
      endpoints: ['kairo://uriuser:uripass@127.0.0.1:8999'],
      username: 'explicit',
      password: 'pw',
    });
    expect(resolved.username).toBe('explicit');
    expect(resolved.password).toBe('pw');
  });

  it('encodes UTF-8 credentials accurately in Base64', () => {
    expect(encodeBase64Utf8('kairo:kairo-secret')).toBe(
      Buffer.from('kairo:kairo-secret', 'utf8').toString('base64'),
    );
    expect(encodeBase64Utf8('user:pässwörd-⚡')).toBe(
      Buffer.from('user:pässwörd-⚡', 'utf8').toString('base64'),
    );
  });
});

describe('EndpointPool', () => {
  it('rotates round-robin across healthy endpoints', () => {
    const pool = new EndpointPool(['http://n1:9001', 'http://n2:9002', 'http://n3:9003'], 500);
    expect(pool.pick()?.url).toBe('http://n1:9001');
    expect(pool.pick()?.url).toBe('http://n2:9002');
    expect(pool.pick()?.url).toBe('http://n3:9003');
    expect(pool.pick()?.url).toBe('http://n1:9001');
  });

  it('skips endpoints in cooldown and recovers after markSuccess', () => {
    const pool = new EndpointPool(['http://n1:9001', 'http://n2:9002'], 5_000);
    pool.markFailed(0);

    expect(pool.pick()?.url).toBe('http://n2:9002');
    expect(pool.pick()?.url).toBe('http://n2:9002');
    expect(pool.allHealthy()).toEqual(['http://n2:9002']);

    pool.markSuccess(0);
    expect(pool.allHealthy()).toEqual(['http://n1:9001', 'http://n2:9002']);
  });

  it('falls back to round-robin if all endpoints are cooled down', () => {
    const pool = new EndpointPool(['http://n1:9001', 'http://n2:9002'], 5_000);
    pool.markFailed(0);
    pool.markFailed(1);

    expect(pool.pick()?.url).toBe('http://n1:9001');
    expect(pool.pick()?.url).toBe('http://n2:9002');
    expect(pool.allHealthy()).toEqual(['http://n1:9001', 'http://n2:9002']);
  });
});
