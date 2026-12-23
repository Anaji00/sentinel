import crypto from 'crypto';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { NextRequest } from 'next/server';
import { signSessionToken, verifySessionToken } from '../lib/session';
import { GET as proxyGet, POST as proxyPost } from '../app/api/proxy/[...path]/route';

describe('session token verification', () => {
  const prevSecret = process.env.SESSION_SECRET;

  beforeEach(() => {
    process.env.SESSION_SECRET = 'test-session-secret-pr2';
  });

  afterEach(() => {
    process.env.SESSION_SECRET = prevSecret;
  });

  it('rejects 3-part tokens even with matching prefix', () => {
    expect(verifySessionToken('a.b.c').valid).toBe(false);
  });

  it('accepts valid 2-part HMAC token and rejects tampered payload', () => {
    const payload = `alice@example.com:ANALYST:${Date.now() + 60_000}`;
    const sig = crypto.createHmac('sha256', 'test-session-secret-pr2').update(payload).digest('hex');
    const tok = `${Buffer.from(payload).toString('base64url')}.${sig}`;
    expect(verifySessionToken(tok)).toEqual({ valid: true, email: 'alice@example.com', role: 'ANALYST' });

    const badPayload = `alice@example.com:ADMIN:${Date.now() + 60_000}`;
    const badTok = `${Buffer.from(badPayload).toString('base64url')}.${sig}`;
    expect(verifySessionToken(badTok).valid).toBe(false);
  });

  it('accepts exactly the documented fields', () => {
    const sign = (payload: string) =>
      `${Buffer.from(payload).toString('base64url')}.${crypto.createHmac('sha256', 'test-session-secret-pr2').update(payload).digest('hex')}`;
    const later = Date.now() + 60_000;
    expect(verifySessionToken(sign(`a@example.com:${later}`))).toEqual({ valid: true, email: 'a@example.com', role: 'VIEWER' });
    expect(verifySessionToken(sign(`a@example.com:VIEWER:${later}:x`)).valid).toBe(false);
    expect(() => signSessionToken('a:b@example.com', 'VIEWER', later)).toThrow();
  });
});

describe('BFF proxy security guards', () => {
  const originalFetch = global.fetch;

  afterEach(() => {
    global.fetch = originalFetch;
    vi.restoreAllMocks();
  });

  it('rejects backslash and encoded traversal paths with 404', async () => {
    const req = new NextRequest('http://localhost/api/proxy/api/v1/..%5C..%5Copenapi.json');
    const res = await proxyGet(req, { params: Promise.resolve({ path: ['api', 'v1', '..\\..\\openapi.json'] }) });
    expect(res.status).toBe(404);
  });

  it('strips Authorization, X-Metrics-Token, and X-API-KEY before forwarding', async () => {
    let forwardedHeaders: Headers | undefined;
    global.fetch = vi.fn(async (_url, init) => {
      forwardedHeaders = new Headers(init?.headers);
      return new Response(JSON.stringify({ ok: true }), { status: 200 });
    }) as typeof fetch;

    const req = new NextRequest('http://localhost/api/proxy/api/v1/health/liveness', {
      headers: {
        authorization: 'Bearer secret',
        'x-metrics-token': 'scrape-secret',
        'x-api-key': 'master-key',
        'x-real-ip': '203.0.113.42',
      },
    });
    const res = await proxyGet(req, { params: Promise.resolve({ path: ['api', 'v1', 'health', 'liveness'] }) });
    expect(res.status).toBe(200);
    expect(forwardedHeaders?.get('authorization')).toBeNull();
    expect(forwardedHeaders?.get('x-metrics-token')).toBeNull();
    expect(forwardedHeaders?.get('x-api-key')).toBeNull();
    expect(forwardedHeaders?.get('x-real-ip')).toBe('203.0.113.42');
  });

  it('rejects bodies larger than 2 MiB with 413 without buffering full payload', async () => {
    const chunk = new Uint8Array(1024 * 1024);
    let pulled = 0;
    const stream = new ReadableStream<Uint8Array>({
      pull(controller) {
        pulled += 1;
        if (pulled > 10) {
          controller.close();
          return;
        }
        controller.enqueue(chunk);
      },
    });
    const req = new NextRequest('http://localhost/api/proxy/api/v1/auth/login', {
      method: 'POST',
      body: stream,
      duplex: 'half',
    });
    const res = await proxyPost(req, { params: Promise.resolve({ path: ['api', 'v1', 'auth', 'login'] }) });
    expect(res.status).toBe(413);
    expect(pulled).toBeLessThanOrEqual(4);
  });
});
