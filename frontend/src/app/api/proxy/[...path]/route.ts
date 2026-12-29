import { NextRequest, NextResponse } from 'next/server';
import { forwardedClientHeaders, verifySessionToken } from '@/lib/session';
import { isPublicPreviewGet } from '@/lib/publicPreviewGuard';

// Its three sibling handlers (auth/login, auth/sso/start, auth/sso/callback)
// all default to the gateway; this one defaulted to localhost, which inside the
// frontend container is the frontend. With API_GATEWAY_URL unset, sign-in would
// keep working through the three that name the gateway correctly and every data
// request would fail against this container -- an authentication success
// followed by an empty product, which is the hardest shape to diagnose.
const BACKEND_URL = process.env.API_GATEWAY_URL || 'http://api-gateway:8000';
// The master key is deliberately not read here any more. Every proxied
// request is forwarded with the caller's own session or with no credential
// at all -- see the header handling below.

// Endpoints a person reaches before they have a session: creating an account,
// confirming an address, recovering a password, registering interest in the paid
// tier. Requiring a session here would make signup impossible. Each of these is
// public and per-source throttled on the gateway, so forwarding them
// unauthenticated is exactly what should happen.
const PUBLIC_PATHS = [
  'api/v1/auth/signup',
  'api/v1/auth/login',
  'api/v1/auth/verify',
  'api/v1/auth/resend-verification',
  'api/v1/auth/forgot-password',
  'api/v1/auth/reset-password',
  'api/v1/billing/waitlist',
];

function isPublicPath(pathStr: string): boolean {
  const clean = pathStr.replace(/^\/+|\/+$/g, '');
  return PUBLIC_PATHS.includes(clean);
}

// Probes an uptime checker reaches before anyone has signed in. Matched
// exactly, against the whole path.
//
// This was `pathname.includes('/health')` -- a substring test standing in for a
// route test -- and every path containing those seven characters inherited the
// exemption. Reproduced against the running stack with no cookie:
// /api/v1/events/crypto returned 401 and /api/v1/events/health returned 500
// events across every domain, because `health` is not a known domain and fell
// into the unfiltered branch. /api/v1/health/secrets returned the credential
// audit with previews. And it was not read-only: POST /api/v1/cases/health/notes
// returned 422 where /api/v1/cases/abc/notes returned 401 -- FastAPI resolves
// require_role() before it validates a body, so a 422 means the role gate had
// already been passed.
//
// The escalation came from the block below: with no session, the proxy attaches
// the operator's master key, which the gateway resolves to Role.ADMIN. So the
// exemption did not merely skip a check, it upgraded the caller.
//
// Only liveness and readiness belong here. The rest of /api/v1/health --
// /data, /sources, /secrets -- is operational detail about the deployment and
// requires a session like anything else.
const PROBE_PATHS = ['health', 'api/v1/health/liveness', 'api/v1/health/readiness'];

function isProbePath(pathStr: string): boolean {
  return PROBE_PATHS.includes(pathStr.replace(/^\/+|\/+$/g, ''));
}

const FORBIDDEN_PATH_RE = /\\|%5c|%2e|%2f|\0/i;

// The dashboard needs the API and the liveness probe. The gateway's own pages (/docs, /openapi.json, /metrics) are not forwarded.
function isForwardable(segments: string[], rawPathname: string): boolean {
  if (FORBIDDEN_PATH_RE.test(rawPathname)) return false;
  for (const seg of segments) {
    if (seg === '..' || seg === '.' || FORBIDDEN_PATH_RE.test(seg)) return false;
  }
  const clean = segments.join('/').replace(/^\/+|\/+$/g, '');
  if (!clean.startsWith('api/v1/') && clean !== 'health') return false;
  try {
    const base = new URL(BACKEND_URL);
    const resolved = new URL(`${BACKEND_URL.replace(/\/+$/, '')}/${clean}`);
    if (resolved.origin !== base.origin) return false;
    return resolved.pathname.startsWith('/api/v1/') || resolved.pathname === '/health';
  } catch {
    return false;
  }
}

// Headers that describe one connection, credentials the browser must never supply upstream, and address headers (re-set safely below).
const DROPPED_REQUEST_HEADERS = [
  'host', 'connection', 'keep-alive', 'transfer-encoding', 'upgrade', 'te', 'trailer',
  'proxy-authorization', 'content-length', 'x-forwarded-for', 'x-real-ip', 'forwarded',
  'authorization', 'x-metrics-token', 'x-api-key',
];

const MAX_BODY_BYTES = 2 * 1024 * 1024;
const UPSTREAM_TIMEOUT_MS = 120_000;

async function readBoundedBody(req: NextRequest): Promise<Uint8Array | 'too_large' | undefined> {
  if (['GET', 'HEAD'].includes(req.method)) return undefined;
  const contentLength = req.headers.get('content-length');
  if (contentLength) {
    const declared = Number(contentLength);
    if (Number.isFinite(declared) && declared > MAX_BODY_BYTES) return 'too_large';
  }
  if (!req.body) return undefined;
  const reader = req.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    if (!value) continue;
    total += value.byteLength;
    if (total > MAX_BODY_BYTES) {
      await reader.cancel().catch(() => {});
      return 'too_large';
    }
    chunks.push(value);
  }
  if (total === 0) return undefined;
  const out = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return out;
}

async function handleProxy(req: NextRequest, context: { params: Promise<{ path: string[] }> }) {
  // Check auth session
  const cookie = req.cookies.get('sentinel_session');
  const isDev = process.env.NODE_ENV !== 'production';

  const { path } = await context.params;
  const segments = path || [];
  const pathStr = segments.join('/');
  const publicPath = isPublicPath(pathStr) || isPublicPreviewGet(req.method, pathStr);
  const probePath = isProbePath(pathStr);
  const rawPathname = req.nextUrl?.pathname ?? new URL(req.url).pathname;
  if (!isForwardable(segments, rawPathname)) {
    return NextResponse.json({ error: 'Not found' }, { status: 404 });
  }

  const hasSession = Boolean(cookie?.value && verifySessionToken(cookie.value).valid);
  if (!publicPath && !probePath) {
    if (!cookie || !cookie.value) {
      if (!isDev) {
        return NextResponse.json({ error: 'Unauthorized session' }, { status: 401 });
      }
    } else if (!hasSession && !isDev) {
      return NextResponse.json({ error: 'Invalid or expired session' }, { status: 401 });
    }
  }
  const search = req.nextUrl.search;
  const targetUrl = `${BACKEND_URL.replace(/\/+$/, '')}/${pathStr}${search}`;

  const headers = new Headers(req.headers);
  for (const name of DROPPED_REQUEST_HEADERS) headers.delete(name);
  if (isPublicPreviewGet(req.method, pathStr) && !hasSession) {
    headers.delete('cookie');
  }
  for (const [k, v] of Object.entries(forwardedClientHeaders(req.headers))) {
    headers.set(k, v);
  }

  if (!hasSession && !publicPath && !probePath && isDev) {
    console.warn(
      `[proxy] ${pathStr} forwarded without a session (development). ` +
        'The gateway will treat this as an anonymous caller.',
    );
  }

  try {
    const body = await readBoundedBody(req);
    if (body === 'too_large') {
      return NextResponse.json({ error: 'Request too large' }, { status: 413 });
    }
    const res = await fetch(targetUrl, {
      signal: AbortSignal.timeout(UPSTREAM_TIMEOUT_MS),
      method: req.method,
      headers,
      body: body ? (body as BodyInit) : undefined,
      cache: 'no-store',
    });

    const responseHeaders = new Headers(res.headers);
    responseHeaders.delete('content-encoding');
    // The body below is the decompressed one, so the compressed length would cut it short or leave the browser waiting.
    responseHeaders.delete('content-length');
    responseHeaders.delete('transfer-encoding');

    return new NextResponse(res.body, {
      status: res.status,
      statusText: res.statusText,
      headers: responseHeaders,
    });
  } catch {
    return NextResponse.json(
      { error: 'Backend gateway proxy error', message: 'Upstream gateway is temporarily unreachable.' },
      { status: 502 },
    );
  }
}

export const GET = handleProxy;
export const POST = handleProxy;
export const PUT = handleProxy;
export const DELETE = handleProxy;
export const PATCH = handleProxy;
