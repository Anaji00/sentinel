import { NextRequest, NextResponse } from 'next/server';
import { forwardedClientHeaders } from '@/lib/session';

const API_GATEWAY_URL = process.env.API_GATEWAY_URL || 'http://api-gateway:8000';

export async function POST(req: NextRequest) {
  const cookie = req.cookies.get('sentinel_session');
  if (cookie?.value) {
    try {
      await fetch(`${API_GATEWAY_URL}/api/v1/auth/logout`, {
        method: 'POST',
        headers: {
          cookie: `sentinel_session=${cookie.value}`,
          ...forwardedClientHeaders(req.headers),
        },
        signal: AbortSignal.timeout(3_000),
        cache: 'no-store',
      });
    } catch {
      // Best-effort server revocation; always clear the browser cookie below.
    }
  }

  const response = NextResponse.json({ success: true });
  const isProduction =
    process.env.NODE_ENV === 'production' || process.env.SENTINEL_ENV === 'production';
  const isSecureCookie = isProduction || process.env.COOKIE_SECURE !== 'false';

  response.cookies.set({
    name: 'sentinel_session',
    value: '',
    httpOnly: true,
    secure: isSecureCookie,
    sameSite: 'strict',
    path: '/',
    maxAge: 0,
  });
  return response;
}
