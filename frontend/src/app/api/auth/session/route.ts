import { NextRequest, NextResponse } from 'next/server';
import { forwardedClientHeaders, verifySessionToken } from '@/lib/session';

const API_GATEWAY_URL = process.env.API_GATEWAY_URL || 'http://api-gateway:8000';

function clearCookie(res: NextResponse): NextResponse {
  const isProduction =
    process.env.NODE_ENV === 'production' || process.env.SENTINEL_ENV === 'production';
  res.cookies.set({
    name: 'sentinel_session',
    value: '',
    httpOnly: true,
    secure: isProduction || process.env.COOKIE_SECURE !== 'false',
    sameSite: 'strict',
    path: '/',
    maxAge: 0,
  });
  return res;
}

export async function GET(req: NextRequest) {
  const cookie = req.cookies.get('sentinel_session');
  if (!cookie || !cookie.value) {
    return NextResponse.json({ authenticated: false }, { status: 401 });
  }

  const { valid, email, role } = verifySessionToken(cookie.value);
  if (!valid) {
    return clearCookie(NextResponse.json({ authenticated: false }, { status: 401 }));
  }

  try {
    const upstream = await fetch(`${API_GATEWAY_URL}/api/v1/auth/session`, {
      method: 'GET',
      headers: {
        cookie: `sentinel_session=${cookie.value}`,
        ...forwardedClientHeaders(req.headers),
      },
      signal: AbortSignal.timeout(5_000),
      cache: 'no-store',
    });
    if (upstream.status === 401 || upstream.status === 403) {
      return clearCookie(NextResponse.json({ authenticated: false }, { status: 401 }));
    }
    if (upstream.ok) {
      const payload = await upstream.json().catch(() => null);
      if (payload?.authenticated && payload?.user) {
        return NextResponse.json({
          authenticated: true,
          user: {
            email: payload.user.email ?? email,
            role: String(payload.user.role || role || 'VIEWER').toUpperCase(),
          },
        });
      }
    }
  } catch {
    return NextResponse.json({ authenticated: false, error: 'Session verification unavailable' }, { status: 503 });
  }

  // The role comes from the signed token, not a constant. This reported every
  // signed-in user as 'admin', which was harmless while the platform had one
  // account and is not once anyone can sign up: the client uses this to decide
  // what to show, so operator-only panels were rendered for every visitor.
  return NextResponse.json({
    authenticated: true,
    user: { email, role: (role || 'VIEWER').toUpperCase() },
  });
}
