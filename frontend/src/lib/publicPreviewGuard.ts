/**
 * Exact GET-only public-preview allowlist shared by the BFF proxy and tests
 * (Section 11 C guardrails: never prefix-exempt, never allows mutating methods,
 * never exposes operator config or mutating VIEWER routes).
 */

export const PUBLIC_PREVIEW_GET_PATHS: readonly string[] = [
  'api/v1/public-preview',
  'api/v1/methodology',
  'api/v1/places',
];

/** Off unless the server runs with PUBLIC_PREVIEW_PAGES=1 (.env.example); the gateway checks the same switch. Server side only. */
export function publicPreviewOn(): boolean {
  return (process.env.PUBLIC_PREVIEW_PAGES ?? '').trim() === '1';
}

export function isPublicPreviewGet(method: string, pathStr: string): boolean {
  if (!publicPreviewOn()) return false;
  if (method.toUpperCase() !== 'GET') return false;
  const clean = pathStr.replace(/^\/+|\/+$/g, '');
  return PUBLIC_PREVIEW_GET_PATHS.includes(clean);
}
