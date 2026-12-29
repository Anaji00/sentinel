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

export function isPublicPreviewGet(method: string, pathStr: string): boolean {
  if (method.toUpperCase() !== 'GET') return false;
  const clean = pathStr.replace(/^\/+|\/+$/g, '');
  return PUBLIC_PREVIEW_GET_PATHS.includes(clean);
}
