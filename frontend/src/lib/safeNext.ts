/**
 * The page to return to after signing in, taken from the address bar. Only a path on this site is accepted: `//host` and `/\host`
 * both leave it (browsers read a backslash as a slash), and so does a path with tabs or newlines, which browsers drop first.
 */
export function safeNextPath(next: string | null | undefined): string {
  if (!next || !next.startsWith('/')) return '/';
  if (next.startsWith('//') || next.includes('\\') || /[\u0000-\u001f\u007f]/.test(next)) return '/';
  return next;
}
