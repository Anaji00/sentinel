/** Putting what a person follows first, without otherwise changing the order. */

export function isFollowed(ticker: string | null | undefined, followed: readonly string[] | null | undefined): boolean {
  const t = ticker?.toUpperCase();
  return !!t && !!followed?.some((f) => f.toUpperCase() === t);
}

export function followedFirst<T extends { ticker?: string | null }>(rows: readonly T[], followed: readonly string[] | null | undefined): T[] {
  return [...rows.filter((r) => isFollowed(r.ticker, followed)), ...rows.filter((r) => !isFollowed(r.ticker, followed))];
}
