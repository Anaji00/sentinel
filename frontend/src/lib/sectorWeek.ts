/** The market map replayed over the last few sessions. A sector with no figure for a day stays blank. */

export interface SectorWeek {
  days: string[];
  sectors: Record<string, (number | null)[]>;
}

export const dayChange = (week: SectorWeek, sector: string, day: number): number | null => week.sectors[sector]?.[day] ?? null;

export function daySentence(week: SectorWeek, day: number, dayLabel: string): string {
  const rows = Object.entries(week.sectors)
    .map(([name, changes]) => ({ name, change: changes[day] }))
    .filter((r): r is { name: string; change: number } => r.change != null)
    .sort((a, b) => b.change - a.change);
  if (rows.length === 0) return `${dayLabel}: no sector figures stored.`;
  const up = rows.filter((r) => r.change > 0).length;
  const word = (r: { name: string; change: number }) => `${r.name} (${r.change >= 0 ? '+' : '−'}${Math.abs(r.change).toFixed(2)}%)`;
  return `${dayLabel}: ${up} of ${rows.length} sectors rose. Best was ${word(rows[0])}, worst ${word(rows[rows.length - 1])}.`;
}
