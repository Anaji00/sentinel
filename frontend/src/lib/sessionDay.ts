/**
 * Which New York trading session a move belongs to. The radar's movers carry `session_day` (YYYY-MM-DD, the
 * session their day_pct measures). Before the open that is the previous session's whole move, which must not be
 * shown as today's.
 */

/** Today's date in New York, YYYY-MM-DD. */
export function newYorkToday(now: Date = new Date()): string {
  return new Intl.DateTimeFormat('en-CA', { timeZone: 'America/New_York', year: 'numeric', month: '2-digit', day: '2-digit' }).format(now);
}

/**
 * null when the move is today's (or its session is not recorded, as on rows written before 18 Dec 2026);
 * otherwise a short label for the earlier session, such as "Dec 17".
 */
export function earlierSessionLabel(sessionDay: string | null | undefined, today: string): string | null {
  if (!sessionDay || !/^\d{4}-\d{2}-\d{2}$/.test(sessionDay) || sessionDay === today) return null;
  const d = new Date(`${sessionDay}T12:00:00Z`);
  return d.toLocaleDateString('en-US', { month: 'short', day: 'numeric', timeZone: 'UTC' });
}
