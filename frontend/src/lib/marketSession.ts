/**
 * Which part of the US stock day it is, from the New York clock: pre-market from 4:00 to 9:30, regular hours to 16:00,
 * after hours to 20:00, closed otherwise and all weekend. Full holidays are closed all day; on a half day regular hours end
 * at 13:00 and after hours at 17:00. The two tables copy shared/utils/market_session.py, and a test fails if they differ.
 * They run to the end of HOLIDAYS_THROUGH; past it a holiday would again read as a normal day.
 */

export type SessionState = 'pre' | 'open' | 'after' | 'closed';

export interface Session {
  state: SessionState;
  label: string;
}

export const HOLIDAYS_THROUGH = 2027;

const HOLIDAYS = new Set([
  '2025-01-01', '2025-01-09', '2025-01-20', '2025-02-17', '2025-04-18', '2025-05-26', '2025-06-19', '2025-07-04', '2025-09-01', '2025-11-27', '2025-12-25',
  '2026-01-01', '2026-01-19', '2026-02-16', '2026-04-03', '2026-05-25', '2026-06-19', '2026-07-03', '2026-09-07', '2026-11-26', '2026-12-25',
  '2027-01-01', '2027-01-18', '2027-02-15', '2027-03-26', '2027-05-31', '2027-06-18', '2027-07-05', '2027-09-06', '2027-11-25', '2027-12-24',
]);

const HALF_DAYS = new Set([
  '2025-07-03', '2025-11-28', '2025-12-24',
  '2026-11-27', '2026-12-24',
  '2027-11-26',
]);

/** Pre-market, open, close and the end of after hours, in minutes of the New York day. */
const BOUNDS = [240, 570, 960, 1200];
const HALF_DAY_BOUNDS = [240, 570, 780, 1020];

/** The boundaries of a New York date ("2026-11-27"), or null when the market does not open that day. */
function boundsFor(date: string, weekday: number): number[] | null {
  if (weekday === 0 || weekday === 6 || HOLIDAYS.has(date)) return null;
  return HALF_DAYS.has(date) ? HALF_DAY_BOUNDS : BOUNDS;
}

const LABEL: Record<SessionState, string> = {
  pre: 'Pre-market',
  open: 'Market open',
  after: 'After hours',
  closed: 'Market closed',
};

export function marketSession(now: Date): Session {
  const { weekday, minutes, date } = nyClock(now);
  const bounds = boundsFor(date, weekday);
  let state: SessionState = 'closed';
  if (bounds) {
    if (minutes >= bounds[0] && minutes < bounds[1]) state = 'pre';
    else if (minutes >= bounds[1] && minutes < bounds[2]) state = 'open';
    else if (minutes >= bounds[2] && minutes < bounds[3]) state = 'after';
  }
  return { state, label: LABEL[state] };
}

const STATE_WORD: Record<SessionState, string> = { pre: 'pre-market starts', open: 'opens', after: 'after hours start', closed: 'closes' };

function nyClock(now: Date): { weekday: number; minutes: number; date: string } {
  const parts = new Intl.DateTimeFormat('en-US', {
    timeZone: 'America/New_York', weekday: 'short', year: 'numeric', month: '2-digit', day: '2-digit',
    hour: 'numeric', minute: 'numeric', hourCycle: 'h23',
  }).formatToParts(now);
  const get = (t: string) => parts.find((p) => p.type === t)?.value ?? '';
  const weekday = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'].indexOf(get('weekday'));
  return { weekday, minutes: Number(get('hour')) * 60 + Number(get('minute')), date: `${get('year')}-${get('month')}-${get('day')}` };
}

export interface SessionClock extends Session {
  /** Minutes until the next change of state. */
  minutesToNext: number;
  /** What happens then, for the sentence: "closes", "opens", "after hours start", "pre-market starts". */
  next: string;
  /** Where the New York day has got to between 4:00 and 20:00, 0 to 1; null on a weekend or outside those hours. */
  dayProgress: number | null;
}

/** The session now, how long until it changes, and how far through the trading day it is. */
export function sessionClock(now: Date): SessionClock {
  const base = marketSession(now);
  const { weekday, minutes, date } = nyClock(now);
  const today = boundsFor(date, weekday);
  let minutesToNext: number;
  let next: string;
  if (today && minutes < today[3]) {
    const b = today.find((x) => x > minutes) as number;
    minutesToNext = b - minutes;
    const idx = today.indexOf(b);
    // The state that begins at this boundary decides the wording: opens, closes, after hours.
    next = idx === 0 ? STATE_WORD.pre : idx === 1 ? STATE_WORD.open : idx === 2 ? 'closes' : 'ends';
  } else {
    // Closed: minutes to the next trading day's 4:00 pre-market. Calendar days are counted from the New York date.
    const [y, m, d] = date.split('-').map(Number);
    let days = 1;
    for (; days < 10; days += 1) {
      const later = new Date(Date.UTC(y, m - 1, d + days));
      if (boundsFor(later.toISOString().slice(0, 10), later.getUTCDay())) break;
    }
    minutesToNext = 1440 - minutes + 1440 * (days - 1) + BOUNDS[0];
    next = STATE_WORD.pre;
  }
  const inDay = !!today && minutes >= today[0] && minutes < today[3];
  return { ...base, minutesToNext, next, dayProgress: inDay && today ? (minutes - today[0]) / (today[3] - today[0]) : null };
}

/** "2 h 14 min", "45 min", "1 day 3 h". */
export function durationWords(minutes: number): string {
  if (minutes < 60) return `${Math.max(1, Math.round(minutes))} min`;
  // Rounded once, first: rounding only the minutes turned 119.6 into "1 h 60 min".
  const total = Math.round(minutes);
  const days = Math.floor(total / 1440);
  const hours = Math.floor((total % 1440) / 60);
  const mins = total % 60;
  if (days > 0) return `${days} day${days === 1 ? '' : 's'}${hours ? ` ${hours} h` : ''}`;
  return `${hours} h${mins ? ` ${mins} min` : ''}`;
}
