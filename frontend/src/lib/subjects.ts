/** The subject board (/health/subjects): subjects unusual in several independent kinds of data, and the investigator's findings. */

export interface SubjectReading {
  kind: string;
  count: number;
  usual: number | null;
  surprise: number | null;
  events: { id: string; headline: string }[];
}

export interface Subject {
  subject: string;
  groups: string[];
  score: number | null;
  readings: SubjectReading[];
}

export interface Investigation {
  subject: string;
  asked_at: string;
  claims: { text: string; records: string[] }[] | null;
  direction: string | null;
  records: Record<string, string> | null;
  model: string | null;
  move_5: number | null;
}

export interface SubjectBoard {
  as_of: string | null;
  subjects: Subject[];
  investigations?: Investigation[];
  /** The wider board on trial (17 Dec 2026): only the subjects its five one-figure kinds add. Never alerted. */
  wide?: { as_of: string | null; subjects: Subject[] };
}

const KIND_WORD: Record<string, string> = {
  prediction_market_trade: 'prediction-market trades',
  headline: 'headlines',
  filing: 'filings',
  insider_trade: 'insider trades',
  options_flow: 'options bets',
  market_anomaly: 'unusual price moves',
  equity_block: 'block trades',
};

/** Kinds that are one figure a day, not a count of events: their line says how rare the figure is instead. */
const ONE_FIGURE_WORD: Record<string, string> = {
  price: 'Price move',
  short_interest: 'Short interest rise (against every stock in the report)',
  borrow_fee: 'Borrow fee rise',
  reg_sho: 'New on the Reg SHO threshold list',
  implied_vol: 'Implied volatility rise',
  page_views: 'Wikipedia page views',
};

/** "market:SPY" reads "SPY"; "stock:ORCL" reads "ORCL"; anything else is shown as stored. */
export function subjectName(subject: string): string {
  const i = subject.indexOf(':');
  return i > 0 ? subject.slice(i + 1) : subject;
}

/** The ticker behind a stock subject, for a link; null for anything that is not a stock. */
export function subjectTicker(subject: string): string | null {
  return subject.startsWith('stock:') ? subject.slice(6) : null;
}

/** "26 headlines, usually under 1" / "7 prediction-market trades, usually none": a count against its usual, never a made-up baseline. */
export function readingLine(r: SubjectReading): string {
  const figure = ONE_FIGURE_WORD[r.kind];
  if (figure)
    return r.surprise == null || !Number.isFinite(r.surprise)
      ? figure
      : `${figure}, about 1 in ${Math.round(10 ** r.surprise)}`;
  const what = KIND_WORD[r.kind] ?? r.kind.replace(/_/g, ' ');
  const usual =
    r.usual == null || !Number.isFinite(r.usual)
      ? 'usual level not known'
      : r.usual === 0
        ? 'usually none'
        : r.usual < 1
          ? 'usually under 1'
          : `usually about ${Math.round(r.usual)}`;
  return `${r.count} ${what}, ${usual}`;
}

/** Investigations newest first, one per subject: the board shows each subject's latest reading only. */
export function latestInvestigations(list: Investigation[] | undefined, limit = 5): Investigation[] {
  const seen = new Set<string>();
  const out: Investigation[] = [];
  for (const inv of list ?? []) {
    if (seen.has(inv.subject) || !inv.claims?.length) continue;
    seen.add(inv.subject);
    out.push(inv);
    if (out.length >= limit) break;
  }
  return out;
}
