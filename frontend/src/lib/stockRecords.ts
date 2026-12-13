/** Shapes and wording for a stock's stored records: /stocks/{ticker}/records and /civic/corporate-osint/{ticker}. */

export interface EarningsSurprise {
  period: string;
  eps_actual: number | null;
  eps_estimate: number | null;
  surprise_pct: number | null;
}

export interface OptionReading {
  day: string;
  call_volume: number | null;
  put_volume: number | null;
  put_call_ratio: number | null;
  atm_iv: number | null;
}

export interface StockRecordsResponse {
  ticker: string;
  earnings: EarningsSurprise[];
  options: OptionReading | null;
  unavailable: string[];
}

export interface Dossier {
  dockets: { case_name: string; court_id: string | null; date_filed: string | null; url: string | null }[];
  sec_enforcements: { title: string; link: string | null; published: string | null }[];
  federal_rules: { title: string; publication_date: string | null; html_url: string | null }[];
  lobbying_shocks: { year: number; quarter: number | string; current_spend_usd: number | null }[];
  contracts: { awarding_agency: string | null; award_usd: number | null; start_date: string | null }[];
}

export interface RecordLine {
  key: string;
  text: string;
  date: string;
  url: string | null;
}

export interface RecordGroup {
  title: string;
  lines: RecordLine[];
}

/** Calendar days between a stored day and now; null when the day cannot be read. */
export function daysOld(day: string | null | undefined, now: Date): number | null {
  const at = Date.parse(`${(day ?? '').slice(0, 10)}T00:00:00Z`);
  return Number.isNaN(at) ? null : Math.floor((now.getTime() - at) / 86_400_000);
}

/** Only web links are followed: a stored address with any other scheme is shown as plain text. */
export function webLink(url: string | null | undefined): string | null {
  return url && /^https?:\/\//i.test(url) ? url : null;
}

/** The dossier as short lists, newest first as stored; a group with nothing in it is left out. No scores. */
export function recordGroups(d: Dossier, money: (v: number) => string, limit = 5): RecordGroup[] {
  const day = (v: string | null) => (v ?? '').slice(0, 10);
  const groups: RecordGroup[] = [
    {
      title: 'Court cases',
      lines: (d.dockets ?? []).map((c, i) => ({ key: `c${i}`, text: c.case_name, date: day(c.date_filed), url: webLink(c.url) })),
    },
    {
      title: 'SEC enforcement',
      lines: (d.sec_enforcements ?? []).map((c, i) => ({ key: `s${i}`, text: c.title, date: day(c.published), url: webLink(c.link) })),
    },
    {
      title: 'Federal rules naming it',
      lines: (d.federal_rules ?? []).map((c, i) => ({ key: `r${i}`, text: c.title, date: day(c.publication_date), url: webLink(c.html_url) })),
    },
    {
      title: 'Lobbying',
      lines: (d.lobbying_shocks ?? []).map((l, i) => ({
        key: `l${i}`,
        text: l.current_spend_usd == null ? 'Filed, amount not reported' : `${money(l.current_spend_usd)} spent`,
        date: `${l.year} Q${String(l.quarter).replace(/^Q/i, '')}`,
        url: null,
      })),
    },
    {
      title: 'Federal contracts',
      lines: (d.contracts ?? []).map((c, i) => ({
        key: `k${i}`,
        text: `${c.awarding_agency ?? 'Agency not recorded'}${c.award_usd == null ? '' : `, ${money(c.award_usd)}`}`,
        date: day(c.start_date),
        url: null,
      })),
    },
  ];
  return groups.filter((g) => g.lines.length > 0).map((g) => ({ ...g, lines: g.lines.slice(0, limit) }));
}
