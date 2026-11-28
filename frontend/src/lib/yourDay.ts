/**
 * "Who owns your day": the brands someone says they use, and the largest holders of the companies behind them. The holdings
 * come from quarterly 13F filings of the large managers the platform tracks, so founders, families and insiders do not
 * appear, and the words never say "largest owner" without saying among whom.
 */

export interface Brand {
  name: string;
  ticker: string;
}

/** Everyday brands whose parent company is listed. */
export const BRANDS: Brand[] = [
  { name: 'iPhone', ticker: 'AAPL' },
  { name: 'Google', ticker: 'GOOGL' },
  { name: 'Windows', ticker: 'MSFT' },
  { name: 'Amazon', ticker: 'AMZN' },
  { name: 'Instagram', ticker: 'META' },
  { name: 'Netflix', ticker: 'NFLX' },
  { name: 'Disney', ticker: 'DIS' },
  { name: 'Walmart', ticker: 'WMT' },
  { name: 'Target', ticker: 'TGT' },
  { name: 'Costco', ticker: 'COST' },
  { name: 'Home Depot', ticker: 'HD' },
  { name: 'Starbucks', ticker: 'SBUX' },
  { name: 'McDonald’s', ticker: 'MCD' },
  { name: 'Chipotle', ticker: 'CMG' },
  { name: 'Coca-Cola', ticker: 'KO' },
  { name: 'Pepsi', ticker: 'PEP' },
  { name: 'Nike', ticker: 'NKE' },
  { name: 'Uber', ticker: 'UBER' },
  { name: 'Airbnb', ticker: 'ABNB' },
  { name: 'Verizon', ticker: 'VZ' },
  { name: 'AT&T', ticker: 'T' },
  { name: 'Visa', ticker: 'V' },
];

export const MAX_PICKS = 10;

export interface Holder {
  filer_id: string;
  filer: string;
  pct_outstanding: number | null;
  period?: string | null;
}

export interface Picked {
  brand: Brand;
  /** Null when the company's holders could not be read. */
  holders: Holder[] | null;
}

const top = (h: Holder[] | null, n: number): Holder[] =>
  (h ?? []).filter((x) => (x.pct_outstanding ?? 0) > 0).sort((a, b) => (b.pct_outstanding as number) - (a.pct_outstanding as number)).slice(0, n);

export interface Flow {
  brands: { ticker: string; name: string; holders: Holder[] }[];
  /** Owners that appear, the most connected first. */
  owners: { id: string; name: string; links: number; first: number }[];
  /** Brands that could not be read or have no holders on file. */
  missing: string[];
}

export function ownerFlow(picked: readonly Picked[], perBrand = 3): Flow {
  const brands = picked.map((p) => ({ ticker: p.brand.ticker, name: p.brand.name, holders: top(p.holders, perBrand) }));
  const owners = new Map<string, { id: string; name: string; links: number; first: number }>();
  for (const b of brands) {
    b.holders.forEach((h, i) => {
      const o = owners.get(h.filer_id) ?? { id: h.filer_id, name: h.filer, links: 0, first: 0 };
      o.links += 1;
      if (i === 0) o.first += 1;
      owners.set(h.filer_id, o);
    });
  }
  return {
    brands: brands.filter((b) => b.holders.length > 0),
    owners: [...owners.values()].sort((a, b) => b.first - a.first || b.links - a.links || a.name.localeCompare(b.name)),
    missing: brands.filter((b) => b.holders.length === 0).map((b) => b.name),
  };
}

/** "Of the 6 you picked, Vanguard Group is the largest holder, among the managers we track, for 5." */
export function revealSentence(flow: Flow): string {
  const n = flow.brands.length;
  if (n === 0) return 'Pick the brands you use to see who holds the companies behind them.';
  const lead = flow.owners[0];
  if (n === 1) return `Among the managers we track, ${lead.name} holds the most of the company behind ${flow.brands[0].name}.`;
  if (lead.first <= 1) return `Of the ${n} you picked, no manager we track is the largest holder of more than one.`;
  return `Of the ${n} you picked, ${lead.name} is the largest holder, among the managers we track, for ${lead.first}.`;
}

/** The filing quarters behind the figures, oldest and newest. Empty when none is dated. */
export function periodSpan(picked: readonly Picked[], perBrand = 3): string {
  const days = picked.flatMap((p) => top(p.holders, perBrand).map((h) => h.period?.slice(0, 10))).filter((d): d is string => !!d).sort();
  if (days.length === 0) return '';
  return days[0] === days[days.length - 1] ? `Holdings as filed for the quarter ending ${days[0]}.` : `Holdings as filed for quarters ending from ${days[0]} to ${days[days.length - 1]}.`;
}

/** Brand picks saved in this browser only; anything unreadable or unknown is dropped. */
export function readPicks(raw: string | null): string[] {
  try {
    const v = JSON.parse(raw ?? '[]') as unknown;
    if (!Array.isArray(v)) return [];
    const known = new Set(BRANDS.map((b) => b.ticker));
    return [...new Set(v.filter((x): x is string => typeof x === 'string' && known.has(x)))].slice(0, MAX_PICKS);
  } catch {
    return [];
  }
}
