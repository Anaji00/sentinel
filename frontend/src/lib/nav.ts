/**
 * Every page of the site, once. Six links carry a visitor; the workbench holds the tools behind them. The top bar, the
 * phone bar, the row of pages under a section and the workbench page are all drawn from this list, so a page added here
 * is reachable everywhere and one that is missing is missing in one place.
 */

export interface NavPage {
  href: string;
  label: string;
  /** What a reader finds there, in one line. */
  hint: string;
  /** Deployment tooling, offered only to admins -- the same rule the account panel applies to its Data sources tab. */
  operator?: boolean;
}

export interface NavSection {
  key: 'today' | 'places' | 'markets' | 'power' | 'town' | 'record' | 'workbench';
  label: string;
  /** For the phone's bar, where five links share the width. */
  short?: string;
  pages: NavPage[];
}

export const NAV: NavSection[] = [
  {
    key: 'today',
    label: 'Today',
    pages: [
      { href: '/', label: 'Front page', hint: 'What changed in the world today and what it touches' },
      { href: '/morning', label: 'Morning brief', hint: "What's coming, a headline check, and public money where you live" },
    ],
  },
  {
    key: 'places',
    label: 'Places',
    pages: [
      { href: '/places', label: 'Straits and coasts', hint: 'Five waters the world depends on, and whether ships can use them' },
      { href: '/intel', label: 'World map', hint: 'The world map and the news feed on one time window' },
      { href: '/osint', label: 'Open-source reports', hint: 'Ships, aircraft and conflict from public sources' },
    ],
  },
  {
    key: 'markets',
    label: 'Markets',
    pages: [
      { href: '/markets', label: 'Prices', hint: 'Stocks, the economy, crypto, commodities and big trades' },
      { href: '/calls', label: 'Stock signals', hint: 'What the evidence says about each stock, both sides' },
      { href: '/scan', label: 'Scan the market', hint: 'Sector map, market breadth, earnings week and a screener' },
      { href: '/filings', label: 'Filings and funds', hint: 'Company filings, insiders, and what large funds hold' },
    ],
  },
  {
    key: 'power',
    label: 'Power',
    pages: [
      { href: '/money', label: 'Who owns it', hint: 'Who owns the companies you use, Congress trades and public money' },
      { href: '/connections', label: 'Who is linked to whom', hint: 'Suppliers, customers, owners and lawsuits between companies' },
    ],
  },
  {
    key: 'town',
    label: 'Your town',
    short: 'Town',
    pages: [{ href: '/watch', label: 'Your town', hint: 'Police cameras, who runs them, and the rules that cover them' }],
  },
  {
    key: 'record',
    label: 'Our record',
    pages: [
      { href: '/performance', label: 'Practice money', hint: 'The model portfolio and the practice account, against the S&P 500' },
      { href: '/calls?view=record', label: 'Every call, graded', hint: 'Past calls marked against what the price then did' },
      { href: '/methodology', label: 'How it works', hint: 'How each signal is made, tested and judged' },
    ],
  },
  {
    key: 'workbench',
    label: 'Workbench',
    pages: [
      { href: '/workbench', label: 'All tools', hint: 'Every page and tool in one list' },
      { href: '/intel?view=whatif', label: 'What if', hint: 'Close a strait or a factory and see which stocks it reaches' },
      { href: '/intel?view=cases', label: 'Cases', hint: 'Investigations with their evidence attached' },
      { href: '/intel?view=briefs', label: 'Reports', hint: 'Build a written brief from what Sentinel holds' },
      { href: '/agents', label: 'AI analysts', hint: 'What each analyst concluded, and from what' },
      // The three surfaces that need a person: the merge queue, the rule feedback loop and the dead-letter backlog.
      { href: '/operations', label: 'Operations', hint: 'Merge queue, rule feedback and failed messages', operator: true },
      { href: '/audit', label: 'Audit trail', hint: 'Who did what, and when', operator: true },
    ],
  },
];

/** The pages of a section this reader may open. */
export function pagesFor(section: NavSection, operator: boolean): NavPage[] {
  return section.pages.filter((p) => operator || !p.operator);
}

/**
 * The section and page an address belongs to. A page listed with a `?view=` wins over the bare page it is a view of, and
 * a nested route (/places/hormuz) belongs to its parent.
 */
export function placeInNav(pathname: string, view: string | null): { section: NavSection; page: NavPage } | null {
  let best: { section: NavSection; page: NavPage; score: number } | null = null;
  for (const section of NAV) {
    for (const page of section.pages) {
      const [base, query] = page.href.split('?');
      const exact = pathname === base;
      const nested = base !== '/' && pathname.startsWith(`${base}/`);
      if (!exact && !nested) continue;
      if (query !== undefined && query !== `view=${view}`) continue;
      const score = base.length * 2 + (query !== undefined ? 1 : 0);
      if (!best || score > best.score) best = { section, page, score };
    }
  }
  if (best) return { section: best.section, page: best.page };
  if (pathname.startsWith('/stock/')) {
    const section = NAV.find((s) => s.key === 'markets')!;
    return { section, page: section.pages[1] };
  }
  return null;
}
