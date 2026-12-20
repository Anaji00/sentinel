/**
 * The wider stock card (17 Dec 2026): how the company runs, its balance sheet, what it returns to holders, two published
 * accounting-risk scores or a bank's own ratios, then the market around it: who is short, who owns it, what insiders did,
 * the earnings record, the options market and how much attention it gets. A figure the company does not file, or that has
 * no data, is left out rather than shown as zero; a section with nothing known is left out. Description, not a call.
 */

import React from 'react';
import { ABSENT, formatCurrency, formatNumber, formatPercent } from '../lib/format';
import {
  altmanWord,
  beneishWord,
  shortCount,
  streakWord,
  usualWord,
  type Numbers,
} from '../lib/numbers';

type N = number | null | undefined;
type Row = [string, string | null];

const pct = (v: N, signed = false) =>
  v == null ? null : formatPercent(v, { decimals: 1, signed });
const times = (v: N, decimals = 1) => (v == null ? null : `${formatNumber(v, { decimals })}×`);
const money = (v: N) => (v == null ? null : formatCurrency(v, { compact: true }));
const days = (v: N) => (v == null ? null : `${formatNumber(v, { decimals: 0 })} days`);
const asOf = (d: string | null | undefined) => (d ? ` (to ${d})` : '');

function Facts({ title, rows, note }: { title: string; rows: Row[]; note?: string | null }) {
  const known = rows.filter(([, v]) => v != null && v !== ABSENT);
  if (!known.length) return null;
  return (
    <div className="space-y-1">
      <h4 className="text-xs font-semibold text-ink">{title}</h4>
      <dl className="space-y-0.5 text-xs">
        {known.map(([label, value]) => (
          <div
            key={label}
            className="flex items-baseline justify-between gap-3 border-t border-line/50 py-0.5 first:border-t-0"
          >
            <dt className="text-ink-dim">{label}</dt>
            <dd className="text-right font-mono tabular-nums text-ink">{value}</dd>
          </div>
        ))}
      </dl>
      {note && <p className="text-micro text-ink-mute">{note}</p>}
    </div>
  );
}

export function CompanyMore({ d }: { d: Numbers }) {
  const o = d.operations;
  const b = d.balance_sheet;
  const c = d.capital_return;
  const k = d.bank;
  const z = d.altman_z;
  const m = d.beneish_m;
  return (
    <>
      <Facts
        title="How it runs"
        rows={[
          ['Research, share of revenue', pct(o?.rnd_to_revenue)],
          ['Overheads (SG&A), share of revenue', pct(o?.sga_to_revenue)],
          ['Capital spending, share of revenue', pct(o?.capex_to_revenue)],
          ['Capital spending against depreciation', times(o?.capex_to_depreciation, 2)],
          ['Spent buying companies, share of revenue', pct(o?.acquisitions_to_revenue)],
          ['Sales per dollar of assets', times(o?.asset_turnover, 2)],
          ['Gross profit on assets', pct(o?.gross_profit_to_assets)],
          ['Return on assets', pct(o?.roa)],
          ['Days to collect from customers', days(o?.receivable_days)],
          ['Days of stock on hand', days(o?.inventory_days)],
          ['Days to pay suppliers', days(o?.payable_days)],
          ['Cash cycle', days(o?.cash_cycle_days)],
          ['Tax rate paid', pct(o?.effective_tax_rate)],
          ['Interest rate on its debt', pct(o?.interest_rate_on_debt)],
          ['Prepaid revenue, change over a year', pct(o?.deferred_revenue_growth, true)],
          ['Contracted backlog', money(o?.backlog)],
          ['Backlog, change over a year', pct(o?.backlog_growth, true)],
          ['Backlog in years of revenue', times(o?.backlog_years_of_revenue, 2)],
        ]}
      />
      <Facts
        title="Balance sheet"
        rows={[
          ['Book value', money(b?.book_value)],
          ['Book value without goodwill', money(b?.tangible_book)],
          [
            'Book value a share',
            b?.book_per_share == null
              ? null
              : formatCurrency(b.book_per_share, { decimals: 2, compact: false }),
          ],
          ['Price to book', times(b?.price_to_book)],
          ['Price to book without goodwill', times(b?.price_to_tangible_book)],
          ['Goodwill and intangibles, share of assets', pct(b?.goodwill_to_assets)],
          ['Debt to equity', times(b?.debt_to_equity, 2)],
          ['Liabilities, share of assets', pct(b?.liabilities_to_assets)],
          ['Cash, share of assets', pct(b?.cash_to_assets)],
          [
            'Quick ratio',
            b?.quick_ratio == null ? null : formatNumber(b.quick_ratio, { decimals: 2 }),
          ],
        ]}
      />
      <Facts
        title="Returned to holders"
        rows={[
          ['Dividend yield', pct(c?.dividend_yield)],
          ['Buybacks less new shares, yield', pct(c?.net_buyback_yield, true)],
          [
            'Dividend a share, last year',
            c?.dividend_per_share == null
              ? null
              : formatCurrency(c.dividend_per_share, { decimals: 2, compact: false }),
          ],
          ['Dividends, share of profit', pct(c?.payout_ratio)],
          ['Dividends and buybacks, share of free cash', pct(c?.returned_to_fcf)],
          ['Share count, change over a year', pct(c?.share_count_change_1y, true)],
        ]}
      />
      <Facts
        title="A bank's own ratios"
        rows={[
          ['Net interest income on assets', pct(k?.nii_to_assets)],
          ['Costs per dollar of income (lower is leaner)', pct(k?.efficiency_ratio)],
          ['Loans against deposits', pct(k?.loans_to_deposits)],
          ['Loan-loss provision, share of loans', pct(k?.provision_to_loans)],
          ['Equity, share of assets', pct(k?.equity_to_assets)],
          ['Insurance premiums earned', money(k?.premiums)],
        ]}
      />
      <Facts
        title="Accounting risk scores"
        rows={[
          ['Altman Z', z ? `${formatNumber(z.z, { decimals: 2 })}, ${altmanWord(z.zone)}` : null],
          [
            'Beneish M',
            m ? `${formatNumber(m.m, { decimals: 2 })}, ${beneishWord(m.warning)}` : null,
          ],
        ]}
        note={
          z || m
            ? 'Published scores built on industrial companies; a prompt to look, not a finding.'
            : null
        }
      />
    </>
  );
}

export function MarketMore({ d }: { d: Numbers }) {
  const p = d.positioning;
  const w = d.ownership;
  const i = d.insiders;
  const e = d.earnings_record;
  const o = d.options;
  const a = d.attention;
  return (
    <>
      <Facts
        title={`Who is short${asOf(p?.short_interest_as_of)}`}
        rows={[
          ['Shares sold short, share of all shares', pct(p?.short_pct_shares)],
          [
            'Days of trading to cover',
            p?.days_to_cover == null ? null : formatNumber(p.days_to_cover, { decimals: 1 }),
          ],
          ['Change since the last report', pct(p?.short_change_pct, true)],
          ['Change over three months', pct(p?.short_change_3m_pct, true)],
          ['Cost to borrow, a year', pct(p?.borrow_fee_pct, false)],
          ['Highest cost to borrow, last month', pct(p?.borrow_fee_max_30d)],
          [
            'Shares left to borrow',
            p?.borrow_plenty ? 'over 10 million' : shortCount(p?.borrow_available),
          ],
          ['Share of volume sold short, last week', pct(p?.short_volume_share_5d)],
          ['Share of volume sold short, usual', pct(p?.short_volume_share_60d)],
          ['Failed deliveries, last month', money(p?.fails_30d_value)],
          [
            'On the Reg SHO list (persistent fails)',
            p?.regsho_listed ? `yes, ${p.regsho_days_30d ?? 0} of the last 30 days` : null,
          ],
        ]}
      />
      <Facts
        title={`Who owns it${asOf(w?.institutions_as_of)}`}
        rows={[
          [
            'Institutions filing a 13F',
            w?.institution_holders == null
              ? null
              : formatNumber(w.institution_holders, { decimals: 0 }),
          ],
          [
            'Change in holders over the quarter',
            w?.institution_holders_change == null
              ? null
              : formatNumber(w.institution_holders_change, { decimals: 0, signed: true }),
          ],
          ['Shares they hold, share of all shares', pct(w?.institution_pct_shares)],
          ['Their shares, change over the quarter', pct(w?.institution_shares_change_pct, true)],
          [
            `Funds holding it${asOf(w?.funds_as_of)}`,
            w?.fund_positions == null ? null : formatNumber(w.fund_positions, { decimals: 0 }),
          ],
          ['Funds’ shares, share of all shares', pct(w?.fund_pct_shares)],
        ]}
        note={
          w?.institution_pct_shares != null && w.institution_pct_shares > 100
            ? 'Above 100% happens: lent shares are reported by both sides.'
            : null
        }
      />
      <Facts
        title={`Insiders${asOf(i?.insider_through)}`}
        rows={[
          [
            'Bought on the market, last year',
            i && i.insider_buy_value_1y
              ? `${money(i.insider_buy_value_1y)} by ${i.insider_buyers_1y ?? 0}`
              : null,
          ],
          [
            'Sold on the market, last year',
            i && i.insider_sell_value_1y
              ? `${money(i.insider_sell_value_1y)} by ${i.insider_sellers_1y ?? 0}`
              : null,
          ],
          [
            'Planned sales notified, last 90 days',
            i && i.planned_sale_notices_90d
              ? `${i.planned_sale_notices_90d}, ${money(i.planned_sale_value_90d)}`
              : null,
          ],
        ]}
      />
      <Facts
        title="Earnings record"
        rows={[
          ['Beat the estimate', e ? `${e.beats} of the last ${e.quarters} quarters` : null],
          ['Run', streakWord(e?.streak)],
          ['Typical surprise', pct(e?.median_surprise_pct, true)],
          [
            `Last surprise${e?.last_period ? ` (${e.last_period})` : ''}`,
            pct(e?.last_surprise_pct, true),
          ],
        ]}
      />
      <Facts
        title={`Options market${asOf(o?.options_as_of)}`}
        rows={[
          ['Expected yearly swing (implied)', pct(o?.implied_vol_pct)],
          [
            'Where that sits in its past year',
            o?.implied_vol_percentile_1y == null
              ? null
              : `higher than ${formatNumber(o.implied_vol_percentile_1y, { decimals: 0 })}% of days`,
          ],
          [
            'Implied against actual swing',
            o?.implied_minus_realized == null
              ? null
              : `${formatNumber(o.implied_minus_realized, { decimals: 1, signed: true })} points`,
          ],
          [
            'Puts traded per call, latest day',
            o?.put_call_ratio == null ? null : formatNumber(o.put_call_ratio, { decimals: 2 }),
          ],
          [
            'Puts traded per call, 20 days',
            o?.put_call_ratio_20d == null
              ? null
              : formatNumber(o.put_call_ratio_20d, { decimals: 2 }),
          ],
        ]}
      />
      <Facts
        title="Attention, last week"
        rows={[
          [
            'Wikipedia page views',
            a?.page_views_7d == null
              ? null
              : `${shortCount(a.page_views_7d)}, ${usualWord(a.page_views_vs_usual) ?? ABSENT}`,
          ],
          [
            'Posts on Reddit, X and forums',
            a?.posts_7d == null
              ? null
              : `${shortCount(a.posts_7d)}, ${usualWord(a.posts_vs_usual) ?? ABSENT}`,
          ],
          [
            'Posts bullish / bearish',
            a?.posts_bullish_pct == null
              ? null
              : `${formatNumber(a.posts_bullish_pct, { decimals: 0 })}% / ${formatNumber(a.posts_bearish_pct ?? null, { decimals: 0 })}%`,
          ],
          [
            'News stories',
            a?.news_7d == null
              ? null
              : `${formatNumber(a.news_7d, { decimals: 0 })}, ${usualWord(a.news_vs_usual) ?? ABSENT}`,
          ],
        ]}
      />
    </>
  );
}

/** Both halves, two columns on wide screens; nothing at all on a card written before the wider card. */
export function WiderNumbers({ d }: { d: Numbers }) {
  const company =
    d.operations || d.balance_sheet || d.capital_return || d.bank || d.altman_z || d.beneish_m;
  const market =
    d.positioning || d.ownership || d.insiders || d.earnings_record || d.options || d.attention;
  if (!company && !market) return null;
  return (
    <div className="grid gap-6 border-t border-line pt-4 lg:grid-cols-2">
      <div className="space-y-3">
        <h3 className="text-xs font-semibold uppercase tracking-wide text-ink-mute">
          More about the company
        </h3>
        <CompanyMore d={d} />
      </div>
      <div className="space-y-3">
        <h3 className="text-xs font-semibold uppercase tracking-wide text-ink-mute">
          The market around it
        </h3>
        <MarketMore d={d} />
      </div>
    </div>
  );
}

export default WiderNumbers;
