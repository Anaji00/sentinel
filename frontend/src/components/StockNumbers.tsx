'use client';

/**
 * A trader's numbers for one stock, from /stocks/{ticker}/numbers: a five-part scorecard, valuation against the company's own five
 * years and its sector, the business, the Piotroski checks, price action and estimate revisions. Blank where unknown, never zero.
 * It describes the stock; it is not a call.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { ABSENT, formatCurrency, formatNumber, formatPercent } from '../lib/format';
import {
  crossLine,
  datedLabel,
  debtDate,
  fTally,
  fTestWord,
  ownPastWord,
  rsiWord,
  SCORE_PARTS,
  hqWords,
  scoreTone,
  signTone,
  type Numbers,
} from '../lib/numbers';
import { WiderNumbers } from './StockNumbersMore';
import { POLL } from './ui/DataProvider';
import { Disclosure } from './ui/Disclosure';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

type N = number | null | undefined;

const pct = (v: N, signed = false) => formatPercent(v ?? null, { decimals: 1, signed });
const times = (v: N) => (v == null ? ABSENT : `${formatNumber(v, { decimals: 1 })}×`);
const money = (v: N) => formatCurrency(v ?? null, { compact: true });
const TONE = { positive: 'bg-positive', negative: 'bg-negative', neutral: 'bg-ink-mute' } as const;

function Scorecard({
  score,
  sector,
}: {
  score: Numbers['score'];
  sector: Numbers['sector_score'];
}) {
  return (
    <ul className="space-y-1.5" aria-label="Scorecard, percentiles where 100 is best">
      {SCORE_PARTS.map(({ key, label }) => {
        const p = score?.[key] ?? null;
        const s = sector?.[key] ?? null;
        return (
          <li key={key} className="grid grid-cols-[6.5rem_1fr_8.5rem] items-center gap-2 text-xs">
            <span className="text-ink-dim">{label}</span>
            <span
              className="relative h-2 rounded-full bg-inset"
              title={p == null ? 'Not known' : `${Math.round(p)} of 100 across all stocks`}
            >
              {p != null && (
                <span
                  className={`absolute inset-y-0 left-0 rounded-full ${TONE[scoreTone(p)]}`}
                  style={{ width: formatPercent(p, { decimals: 0 }) }}
                />
              )}
              {s != null && (
                <span
                  className="absolute -inset-y-0.5 w-0.5 rounded bg-ink"
                  style={{ left: formatPercent(s, { decimals: 0 }) }}
                  title={`${Math.round(s)} of 100 within its sector`}
                />
              )}
            </span>
            <span className="whitespace-nowrap text-right font-mono text-micro tabular-nums text-ink-mute">
              {p == null ? ABSENT : Math.round(p)}
              {s != null && <span> · {Math.round(s)} in sector</span>}
            </span>
          </li>
        );
      })}
    </ul>
  );
}

function OwnPast({ p, now }: { p: N; now: N }) {
  if (now == null) return null;
  if (p == null) return <span className="text-micro text-ink-mute">under a year of history</span>;
  return (
    <span
      className="flex items-center gap-2"
      title={`Higher than ${Math.round(p)}% of its own monthly readings`}
    >
      <span className="relative h-1.5 w-20 rounded-full bg-gradient-to-r from-positive/40 via-inset to-negative/40">
        <span
          className="absolute -top-0.5 h-2.5 w-2.5 -translate-x-1/2 rounded-full border border-raised bg-ink"
          style={{ left: formatPercent(p, { decimals: 0 }) }}
        />
      </span>
      <span className="text-micro text-ink-mute">{ownPastWord(p)}</span>
    </span>
  );
}

function Valuation({ d }: { d: Numbers }) {
  const v = d.valuation;
  const past = d.against_own_past ?? {};
  const med = d.sector_medians;
  const rows: { label: string; value: string; now?: N; past?: N; median?: string }[] = [
    {
      label: 'Price to earnings',
      value: times(v?.pe),
      now: v?.pe,
      past: past.pe?.percentile,
      median: times(med?.pe),
    },
    {
      label: 'Value to EBITDA',
      value: times(v?.ev_ebitda),
      now: v?.ev_ebitda,
      past: past.ev_ebitda?.percentile,
      median: times(med?.ev_ebitda),
    },
    {
      label: 'Value to sales',
      value: times(v?.ev_sales),
      now: v?.ev_sales,
      past: past.ev_sales?.percentile,
      median: times(med?.ev_sales),
    },
    {
      label: 'Price to free cash',
      value: times(v?.p_fcf),
      now: v?.p_fcf,
      past: past.p_fcf?.percentile,
      median: times(med?.p_fcf),
    },
    { label: 'Free-cash yield', value: pct(v?.fcf_yield), median: pct(med?.fcf_yield) },
    { label: 'Paid back to holders', value: pct(v?.shareholder_yield) },
  ];
  return (
    <table className="w-full text-xs">
      <caption className="sr-only">Valuation, against its own past and its sector</caption>
      <thead>
        <tr className="text-left text-micro text-ink-mute">
          <th className="pb-1 font-normal">
            {money(v?.market_cap)} company
            {v?.ev != null ? `, ${money(v.ev)} with debt${debtDate(d)}` : ''}
          </th>
          <th className="pb-1 text-right font-normal">Now</th>
          <th className="pb-1 pl-3 font-normal">Its own 5 years</th>
          <th className="pb-1 text-right font-normal">Sector</th>
        </tr>
      </thead>
      <tbody>
        {rows.map((r) => (
          <tr key={r.label} className="border-t border-line/50">
            <td className="py-1 text-ink-dim">{r.label}</td>
            <td className="py-1 text-right font-mono tabular-nums text-ink">{r.value}</td>
            <td className="py-1 pl-3">{'past' in r ? <OwnPast p={r.past} now={r.now} /> : null}</td>
            <td className="py-1 text-right font-mono tabular-nums text-ink-mute">
              {r.median ?? ''}
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function PriceAction({ p }: { p: NonNullable<Numbers['price']> }) {
  const trend =
    p.trend === 'up'
      ? 'Trending up'
      : p.trend === 'down'
        ? 'Trending down'
        : p.trend === 'mixed'
          ? 'No clear trend'
          : null;
  const cross = crossLine(p.last_cross);
  const rsi = rsiWord(p.rsi14);
  const returns: [string, N][] = [
    ['1 month', p.ret_1m],
    ['3 months', p.ret_3m],
    ['6 months', p.ret_6m],
    ['12 months, last month left out', p.ret_12_1],
  ];
  return (
    <div className="space-y-2 text-xs">
      <p className="text-ink">
        {trend && (
          <span
            className={
              p.trend === 'up'
                ? 'text-positive'
                : p.trend === 'down'
                  ? 'text-negative'
                  : 'text-ink-dim'
            }
          >
            {trend}.{' '}
          </span>
        )}
        <span className="text-ink-dim">
          {pct(p.vs_sma50, true)} from its 50-day average, {pct(p.vs_sma200, true)} from its
          200-day.
        </span>
      </p>
      <ul className="flex flex-wrap gap-x-4 gap-y-1">
        {returns.map(([label, v]) => (
          <li key={label}>
            <span className="text-ink-mute">{label} </span>
            <span className={`font-mono tabular-nums ${signTone(v)}`}>{pct(v, true)}</span>
          </li>
        ))}
      </ul>
      <p className="text-ink-dim">
        {pct(p.from_52w_high, true)} from its 52-week high, {pct(p.from_52w_low, true)} from its
        low.
        {p.rel_spy_3m != null && (
          <>
            {' '}
            Against SPY over 3 months:{' '}
            <span className={signTone(p.rel_spy_3m)}>{pct(p.rel_spy_3m, true)}</span>.
          </>
        )}
      </p>
      {cross && <p className="text-ink-dim">{cross}.</p>}
      <p className="text-micro text-ink-mute">
        RSI {formatNumber(p.rsi14 ?? null, { decimals: 0 })}
        {rsi ? ` (${rsi})` : ''} · daily range {pct(p.atr_pct)} · yearly swing {pct(p.vol_3m)} ·
        beta {formatNumber(p.beta_1y ?? null, { decimals: 2 })} · volume over 5 days{' '}
        {p.volume_vs_50d == null ? ABSENT : `${times(p.volume_vs_50d)} its 50-day average`}
      </p>
    </div>
  );
}

function Business({ d }: { d: Numbers }) {
  const b = d.business;
  const g = d.growth;
  const med = d.sector_medians;
  const key: [string, string, string | null, N][] = [
    [
      'Gross margin',
      pct(b?.gross_margin),
      med?.gross_margin != null ? pct(med.gross_margin) : null,
      null,
    ],
    [
      'Operating margin',
      pct(b?.operating_margin),
      med?.operating_margin != null ? pct(med.operating_margin) : null,
      null,
    ],
    ['Return on capital', pct(b?.roic), med?.roic != null ? pct(med.roic) : null, null],
    [
      'Revenue growth',
      pct(g?.revenue_growth, true),
      med?.revenue_growth != null ? pct(med.revenue_growth, true) : null,
      g?.revenue_growth,
    ],
    ['Profit per share growth', pct(g?.eps_growth, true), null, g?.eps_growth],
    ['Free-cash growth', pct(g?.fcf_growth, true), null, g?.fcf_growth],
  ];
  const rest: [string, string][] = [
    ['Revenue', money(b?.revenue)],
    ['Net income', money(b?.net_income)],
    ['EBITDA', money(b?.ebitda)],
    ['Free cash flow', money(b?.fcf)],
    [datedLabel('Debt', b?.debt, d), money(b?.debt)],
    [datedLabel('Net debt', b?.net_debt, d), money(b?.net_debt)],
    ['Profit per share', formatCurrency(b?.eps ?? null, { decimals: 2, compact: false })],
    ['Net margin', pct(b?.net_margin)],
    ['Free-cash margin', pct(b?.fcf_margin)],
    ['Stock pay, share of revenue', pct(b?.sbc_to_revenue)],
    ['Return on equity', pct(b?.roe)],
    ['Net debt to EBITDA', times(b?.net_debt_to_ebitda)],
    ['Interest covered', times(b?.interest_coverage)],
    ['Current ratio', formatNumber(b?.current_ratio ?? null, { decimals: 2 })],
    ['Accruals to assets', pct(b?.accruals_to_assets)],
    ['Payout', pct(b?.payout)],
  ];
  return (
    <div className="space-y-2">
      <ul className="space-y-0.5 text-xs">
        {key.map(([label, value, median, sign]) => (
          <li
            key={label}
            className="flex items-baseline justify-between gap-3 border-t border-line/50 py-0.5 first:border-t-0"
          >
            <span className="text-ink-dim">{label}</span>
            <span className="font-mono tabular-nums">
              <span className={sign !== null ? signTone(sign) : 'text-ink'}>{value}</span>
              {median && <span className="ml-2 text-micro text-ink-mute">sector {median}</span>}
            </span>
          </li>
        ))}
      </ul>
      <Disclosure variant="link" label="every business figure" storageKey="stock.numbers.business">
        <dl className="grid grid-cols-2 gap-x-6 gap-y-0.5 text-xs md:grid-cols-3">
          {rest.map(([label, value]) => (
            <div key={label} className="flex justify-between gap-2">
              <dt className="text-ink-mute">{label}</dt>
              <dd className="font-mono tabular-nums text-ink">{value}</dd>
            </div>
          ))}
        </dl>
      </Disclosure>
    </div>
  );
}

function FScore({ f }: { f: Numbers['f_score'] }) {
  if (!f) return <p className="text-xs text-ink-mute">Health checks: too few filings to score.</p>;
  const { passed, known } = fTally(f);
  return (
    <div className="space-y-1">
      <p className="text-xs text-ink">
        Health checks: <span className="font-mono">{passed}</span> of {known} passed
      </p>
      <ul className="flex flex-wrap gap-1" aria-label="Piotroski checks">
        {Object.entries(f.tests).map(([name, v]) => (
          <li
            key={name}
            title={`${fTestWord(name)}: ${v == null ? 'not known' : v ? 'yes' : 'no'}`}
            className={`h-3 w-3 rounded-full ${v == null ? 'border border-line' : v ? 'bg-positive' : 'bg-negative/70'}`}
          >
            <span className="sr-only">
              {fTestWord(name)}: {v == null ? 'not known' : v ? 'yes' : 'no'}
            </span>
          </li>
        ))}
      </ul>
    </div>
  );
}

function Estimates({ e }: { e: Numbers['estimates'] }) {
  if (!e) return null;
  return (
    <p className="text-xs text-ink-dim">
      Next report {e.report_date ?? ABSENT}: analysts expect{' '}
      {formatCurrency(e.eps_estimate ?? null, { decimals: 2, compact: false })} a share, changed{' '}
      <span className={signTone(e.change_30d)}>{pct(e.change_30d, true)}</span> in 30 days and{' '}
      <span className={signTone(e.change_90d)}>{pct(e.change_90d, true)}</span> in 90.
    </p>
  );
}

export function NumbersView({ d }: { d: Numbers }) {
  return (
    <div className="space-y-4">
      <div className="grid gap-6 lg:grid-cols-2">
        <div className="space-y-2">
          <h3 className="text-head font-bold leading-tight text-ink">Scorecard</h3>
          <Scorecard score={d.score} sector={d.sector_score} />
          <p className="text-micro text-ink-mute">
            Bar: against all stocks. Black tick: within {d.sector ?? 'its sector'}. 100 is best.
          </p>
          {hqWords(d.hq) && <p className="text-micro text-ink-mute">{hqWords(d.hq)}</p>}
        </div>
        <div className="space-y-2">
          <h3 className="text-head font-bold leading-tight text-ink">Price action</h3>
          {d.price ? (
            <PriceAction p={d.price} />
          ) : (
            <p className="text-xs text-ink-mute">No price history stored.</p>
          )}
        </div>
      </div>
      <div className="grid gap-6 lg:grid-cols-2">
        <div className="space-y-2">
          <h3 className="text-head font-bold leading-tight text-ink">Valuation</h3>
          <Valuation d={d} />
          {d.sector_medians?.members != null && (
            <p className="text-micro text-ink-mute">
              Sector figures are medians of {d.sector_medians.members} companies.
            </p>
          )}
        </div>
        <div className="space-y-3">
          <h3 className="text-head font-bold leading-tight text-ink">The business</h3>
          <Business d={d} />
          <FScore f={d.f_score} />
          <Estimates e={d.estimates} />
        </div>
      </div>
      <WiderNumbers d={d} />
    </div>
  );
}

export function StockNumbers({ ticker }: { ticker: string }) {
  const { data, error, mutate } = useSWR<Numbers>(
    `/stocks/${encodeURIComponent(ticker)}/numbers`,
    fetcher,
    { refreshInterval: POLL.rare },
  );
  return (
    <section
      aria-label="The numbers"
      className="space-y-3 border-t border-line py-4"
    >
      <div className="flex flex-wrap items-baseline justify-between gap-2">
        <h2 className="title-3 text-ink">The numbers</h2>
        {data?.available && (
          <span className="text-micro text-ink-mute">
            {data.sector ?? 'Sector not known'}
            {data.period_end ? ` · filings to ${data.period_end}` : ''}
            {data.as_of ? ` · prices to ${data.as_of}` : ''}
          </span>
        )}
      </div>
      {failedWithout(error, data) ? (
        <PanelError inline what="the numbers" onRetry={() => void mutate()} />
      ) : !data ? (
        <LoadingLines lines={4} />
      ) : !data.available ? (
        <p className="text-xs text-ink-mute">
          {data.note || `No numbers worked out for ${ticker} yet.`}
        </p>
      ) : (
        <>
          <NumbersView d={data} />
          {data.note && <p className="text-micro text-ink-mute">{data.note}</p>}
        </>
      )}
      <p className="text-micro text-ink-mute">
        A description of the stock, not a call to buy or sell. A dash means not known, never zero.
      </p>
    </section>
  );
}

export default StockNumbers;
