'use client';

/** The practice portfolio's whole life against the S&P 500, played back day by day, with how early it still is. */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import type { BookOrder } from '../lib/bookReplay';
import { failedWithout } from '../lib/dataHealth';
import { formatNumber } from '../lib/format';
import { BookReplay } from './BookReplay';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

interface PortfolioData {
  summary: { sessions: number };
  nav: { day: string; nav: number; spy_nav: number }[];
  holdings: { long: { ticker: string }[]; short: { ticker: string }[] };
  orders?: BookOrder[];
  state?: { next_rebalance_in_sessions: number | null; closed?: boolean };
}

export function BookLead() {
  const { data, error, mutate } = useSWR<PortfolioData>('/predictions/model-portfolio', fetcher);
  if (!data) return failedWithout(error, data) ? <PanelError inline what="the model portfolio" onRetry={() => void mutate()} /> : <LoadingLines />;
  const { sessions } = data.summary;
  const next = data.state?.next_rebalance_in_sessions;
  return (
    <section aria-label="The practice portfolio against the S&P 500" className="space-y-3">
      <BookReplay nav={data.nav} orders={data.orders} />
      <p className="max-w-[40em] text-lg leading-snug">
        {formatNumber(sessions, { decimals: 0 })} trading days in{sessions < 60 ? ', too early to tell skill from luck' : ''}.{' '}
        {data.state?.closed ? (
          <>It holds only the S&amp;P 500: our model stopped passing its own checks, so its stock picks were closed. It picks again on the first night the model passes.</>
        ) : (
          <>
            It holds {data.holdings.long.length} buys and {data.holdings.short.length} shorts on top of an S&amp;P 500 core
            {next != null ? `, and chooses again in ${next} trading days` : ''}.
          </>
        )}
      </p>
    </section>
  );
}
