'use client';

/** The model portfolio's whole life against the S&P 500, played back day by day, with how early it still is. */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { holdingWords, type BookOrder } from '../lib/bookReplay';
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
  state?: { next_rebalance_in_sessions: number | null };
}

export function BookLead() {
  const { data, error, mutate } = useSWR<PortfolioData>('/predictions/model-portfolio', fetcher);
  if (!data) return failedWithout(error, data) ? <PanelError inline what="the model portfolio" onRetry={() => void mutate()} /> : <LoadingLines />;
  const { sessions } = data.summary;
  const next = data.state?.next_rebalance_in_sessions;
  return (
    <section aria-label="The model portfolio against the S&P 500" className="space-y-3">
      <BookReplay nav={data.nav} orders={data.orders} />
      <p className="max-w-[40em] text-lg leading-snug">
        {formatNumber(sessions, { decimals: 0 })} trading days in{sessions < 60 ? ', too early to tell skill from luck' : ''}.{' '}
        {holdingWords(data.holdings.long.length, data.holdings.short.length, data.orders, next)}
      </p>
    </section>
  );
}
