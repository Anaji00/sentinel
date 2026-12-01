'use client';

/**
 * The AI book: the AI analysts' own stock calls held as a paper portfolio. It places no orders. The panel keeps the replay of past days apart
 * from the days recorded as they happened, and only the second kind counts toward the judgement.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { barLabel } from '../lib/candles';
import { recordWords, signedPct, voterName, type AiBookReport, type AiPick, type AiSummary } from '../lib/aiBook';
import { POLL } from './ui/DataProvider';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

const day = (iso: string) => barLabel(`${iso.slice(0, 10)}T00:00:00Z`, '1d');
const SHOWN = 40;

function Row({ label, net, gross }: { label: string; net: AiSummary; gross?: AiSummary }) {
  return (
    <tr className="border-t border-line">
      <th scope="row" className="py-1 pr-4 text-left font-normal text-ink-dim">{label}</th>
      <td className="py-1 pr-4 font-mono text-ink">{net.sessions}</td>
      <td className="py-1 pr-4 font-mono text-ink">{signedPct(net.total)}</td>
      <td className="py-1 pr-4 font-mono text-ink-dim">{gross ? signedPct(gross.total) : ''}</td>
      <td className="py-1 font-mono text-ink-dim">{signedPct(net.spy_total)}</td>
    </tr>
  );
}

function Results({ caption, children }: { caption: string; children: React.ReactNode }) {
  return (
    <div className="overflow-x-auto">
      <table className="min-w-[28rem] text-xs">
        <caption className="pb-1 text-left text-ink">{caption}</caption>
        <thead>
          <tr className="text-micro text-ink-mute">
            <th scope="col" className="pr-4 text-left font-normal">Book</th>
            <th scope="col" className="pr-4 text-left font-normal">Days</th>
            <th scope="col" className="pr-4 text-left font-normal">After costs</th>
            <th scope="col" className="pr-4 text-left font-normal">Before costs</th>
            <th scope="col" className="text-left font-normal">S&amp;P 500</th>
          </tr>
        </thead>
        <tbody>{children}</tbody>
      </table>
    </div>
  );
}

function Picks({ title, picks }: { title: string; picks: AiPick[] }) {
  return (
    <div className="min-w-0">
      <h3 className="text-ink">{title} ({picks.length})</h3>
      {picks.length === 0 ? (
        <p className="text-ink-mute">None.</p>
      ) : (
        <p className="break-words font-mono text-ink-dim">
          {picks.slice(0, SHOWN).map((p) => (Math.abs(p.votes) > 1 ? `${p.ticker} (${Math.abs(p.votes)})` : p.ticker)).join(', ')}
          {picks.length > SHOWN ? `, and ${picks.length - SHOWN} more` : ''}
        </p>
      )}
    </div>
  );
}

export default function AiBook() {
  const { data, error, mutate } = useSWR<AiBookReport>('/portfolio/ai-book', fetcher, { refreshInterval: POLL.rare, revalidateOnFocus: false });
  const forward = data?.forward;
  const replay = data?.replay;
  return (
    <section aria-label="AI book" className="space-y-4 text-xs">
      <h2 className="text-head font-semibold text-ink">AI book</h2>
      <p className="max-w-prose text-ink-dim">
        What the AI analysts&apos; own stock calls would have made, held as a portfolio. It is on paper only: it places no orders and the
        practice account does not follow it. Half is bought and half bet against.
      </p>
      {failedWithout(error, data) ? (
        <PanelError what="the AI book" onRetry={() => void mutate()} />
      ) : !data ? (
        <LoadingLines lines={4} label="Loading the AI book" />
      ) : !data.generated_at || !forward || !replay || !data.holds ? (
        <p className="text-ink-dim">The AI book has not been worked out yet.</p>
      ) : (
        <>
          <p className="text-ink">{recordWords(forward.ai.net.sessions, data.judge_after ?? 126)}</p>
          {forward.ai.net.sessions > 0 && (
            <Results caption={`Recorded as it happened, from ${data.first_record ? day(data.first_record) : 'the start'}`}>
              <Row label="AI book" net={forward.ai.net} gross={forward.ai.gross} />
              <Row label="Current picks, same size" net={forward.current_picks.net} gross={forward.current_picks.gross} />
            </Results>
          )}
          {(data.missed_sessions?.length ?? 0) > 0 && (
            <p className="text-caution">{data.missed_sessions!.length} day(s) were not recorded; the book counts as empty on them.</p>
          )}
          {replay.net.sessions > 0 && (
            <Results caption="Replay of earlier days (worked out afterwards, so it does not count toward the judgement)">
              <Row label="AI book" net={replay.net} gross={replay.gross} />
            </Results>
          )}
          <div className="grid gap-3 md:grid-cols-2">
            <Picks title="Bought" picks={data.holds.long} />
            <Picks title="Bet against" picks={data.holds.short} />
          </div>
          <p className="text-micro text-ink-mute">
            As of the close on {day(data.holds.formed)}. A number in brackets is how many analysts agree. {data.calls_used} calls used, from{' '}
            {Object.keys(data.voters ?? {}).map(voterName).join(', ')}. Costs: 0.10% of each amount traded and 2% a year on the side bet
            against. Past results are not a forecast.
          </p>
        </>
      )}
    </section>
  );
}
