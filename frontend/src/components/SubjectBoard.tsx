'use client';

/**
 * Subjects unusual in two or more independent kinds of data in the last day (/health/subjects), with what the investigator found.
 * Unproven: it sends no alerts until its pre-registered test passes. Hidden for anyone below analyst, who cannot read it.
 */

import React from 'react';
import Link from 'next/link';
import useSWR from 'swr';
import { ApiError, fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { decodeEntities, formatPercent } from '../lib/format';
import {
  latestInvestigations,
  readingLine,
  subjectName,
  subjectTicker,
  type SubjectBoard as Board,
} from '../lib/subjects';
import { ClockTime } from './ui/ClockTime';
import { POLL } from './ui/DataProvider';
import { Disclosure } from './ui/Disclosure';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';
import { SubjectConstellation } from './SubjectConstellation';

function Name({ subject }: { subject: string }) {
  const t = subjectTicker(subject);
  return t ? (
    <Link href={`?t=${encodeURIComponent(t)}`} className="symbol text-ink hover:text-accent">
      {t}
    </Link>
  ) : (
    <span className="symbol text-ink">{subjectName(subject)}</span>
  );
}

/**
 * Today's count as a bar, with a tick where the usual level sits, on one scale per row: how far past usual reads at a glance.
 * No tick when the usual level is not known; the bar is never drawn from an invented baseline.
 */
export function Pulse({ count, usual }: { count: number; usual: number | null }) {
  const known = usual != null && Number.isFinite(usual);
  const top = Math.max(count, known ? usual : 0, 1);
  const pct = (v: number) => formatPercent(Math.min(1, v / top), { from: 'ratio', decimals: 1 });
  return (
    <div className="relative my-0.5 h-1.5 rounded-full bg-inset" aria-hidden>
      <div
        className="absolute inset-y-0 left-0 rounded-full bg-caution/70"
        style={{ width: pct(count) }}
      />
      {known && (
        <div
          className="absolute -inset-y-0.5 w-0.5 bg-ink"
          style={{ left: pct(usual) }}
          title="Usual level"
        />
      )}
    </div>
  );
}

export function SubjectBoardView({ data }: { data: Board }) {
  const found = latestInvestigations(data.investigations);
  const [picked, setPicked] = React.useState<string | null>(null);
  const shown = picked ? data.subjects.filter((s) => s.subject === picked) : data.subjects;
  return (
    <>
      {data.subjects.length === 0 ? (
        <p className="text-xs text-ink-mute">
          Nothing is unusual in two or more kinds of data right now.
        </p>
      ) : (
        <div className="grid items-start gap-4 md:grid-cols-[14rem_1fr]">
          <SubjectConstellation subjects={data.subjects} picked={picked} onPick={setPicked} />
          <ul>
            {shown.map((s) => (
              <li
                key={s.subject}
                className="space-y-0.5 border-t border-line/60 py-2 text-xs first:border-t-0"
              >
                <Name subject={s.subject} />
                <ul className="text-ink-dim">
                  {s.readings.map((r) => (
                    <li key={r.kind} className="py-0.5">
                      <Pulse count={r.count} usual={r.usual} />
                      {readingLine(r)}
                      {r.events.length > 0 && (
                        <span className="block truncate text-micro text-ink-mute">
                          {decodeEntities(r.events[0].headline)}
                        </span>
                      )}
                    </li>
                  ))}
                </ul>
              </li>
            ))}
          </ul>
        </div>
      )}
      {found.length > 0 && (
        <Disclosure
          variant="row"
          label={`What the investigator found (${found.length})`}
          storageKey="today.subjects.found"
        >
          <ul>
            {found.map((inv) => (
              <li
                key={`${inv.subject}-${inv.asked_at}`}
                className="space-y-0.5 border-t border-line/60 py-2 text-xs first:border-t-0"
              >
                <div className="flex items-baseline justify-between gap-3">
                  <Name subject={inv.subject} />
                  <span className="text-micro text-ink-mute">
                    <ClockTime value={inv.asked_at} withDate seconds={false} />
                  </span>
                </div>
                {(inv.claims ?? []).map((c, i) => (
                  <p key={i} className="text-ink-dim">
                    {c.text}
                  </p>
                ))}
              </li>
            ))}
          </ul>
        </Disclosure>
      )}
      {(data.wide?.subjects.length ?? 0) > 0 && (
        <Disclosure
          variant="row"
          label={`Also unusual once short selling, options and page views count (${data.wide?.subjects.length})`}
          storageKey="today.subjects.wide"
        >
          <ul>
            {(data.wide?.subjects ?? []).map((s) => (
              <li
                key={s.subject}
                className="space-y-0.5 border-t border-line/60 py-2 text-xs first:border-t-0"
              >
                <Name subject={s.subject} />
                <ul className="text-ink-dim">
                  {s.readings.map((r) => (
                    <li key={r.kind} className="py-0.5">
                      {readingLine(r)}
                    </li>
                  ))}
                </ul>
              </li>
            ))}
          </ul>
        </Disclosure>
      )}
      <p className="text-micro text-ink-mute">
        Unproven: nothing here sends an alert until its test, set in advance, passes. Entries around
        an earnings report are not judged.
      </p>
    </>
  );
}

export function SubjectBoard() {
  const { data, error, mutate } = useSWR<Board>('/health/subjects', fetcher, {
    refreshInterval: POLL.slow,
  });
  if (error instanceof ApiError && (error.status === 403 || error.status === 401) && !data)
    return null;
  return (
    <section aria-label="Unusual on several fronts" className="space-y-2 border-t border-line pt-4">
      <div className="flex items-baseline justify-between gap-3">
        <h2 className="text-xs font-semibold uppercase tracking-[0.08em] text-ink-mute">
          Unusual on several fronts
        </h2>
        {data?.as_of && (
          <span className="text-micro text-ink-mute">
            As of <ClockTime value={data.as_of} withDate seconds={false} />
          </span>
        )}
      </div>
      {failedWithout(error, data) ? (
        <PanelError inline what="the subject board" onRetry={() => void mutate()} />
      ) : !data ? (
        <LoadingLines />
      ) : (
        <SubjectBoardView data={data} />
      )}
    </section>
  );
}

export default SubjectBoard;
