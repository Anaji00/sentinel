'use client';

/** The events behind one alert, opened on request: what each was, its source, its link and how long before or after the trigger it happened. */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { factWords, gapWords, hasStoredEvidence, rarityLine, supportLine, type AlertEvidence as Evidence, type AlertRecord as Rec, type AlertSupport, type CitedEvent } from '../lib/alertEvidence';
import { plainEventText, plainSource } from '../lib/plainEvent';
import { safeUrl } from '../lib/whatChanged';
import { ClockTime } from './ui/ClockTime';
import { Disclosure } from './ui/Disclosure';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

function Cited({ e, alert, timed }: { e: CitedEvent; alert: boolean; timed: boolean }) {
  if (!e.stored) {
    return (
      <li className="text-xs text-ink-mute">
        {e.kind ? `One ${e.kind}` : alert ? 'One earlier alert' : 'One event'}
        {e.source ? ` from ${plainSource(e.source)}` : ''}: no longer stored.
      </li>
    );
  }
  const text = e.headline ? plainEventText(e.headline) : (e.entity ?? 'No description stored');
  const href = safeUrl(e.url);
  const details = [...e.facts.map(factWords), ...(e.numbers.length > 0 ? [`stated: ${e.numbers.join(', ')}`] : [])];
  return (
    <li className="space-y-0.5 text-xs">
      {href ? (
        <a href={href} target="_blank" rel="noopener noreferrer" className="text-ink hover:text-accent hover:underline">
          {text}
        </a>
      ) : (
        <span className="text-ink">{text}</span>
      )}
      {details.length > 0 && <p className="text-micro text-ink-dim">Read from the headline by rules, and sometimes wrong: {details.join('; ')}.</p>}
      {e.disputed_by.length > 0 && <p className="text-micro text-caution">Reported the other way by {e.disputed_by.map(plainSource).join(', ')}.</p>}
      <p className="text-micro text-ink-mute">
        {alert ? 'earlier alert' : `${e.kind ?? 'event'} · ${e.source ? plainSource(e.source) : 'source not recorded'}`} · <ClockTime value={e.occurred_at} withDate seconds={false} />
        {timed ? ` · ${gapWords(e)}` : ''}
        {e.copies != null && e.copies > 1 ? ` · ${e.copies} reports of the same story` : ''}
      </p>
    </li>
  );
}

export function EvidenceView({ data }: { data: Evidence }) {
  const total = data.support.events;
  const cited = data.items.filter((i) => i.role === 'supporting').length;
  const rarity = rarityLine(data.rarity);
  return (
    <div className="space-y-2">
      {data.basis && <p className="text-xs text-ink-mute">{data.basis}</p>}
      {data.items.length === 0 ? data.basis ? null : (
        <p className="text-xs text-ink-mute">This alert was stored without the events behind it.</p>
      ) : (
        <ul className="space-y-2">
          {data.items.map((e) => (
            <Cited key={e.event_id} e={e} alert={data.cites === 'alerts'} timed={!data.basis} />
          ))}
        </ul>
      )}
      {total != null && total > cited && (
        <p className="text-micro text-ink-mute">
          The alert kept {cited} of the {total} events it matched.
        </p>
      )}
      {rarity && <p className="text-micro text-ink-mute">{rarity}</p>}
    </div>
  );
}

function Loaded({ id }: { id: string }) {
  const { data, error, mutate } = useSWR<Evidence>(`/correlations/${encodeURIComponent(id)}/evidence`, fetcher, { revalidateOnFocus: false });
  if (error && !data) return <PanelError inline what="the events behind this alert" onRetry={() => void mutate()} />;
  if (!data) return <LoadingLines lines={2} />;
  return <EvidenceView data={data} />;
}

export function AlertEvidence({ id, support }: { id: string; support?: AlertSupport | null }) {
  const line = supportLine(support);
  if (!hasStoredEvidence(id)) return null;
  return (
    <div className="space-y-1">
      {line && <p className="text-micro text-ink-mute">{line}</p>}
      <Disclosure label="the events behind this alert">
        <Loaded id={id} />
      </Disclosure>
    </div>
  );
}

/** What this kind of alert has done before, or why there is no record. */
export function AlertRecord({ record }: { record?: Rec | null }) {
  if (!record) return null;
  return (
    <div className="space-y-0.5">
      {[record.size, record.chance].map((l) => (
        <p key={l.text} className={`text-micro ${l.judged ? 'text-ink-dim' : 'text-ink-mute'}`}>
          {l.text}
        </p>
      ))}
    </div>
  );
}

export default AlertEvidence;
