'use client';

import { carriedWords, rankStories } from '../lib/newsRank';
import { leadWithWorld, TOPIC_WORD } from '../lib/osintTopics';
import { Button } from './ui/Button';
import { plainEventText, unusualWords } from '../lib/plainEvent';
import React, { useState } from 'react';
import useSWR from 'swr';
import { failedWithout } from '../lib/dataHealth';
import { PanelError } from './ui/PanelError';
import { fetcher } from '../lib/api';
import { Card } from './ui/Card';
import { decodeEntities, readableTags } from '../lib/format';
import { isFeedSpam } from '../lib/liveSeries';
import { ClockTime } from './ui/ClockTime';
import { POLL } from './ui/DataProvider';

interface OsintItem {
  id: string;
  headline: string;
  source: string;
  occurred_at: string;
  anomaly_score: number;
  sentiment: number;
  reliability: number;
  is_threat: boolean;
  is_ofac_hit: boolean;
  region: string;
  tags: string[];
  also_reported_by: string[];
}

/** Paperwork, not intelligence: prospectus supplements for structured notes
 * (424B2 and kin), routine ownership forms and fund holdings reports arrive by
 * the hundred a day and drowned the stories this view exists to surface. They
 * stay on the Filings page. */
export function isRoutineFiling(headline: string): boolean {
  return /\bfiled Form (424B\d|FWP|13F-HR|N-PORT|497K?|S-8|D)(?![\w-])/i.test(headline);
}

export default function OsintThreatMatrix() {
  const [selectedTheater, setSelectedTheater] = useState<string>('ALL');
  const [onlySanctions, setOnlySanctions] = useState<boolean>(false);
  const [withGeneral, setWithGeneral] = useState<boolean>(false);

  const { data, error: newsError, mutate: retryNews } = useSWR<OsintItem[]>('/events/news?limit=100', fetcher, {
    refreshInterval: POLL.standard,
  });

  // The endpoint returns a bare JSON array, so reading an `events` field off it was
  // undefined on every successful fetch and the `||` fired on the
  // normal path rather than on an outage -- permanently, on a refresh
  // timer. What it fell back to was not placeholder text but invented
  // records stamped `occurred_at: new Date()`, which is what turns a
  // fixture into a claim: a row dated now, with a source attribution
  // and an anomaly score, is indistinguishable from a live detection.
  //
  // An empty list is the honest answer when there is nothing to show.
  //
  // The endpoint serves NormalizedEvent rows, not OsintItem rows: there is no
  // `id`, and `tags` is absent on many of them -- `item.tags.map` on such a row
  // took the whole page down. Mapped explicitly, with the flags derived from
  // what the row actually carries.
  const events: OsintItem[] = (Array.isArray(data) ? (data as unknown[]) : []).map((raw) => {
    const e = raw as Record<string, unknown>;
    const tags = Array.isArray(e.tags) ? (e.tags as unknown[]).map(String) : [];
    const score = typeof e.anomaly_score === 'number' ? e.anomaly_score : 0;
    return {
      id: String(e.event_id ?? e.id ?? ''),
      headline: decodeEntities(String(e.headline ?? e.title ?? '')),
      source: String(e.source ?? ''),
      occurred_at: String(e.occurred_at ?? ''),
      anomaly_score: score,
      sentiment: typeof e.sentiment === 'number' ? e.sentiment : 0,
      reliability: typeof e.reliability === 'number' ? e.reliability : 0,
      is_threat: Boolean(e.is_threat) || score >= 0.7,
      is_ofac_hit:
        Boolean(e.is_ofac_hit) || tags.some((t) => /ofac|sanction/i.test(t)),
      region: String(e.region ?? 'GLOBAL'),
      tags,
      also_reported_by: Array.isArray(e.also_reported_by) ? (e.also_reported_by as unknown[]).map(String) : [],
    };
  });

  const matching = events.filter((e) => {
    if (isRoutineFiling(e.headline)) return false;
    if (isFeedSpam(e.headline)) return false;
    if (onlySanctions && !e.is_ofac_hit) return false;
    if (selectedTheater !== 'ALL' && e.region !== selectedTheater) return false;
    return true;
  });
  const filteredEvents = leadWithWorld(rankStories(matching), withGeneral);
  const heldBack = matching.length - filteredEvents.length;

  return (
    <Card className="h-full flex flex-col overflow-hidden">
      {/* Header */}
      <div className="flex flex-wrap items-center justify-between gap-3 border-b border-line pb-3 shrink-0">
        {/* Filters */}
        <div className="flex items-center gap-2 text-xs flex-wrap">
          <Button size="sm" pressed={onlySanctions} onClick={() => setOnlySanctions(!onlySanctions)}>
            OFAC sanctions only
          </Button>

          <select
            value={selectedTheater}
            onChange={(e) => setSelectedTheater(e.target.value)}
            aria-label="Theater"
            className="bg-raised text-accent border border-line px-3 py-1 text-sm cursor-pointer"
          >
            <option value="ALL">All theaters</option>
            <option value="MIDDLE_EAST">Middle East / Hormuz</option>
            <option value="RED_SEA">Red Sea / Bab-el-Mandeb</option>
            <option value="EUROPE">Eastern Europe</option>
            <option value="TAIWAN_STRAIT">Taiwan Strait</option>
            <option value="GLOBAL">Global airspace</option>
          </select>
        </div>
      </div>

      {/* Stream List */}
      <div className="flex-1 overflow-y-auto pt-3">
        {failedWithout(newsError, data) && <PanelError what="the news feed" onRetry={() => void retryNews()} />}
        <div className="flex flex-wrap items-center gap-2 pb-3">
          <Button size="sm" pressed={withGeneral} onClick={() => setWithGeneral((v) => !v)}>
            {withGeneral ? 'Showing general news too' : `Also show general news${heldBack > 0 ? ` (${heldBack})` : ''}`}
          </Button>
          <span className="text-micro text-ink-mute">Sanctions, conflict and shipping stories lead. Within that, stories carried by more feeds come first. This is simple word matching, so check each story.</span>
        </div>
        {filteredEvents.map((item) => (
          <div
            key={item.id}
            className="border-t border-line py-4"
          >
            <div className="flex items-center justify-between gap-2 mb-2">
              <div className="flex items-center gap-2 flex-wrap text-micro">
                <span className="font-semibold text-ink">
                  {item.region}
                </span>
                {item.is_ofac_hit && (
                  <span className="font-semibold text-negative">
                    OFAC match
                  </span>
                )}
                {item.is_threat && (
                  <span className="font-semibold text-caution">
                    High threat
                  </span>
                )}
                <span className="text-ink-dim">
                  via <strong className="text-ink">{item.source}</strong>
                </span>
              </div>

              <span
                className={`text-micro font-semibold ${
                  item.anomaly_score >= 0.9 ? 'text-negative' : item.anomaly_score >= 0.7 ? 'text-caution' : 'text-ink-mute'
                }`}
              >
                {unusualWords(item.anomaly_score)}
              </span>
            </div>

            <h3 className="text-head font-bold text-ink leading-snug mb-1.5">
              {plainEventText(item.headline)}
            </h3>
            {carriedWords(item.also_reported_by) && <p className="mb-1.5 text-micro text-ink-dim">{carriedWords(item.also_reported_by)}</p>}
            {item.match.because && (
              <p className="mb-1.5 text-micro text-ink-dim">
                <span className="mr-1.5 font-semibold text-ink">{TOPIC_WORD[item.match.topic]}</span>
                Here because it {item.match.because.startsWith('from') ? `is ${item.match.because}` : item.match.because}.
              </p>
            )}

            <div className="flex items-center justify-between text-micro text-ink-dim pt-1">
              <div className="flex items-center gap-1.5 flex-wrap">
                {readableTags(item.tags).map((t) => (
                  <span key={t} className="text-ink-mute">
                    {t}
                  </span>
                ))}
              </div>
              <span>
                <ClockTime value={item.occurred_at} />
              </span>
            </div>
          </div>
        ))}
      </div>
    </Card>
  );
}
