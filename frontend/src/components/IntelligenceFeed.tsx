'use client';

import { oneLinePerFlow, withoutQuietBets } from '../lib/betFlow';
import { withoutMarketTicks } from '../lib/worldFeed';
import { oneLinePerStockDay } from '../lib/stockLines';
import { DivergenceBrief, StageBadge } from './DivergenceBrief';
import { AlertEvidence, AlertRecord } from './AlertEvidence';
import type { AlertRecord as AlertRecordData, AlertSupport } from '../lib/alertEvidence';
import { ZWhisker } from './ui/ZWhisker';
import { ALERT_KINDS, alertWaters, filterAlerts, foldAlerts, type AlertKind, type Brief, type Situation } from '../lib/divergence';
import { Button } from './ui/Button';
import WhatIf from './WhatIf';
import ScenarioPaths from './ScenarioPaths';
import ScenarioRecord from './ScenarioRecord';
import ScenarioResearch from './ScenarioResearch';
import ScenarioProvenance from './ScenarioProvenance';
import { plainEventText, plainSource, unusualWords, withoutStaleConfidence } from '../lib/plainEvent';
import { directionNote } from '../lib/divergence';
import { datesNote, familyVerdict, gradeFor, type Clustered } from '../lib/grades';
import React, { useMemo, useState } from 'react';
import { Input } from './ui/Input';
import useSWR from 'swr';
import { apiClient, describeApiError, fetcher } from '../lib/api';
import { useLiveEvents } from '../lib/useLiveEvents';
import { NormalizedEvent, Scenario } from '../lib/types';
import { resolveEventDomain } from '../lib/domain';
import { companyNewsTone, entityLabel, type NewsTone } from '../lib/eventBadge';
import { recordInteraction } from '../lib/interactions';
import { DataGrid } from './ui/DataGrid';
import { Disclosure } from './ui/Disclosure';
import { ABSENT, plainHeadline, formatPercent } from '../lib/format';
import { failedWithout } from '../lib/dataHealth';
import { emptyEventsWords } from '../lib/situation';
import { useTelemetryStore } from '../lib/store';
import { isFeedSpam } from '../lib/liveSeries';
import { IconChevronDown, IconModel } from '@/components/ui/icons';
import { ClockTime } from './ui/ClockTime';
import { ModelEstimate } from './ui/ModelEstimate';
import { POLL } from './ui/DataProvider';
import { useDialog } from './ui/useDialog';
import { SimilarEvents } from './SimilarEvents';
import PatternList from './PatternList';
import { RuleVerdict } from './RuleVerdict';
import { withinHours } from '../lib/timeWindow';

// Scores arrive null on some rows; a null here crashed the whole view.
function fixed(value: number | null | undefined, digits: number): string {
  return typeof value === 'number' && Number.isFinite(value) ? value.toFixed(digits) : '—';
}


interface EvidenceContributor {
  agent_name: string;
  direction?: string;
  conviction?: number;
  score?: number;
  weight?: number;
}

interface CorrelationCluster {
  correlation_id: string;
  rule_name: string;
  /** The name to show when the stored one misleads; verdicts stay under rule_name. */
  title?: string | null;
  alert_tier: number;
  detected_at: string;
  description: string;
  tags?: string[];
  /** The family the grader groups this rule under, matched exactly to the clustered grades. */
  rule_family?: string | null;
  evidence_trail?: EvidenceContributor[];
  /** A model's reading of the alert's own lines, on higher-tier alerts; checked before it is stored. */
  plain_read?: { what: string; matters: string; check: string; model?: string } | null;
  /** Divergence alerts only: where the situation stands, and the seven-section brief. */
  situation?: Situation | null;
  brief?: Brief | null;
  horizon?: string | null;
  breadth?: number | null;
  beta?: number | null;
  relative_volume?: number | null;
  /** The evidence in counts, and what this kind of alert has done before; both absent from an older gateway. */
  support?: AlertSupport | null;
  record?: AlertRecordData | null;
}

// Helper to derive clean domain tag + icon
/** The domain an event belongs to.
 *
 *  The gateway decides this now, from which payload column the row actually
 *  carries, and sends it as `domain`. It has to: deriving it here meant
 *  substring-matching the event type, and "market_anomaly" contains "market",
 *  so every Coinbase candle anomaly was labelled TRADFI -- BCHUSDT, DOTUSDT and
 *  ADAUSDT rendered as stock-market events.
 *
 *  The payload checks and the type heuristic remain as fallbacks for rows served
 *  by an older gateway.
 */
export function domainMetaFor(e: NormalizedEvent): {
  label: string;
  icon: string;
  badgeStyle: string;
} {
  // One resolver, shared with the live-feed tab filter. These were two
  // separate answers to the same question -- this one authoritative, the
  // hook's a substring guess -- and they disagreed on every Polymarket row.
  const exemplar: Record<string, string> = {
    crypto: 'crypto_trade',
    prediction: 'prediction_market_trade',
    maritime: 'vessel_position',
    aviation: 'flight_position',
    cyber: 'bgp_anomaly',
    tradfi: 'equity_block',
    news: 'headline',
  };
  const resolved = resolveEventDomain(e);
  if (resolved) return getDomainMeta(exemplar[resolved]);
  // Nothing declared and no payload: the type is all there is, which is the
  // case the server change exists to prevent.
  return getDomainMeta(e.type);
}

export function getDomainMeta(type: string): { label: string; icon: string; badgeStyle: string } {
  const t = (type || '').toLowerCase();
  if (t.includes('pred') || t.includes('poly') || t.includes('kalshi')) {
    return {
      label: 'PREDICTION',
      icon: '',
      badgeStyle: 'text-accent border-line-accent bg-accent-dim',
    };
  }
  if (
    t.includes('crypto') ||
    t.includes('coinbase') ||
    t.includes('binance') ||
    t.includes('token') ||
    t.includes('wallet') ||
    t.includes('blockchain') ||
    t.includes('perp') ||
    t.includes('btc') ||
    t.includes('eth') ||
    t.includes('sol')
  ) {
    return {
      label: 'CRYPTO',
      icon: '',
      badgeStyle: 'text-caution border-caution/30 bg-caution/10',
    };
  }
  if (t.includes('earnings')) {
    return {
      label: 'EARNINGS',
      icon: '',
      badgeStyle: 'text-positive border-positive/30 bg-positive/10',
    };
  }
  if (t.includes('funding')) {
    return {
      label: 'FUNDING RATE',
      icon: '',
      badgeStyle: 'text-accent border-line-accent bg-accent-dim',
    };
  }
  if (t.includes('vessel') || t.includes('maritime') || t.includes('ais')) {
    return {
      label: 'SHIPS',
      icon: '',
      badgeStyle: 'text-accent border-line-accent bg-accent-dim',
    };
  }
  if (t.includes('flight') || t.includes('aviation') || t.includes('adsb')) {
    return {
      label: 'FLIGHTS',
      icon: '',
      badgeStyle: 'text-accent border-accent/40 bg-accent/10',
    };
  }
  if (t.includes('cyber') || t.includes('bgp') || t.includes('breach')) {
    return {
      label: 'CYBER',
      icon: '',
      badgeStyle: 'text-negative border-negative/30 bg-negative/10',
    };
  }
  if (
    t.includes('tradfi') ||
    t.includes('stock') ||
    t.includes('equity') ||
    t.includes('option') ||
    t.includes('market')
  ) {
    return {
      label: 'MARKETS',
      icon: '',
      badgeStyle: 'text-positive border-positive/30 bg-positive/10',
    };
  }
  return { label: 'NEWS', icon: '', badgeStyle: 'text-ink-dim border-line-strong bg-overlay' };
}

// Helper to derive clean source name
export function getCleanSource(e: NormalizedEvent): string {
  if (e.source && e.source !== 'unknown' && !e.source.startsWith('Event')) {
    return e.source.replace(/_/g, ' ');
  }
  // Nothing, rather than a guess. This used to name a vendor per domain --
  // "AlphaVantage Feed" for TRADFI, "CoinGecko On-Chain" for CRYPTO,
  // "AISStream Telemetry" for MARITIME. This deployment uses none of them
  // (equities come from Alpaca and Finnhub, crypto from Coinbase and OKX), so
  // the interface credited data to companies with no part in producing it --
  // and did so most confidently on rows whose domain it had already guessed
  // wrong. An unattributed row now shows no attribution.
  return '';
}

/** False for a row that carries only a name and a region ("Myanmar in Global"): there is nothing in it to read. */
export function saysSomething(e: NormalizedEvent): boolean {
  const headline = e.headline || '';
  const written = headline && !headline.startsWith('Event') && !/^[0-9a-f]{8}-[0-9a-f]{4}/i.test(headline) && !/^(.+) in (Global|\1)$/.test(headline);
  return Boolean(written || (e.summary && e.summary.length > 15 && !e.summary.startsWith('Event')) || e.prediction_market_data?.question);
}

// Helper to format clean English titles for events
function formatEnglishHeadline(e: NormalizedEvent): string {
  const rawHeadline = e.headline || '';

  // Priority 1: If backend provided an enriched headline, use it directly!
  if (
    rawHeadline &&
    !rawHeadline.startsWith('Event') &&
    !rawHeadline.match(/^[0-9a-f]{8}-[0-9a-f]{4}/i)
  ) {
    return plainHeadline(rawHeadline.replace(/tradfi\s*[|\-]\s*prediction_market/gi, 'Prediction Market'));
  }

  // Priority 2: If summary is present and rich, use it
  if (e.summary && e.summary.length > 15 && !e.summary.startsWith('Event')) {
    return plainHeadline(e.summary);
  }

  if (e.prediction_market_data?.question) {
    const pm = e.prediction_market_data;
    const sideStr = pm.outcome ? `(${pm.outcome})` : '';
    return `Prediction market: ${pm.question} ${sideStr}`.trim();
  }

  const entityName = e.primary_entity_name || e.entity_name || e.primary_entity?.name || '';
  const regionStr = e.region ? ` in ${e.region}` : '';

  return `${entityName || `${getDomainMeta(e.type).label.toLowerCase()} event`}${regionStr}`;
}

// Red is kept for the rare event: at 0.75 nearly every ship report in the feed
// read CRITICAL, and a colour on every card tells the reader nothing. Below the
// elevated line a score is routine, shown in grey -- green already means "good"
// or "bullish" everywhere else on the platform.
const SCORE_CRITICAL = 0.9;
const SCORE_ELEVATED = 0.7;

const getScoreBadge = (score: number | null | undefined) => {
  const valid = typeof score === 'number' && Number.isFinite(score);
  const label = fixed(score, 2);
  if (valid && score >= SCORE_CRITICAL)
    return (
      <span title={`How unusual: ${label} on a scale of 0 to 1`} className="px-2 py-0.5 rounded text-micro font-bold bg-negative/15 text-negative border border-negative/40">
        {unusualWords(score)}
      </span>
    );
  if (valid && score >= SCORE_ELEVATED)
    return (
      <span title={`How unusual: ${label} on a scale of 0 to 1`} className="px-2 py-0.5 rounded text-micro font-bold bg-caution/10 text-caution border border-caution/30">
        {unusualWords(score)}
      </span>
    );
  return (
    <span title={`How unusual: ${label} on a scale of 0 to 1`} className="px-2 py-0.5 rounded text-micro text-ink-mute border border-line">
      {valid ? unusualWords(score) : 'Unscored'}
    </span>
  );
};

/** How well a claim is independently supported.
 *
 *  Only meaningful for events that can be corroborated at all -- news and
 *  OSINT. A market tick has no second source, and marking it "single-sourced"
 *  would be noise, so an absent assessment renders nothing.
 *
 *  Single-sourced is the state worth an analyst's attention: still a lead, but
 *  it must not read as confirmed. Syndication is called out separately, because
 *  four outlets running one wire story looks like consensus and is not.
 */
function CorroborationBadge({ e }: { e: NormalizedEvent }) {
  const c = e.corroboration;
  if (!c) return null;

  if (c.is_single_sourced) {
    return (
      <span
        className="badge tone-caution"
        title="Only one source reports this so far. It is a lead, not a confirmed fact."
      >
        single source
      </span>
    );
  }

  const timing =
    c.minutes_to_corroboration !== null
      ? `— second source ${Math.round(c.minutes_to_corroboration)} min later`
      : '';
  const syndicated = c.is_syndicated
    ? 'Some reports share wording, which suggests syndication rather than independent confirmation.'
    : '';

  return (
    <span
      className={`badge ${c.is_syndicated ? 'tone-info' : 'tone-positive'}`}
      title={`${c.contributing_sources.slice(0, 6).join(',')}${timing}.${syndicated}`}
    >
      {c.independent_sources} sources
    </span>
  );
}

const NewsToneBadge = ({ reading }: { reading: NewsTone }) => (
  <span
    title="How positive or negative the wording is, as read by an AI trained on financial news. It does not say how much the story matters."
    className={`px-2 py-0.5 rounded text-micro font-mono border border-line ${
      reading.label === 'Positive tone'
        ? 'text-positive'
        : reading.label === 'Negative tone'
          ? 'text-negative'
          : 'text-ink-mute'
    }`}
  >
    {reading.label}
  </span>
);

const EventRow = React.memo(
  ({ e, onClick }: { e: NormalizedEvent; onClick: (e: NormalizedEvent) => void }) => {
    const domainMeta = domainMetaFor(e);
    const sourceName = plainSource(getCleanSource(e));
    const title = plainEventText(formatEnglishHeadline(e));
    const entityName = entityLabel(e);
    const newsTone = companyNewsTone(e);

    const fd = e.financial_data || {};
    const cd = e.crypto_data || {};

    // The denominator. "The 0.9 band was opened 40 times" is meaningless until
    // something records how many times it was shown, and nothing did.
    // De-duplicated per alert inside recordInteraction, so a re-render or an SWR
    // revalidation does not turn this into a count of React renders.
    React.useEffect(() => {
      recordInteraction('surfaced', e.anomaly_score, { correlationId: e.event_id });
    }, [e.event_id, e.anomaly_score]);

    return (
      <div
        onClick={() => onClick(e)}
        className="p-3 rounded-lg bg-raised/60 border border-line hover:border-accent/50 cursor-pointer transition-all hover:bg-raised/90 group glass-panel-hover"
      >
        <div className="flex items-center justify-between mb-1.5 text-micro">
          <div className="flex items-center gap-1.5 flex-wrap">
            <span
              className={`px-1.5 py-0.5 rounded border font-bold ${domainMeta.badgeStyle}`}
            >
              {domainMeta.icon} {domainMeta.label}
            </span>
            <CorroborationBadge e={e} />
            {fd.option_type && (
              <span
                className={`px-1.5 py-0.5 rounded border font-extrabold text-micro ${
                  fd.option_type === 'CALL'
                    ? 'bg-positive/10 text-positive border-positive/30'
                    : 'bg-negative/10 text-negative border-negative/30'
                }`}
              >
                {fd.option_type}
              </span>
            )}
            {fd.eps_surprise_pct !== undefined && fd.eps_surprise_pct !== null && (
              <span
                className={`px-1.5 py-0.5 rounded border font-extrabold text-micro ${
                  fd.eps_surprise_pct >= 0
                    ? 'bg-positive/10 text-positive border-positive/30'
                    : 'bg-negative/10 text-negative border-negative/30'
                }`}
              >
                EPS {formatPercent(fd.eps_surprise_pct, { decimals: 1, signed: true })}
              </span>
            )}
            {cd.funding_rate !== undefined && (
              <span className="px-1.5 py-0.5 rounded border border-line-accent bg-accent-dim text-accent font-extrabold text-micro">
                {formatPercent(cd.funding_rate, { from: 'ratio', decimals: 4 })} RATE
              </span>
            )}
            {sourceName && (
              <span className="text-ink-dim font-medium">
                via <span className="text-accent font-bold">{sourceName}</span>
              </span>
            )}
          </div>
          {newsTone ? (
            <NewsToneBadge reading={newsTone} />
          ) : /^SEC Filing/i.test(e.headline || '') ? (
            <span title="For filings the score says how material the form is, not how unusual the event is." className="px-2 py-0.5 rounded text-micro text-ink-mute border border-line">
              Filing
            </span>
          ) : (
            getScoreBadge(e.anomaly_score)
          )}
        </div>

        <p className="text-xs text-ink font-sans font-semibold line-clamp-2 group-hover:text-ink transition-colors leading-snug">
          {title}
        </p>

        {e.summary && (
          <p className="text-micro text-ink-dim font-sans mt-1 line-clamp-2 leading-tight">
            {plainEventText(e.summary)}
          </p>
        )}

        <div className="mt-2 flex items-center justify-between text-micro text-ink-dim pt-1 border-t border-line/60">
          <span>
            {entityName && (
              <>
                About: <span className="text-caution font-bold">{entityName}</span>
              </>
            )}
          </span>
          <span>
            <ClockTime value={e.occurred_at} />
          </span>
        </div>
      </div>
    );
  },
);
EventRow.displayName = 'EventRow';

const CorrelationCard = React.memo(({ c, others = [], grades }: { c: CorrelationCluster; others?: CorrelationCluster[]; grades?: Clustered | null }) => {
  const grade = gradeFor(grades, c.rule_family);
  const [showEvidence, setShowEvidence] = useState(false);
  const trail = c.evidence_trail || [];

  return (
    <div className="border-t border-caution py-3 hover:border-caution/30 transition-all space-y-1.5">
      <div className="flex flex-wrap items-center justify-between gap-x-2 gap-y-1">
        <span className="font-semibold text-caution text-xs flex items-center gap-1.5">
          <span className="h-2 w-2 rounded-full bg-caution animate-ping" />
          Rule: {c.title ?? c.rule_name}
        </span>
        <span className="flex items-center gap-1.5">
          <ZWhisker z={c.situation?.last_z} prior={c.situation?.peak_z != null && c.situation?.last_z != null && c.situation.peak_z !== Math.abs(c.situation.last_z) ? c.situation.peak_z * Math.sign(c.situation.last_z) : null} />
          <StageBadge situation={c.situation} horizon={c.horizon} />
          <span className="px-2 py-0.5 rounded text-micro font-bold bg-caution/10 text-caution border border-caution/30">
            TIER {c.alert_tier}
          </span>
        </span>
      </div>
      <p className="text-xs text-ink font-sans leading-snug">{c.description}</p>
      {c.plain_read && (
        <p className="text-xs text-ink-dim leading-snug border-l-2 border-line pl-2" title={`Written by ${c.plain_read.model ?? 'a model'} from the lines above only. Not a forecast.`}>
          <span className="font-semibold">Model reading:</span> {c.plain_read.what} {c.plain_read.matters} <span className="text-ink-mute">Check: {c.plain_read.check}</span>
        </p>
      )}
      <AlertRecord record={c.record} />
      {!c.record && grade && (
        <p className="text-micro text-ink-mute" title={`Counted one result per day. ${datesNote(grade.dates, grade.top3_date_share)}. This checks size of move, not direction or profit.`}>
          Track record of this kind of alert: {familyVerdict(grade.verdict).text.toLowerCase()} ({datesNote(grade.dates, null)}).
        </p>
      )}
      {others.length > 0 && (
        <p className="text-micro text-ink-mute">
          {others.length === 1 ? 'One more alert' : `${others.length} more alerts`} {alertWaters(c) ? 'in these waters' : 'on this stock'} the same day: {others.map((o) => o.title ?? o.rule_name).join('; ')}.
        </p>
      )}
      {directionNote(c.rule_name) && <p className="text-micro text-ink-mute">{directionNote(c.rule_name)}</p>}
      <DivergenceBrief situation={c.situation} brief={c.brief} id={c.correlation_id} measures={c} />

      <AlertEvidence id={c.correlation_id} support={c.support} />

      {/* The first step of a loop that had every other step built: the
          scorecard, the aggregate, the console panel and the retirement agent
          all existed, and nothing in the product ever recorded a verdict. */}
      <RuleVerdict correlationId={c.correlation_id} ruleName={c.rule_name} />

      {trail.length > 0 && (
        <div className="pt-1">
          <button
            onClick={() => setShowEvidence(!showEvidence)}
            className="text-micro text-accent hover:text-accent font-bold flex items-center gap-1 cursor-pointer"
          >
            <IconChevronDown
              className={`transition-transform ${showEvidence ? '' : '-rotate-90'}`}
            />
            <span>{showEvidence ? 'Hide evidence trail' : 'Show evidence trail'}</span>
            <span className="text-ink-dim font-normal">({trail.length} signals)</span>
          </button>
          {showEvidence && (
            <div className="mt-1.5 py-2 border-t border-line space-y-1 text-micro">
              <span className="text-accent font-bold block mb-1">
                Evidence from the AI analysts:
              </span>
              {trail.map((item, idx) => (
                <div
                  key={idx}
                  className="flex items-center justify-between border-b border-line/60 pb-0.5"
                >
                  <span className="text-ink font-bold">{item.agent_name}</span>
                  <span className="text-ink-dim">
                    Dir:{' '}
                    <span className="text-caution font-bold">{item.direction || 'neutral'}</span>{' '}
                    | Score:{' '}
                    <span className="text-positive font-bold">
                      {(item.conviction ?? item.score ?? 0).toFixed(2)}
                    </span>{' '}
                    | Weight:{' '}
                    <span className="text-accent">{(item.weight ?? 1.0).toFixed(2)}</span>
                  </span>
                </div>
              ))}
            </div>
          )}
        </div>
      )}

      <div className="flex items-center justify-between text-micro text-ink-dim border-t border-line/80 pt-1">
        <span>TAGS: {c.tags?.join(',') || 'MULTI-DOMAIN'}</span>
        <span>
          <ClockTime value={c.detected_at} />
        </span>
      </div>
    </div>
  );
});
CorrelationCard.displayName = 'CorrelationCard';

/** `windowHours` narrows the event list to recent reports (the Intel console's slider). */
export default function IntelligenceFeed({ windowHours }: { windowHours?: number } = {}) {
  const [activeTab, setActiveTab] = useState<'events' | 'scenarios' | 'correlations'>('events');
  const [alertKind, setAlertKind] = useState<AlertKind>('all');
  const [selectedDomain, setSelectedDomain] = useState<string>('all');
  // Under "all", price ticks and betting odds drown out what happened in the world, so they start hidden.
  const [withMarkets, setWithMarkets] = useState(false);
  const [scenarioStatus, setScenarioStatus] = useState<string>('all');
  const [searchQuery, setSearchQuery] = useState<string>('');
  const [selectedEvent, setSelectedEvent] = useState<NormalizedEvent | null>(null);
  const [fullEventDetail, setFullEventDetail] = useState<unknown>(null);
  const [isLoadingDetail, setIsLoadingDetail] = useState<boolean>(false);

  // Real-time WebSocket Live Feed connection
  const wsLiveEvents = useLiveEvents(selectedDomain);

  // Every 15 s, not 5: the shared live stream pushes new events as they
  // happen, so this is a backfill. At 5 s the Intel page polled 116 times a
  // minute (30 October).
  // Fetch AI Scenarios with dynamic status filter
  const scenarioUrl =
    scenarioStatus === 'all'
      ? '/scenarios?limit=20'
      : `/scenarios?limit=20&status=${encodeURIComponent(scenarioStatus)}`;

  const { data: scenarios, error: scenariosError } = useSWR<Scenario[]>(scenarioUrl, fetcher, {
    refreshInterval: POLL.standard,
  });

  // Fetch Raw Correlation Clusters
  // The Alerts tab looks further back: a few dozen recent alerts from busy rules can push the rarer
  // stock-vs-peers ones out of view, and the route has no server-side filter.
  const { data: correlations, error: correlationsError } = useSWR<CorrelationCluster[]>(
    `/correlations?limit=${activeTab === 'correlations' ? 200 : 30}&min_tier=1`,
    fetcher,
    { refreshInterval: POLL.standard },
  );
  // The grades of each alert family, read once for the whole list.
  const { data: producerGrades } = useSWR<{ clustered?: Clustered | null }>('/predictions/producer-grades', fetcher, { refreshInterval: POLL.slow, revalidateOnFocus: false, shouldRetryOnError: false });
  const shownAlerts = React.useMemo(() => filterAlerts(correlations ?? [], alertKind), [correlations, alertKind]);

  const connected = useTelemetryStore((s) => s.isConnected);
  const domainPoll = connected ? 0 : POLL.standard;

  // Dynamic Event domain fetches (backfill once on mount; poll only when the WS stream is disconnected)
  const { data: tradfiEvents, error: tradfiError } = useSWR<NormalizedEvent[]>(
    selectedDomain === 'all' || selectedDomain === 'tradfi' ? '/events/tradfi?limit=30' : null,
    fetcher,
    { refreshInterval: domainPoll },
  );
  const { data: cryptoEvents, error: cryptoError } = useSWR<NormalizedEvent[]>(
    selectedDomain === 'all' || selectedDomain === 'crypto' ? '/events/crypto?limit=30' : null,
    fetcher,
    { refreshInterval: domainPoll },
  );
  const { data: predictionEvents, error: predictionError } = useSWR<NormalizedEvent[]>(
    selectedDomain === 'all' || selectedDomain === 'prediction'
      ? '/events/prediction?limit=30&skip_quiet_bets=true'
      : null,
    fetcher,
    { refreshInterval: domainPoll },
  );
  // No cyber fetch. The domain is retired -- `RETIRED_DOMAINS` names it and the
  // collector is behind a compose profile that does not start -- so this was a
  // request every eight seconds, on the default view, whose only possible
  // answer was an empty array. Removing the filter tab alone would have left
  // the polling behind it.
  const { data: maritimeEvents, error: maritimeError } = useSWR<NormalizedEvent[]>(
    selectedDomain === 'all' || selectedDomain === 'maritime' ? '/events/maritime?limit=30' : null,
    fetcher,
    { refreshInterval: domainPoll },
  );
  const eventSources = [
    { id: 'tradfi', data: tradfiEvents, error: tradfiError },
    { id: 'crypto', data: cryptoEvents, error: cryptoError },
    { id: 'prediction', data: predictionEvents, error: predictionError },
    { id: 'maritime', data: maritimeEvents, error: maritimeError },
  ].filter((s) => selectedDomain === 'all' || selectedDomain === s.id);
  const failedSources = eventSources.filter((s) => failedWithout(s.error, s.data)).length;
  const waitingSources = eventSources.filter((s) => !s.data && !s.error).length;

  // Merge events with zero-latency WebSocket stream, deduplicating by event_id
  const sortedEvents = useMemo(() => {
    const rawEvents: NormalizedEvent[] = [...wsLiveEvents];
    if (selectedDomain === 'all' || selectedDomain === 'tradfi')
      rawEvents.push(...(tradfiEvents || []));
    if (selectedDomain === 'all' || selectedDomain === 'crypto')
      rawEvents.push(...(cryptoEvents || []));
    if (selectedDomain === 'all' || selectedDomain === 'prediction')
      rawEvents.push(...(predictionEvents || []));
    if (selectedDomain === 'all' || selectedDomain === 'maritime')
      rawEvents.push(...(maritimeEvents || []));

    const everything = withinHours(Array.from(new Map(rawEvents.map((e) => [e.event_id, e])).values()), windowHours);
    const deduped = (selectedDomain === 'all' && !withMarkets ? withoutMarketTicks(everything) : everything)
      .filter((e) => !isFeedSpam(e.headline || e.summary || '') && saysSomething(e));

    return oneLinePerFlow(
      withoutQuietBets(deduped).sort((a, b) => new Date(b.occurred_at).getTime() - new Date(a.occurred_at).getTime()),
    )
      .filter((e) =>
        searchQuery
          ? (e.headline || e.type || formatEnglishHeadline(e))
              .toLowerCase()
              .includes(searchQuery.toLowerCase()) ||
            (e.source || '').toLowerCase().includes(searchQuery.toLowerCase()) ||
            (e.primary_entity?.name || '').toLowerCase().includes(searchQuery.toLowerCase())
          : true,
      )
      .filter(oneLinePerStockDay())
      .slice(0, 45);
  }, [
    wsLiveEvents,
    tradfiEvents,
    cryptoEvents,
    predictionEvents,
    maritimeEvents,
    selectedDomain,
    withMarkets,
    searchQuery,
    windowHours,
  ]);

  const mainTabs: { id: typeof activeTab; label: string; count: number | null }[] = [
    { id: 'events', label: 'Events', count: sortedEvents.length || (failedSources + waitingSources > 0 ? null : 0) },
    { id: 'scenarios', label: 'Scenarios', count: scenarios?.length ?? null },
    { id: 'correlations', label: 'Correlations', count: correlations?.length ?? null },
  ];

  // Cyber is gone from here because it is gone from the platform.
  //
  // `RETIRED_DOMAINS` names it, the collector is behind a compose profile that
  // does not start by default, and no cyber event has been produced since. The
  // filter stayed, so a user could select a domain whose only possible answer
  // was zero events -- which reads as "nothing happening in cyber" rather than
  // "there is no cyber". A retirement that reaches the model and the collector
  // and not the UI is still visible to the person using it.
  const domainTabs = [
    { id: 'all', label: 'All' },
    { id: 'tradfi', label: 'Markets' },
    { id: 'crypto', label: 'Crypto' },
    { id: 'prediction', label: 'Prediction' },
    { id: 'maritime', label: 'Ships' },
  ];

  const [selectedScenario, setSelectedScenario] = useState<Scenario | null>(null);

  // Two overlays, one component. Both were `fixed inset-0` with no role,
  // no focus trap and no Escape -- opening an event detail put a keyboard
  // user inside a surface they could tab out of but not close.
  const eventDialog = useDialog(
    Boolean(selectedEvent),
    () => {
      setSelectedEvent(null);
      setFullEventDetail(null);
    },
    'Event detail',
  );
  const scenarioDialog = useDialog(
    Boolean(selectedScenario),
    () => setSelectedScenario(null),
    'Scenario review',
  );

  // The evidence trail belongs to the correlation, not to the scenario.
  //
  // The modal read `selectedScenario.evidence_trail`, and /scenarios returns
  // rows of the `scenarios` table, which has no such column and never has --
  // so "EVIDENCE TRAIL (SWARM FUSION)" has never appeared for any scenario.
  // The trail it wanted is real and already on this page: /correlations builds
  // it per cluster, and a scenario names the cluster it was written from.
  const selectedScenarioTrail = useMemo<EvidenceContributor[]>(() => {
    if (!selectedScenario) return [];
    return (
      correlations?.find((c) => c.correlation_id === selectedScenario.correlation_id)
        ?.evidence_trail || []
    );
  }, [selectedScenario, correlations]);

  // Handle Event Click to fetch deep detail payload from backend
  const handleEventClick = async (event: NormalizedEvent) => {
    // Opening an alert is the ordinary signal the calibration loop never had.
    // `surfaced` is recorded by the row itself; this is the other half.
    recordInteraction('opened', event.anomaly_score, { correlationId: event.event_id });
    setSelectedEvent(event);
    setFullEventDetail(null);
    setIsLoadingDetail(true);
    try {
      // /events/detail/{id}, not /events/{id}.
      //
      // The latter matches the /events/{domain} route, and an unrecognised
      // "domain" falls through to the all-events branch -- so this returned a
      // list of fifty unrelated events instead of the one requested. DataGrid
      // flattens objects and returns nothing for an array, which is why the
      // inspector reported "No structured detail available" for every event.
      const response = await apiClient.get(`/events/detail/${encodeURIComponent(event.event_id)}`);
      setFullEventDetail(response.data);
    } catch (err) {
      console.warn(
        'Could not fetch deep event detail from hypertable, using live payload fallback:',
        err,
      );
      setFullEventDetail(event);
    } finally {
      setIsLoadingDetail(false);
    }
  };

  return (
    <div className="space-y-4 max-w-[1600px] mx-auto font-sans">
      {/* Header Bar */}
      <div className="border-t border-line py-3 flex flex-col md:flex-row md:items-center justify-between gap-3">
        <div>
          {/* The page already carries the title. This was a second <h1> with a
              louder version of the same words directly beneath the first -- two
              headings, one page, and an accessibility tree with two h1s. */}
          <p className="text-xs text-ink-dim flex items-center gap-2">
            Events, scenarios and groups of related events, as they arrive.
          </p>
        </div>

        {/* Search & Filter Inputs */}
        <div className="flex items-center gap-2">
          <Input
            label="Search events, tickers and entities"
            hideLabel
            size="sm"
            containerClassName="w-64"
            className="font-mono"
            type="text"
            placeholder="Search events or companies"
            value={searchQuery}
            onChange={(e) => setSearchQuery(e.target.value)}
          />
        </div>
      </div>

      {/* Main Mode Tabs */}
      <div className="flex flex-wrap items-center justify-between gap-2 border-b border-line pb-2">
        <div className="flex items-center gap-2">
          {mainTabs.map((tab) => (
            <Button key={tab.id} size="sm" pressed={activeTab === tab.id} onClick={() => setActiveTab(tab.id)}>
              {tab.label} ({tab.count ?? ABSENT})
            </Button>
          ))}
        </div>

        {/* Sub-domain filters (Only visible in Live Stream tab) */}
        {activeTab === 'events' && (
          <div className="flex flex-wrap items-center gap-1 py-1 text-micro">
            {domainTabs.map((d) => (
              <button
                key={d.id}
                onClick={() => setSelectedDomain(d.id)}
                aria-pressed={selectedDomain === d.id}
                className={`px-2.5 py-1 rounded transition-colors cursor-pointer font-bold ${
                  selectedDomain === d.id
                    ? 'bg-accent-dim text-accent border border-line-accent'
                    : 'text-ink-dim hover:text-ink hover:bg-raised'
                }`}
              >
                {d.label}
              </button>
            ))}
          </div>
        )}

        {/* Scenario Status filter (Only visible in AI Scenarios tab) */}
        {activeTab === 'scenarios' && (
          <div className="flex items-center gap-1 text-micro">
            {['all', 'HYPOTHESIS', 'CONFIRMED', 'MONITORING'].map((status) => (
              <button
                key={status}
                onClick={() => setScenarioStatus(status)}
                aria-pressed={scenarioStatus === status}
                className={`px-2 py-0.5 rounded font-bold cursor-pointer ${
                  scenarioStatus === status
                    ? 'bg-accent-dim text-accent border border-line-accent'
                    : 'text-ink-dim hover:text-ink'
                }`}
              >
                {status}
              </button>
            ))}
          </div>
        )}
      </div>

      {/* TAB CONTENT: Live Stream */}
      {activeTab === 'events' && selectedDomain === 'all' && (
        <Button size="sm" pressed={withMarkets} onClick={() => setWithMarkets((v) => !v)} className="self-start rounded-full px-3 py-1 text-xs aria-pressed:border-accent aria-pressed:bg-accent-dim aria-pressed:text-ink">
          {withMarkets ? 'Showing market ticks and betting odds' : 'Also show market ticks and betting odds'}
        </Button>
      )}
      {activeTab === 'events' && (
        <div className="grid grid-cols-1 gap-3">
          {sortedEvents.length === 0 ? (
            <div className="border-t border-line py-3 col-span-full text-center text-ink-dim text-xs">
              {emptyEventsWords({
                waiting: waitingSources,
                failed: failedSources,
                sources: eventSources.length,
                connected,
                narrowed: Boolean(searchQuery) || eventSources.some((s) => (s.data?.length ?? 0) > 0),
              })}
            </div>
          ) : (
            sortedEvents.map((e) => <EventRow key={e.event_id} e={e} onClick={handleEventClick} />)
          )}
        </div>
      )}

      {/* TAB CONTENT: AI Scenarios */}
      {activeTab === 'scenarios' && <WhatIf />}
      {activeTab === 'scenarios' && (
        <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
          {!scenarios || scenarios.length === 0 ? (
            <div className="border-t border-line py-3 col-span-full text-center text-ink-dim text-xs">
              {/* Not the same statement as "the request failed", and this line
                  was making it for both. The status filter returned a 500 on
                  every request for as long as it existed -- the SQL called
                  Cypher's toLower() -- and each of the four status tabs
                  reported that the platform had nothing to say. */}
              {describeApiError(scenariosError) ?? (scenarios ? 'No active scenarios.' : 'Loading scenarios…')}
            </div>
          ) : (
            scenarios.map((s) => (
              <div
                key={s.scenario_id}
                onClick={() => setSelectedScenario(s)}
                className="p-4 rounded-md bg-inset border border-line hover:border-line-accent transition-all cursor-pointer space-y-2 group glass-panel-hover font-mono"
              >
                <div className="flex items-center justify-between text-micro">
                  <span className="px-2 py-0.5 rounded bg-accent-dim text-accent font-bold border border-line-accent">
                    {s.status || 'HYPOTHESIS'}
                  </span>
                  <ModelEstimate value={s.confidence_overall} />
                </div>
                <h3 className="text-xs font-bold text-ink group-hover:text-accent transition-colors font-sans line-clamp-2 leading-snug">
                  {s.headline}
                </h3>
                <p className="text-micro text-ink-dim font-sans line-clamp-2 leading-tight">
                  {withoutStaleConfidence(s.narrative_summary)}
                </p>
                <div className="pt-2 flex items-center justify-between text-micro text-ink-dim border-t border-line">
                  <span>
                    Entity:{' '}
                    <span className="text-caution font-bold">
                      {s.primary_entity_name || 'Several subjects'}
                    </span>
                  </span>
                  <span>
                    <ClockTime value={s.updated_at || s.created_at} />
                  </span>
                </div>
              </div>
            ))
          )}
        </div>
      )}

      {/* TAB CONTENT: Raw Correlations */}
      {activeTab === 'correlations' && (
        <div className="space-y-3">
          <div role="group" aria-label="Which alerts to show" className="flex flex-wrap items-center gap-1.5">
            {ALERT_KINDS.map((k) => (
              <Button key={k.id} variant={alertKind === k.id ? 'secondary' : 'outline'} size="sm" pressed={alertKind === k.id} title={k.hint} onClick={() => setAlertKind(k.id)}>
                {k.label}
                {correlations ? ` (${filterAlerts(correlations, k.id).length})` : ''}
              </Button>
            ))}
          </div>
          {alertKind === 'patterns' && correlations ? (
            <PatternList alerts={shownAlerts} />
          ) : (
          <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
            {!correlations || shownAlerts.length === 0 ? (
              <div className="border-t border-line py-3 col-span-full text-center text-ink-dim text-xs">
                {describeApiError(correlationsError) ??
                  (!correlations ? 'Loading alerts…' : correlations.length > 0 ? 'No alerts of this kind right now.' : 'No correlation clusters yet.')}
              </div>
            ) : (
              foldAlerts(shownAlerts).map((f) => <CorrelationCard key={f.lead.correlation_id} c={f.lead} others={f.others} grades={producerGrades?.clustered} />)
            )}
          </div>
          )}
        </div>
      )}

      {/* Event Detail Forensic Inspector Modal */}
      {selectedEvent && (
        <div
          className="fixed inset-0 z-50 bg-black/80 flex items-center justify-center p-4"
          {...eventDialog.overlayProps}
        >
          <div
            className="bg-raised border border-accent/40 rounded-md max-w-2xl w-full p-5 space-y-4 shadow-panel max-h-[85vh] overflow-y-auto"
            {...eventDialog.panelProps}
          >
            <div className="flex items-center justify-between border-b border-line pb-3">
              <div className="flex items-center gap-2">
                <span
                  className={`px-2 py-0.5 rounded text-micro font-bold border ${getDomainMeta(selectedEvent.type).badgeStyle}`}
                >
                  {getDomainMeta(selectedEvent.type).icon} {getDomainMeta(selectedEvent.type).label}
                </span>
                <span className="text-xs font-semibold text-accent">Event detail</span>
              </div>
              <button
                onClick={() => {
                  setSelectedEvent(null);
                  setFullEventDetail(null);
                }}
                className="text-ink-dim hover:text-ink text-sm font-bold px-2 py-0.5 rounded bg-overlay cursor-pointer"
              >
                CLOSE
              </button>
            </div>

            <div className="space-y-3 text-xs">
              <div>
                <span className="text-ink-dim block mb-0.5">Event headline:</span>
                <p className="text-ink font-bold font-sans text-sm">
                  {plainEventText(formatEnglishHeadline(selectedEvent))}
                </p>
              </div>

              {selectedEvent.summary && (
                <div>
                  <span className="text-ink-dim block mb-0.5">Summary</span>
                  <p className="border-t border-line py-3 text-ink font-sans text-xs leading-relaxed">
                    {selectedEvent.summary}
                  </p>
                </div>
              )}

              {/* The corpus has held an embedding for every enriched event
                  since the platform was built, and until now nothing could ask
                  it anything. This is the question the index exists for. */}
              <div className="border-t border-line py-3">
                <SimilarEvents
                  eventId={selectedEvent.event_id}
                  domain={resolveEventDomain(selectedEvent)}
                />
              </div>

              <div className="grid grid-cols-2 gap-2 py-3 border-t border-line">
                <div>
                  <span className="text-ink-dim">Event ID:</span>{' '}
                  <span className="text-accent font-bold block truncate">
                    {selectedEvent.event_id}
                  </span>
                </div>
                <div>
                  <span className="text-ink-dim">Source:</span>{' '}
                  <span className="text-accent font-bold block">
                    {getCleanSource(selectedEvent) || 'unattributed'}
                  </span>
                </div>
                {companyNewsTone(selectedEvent) ? (
                  <div>
                    <span className="text-ink-dim">Tone of the wording:</span>{' '}
                    <span className="text-ink font-bold block">
                      {companyNewsTone(selectedEvent)?.label}
                    </span>
                  </div>
                ) : (
                  <div>
                    <span className="text-ink-dim">Anomaly score:</span>{' '}
                    <span className="text-caution font-bold block">
                      {fixed(selectedEvent.anomaly_score, 2)}
                    </span>
                  </div>
                )}
                <div>
                  <span className="text-ink-dim">Time:</span>{' '}
                  <span className="text-ink block">
                    {new Date(selectedEvent.occurred_at).toUTCString()}
                  </span>
                </div>
                <div>
                  <span className="text-ink-dim">About:</span>{' '}
                  <span className="text-positive font-bold block">
                    {entityLabel(selectedEvent) || 'N/A'}
                  </span>
                </div>
                <div>
                  <span className="text-ink-dim">Region:</span>{' '}
                  <span className="text-accent font-bold block">
                    {selectedEvent.region || 'Global'}
                  </span>
                </div>
              </div>

              {/* Structured event metadata with raw fields folded */}
              <div className="space-y-2 border-t border-line pt-3">
                <div className="flex items-center justify-between text-micro">
                  <span className="font-semibold text-ink">Recorded details</span>
                  <span className="font-mono text-ink-mute">{isLoadingDetail ? 'Refreshing…' : 'Live record'}</span>
                </div>
                {isLoadingDetail ? (
                  <div className="py-3 text-ink-dim text-center animate-pulse">
                    Loading full event record...
                  </div>
                ) : (
                  <div className="space-y-2">
                    <dl className="grid grid-cols-2 gap-x-4 gap-y-1 text-micro">
                      <div>
                        <dt className="text-ink-mute">Event type</dt>
                        <dd className="font-mono text-ink">{(selectedEvent.type || 'event').replace(/_/g, ' ')}</dd>
                      </div>
                      <div>
                        <dt className="text-ink-mute">Event ID</dt>
                        <dd className="truncate font-mono text-ink" title={selectedEvent.event_id}>{selectedEvent.event_id}</dd>
                      </div>
                    </dl>
                    <Disclosure label="recorded fields">
                      <div className="max-h-64 overflow-y-auto">
                        <DataGrid data={fullEventDetail || selectedEvent} omit={['raw_payload']} />
                      </div>
                    </Disclosure>
                  </div>
                )}
              </div>
            </div>

            <div className="pt-2">
              <button
                onClick={() => {
                  setSelectedEvent(null);
                  setFullEventDetail(null);
                }}
                className="w-full py-2 bg-raised text-accent border border-line rounded-lg text-xs font-bold hover:bg-overlay transition-colors cursor-pointer"
              >
                Close
              </button>
            </div>
          </div>
        </div>
      )}

      {/* Scenario Detail Modal */}
      {selectedScenario && (
        <div
          className="fixed inset-0 z-50 bg-black/80 flex items-center justify-center p-4"
          {...scenarioDialog.overlayProps}
        >
          <div
            className="bg-inset border border-line-accent rounded-md max-w-2xl w-full p-5 space-y-4 shadow-panel max-h-[85vh] overflow-y-auto"
            {...scenarioDialog.panelProps}
          >
            <div className="flex items-center justify-between border-b border-line pb-3">
              <div className="flex items-center gap-2">
                <span className="text-xl">
                  <IconModel className="inline-block shrink-0" />
                </span>
                <span className="text-xs font-semibold text-accent">
                  Scenario review
                </span>
              </div>
              <button
                onClick={() => setSelectedScenario(null)}
                className="text-ink-dim hover:text-ink text-sm font-bold px-2 py-0.5 rounded bg-overlay cursor-pointer"
              >
                CLOSE
              </button>
            </div>

            <div className="space-y-3 text-xs">
              <div className="border-t border-ink py-3 flex items-center justify-between">
                <div>
                  <span className="text-ink-dim block text-micro">Scenario status:</span>
                  <span className="text-accent font-bold text-sm">
                    {selectedScenario.status || 'HYPOTHESIS'}
                  </span>
                </div>
                <div className="text-right">
                  <ModelEstimate value={selectedScenario.confidence_overall} stacked />
                </div>
              </div>

              <div>
                <span className="text-accent font-bold block mb-1">Headline:</span>
                <h3 className="text-sm font-bold text-ink font-sans">
                  {selectedScenario.headline}
                </h3>
              </div>

              {selectedScenario.primary_entity_name && (
                <div>
                  <span className="text-ink-dim block mb-0.5">About:</span>
                  <span className="text-caution font-bold">
                    {selectedScenario.primary_entity_name}
                  </span>
                </div>
              )}

              <div>
                <span className="text-ink-dim block mb-1">Strategic significance:</span>
                <p className="border-t border-line py-3 text-ink leading-relaxed font-sans">
                  {selectedScenario.significance}
                </p>
              </div>

              {selectedScenario.confidence_rationale && (
                <div>
                  <span className="text-ink-dim block mb-1">Why the model chose that figure:</span>
                  <p className="text-ink-dim bg-page p-3 rounded border border-line text-micro leading-relaxed">
                    {selectedScenario.confidence_rationale}
                  </p>
                </div>
              )}

              <ScenarioPaths scenario={selectedScenario} />

              <ScenarioRecord scenarioId={selectedScenario.scenario_id} />

              <ScenarioResearch research={selectedScenario.research} />

              {selectedScenario.scenario_id && <ScenarioProvenance scenarioId={selectedScenario.scenario_id} />}

              {selectedScenarioTrail.length > 0 && (
                <div>
                  <span className="text-accent font-bold block mb-1">
                    Evidence from the AI analysts:
                  </span>
                  <div className="py-2.5 border-t border-line space-y-1 text-micro">
                    {selectedScenarioTrail.map((item, idx) => (
                      <div
                        key={idx}
                        className="flex items-center justify-between border-b border-line pb-1"
                      >
                        <span className="text-ink font-bold">{item.agent_name}</span>
                        <span className="text-ink-dim">
                          Dir:{' '}
                          <span className="text-caution font-bold">
                            {item.direction || 'neutral'}
                          </span>{' '}
                          | Conviction:{' '}
                          <span className="text-positive font-bold">
                            {(item.conviction ?? item.score ?? 0).toFixed(2)}
                          </span>
                        </span>
                      </div>
                    ))}
                  </div>
                </div>
              )}
            </div>

            <div className="pt-2">
              <button
                onClick={() => setSelectedScenario(null)}
                className="w-full py-2 bg-accent-dim text-accent border border-line-accent rounded-lg text-xs font-bold hover:bg-accent-dim transition-colors cursor-pointer"
              >
                Dismiss review
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
