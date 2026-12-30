'use client';

/**
 * Scenario evidence provenance (`scenario_trails`) and vol-adjusted move base rates (`scenario_claims`).
 * Shows how often a stock makes the claimed move on its own, and lets readers filter and highlight
 * sentence-level provenance (`traced | named | projected | unsupported | general`) with `[E#]` links.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { formatPercent } from '../lib/format';
import { Button } from './ui/Button';
import { StockLink } from './StockDrawer';

export interface ScenarioClaim {
  n: number;
  hypothesis: number;
  polarity: string;
  ticker: string | null;
  text: string;
  status: string;
  observed: number | null;
  move_chance: number | null;
  move_chance_plain: number | null;
  sessions: number | null;
  base_day: string | null;
  decided_on: string | null;
}

export interface TrailSentence {
  text?: string;
  sentence?: string;
  kind?: string;
  status?: string;
  tag?: string;
  items?: string[];
  refs?: string[];
  evidence?: string[];
}

export interface TrailEvidenceItem {
  id?: string;
  kind?: string;
  text?: string;
  headline?: string;
  event_id?: string | null;
}

export interface ScenarioProvenanceResponse {
  scenario_id: string;
  trail:
    | {
        statements?: TrailSentence[];
        sentences?: TrailSentence[];
        items?: Record<string, string | TrailEvidenceItem> | TrailEvidenceItem[];
      }
    | TrailSentence[]
    | null;
  claims: ScenarioClaim[];
  unavailable: string[];
}

const KIND_TONE: Record<string, string> = {
  traced: 'border-positive/40 bg-positive/10 text-positive',
  named: 'border-accent/40 bg-accent/10 text-accent',
  projected: 'border-caution/40 bg-caution/10 text-caution',
  unsupported: 'border-negative/40 bg-negative/10 text-negative',
  general: 'border-line bg-inset text-ink-mute',
};

function extractSentences(trail: ScenarioProvenanceResponse['trail']): TrailSentence[] {
  if (!trail) return [];
  if (Array.isArray(trail)) return trail;
  if (Array.isArray(trail.statements)) return trail.statements;
  if (Array.isArray(trail.sentences)) return trail.sentences;
  return [];
}

function itemText(val: string | TrailEvidenceItem | undefined): string {
  if (!val) return '';
  if (typeof val === 'string') return val;
  const label = val.text ?? val.headline ?? '';
  const prefix = val.kind ? `${val.kind}: ` : '';
  return label ? `${prefix}${label}` : '';
}

function extractEvidenceMap(trail: ScenarioProvenanceResponse['trail']): Record<string, string> {
  if (!trail || Array.isArray(trail) || !trail.items) return {};
  const out: Record<string, string> = {};
  if (Array.isArray(trail.items)) {
    for (const item of trail.items) {
      const txt = itemText(item);
      if (item.id && txt) out[item.id] = txt;
    }
    return out;
  }
  for (const [k, v] of Object.entries(trail.items)) {
    const txt = itemText(v);
    if (txt) out[k] = txt;
  }
  return out;
}

export default function ScenarioProvenance({ scenarioId }: { scenarioId: string }) {
  const [filterKind, setFilterKind] = React.useState<string>('all');
  const [pickedRef, setPickedRef] = React.useState<string | null>(null);
  React.useEffect(() => {
    setFilterKind('all');
    setPickedRef(null);
  }, [scenarioId]);
  const { data, error } = useSWR<ScenarioProvenanceResponse>(
    scenarioId ? `/scenarios/${encodeURIComponent(scenarioId)}/provenance` : null,
    fetcher,
    { revalidateOnFocus: false },
  );

  if (error && !data) {
    return (
      <section aria-label="Base rates and sentence provenance" className="border-t border-line pt-3 text-micro text-ink-mute">
        Sentence provenance could not be loaded for this scenario.
      </section>
    );
  }
  if (!data) return null;
  const sentences = extractSentences(data.trail);
  const evidenceMap = extractEvidenceMap(data.trail);
  const claims = data.claims ?? [];
  if (claims.length === 0 && sentences.length === 0) {
    if ((data.unavailable?.length ?? 0) > 0) {
      return (
        <section aria-label="Base rates and sentence provenance" className="border-t border-line pt-3 text-micro text-ink-mute">
          Sentence provenance is temporarily unavailable ({data.unavailable?.join(', ')}).
        </section>
      );
    }
    return null;
  }

  const kinds = [...new Set(sentences.map((s) => String(s.kind ?? s.status ?? s.tag ?? 'general').toLowerCase()))];
  const visibleSentences =
    filterKind === 'all'
      ? sentences
      : sentences.filter((s) => String(s.kind ?? s.status ?? s.tag ?? 'general').toLowerCase() === filterKind);

  return (
    <section aria-label="Base rates and sentence provenance" className="space-y-3 border-t border-line pt-3">
      {claims.length > 0 && (
        <div className="space-y-2">
          <div className="text-xs font-semibold text-ink">Checkable claims &amp; base rates</div>
          <ul className="space-y-1.5">
            {claims.slice(0, 8).map((c) => {
              const chance = c.move_chance ?? c.move_chance_plain;
              const chanceTone =
                chance == null
                  ? 'text-ink-mute'
                  : chance >= 0.4
                    ? 'text-caution'
                    : 'text-positive';
              return (
                <li key={`${c.hypothesis}-${c.n}`} className="rounded border border-line bg-inset/60 p-2.5 space-y-1 text-micro">
                  <div className="flex flex-wrap items-baseline justify-between gap-2">
                    <span className="font-semibold text-ink">
                      {c.ticker ? <StockLink ticker={c.ticker} className="font-mono text-accent hover:underline" /> : null}
                      {c.ticker ? ' · ' : ''}
                      {c.polarity || 'claim'} ({c.status})
                    </span>
                    {chance != null && (
                      <span className={`font-mono tabular-nums ${chanceTone}`}>
                        {formatPercent(chance, { from: 'ratio', decimals: 0 })} of the time this stock moves that far anyway
                      </span>
                    )}
                  </div>
                  <p className="text-ink-dim">{c.text}</p>
                </li>
              );
            })}
          </ul>
        </div>
      )}

      {sentences.length > 0 && (
        <div className="space-y-2">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <span className="text-xs font-semibold text-ink">Sentence-level evidence trail</span>
            <div className="flex flex-wrap gap-1" role="group" aria-label="Filter provenance kind">
              <Button size="sm" variant="ghost" pressed={filterKind === 'all'} onClick={() => setFilterKind('all')}>
                All ({sentences.length})
              </Button>
              {kinds.map((k) => (
                <Button key={k} size="sm" variant="ghost" pressed={filterKind === k} onClick={() => setFilterKind(k)}>
                  {k}
                </Button>
              ))}
            </div>
          </div>
          <ul className="space-y-1.5 text-micro">
            {visibleSentences.slice(0, 12).map((s, idx) => {
              const kind = String(s.kind ?? s.status ?? s.tag ?? 'general').toLowerCase();
              const refs = s.items ?? s.refs ?? s.evidence ?? [];
              const text = s.text ?? s.sentence ?? '';
              return (
                <li key={`${kind}-${idx}`} className="rounded border border-line/70 bg-page px-2.5 py-2 space-y-1">
                  <div className="flex flex-wrap items-center gap-1.5">
                    <span className={`rounded border px-1.5 py-0.5 font-mono ${KIND_TONE[kind] ?? KIND_TONE.general}`}>
                      {kind}
                    </span>
                    {refs.map((ref) => (
                      <button
                        key={ref}
                        type="button"
                        onClick={() => setPickedRef(pickedRef === ref ? null : ref)}
                        className={`cursor-pointer rounded border px-1.5 py-0.5 font-mono transition-colors ${
                          pickedRef === ref ? 'border-accent bg-accent/15 text-accent' : 'border-line text-ink-dim hover:text-ink'
                        }`}
                      >
                        [{ref}]
                      </button>
                    ))}
                  </div>
                  <p className="text-ink-dim">{text}</p>
                </li>
              );
            })}
          </ul>
          {pickedRef && (
            <div className="rounded border border-accent/40 bg-accent/10 px-2.5 py-2 text-micro text-ink">
              <span className="font-mono font-semibold text-accent">[{pickedRef}]</span>{' '}
              {evidenceMap[pickedRef] || 'Referenced prompt evidence item.'}
            </div>
          )}
        </div>
      )}
    </section>
  );
}
