'use client';

/**
 * Follow the Entity: canonical cross-registry identifiers (CIK, LEI, IMO, ICAO24, UEI, DUNS),
 * sanctions flags, SEC Exhibit 21 subsidiaries, linked vessels/aircraft, material federal awards,
 * and sourced maritime/chokepoint exposure (Helped vs. Hurt).
 */

import React from 'react';
import Link from 'next/link';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { ABSENT, formatCurrency, formatNumber, formatPercent } from '../lib/format';
import { Badge, type BadgeVariant } from './ui/Badge';
import { POLL } from './ui/DataProvider';
import { Disclosure } from './ui/Disclosure';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

export interface CanonicalEntityRow {
  canonical_id: string;
  name: string;
  entity_type: string;
  cik: string | null;
  lei: string | null;
  imo: string | null;
  icao24: string | null;
  uei: string | null;
  duns: string | null;
  ticker: string | null;
  parent_ticker: string | null;
  sanctioned: boolean;
  sanction_programs: string[];
  source: string | null;
  updated_at: string | null;
}

export interface PlaceExposureRow {
  place: string;
  place_name: string;
  side: 'helped' | 'hurt' | 'both';
  reason: string;
  source: string;
  checked: string;
}

export interface EntityGraphResponse {
  ticker: string;
  entities: CanonicalEntityRow[];
  subsidiaries: Array<{
    name: string;
    jurisdiction: string | null;
    relationship: string | null;
    lei: string | null;
    source: string | null;
    confidence: number | null;
  }>;
  vessels: Array<{
    ship_key: string;
    imo: string | null;
    mmsi: string | null;
    name: string | null;
    vessel_type: string | null;
    flag: string | null;
    length_m: number | null;
    dwt: number | null;
    destination: string | null;
    last_seen: string | null;
    last_speed: number | null;
    last_source: string | null;
  }>;
  aircraft: Array<{
    sighting_id: string;
    kind: string;
    icao_hex: string;
    tail_number: string | null;
    callsign: string | null;
    aircraft_type: string | null;
    operator: string | null;
    alt_ft: number | null;
    observed_date: string | null;
  }>;
  contracts: Array<{
    award_id: string;
    recipient_name: string;
    awarding_agency: string;
    sub_agency: string | null;
    award_usd: number | null;
    revenue_pct: number | null;
    tier: string | null;
    start_date: string | null;
    description: string | null;
  }>;
  grants: Array<{
    award_id: string;
    recipient: string;
    agency: string;
    award_kind: string;
    amount_usd: number | null;
    start_date: string | null;
    description: string | null;
  }>;
  place_exposures: PlaceExposureRow[];
  sanctioned: boolean;
  sanction_programs: string[];
  unavailable: string[];
}

const SIDE_BADGE: Record<PlaceExposureRow['side'], { variant: BadgeVariant; label: string }> = {
  helped: { variant: 'success', label: 'Helped by disruption' },
  hurt: { variant: 'anomaly', label: 'Hurt by disruption' },
  both: { variant: 'warning', label: 'Mixed exposure' },
};

export function EntityRosettaView({ data }: { data: EntityGraphResponse }) {
  const primary = data.entities[0] ?? null;
  const idPairs: Array<{ label: string; value: string }> = [];
  if (primary) {
    if (primary.cik) idPairs.push({ label: 'CIK', value: primary.cik });
    if (primary.lei) idPairs.push({ label: 'LEI', value: primary.lei });
    if (primary.uei) idPairs.push({ label: 'UEI', value: primary.uei });
    if (primary.duns) idPairs.push({ label: 'DUNS', value: primary.duns });
    if (primary.imo) idPairs.push({ label: 'IMO', value: primary.imo });
    if (primary.icao24) idPairs.push({ label: 'ICAO24', value: primary.icao24 });
  }

  const hasAny =
    data.entities.length > 0 ||
    data.subsidiaries.length > 0 ||
    data.vessels.length > 0 ||
    data.aircraft.length > 0 ||
    data.contracts.length > 0 ||
    data.grants.length > 0 ||
    data.place_exposures.length > 0;

  return (
    <section
      aria-label={`Entity Rosetta Stone for ${data.ticker}`}
      className="rounded-md border border-line bg-raised p-4 space-y-4"
    >
      <div className="flex flex-wrap items-start justify-between gap-2">
        <div>
          <h3 className="text-head font-bold leading-tight text-ink">Follow the entity</h3>
          <p className="text-xs text-ink-dim">
            Cross-registry identifiers, subsidiaries, physical fleet/aircraft links, federal awards, and sourced chokepoint exposure.
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-1.5">
          {data.sanctioned && (
            <Badge variant="anomaly">
              Sanctions match{data.sanction_programs.length ? ` (${data.sanction_programs.join(', ')})` : ''}
            </Badge>
          )}
          {data.unavailable.length > 0 && (
            <Badge variant="warning">Partial ({data.unavailable.length} unavailable)</Badge>
          )}
        </div>
      </div>

      {!hasAny ? (
        <p className="text-xs text-ink-mute">
          No cross-registry entity identifiers, physical assets, or sourced chokepoint exposures are stored for {data.ticker} yet.
        </p>
      ) : (
        <>
          {idPairs.length > 0 && (
            <div className="flex flex-wrap gap-2">
              {idPairs.map((pair) => (
                <span
                  key={pair.label}
                  className="inline-flex items-center gap-1.5 rounded-md border border-line bg-inset px-2.5 py-1 text-xs"
                >
                  <span className="text-ink-mute">{pair.label}</span>
                  <span className="font-mono text-ink">{pair.value}</span>
                </span>
              ))}
              {primary?.parent_ticker && primary.parent_ticker !== data.ticker && (
                <Link
                  href={`/stock/${encodeURIComponent(primary.parent_ticker)}`}
                  className="inline-flex items-center gap-1.5 rounded-md border border-line bg-inset px-2.5 py-1 text-xs text-accent hover:underline"
                >
                  Parent: {primary.parent_ticker}
                </Link>
              )}
            </div>
          )}

          {data.place_exposures.length > 0 && (
            <div className="space-y-2">
              <h4 className="text-sm font-semibold text-ink">Maritime and chokepoint exposure</h4>
              <ul className="space-y-2">
                {data.place_exposures.map((exp, idx) => {
                  const cfg = SIDE_BADGE[exp.side] ?? SIDE_BADGE.both;
                  const safeUrl = /^https?:\/\//i.test(exp.source) ? exp.source : null;
                  return (
                    <li
                      key={`${exp.place}-${exp.side}-${idx}`}
                      className="rounded-lg border border-line bg-inset p-3 text-xs space-y-1"
                    >
                      <div className="flex flex-wrap items-center justify-between gap-2">
                        <div className="flex flex-wrap items-center gap-2">
                          <Link
                            href={`/places/${encodeURIComponent(exp.place)}`}
                            className="font-semibold text-accent hover:underline"
                          >
                            {exp.place_name}
                          </Link>
                          <Badge variant={cfg.variant}>{cfg.label}</Badge>
                        </div>
                        <span className="font-mono text-ink-mute">Checked {exp.checked}</span>
                      </div>
                      <p className="text-ink-dim leading-snug">{exp.reason}</p>
                      {safeUrl && (
                        <a
                          href={safeUrl}
                          target="_blank"
                          rel="noopener noreferrer"
                          className="inline-block text-accent hover:underline"
                        >
                          Read source
                        </a>
                      )}
                    </li>
                  );
                })}
              </ul>
            </div>
          )}

          <div className="space-y-1.5">
            {data.vessels.length > 0 && (
              <Disclosure variant="row" label={`Linked vessels (${data.vessels.length})`}>
                <ul className="divide-y divide-line/60">
                  {data.vessels.map((v) => (
                    <li key={v.ship_key} className="flex flex-wrap items-center justify-between gap-2 py-1.5 text-xs">
                      <div className="min-w-0">
                        <span className="font-semibold text-ink">{v.name || v.ship_key}</span>
                        <span className="ml-2 text-ink-dim">
                          {[v.vessel_type, v.flag, v.imo ? `IMO ${v.imo}` : null].filter(Boolean).join(' · ')}
                        </span>
                      </div>
                      <span className="font-mono text-ink-mute">
                        {v.destination ? `Dest: ${v.destination}` : ABSENT}
                        {v.last_speed != null ? ` · ${formatNumber(v.last_speed, { decimals: 1 })} kn` : ''}
                      </span>
                    </li>
                  ))}
                </ul>
              </Disclosure>
            )}

            {data.aircraft.length > 0 && (
              <Disclosure variant="row" label={`Tracked aircraft (${data.aircraft.length})`}>
                <ul className="divide-y divide-line/60">
                  {data.aircraft.map((a) => (
                    <li key={a.sighting_id} className="flex flex-wrap items-center justify-between gap-2 py-1.5 text-xs">
                      <div className="min-w-0">
                        <span className="font-mono font-semibold text-ink">{a.tail_number || a.callsign || a.icao_hex}</span>
                        <span className="ml-2 text-ink-dim">
                          {[a.aircraft_type, a.operator, a.kind].filter(Boolean).join(' · ')}
                        </span>
                      </div>
                      <span className="font-mono text-ink-mute">
                        {a.observed_date || ABSENT}
                        {a.alt_ft != null ? ` · ${formatNumber(a.alt_ft, { decimals: 0 })} ft` : ''}
                      </span>
                    </li>
                  ))}
                </ul>
              </Disclosure>
            )}

            {data.subsidiaries.length > 0 && (
              <Disclosure variant="row" label={`Subsidiaries (${data.subsidiaries.length})`}>
                <ul className="divide-y divide-line/60">
                  {data.subsidiaries.map((s) => (
                    <li key={`${s.name}-${s.jurisdiction ?? ''}`} className="flex flex-wrap items-center justify-between gap-2 py-1.5 text-xs">
                      <span className="text-ink">{s.name}</span>
                      <span className="font-mono text-ink-mute">
                        {[s.jurisdiction, s.lei].filter(Boolean).join(' · ') || ABSENT}
                      </span>
                    </li>
                  ))}
                </ul>
              </Disclosure>
            )}

            {(data.contracts.length > 0 || data.grants.length > 0) && (
              <Disclosure
                variant="row"
                label={`Material federal contracts and grants (${data.contracts.length + data.grants.length})`}
              >
                <ul className="divide-y divide-line/60">
                  {data.contracts.map((c) => (
                    <li key={c.award_id} className="flex flex-wrap items-center justify-between gap-2 py-1.5 text-xs">
                      <div className="min-w-0">
                        <span className="font-semibold text-ink">{c.awarding_agency}</span>
                        {c.description && <span className="ml-2 text-ink-dim">{c.description}</span>}
                      </div>
                      <span className="shrink-0 font-mono text-ink">
                        {c.award_usd != null ? formatCurrency(c.award_usd) : ABSENT}
                        {c.revenue_pct != null && (
                          <span className="ml-1.5 text-positive">
                            ({formatPercent(c.revenue_pct, { decimals: 1 })} rev)
                          </span>
                        )}
                      </span>
                    </li>
                  ))}
                  {data.grants.map((g) => (
                    <li key={g.award_id} className="flex flex-wrap items-center justify-between gap-2 py-1.5 text-xs">
                      <div className="min-w-0">
                        <span className="font-semibold text-ink">{g.agency}</span>
                        <span className="ml-2 text-ink-dim">{g.description || g.award_kind}</span>
                      </div>
                      <span className="shrink-0 font-mono text-ink">
                        {g.amount_usd != null ? formatCurrency(g.amount_usd) : ABSENT}
                      </span>
                    </li>
                  ))}
                </ul>
              </Disclosure>
            )}
          </div>
        </>
      )}
    </section>
  );
}

export function EntityRosettaCard({ ticker }: { ticker: string }) {
  const { data, error, mutate } = useSWR<EntityGraphResponse>(
    `/stocks/${encodeURIComponent(ticker)}/entity-graph`,
    fetcher,
    { refreshInterval: POLL.rare },
  );

  if (failedWithout(error, data)) {
    return <PanelError inline what="the entity registry links" onRetry={() => void mutate()} />;
  }
  if (!data) {
    return <LoadingLines lines={3} label={`Loading entity registry for ${ticker}`} />;
  }
  return <EntityRosettaView data={data} />;
}

export default EntityRosettaCard;
