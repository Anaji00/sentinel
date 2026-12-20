'use client';

/**
 * Watchlight Surveillance-to-Stock Alpha Bridge & Agency Oversight Scorecard.
 *
 * Bridges public surveillance procurement / oversight records directly to listed equities:
 *   - GET /civic/vendor-watchlist        (8 public vendors: PLTR, AXON, MSI, SSTI, LDOS, BAH, CACI, SAIC)
 *   - GET /civic/vendor-bridge/{ticker}  (single-stock civic procurement & backlash card for /stock/[ticker])
 *   - GET /civic/agency-scorecard        (A–F oversight grade lookup by police department + state)
 */

import React from 'react';
import Link from 'next/link';
import useSWR from 'swr';
import { Shield, Search, AlertCircle } from 'lucide-react';
import { fetcher } from '../lib/api';
import { POLL } from './ui/DataProvider';
import { formatCurrency } from '../lib/format';
import { CopyReceiptButton, type ReceiptPayload } from './ui/CopyReceiptButton';
import { Button } from './ui/Button';
import { Input } from './ui/Input';

export const SURVEILLANCE_VENDOR_TICKERS = new Set([
  'PLTR',
  'AXON',
  'MSI',
  'SSTI',
  'LDOS',
  'BAH',
  'CACI',
  'SAIC',
]);

interface VendorBridgeRow {
  ticker: string;
  vendor: string;
  civic_backlash_risk: number;
  public_contract_momentum: number;
  posture: string;
  agency_count: number;
  ccops_covered_agencies: number;
  civil_rights_dockets: number;
  federal_contracts_usd: number;
  /** Which contracts the amount counts; broad suppliers are Homeland Security and Justice only. */
  federal_contracts_scope?: string | null;
  lobbying_usd: number;
  departed_portals?: number;
}

interface VendorWatchlistResponse {
  vendor_count: number;
  high_backlash_count: number;
  vendors: VendorBridgeRow[];
}

interface AgencyScorecardResponse {
  agency: string;
  state: string;
  oversight_grade: 'A' | 'B' | 'C' | 'D' | 'F' | string;
  footprint_score: number;
  transparency_score: number;
  technology_count: number;
  technologies: string[];
  vendor_count: number;
  vendors: string[];
  has_ice_287g: boolean;
  audit_log_present: boolean;
  out_of_state_shares: number;
  flags: string[];
}

function postureLabel(posture: string): { text: string; tone: string } {
  switch (posture) {
    case 'high_oversight_headwind':
      return { text: 'Heavy pushback', tone: 'text-negative border-negative/40 bg-negative/10' };
    case 'expanding_with_scrutiny':
      return { text: 'Growing, under scrutiny', tone: 'text-caution border-caution/40 bg-caution/10' };
    case 'rapid_public_expansion':
      return { text: 'Growing fast', tone: 'text-positive border-positive/40 bg-positive/10' };
    case 'federal_supplier':
      return { text: 'Federal supplier', tone: 'text-ink-dim border-line bg-inset' };
    default:
      return { text: 'Limited records linked', tone: 'text-ink-dim border-line bg-inset' };
  }
}

function gradeTone(grade: string): string {
  if (grade === 'A' || grade === 'B') return 'text-positive border-positive/40 bg-positive/15';
  if (grade === 'C') return 'text-caution border-caution/40 bg-caution/15';
  return 'text-negative border-negative/40 bg-negative/15';
}

/** Single-stock civic procurement & backlash card shown on /stock/[ticker] for covered vendors. */
export function VendorBridgeCard({ ticker }: { ticker: string }) {
  const sym = ticker.toUpperCase();
  const covered = SURVEILLANCE_VENDOR_TICKERS.has(sym);
  const { data, isLoading } = useSWR<VendorBridgeRow>(
    covered ? `/civic/vendor-bridge/${encodeURIComponent(sym)}` : null,
    fetcher,
    { refreshInterval: POLL.slow, revalidateOnFocus: false },
  );

  if (!covered) return null;
  if (isLoading && !data) {
    return <div className="panel p-4 h-36 animate-pulse" />;
  }
  if (!data) return null;

  const badge = postureLabel(data.posture);
  const receipt: ReceiptPayload = {
    kicker: 'WATCHLIGHT VENDOR BRIDGE',
    headline: `${data.vendor} (${data.ticker}) — ${badge.text}`,
    subtitle: `${data.agency_count} mapped agencies · ${data.ccops_covered_agencies} under CCOPS oversight`,
    stats: [
      { label: 'Public contract momentum', value: `${data.public_contract_momentum.toFixed(0)}/100`, tone: 'positive' },
      { label: 'Civic backlash risk', value: `${data.civic_backlash_risk.toFixed(0)}/100`, tone: data.civic_backlash_risk >= 50 ? 'negative' : 'caution' },
      { label: 'Federal awards', value: formatCurrency(data.federal_contracts_usd), tone: 'neutral' },
      { label: 'Civil-rights dockets', value: String(data.civil_rights_dockets), tone: data.civil_rights_dockets > 0 ? 'negative' : 'neutral' },
    ],
    source: `Sentinel /civic/vendor-bridge/${data.ticker}`,
  };

  return (
    <section className="panel p-4 space-y-3">
      <div className="flex flex-wrap items-start justify-between gap-2">
        <div>
          <div className="flex items-center gap-1.5 text-micro uppercase tracking-wider font-mono text-civic">
            <Shield className="h-3.5 w-3.5" aria-hidden="true" />
            <span>Watchlight Civic Procurement Bridge</span>
          </div>
          <h3 className="mt-0.5 text-sm font-semibold text-ink">
            {data.vendor} — public-sector footprint vs. oversight friction
          </h3>
        </div>
        <div className="flex items-center gap-2">
          <span className={`rounded border px-2 py-0.5 text-micro font-medium ${badge.tone}`}>
            {badge.text}
          </span>
          <CopyReceiptButton receipt={receipt} compact />
        </div>
      </div>

      <div className="grid grid-cols-2 sm:grid-cols-5 gap-2">
        <div className="rounded-md border border-line bg-inset px-2.5 py-2">
          <div className="text-micro text-ink-mute">Contract momentum</div>
          <div className="mt-0.5 font-mono tabular-nums text-sm font-semibold text-positive">
            {data.public_contract_momentum.toFixed(0)}/100
          </div>
        </div>
        <div className="rounded-md border border-line bg-inset px-2.5 py-2">
          <div className="text-micro text-ink-mute">Backlash risk</div>
          <div className={`mt-0.5 font-mono tabular-nums text-sm font-semibold ${data.civic_backlash_risk >= 50 ? 'text-negative' : 'text-caution'}`}>
            {data.civic_backlash_risk.toFixed(0)}/100
          </div>
        </div>
        <div className="rounded-md border border-line bg-inset px-2.5 py-2">
          <div className="text-micro text-ink-mute">Mapped agencies</div>
          <div className="mt-0.5 font-mono tabular-nums text-sm font-semibold text-ink">
            {data.agency_count}
          </div>
        </div>
        <div className="rounded-md border border-line bg-inset px-2.5 py-2" title={data.federal_contracts_scope ?? undefined}>
          <div className="text-micro text-ink-mute">Federal awards</div>
          <div className="mt-0.5 font-mono tabular-nums text-sm font-semibold text-ink">
            {formatCurrency(data.federal_contracts_usd)}
          </div>
        </div>
        <div className="rounded-md border border-line bg-inset px-2.5 py-2">
          <div className="text-micro text-ink-mute">Lobbying spend</div>
          <div className="mt-0.5 font-mono tabular-nums text-sm font-semibold text-ink">
            {formatCurrency(data.lobbying_usd)}
          </div>
        </div>
      </div>
    </section>
  );
}

/** Full multi-vendor surveillance bridge + interactive local agency A-F scorecard. */
export function SurveillanceAlphaBridge() {
  const [agencyDraft, setAgencyDraft] = React.useState('Los Angeles Police Department');
  const [stateDraft, setStateDraft] = React.useState('CA');
  const [queryAgency, setQueryAgency] = React.useState<{ agency: string; state: string }>({
    agency: 'Los Angeles Police Department',
    state: 'CA',
  });

  const { data: watchlist, isLoading: loadingWatchlist } = useSWR<VendorWatchlistResponse>(
    '/civic/vendor-watchlist',
    fetcher,
    { refreshInterval: POLL.slow, revalidateOnFocus: false },
  );

  const { data: scorecard, isLoading: loadingScore } = useSWR<AgencyScorecardResponse>(
    queryAgency.agency
      ? `/civic/agency-scorecard?agency=${encodeURIComponent(queryAgency.agency)}&state=${encodeURIComponent(queryAgency.state)}`
      : null,
    fetcher,
    { revalidateOnFocus: false },
  );

  const submitAgency = (e: React.FormEvent) => {
    e.preventDefault();
    if (!agencyDraft.trim()) return;
    setQueryAgency({
      agency: agencyDraft.trim(),
      state: stateDraft.trim().toUpperCase().slice(0, 2) || 'CA',
    });
  };

  return (
    <div className="space-y-4">
      {/* Listed surveillance vendor bridge table */}
      <section className="panel p-4 sm:p-5 space-y-3">
        <div className="flex flex-wrap items-start justify-between gap-2">
          <div>
            <div className="flex items-center gap-1.5 text-micro uppercase tracking-wider font-mono text-civic">
              <Shield className="h-3.5 w-3.5" aria-hidden="true" />
              <span>Police tech &amp; public contracts</span>
            </div>
            <h2 className="mt-1 font-serif text-xl sm:text-2xl font-normal text-ink leading-tight">
              Public surveillance vendors: contracts vs. local pushback
            </h2>
            <p className="mt-0.5 text-xs text-ink-dim max-w-2xl">
              Links police-tech deployments, local oversight laws, federal contracts, and civil-rights lawsuits to listed stocks. Dashes mean no federal awards are linked yet.
            </p>
          </div>
        </div>

        {loadingWatchlist && !watchlist ? (
          <div className="h-48 rounded-md bg-inset border border-line animate-pulse" />
        ) : watchlist?.vendors?.length ? (
          <div className="overflow-x-auto">
            <table className="w-full text-left border-collapse text-xs">
              <thead>
                <tr className="border-b border-line text-micro uppercase tracking-wider text-ink-mute">
                  <th className="py-2 pr-3 font-medium">Stock</th>
                  <th className="py-2 pr-3 font-medium">Company</th>
                  <th className="py-2 pr-3 font-medium text-right">Agencies</th>
                  <th className="py-2 pr-3 font-medium text-right">Linked awards</th>
                  <th className="py-2 pr-3 font-medium text-right">Contract score</th>
                  <th className="py-2 pr-3 font-medium text-right">Pushback</th>
                  <th className="py-2 font-medium">Status</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-line">
                {watchlist.vendors.map((v) => {
                  const badge = postureLabel(v.posture);
                  const unlinked = v.agency_count === 0 && v.federal_contracts_usd === 0;
                  return (
                    <tr key={v.ticker} className="hover:bg-inset/60">
                      <td className="py-2 pr-3 font-mono font-semibold">
                        <Link href={`/stock/${encodeURIComponent(v.ticker)}`} className="text-accent hover:underline">
                          {v.ticker}
                        </Link>
                      </td>
                      <td className="py-2 pr-3 text-ink">{v.vendor}</td>
                      <td className="py-2 pr-3 text-right font-mono tabular-nums text-ink-dim">
                        {unlinked ? '—' : v.agency_count}
                      </td>
                      <td
                        className="py-2 pr-3 text-right font-mono tabular-nums text-ink-dim"
                        title={v.federal_contracts_scope ?? undefined}
                      >
                        {v.federal_contracts_usd > 0 ? formatCurrency(v.federal_contracts_usd) : '—'}
                      </td>
                      <td className="py-2 pr-3 text-right font-mono tabular-nums text-positive">
                        {unlinked ? '—' : v.public_contract_momentum.toFixed(0)}
                      </td>
                      <td className="py-2 pr-3 text-right font-mono tabular-nums">
                        {unlinked ? (
                          <span className="text-ink-mute">—</span>
                        ) : (
                          <span className={v.civic_backlash_risk >= 50 ? 'text-negative font-semibold' : 'text-caution'}>
                            {v.civic_backlash_risk.toFixed(0)}
                          </span>
                        )}
                      </td>
                      <td className="py-2">
                        <span className={`inline-block rounded border px-1.5 py-0.5 text-micro ${badge.tone}`}>
                          {badge.text}
                        </span>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        ) : (
          <p className="text-xs text-ink-mute">No vendor bridge records returned yet.</p>
        )}
      </section>

      {/* Interactive Local Agency A–F Oversight Scorecard */}
      <section className="panel p-4 sm:p-5 space-y-3">
        <div>
          <div className="text-micro uppercase tracking-wider font-mono text-civic">
            Local Oversight Report Card
          </div>
          <h3 className="mt-0.5 font-serif text-xl text-ink">
            Grade your local police department on surveillance transparency
          </h3>
        </div>

        <form onSubmit={submitAgency} className="flex flex-wrap items-center gap-2">
          <Input
            label="Law enforcement agency name"
            hideLabel
            size="sm"
            value={agencyDraft}
            onChange={(e) => setAgencyDraft(e.target.value)}
            placeholder="e.g. Austin Police Department"
            containerClassName="flex-1 min-w-[200px]"
          />
          <Input
            label="Two-letter US state code"
            hideLabel
            size="sm"
            value={stateDraft}
            onChange={(e) => setStateDraft(e.target.value.toUpperCase().slice(0, 2))}
            placeholder="CA"
            containerClassName="w-16"
            className="font-mono uppercase text-center"
          />
          <Button variant="ghost"
            type="submit"
            className="inline-flex cursor-pointer items-center gap-1.5 rounded-md border border-civic/40 bg-civic/15 px-3 py-1.5 text-xs font-medium text-civic hover:bg-civic/25"
          >
            <Search className="h-3.5 w-3.5" aria-hidden="true" />
            <span>Grade agency</span>
          </Button>
        </form>

        {loadingScore && !scorecard ? (
          <div className="h-24 rounded-md bg-inset border border-line animate-pulse" />
        ) : scorecard ? (
          <div className="rounded-md border border-line bg-inset p-3.5 flex flex-wrap items-start gap-4">
            <div
              className={`flex h-14 w-14 shrink-0 items-center justify-center rounded-lg border font-mono text-2xl font-bold ${gradeTone(scorecard.oversight_grade)}`}
              aria-label={`Oversight grade ${scorecard.oversight_grade}`}
            >
              {scorecard.oversight_grade}
            </div>
            <div className="flex-1 min-w-[220px] space-y-2">
              <div className="flex flex-wrap items-baseline justify-between gap-2">
                <div className="text-sm font-semibold text-ink">
                  {scorecard.agency} ({scorecard.state})
                </div>
                <div className="flex items-center gap-3 font-mono tabular-nums text-micro text-ink-dim">
                  <span>Footprint {scorecard.footprint_score.toFixed(0)}/100</span>
                  <span>Transparency {scorecard.transparency_score.toFixed(0)}/100</span>
                  <span>{scorecard.technology_count} tech</span>
                </div>
              </div>
              {scorecard.flags.length > 0 && (
                <div className="flex flex-wrap gap-1.5">
                  {scorecard.flags.map((f, i) => (
                    <span
                      key={i}
                      className="inline-flex items-center gap-1 rounded border border-caution/40 bg-caution/10 px-2 py-0.5 text-micro text-ink"
                    >
                      <AlertCircle className="h-3 w-3 text-caution shrink-0" aria-hidden="true" />
                      <span>{f}</span>
                    </span>
                  ))}
                </div>
              )}
              {scorecard.technologies.length > 0 && (
                <p className="text-micro text-ink-mute">
                  Mapped tools: {scorecard.technologies.slice(0, 6).join(' · ')}
                  {scorecard.vendors.length ? ` — Vendors: ${scorecard.vendors.slice(0, 4).join(', ')}` : ''}
                </p>
              )}
            </div>
          </div>
        ) : null}
      </section>
    </div>
  );
}

export default SurveillanceAlphaBridge;
