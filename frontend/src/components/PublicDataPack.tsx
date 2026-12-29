'use client';

/**
 * Plain-English surfaces for the 35 free public-data expansion feeds (Waves 1–7):
 *   - StockPublicData: per-ticker dossier mounted on /stock/[ticker] ("Ownership, Records & Civic" tab)
 *   - FollowMoneyExpansion: tabbed civic & accountability explorer mounted on /money
 *   - MacroExpansionStrip: physical-world, liquidity, nuclear, real-economy, AI-dev, and DeFi strip on /intel
 */

import React, { useState } from 'react';
import Link from 'next/link';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { formatCompact, formatNumber } from '../lib/format';
import { POLL } from './ui/DataProvider';
import { Badge } from './ui/Badge';
import { Button } from './ui/Button';
import { Card } from './ui/Card';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

function TickerPill({ ticker }: { ticker: string }) {
  return (
    <Link
      href={`/stock/${encodeURIComponent(ticker)}`}
      className="font-mono font-semibold text-accent hover:underline"
    >
      {ticker}
    </Link>
  );
}

interface CongressTradeRow {
  doc_id: string;
  member: string;
  chamber: string;
  party?: string | null;
  state?: string | null;
  ticker?: string | null;
  asset_description?: string | null;
  asset_type?: string | null;
  side: string;
  amount_range?: string | null;
  traded_date: string;
  filed_date: string;
  committee_conflict?: string | null;
  source_url?: string | null;
}

/** "buy", or "buy (option)" when the House form says the trade was not in the stock itself. */
function tradeWords(t: Pick<CongressTradeRow, 'side' | 'asset_type'>): string {
  const kinds: Record<string, string> = { OP: 'option', CS: 'bond' };
  return t.asset_type && kinds[t.asset_type] ? `${t.side} (${kinds[t.asset_type]})` : t.side;
}

interface PacRow {
  committee_name: string;
  ticker?: string | null;
  recipient_name: string;
  recipient_party?: string | null;
  recipient_office?: string | null;
  amount_usd: number;
  contribution_date: string;
  cycle: number;
}

interface FaraRow {
  reg_num: string;
  registrant_name: string;
  foreign_principal: string;
  country: string;
  reg_date?: string | null;
}

interface MuniContractRow {
  record_id?: string;
  source: string;
  city?: string | null;
  state?: string | null;
  agency: string;
  vendor: string;
  ticker?: string | null;
  amount_usd?: number | null;
  award_date?: string | null;
  description?: string | null;
  url?: string | null;
}

interface ExecCompRow {
  ticker?: string;
  fiscal_year: number;
  ceo_name?: string | null;
  ceo_comp_usd?: number | null;
  median_worker_usd?: number | null;
  pay_ratio?: number | null;
  say_on_pay_for_pct?: number | null;
  filed_date?: string | null;
}

interface CfpbRow {
  day: string;
  ticker?: string;
  company_name?: string;
  product: string;
  complaint_count: number;
  timely_pct?: number | null;
  velocity_z?: number | null;
}

interface RecallRow {
  recall_id: string;
  source: string;
  ticker?: string | null;
  company_name?: string;
  category: string;
  hazard_summary?: string | null;
  affected_units?: number | null;
  recall_date?: string | null;
  severity: string;
}

interface WorkforceRow {
  source: string;
  state?: string | null;
  city?: string | null;
  headcount?: number | null;
  wage_median_usd?: number | null;
  effective_date?: string | null;
  kind: string;
}

interface InnovationRow {
  filing_id: string;
  source: string;
  title: string;
  category?: string | null;
  filed_date?: string | null;
}

interface EnvViolationRow {
  case_id?: string;
  source: string;
  ticker?: string | null;
  company_name?: string;
  facility_name?: string | null;
  state?: string | null;
  penalty_usd?: number | null;
  violation_date?: string | null;
  summary?: string | null;
}

interface FoundationRow {
  ein: string;
  org_name: string;
  linked_ticker?: string | null;
  tax_year?: number | null;
  revenue_usd?: number | null;
  assets_usd?: number | null;
  grants_usd?: number | null;
  city?: string | null;
  state?: string | null;
}

interface AltSeriesRow {
  feed: string;
  series: string;
  obs_date: string;
  value: number;
}

interface SecRedFlagRow {
  accession: string;
  ticker?: string;
  form: string;
  flag_type: string;
  severity: string;
  filed_date: string;
  summary?: string | null;
  source_url?: string | null;
}

interface FdicStressRow {
  cert: string;
  report_date: string;
  bank_name: string;
  state?: string | null;
  assets_m?: number | null;
  uninsured_dep_pct?: number | null;
  cre_to_equity_pct?: number | null;
  stress_flag: string;
}

interface CyberBreachRow {
  event_id: string;
  source: string;
  ticker?: string | null;
  entity_name: string;
  event_date?: string | null;
  individuals_affected?: number | null;
  severity: string;
  summary?: string | null;
}

interface ClinicalTrialRow {
  nct_id: string;
  sponsor: string;
  title: string;
  phase?: string | null;
  status?: string | null;
  primary_completion_date?: string | null;
}

interface FederalGrantRow {
  award_id: string;
  recipient: string;
  ticker?: string | null;
  agency: string;
  award_kind: string;
  amount_usd?: number | null;
  start_date?: string | null;
  description?: string | null;
}

interface HealthcareMoneyRow {
  record_id: string;
  source: string;
  ticker?: string | null;
  manufacturer: string;
  drug_or_product?: string | null;
  program_year?: number | null;
  amount_usd: number;
  beneficiaries?: number | null;
}

interface CloudOutageRow {
  outage_id: string;
  provider: string;
  ticker?: string | null;
  indicator: string;
  active_incidents: number;
  headline?: string | null;
  observed_date: string;
}

interface TradeLaborRow {
  event_id: string;
  source: string;
  ticker?: string | null;
  entity_or_subject: string;
  category?: string | null;
  jurisdiction?: string | null;
  event_date?: string | null;
  summary?: string | null;
}

interface SecCapitalEventRow {
  accession: string;
  ticker?: string;
  form: string;
  event_kind: string;
  filed_date: string;
  summary?: string | null;
  source_url?: string | null;
}

interface DollarLiquiditySnap {
  tga_billions: number;
  rrp_billions: number;
  srf_billions: number;
  plumbing_drain_billions: number;
}

interface WaterAlertRow {
  series: string;
  label?: string;
  obs_date: string;
  stage_ft?: number;
  value?: number;
  low_water_threshold_ft?: number;
  low_water_alert?: boolean;
}

interface AviationSightingRow {
  sighting_id: string;
  kind: string;
  tail_number?: string | null;
  callsign?: string | null;
  aircraft_type?: string | null;
  ticker?: string | null;
  operator?: string | null;
  observed_date: string;
}

interface RiskRadarResponse {
  fdic_bank_stress: FdicStressRow[];
  sec_red_flags: SecRedFlagRow[];
  cyber_breaches: CyberBreachRow[];
  clinical_trials: ClinicalTrialRow[];
  aviation_sightings: AviationSightingRow[];
  active_cloud_outages: CloudOutageRow[];
  /** Domains that could not be read; their empty list says nothing about risk. */
  unavailable?: string[];
}

interface TickerPublicDataResponse {
  ticker: string;
  total_hits: number;
  congress_trades: CongressTradeRow[];
  pac_contributions: PacRow[];
  executive_comp: ExecCompRow[];
  cfpb_complaints: CfpbRow[];
  safety_recalls: RecallRow[];
  workforce: WorkforceRow[];
  innovation: InnovationRow[];
  municipal_surveillance: MuniContractRow[];
  environmental_safety: EnvViolationRow[];
  foundations_990: FoundationRow[];
  dev_adoption: AltSeriesRow[];
  sec_red_flags?: SecRedFlagRow[];
  fdic_bank_stress?: FdicStressRow[];
  cyber_breaches?: CyberBreachRow[];
  clinical_trials?: ClinicalTrialRow[];
  federal_grants?: FederalGrantRow[];
  healthcare_money?: HealthcareMoneyRow[];
  cloud_outages?: CloudOutageRow[];
  trade_labor_policy?: TradeLaborRow[];
  sec_capital_events?: SecCapitalEventRow[];
}

interface CivicPublicDataResponse {
  congress_trades: CongressTradeRow[];
  pac_contributions: PacRow[];
  fara_agents: FaraRow[];
  municipal_surveillance: MuniContractRow[];
  executive_comp: ExecCompRow[];
  environmental_safety: EnvViolationRow[];
  foundations_990: FoundationRow[];
  cfpb_spikes: CfpbRow[];
  safety_recalls: RecallRow[];
  federal_grants?: FederalGrantRow[];
  healthcare_money?: HealthcareMoneyRow[];
  cyber_breaches?: CyberBreachRow[];
  sec_red_flags?: SecRedFlagRow[];
  trade_labor_policy?: TradeLaborRow[];
  sec_capital_events?: SecCapitalEventRow[];
}

interface MacroPublicDataResponse {
  dollar_liquidity?: DollarLiquiditySnap | null;
  treasury_dts?: AltSeriesRow[];
  nyfed_liquidity?: AltSeriesRow[];
  nrc_nuclear?: AltSeriesRow[];
  housing_markets?: AltSeriesRow[];
  space_weather?: AltSeriesRow[];
  cloud_outages?: CloudOutageRow[];
  physical_hazards?: Record<string, unknown>[];
  eia_grid: AltSeriesRow[];
  eia_natgas: AltSeriesRow[];
  hf_models: AltSeriesRow[];
  pypi_downloads: AltSeriesRow[];
  github_stars: AltSeriesRow[];
  usgs_water: WaterAlertRow[];
  usda_crops: AltSeriesRow[];
  defillama_stables: AltSeriesRow[];
  defillama_fees: AltSeriesRow[];
  tsa_travel?: AltSeriesRow[];
  stb_rail?: AltSeriesRow[];
  lmp_power?: AltSeriesRow[];
  steam_players?: AltSeriesRow[];
  consumer_apps?: AltSeriesRow[];
}

function moneyLabel(val: number | null | undefined): string {
  if (val == null || !Number.isFinite(val)) return '—';
  return `$${formatCompact(val)}`;
}

function cleanSeriesLabel(series: string): string {
  return series
    .replace(/^(rto:|natgas:|hf:|pypi:|gh:|usda:|stable:|defi:protocol:|defi:|tga:|dts:|nyfed:|nrc:|housing:|space_weather:|tsa:|rail:|lmp:|steam:|appstore:)/, '')
    .replaceAll(':', ' · ')
    .replaceAll('_', ' ');
}

export function StockPublicData({ ticker }: { ticker: string }) {
  const { data, isLoading, error } = useSWR<TickerPublicDataResponse>(
    ticker ? `/public-data/ticker/${encodeURIComponent(ticker)}` : null,
    fetcher,
    { refreshInterval: POLL.rare },
  );

  if (error) {
    return (
      <Card className="p-4">
        <p className="text-xs text-ink-mute">
          Public filings for <span className="font-mono text-ink">{ticker}</span> are temporarily unavailable.
        </p>
      </Card>
    );
  }
  if (isLoading) return <LoadingLines lines={3} label={`Checking public filings for ${ticker}`} />;
  if (!data || data.total_hits === 0) {
    return (
      <Card className="p-4">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <div className="font-mono text-micro font-semibold text-ink-mute">
              The Paper Trail
            </div>
            <p className="mt-1 text-xs text-ink-dim">
              No Congress trades, CEO pay ratios, CFPB complaint spikes, recalls, or EPA/OSHA violations are on file for{' '}
              <span className="font-mono text-ink">{ticker}</span> yet.
            </p>
          </div>
        </div>
      </Card>
    );
  }

  return (
    <Card className="p-4 sm:p-5 space-y-5">
      <div className="flex flex-wrap items-baseline justify-between gap-2 border-b border-line pb-3">
        <div>
          <div className="font-mono text-micro font-semibold text-civic">
            The Paper Trail
          </div>
          <h3 className="font-serif text-xl font-normal text-ink">
            Government filings, safety recalls, and pay disclosures for {data.ticker}
          </h3>
        </div>
        <Badge variant="neutral">{data.total_hits} receipts</Badge>
      </div>

      {(data.sec_red_flags?.length ?? 0) > 0 && (
        <div className="border-t border-negative py-3 space-y-2">
          <div className="font-mono text-micro font-semibold text-negative">
            SEC Accounting &amp; Listing Red Flags
          </div>
          <ul className="space-y-1.5 text-xs">
            {(data.sec_red_flags ?? []).slice(0, 4).map((rf) => (
              <li key={rf.accession} className="flex flex-wrap items-baseline justify-between gap-2">
                <span className="text-ink font-medium">{rf.summary || rf.form}</span>
                <span className="font-mono text-micro text-negative">{rf.form} · {rf.filed_date}</span>
              </li>
            ))}
          </ul>
        </div>
      )}

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        {data.congress_trades.length > 0 && (
          <div className="border-t border-line py-3.5 space-y-2">
            <div className="text-micro font-semibold text-ink-mute">
              Congress Stock Disclosures (STOCK Act)
            </div>
            <ul className="space-y-1.5 text-xs">
              {data.congress_trades.slice(0, 6).map((t) => (
                <li key={t.doc_id} className="flex items-start justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                  <div className="min-w-0">
                    <div className="font-medium text-ink truncate">
                      {t.member} {t.party ? `(${t.party}${t.state ? `-${t.state}` : ''})` : ''}
                    </div>
                    <div className="text-micro text-ink-mute">
                      {t.chamber} · traded {t.traded_date}
                      {t.committee_conflict ? ` · ${t.committee_conflict}` : ''}
                    </div>
                  </div>
                  <div className="shrink-0 text-right font-mono">
                    <span className={t.asset_type === 'OP' ? 'text-ink-dim' : t.side === 'buy' ? 'text-positive' : t.side === 'sell' ? 'text-negative' : 'text-ink-dim'}>
                      {tradeWords(t)}
                    </span>
                    {t.amount_range && <div className="text-micro text-ink-mute">{t.amount_range}</div>}
                  </div>
                </li>
              ))}
            </ul>
          </div>
        )}

        {data.executive_comp.length > 0 && (
          <div className="border-t border-line py-3.5 space-y-2">
            <div className="text-micro font-semibold text-ink-mute">
              CEO Pay &amp; Worker Pay Ratio (SEC DEF 14A)
            </div>
            <ul className="space-y-1.5 text-xs">
              {data.executive_comp.slice(0, 4).map((e) => (
                <li key={`${e.ticker ?? ticker}-${e.fiscal_year}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                  <span className="font-mono text-ink-dim">FY {e.fiscal_year}</span>
                  <span className="font-mono text-ink">
                    CEO {moneyLabel(e.ceo_comp_usd)}
                    {e.pay_ratio != null ? ` · ${formatNumber(e.pay_ratio, { decimals: 0 })}:1` : ''}
                    {e.say_on_pay_for_pct != null ? ` · ${formatNumber(e.say_on_pay_for_pct, { decimals: 1 })}% vote` : ''}
                  </span>
                </li>
              ))}
            </ul>
          </div>
        )}

        {data.cfpb_complaints.length > 0 && (
          <div className="border-t border-line py-3.5 space-y-2">
            <div className="text-micro font-semibold text-ink-mute">
              Consumer Complaints (CFPB)
            </div>
            <ul className="space-y-1.5 text-xs">
              {data.cfpb_complaints.slice(0, 6).map((c, idx) => (
                <li key={`${c.day}-${c.product}-${idx}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                  <div className="min-w-0">
                    <div className="truncate text-ink">{c.product}</div>
                    <div className="text-micro text-ink-mute">{c.day}</div>
                  </div>
                  <div className="shrink-0 font-mono text-right">
                    <span className="text-ink">{c.complaint_count}</span>
                    {c.velocity_z != null && (
                      <span className={`ml-2 text-micro ${c.velocity_z >= 2 ? 'text-negative' : 'text-ink-mute'}`}>
                        {c.velocity_z >= 0 ? '+' : ''}{formatNumber(c.velocity_z, { decimals: 1 })}σ
                      </span>
                    )}
                  </div>
                </li>
              ))}
            </ul>
          </div>
        )}

        {data.safety_recalls.length > 0 && (
          <div className="border-t border-line py-3.5 space-y-2">
            <div className="text-micro font-semibold text-ink-mute">
              Safety Recalls (NHTSA &amp; FDA)
            </div>
            <ul className="space-y-1.5 text-xs">
              {data.safety_recalls.slice(0, 5).map((r) => (
                <li key={r.recall_id} className="space-y-0.5 border-b border-line/50 pb-1.5 last:border-none">
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-mono text-micro text-ink-mute">
                      {r.category} · {r.recall_date ?? 'recent'}
                    </span>
                    <Badge variant={r.severity === 'high' ? 'anomaly' : 'warning'}>{r.severity}</Badge>
                  </div>
                  <p className="text-ink-dim line-clamp-2">{r.hazard_summary || 'Safety recall notice'}</p>
                </li>
              ))}
            </ul>
          </div>
        )}

        {data.pac_contributions.length > 0 && (
          <div className="border-t border-line py-3.5 space-y-2">
            <div className="text-micro font-semibold text-ink-mute">
              Corporate PAC Donations (OpenFEC)
            </div>
            <ul className="space-y-1.5 text-xs">
              {data.pac_contributions.slice(0, 5).map((p, idx) => (
                <li key={`${p.recipient_name}-${p.contribution_date}-${idx}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                  <div className="min-w-0">
                    <div className="truncate text-ink">{p.recipient_name}</div>
                    <div className="text-micro text-ink-mute">{p.contribution_date} · Cycle {p.cycle}</div>
                  </div>
                  <span className="shrink-0 font-mono text-civic">{moneyLabel(p.amount_usd)}</span>
                </li>
              ))}
            </ul>
          </div>
        )}

        {data.municipal_surveillance.length > 0 && (
          <div className="border-t border-line py-3.5 space-y-2">
            <div className="text-micro font-semibold text-ink-mute">
              City Police Contracts &amp; FOIA Records
            </div>
            <ul className="space-y-1.5 text-xs">
              {data.municipal_surveillance.slice(0, 5).map((m, idx) => (
                <li key={`${m.record_id ?? m.agency}-${idx}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                  <div className="min-w-0">
                    <div className="truncate text-ink">{m.agency}{m.city ? ` (${m.city})` : ''}</div>
                    <div className="text-micro text-ink-mute truncate">{m.description || m.vendor}</div>
                  </div>
                  <span className="shrink-0 font-mono text-ink">{moneyLabel(m.amount_usd)}</span>
                </li>
              ))}
            </ul>
          </div>
        )}

        {(data.workforce.length > 0 || data.innovation.length > 0) && (
          <div className="border-t border-line py-3.5 space-y-2">
            <div className="text-micro font-semibold text-ink-mute">
              Workforce (WARN / H-1B) &amp; Innovation (FCC / Patents)
            </div>
            <ul className="space-y-1.5 text-xs">
              {data.workforce.slice(0, 4).map((w, idx) => (
                <li key={`w-${idx}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                  <span className="text-ink">
                    {w.kind === 'layoff_warn' ? 'WARN layoff' : 'H-1B hiring'} · {w.city ? `${w.city}, ` : ''}{w.state ?? 'US'}
                  </span>
                  <span className="font-mono text-ink-dim">
                    {w.headcount != null ? `${formatNumber(w.headcount, { decimals: 0 })} roles` : '—'}
                  </span>
                </li>
              ))}
              {data.innovation.slice(0, 4).map((inv) => (
                <li key={inv.filing_id} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                  <span className="truncate text-ink">{inv.title}</span>
                  <span className="shrink-0 font-mono text-micro text-ink-mute">{inv.source === 'fcc_id' ? 'FCC' : 'USPTO'}</span>
                </li>
              ))}
            </ul>
          </div>
        )}

        {(data.environmental_safety.length > 0 || data.foundations_990.length > 0 || data.dev_adoption.length > 0) && (
          <div className="border-t border-line py-3.5 space-y-2">
            <div className="text-micro font-semibold text-ink-mute">
              EPA / OSHA, Foundations (990) &amp; Developer Adoption
            </div>
            <ul className="space-y-1.5 text-xs">
              {data.environmental_safety.slice(0, 3).map((e, idx) => (
                <li key={`e-${idx}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                  <span className="truncate text-ink">{e.facility_name || e.summary}</span>
                  <span className="shrink-0 font-mono text-negative">{moneyLabel(e.penalty_usd)}</span>
                </li>
              ))}
              {data.foundations_990.slice(0, 2).map((f) => (
                <li key={f.ein} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                  <span className="truncate text-ink">{f.org_name}</span>
                  <span className="shrink-0 font-mono text-ink-dim">{moneyLabel(f.assets_usd)} assets</span>
                </li>
              ))}
              {data.dev_adoption.slice(0, 3).map((d) => (
                <li key={`${d.feed}-${d.series}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                  <span className="truncate text-ink-dim">{cleanSeriesLabel(d.series)}</span>
                  <span className="shrink-0 font-mono text-ink">{formatNumber(d.value, { decimals: 0 })}</span>
                </li>
              ))}
            </ul>
          </div>
        )}

        {((data.fdic_bank_stress?.length ?? 0) > 0 || (data.cyber_breaches?.length ?? 0) > 0) && (
          <div className="border-t border-line py-3.5 space-y-2">
            <div className="text-micro font-semibold text-ink-mute">
              FDIC Bank Stress &amp; Cyber / HIPAA Breaches
            </div>
            <ul className="space-y-1.5 text-xs">
              {(data.fdic_bank_stress ?? []).slice(0, 2).map((b) => (
                <li key={`${b.cert}-${b.report_date}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                  <span className="truncate text-ink">{b.bank_name} ({b.report_date})</span>
                  <span className={`shrink-0 font-mono ${b.stress_flag !== 'normal' ? 'text-negative font-semibold' : 'text-ink-dim'}`}>
                    {b.uninsured_dep_pct != null ? `${formatNumber(b.uninsured_dep_pct, { decimals: 0 })}% uninsured` : b.stress_flag}
                  </span>
                </li>
              ))}
              {(data.cyber_breaches ?? []).slice(0, 4).map((cb) => (
                <li key={cb.event_id} className="space-y-0.5 border-b border-line/50 pb-1.5 last:border-none">
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-mono text-micro text-ink-mute">
                      {cb.source === 'cisa_kev' ? 'CISA KEV' : 'HHS HIPAA'} · {cb.event_date ?? 'recent'}
                    </span>
                    <Badge variant={cb.severity === 'critical' ? 'anomaly' : 'warning'}>{cb.severity}</Badge>
                  </div>
                  <p className="text-ink-dim line-clamp-2">{cb.summary || cb.entity_name}</p>
                </li>
              ))}
            </ul>
          </div>
        )}

        {((data.clinical_trials?.length ?? 0) > 0 || (data.federal_grants?.length ?? 0) > 0 || (data.healthcare_money?.length ?? 0) > 0 || (data.trade_labor_policy?.length ?? 0) > 0 || (data.sec_capital_events?.length ?? 0) > 0) && (
          <div className="border-t border-line py-3.5 space-y-2">
            <div className="text-micro font-semibold text-ink-mute">
              Trials, Federal Grants, CMS Spend, Labor &amp; Capital Events
            </div>
            <ul className="space-y-1.5 text-xs">
              {(data.clinical_trials ?? []).slice(0, 3).map((tr) => (
                <li key={tr.nct_id} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                  <span className="truncate text-ink">{tr.title}</span>
                  <span className="shrink-0 font-mono text-micro text-accent">{tr.phase} · {tr.primary_completion_date ?? tr.status}</span>
                </li>
              ))}
              {(data.federal_grants ?? []).slice(0, 3).map((g) => (
                <li key={g.award_id} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                  <span className="truncate text-ink">{g.agency} ({g.award_kind})</span>
                  <span className="shrink-0 font-mono text-positive">{moneyLabel(g.amount_usd)}</span>
                </li>
              ))}
              {(data.healthcare_money ?? []).slice(0, 2).map((hm) => (
                <li key={hm.record_id} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                  <span className="truncate text-ink">{hm.drug_or_product || hm.manufacturer}</span>
                  <span className="shrink-0 font-mono text-civic">{moneyLabel(hm.amount_usd)}</span>
                </li>
              ))}
              {(data.trade_labor_policy ?? []).slice(0, 2).map((tl) => (
                <li key={tl.event_id} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                  <span className="truncate text-ink">{tl.summary || tl.entity_or_subject}</span>
                  <span className="shrink-0 font-mono text-micro text-ink-mute">{tl.category}</span>
                </li>
              ))}
              {(data.sec_capital_events ?? []).slice(0, 3).map((ce) => (
                <li key={ce.accession} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                  <span className="truncate text-ink">{ce.summary || ce.event_kind.replaceAll('_', ' ')}</span>
                  <span className="shrink-0 font-mono text-micro text-caution">{ce.form} · {ce.filed_date}</span>
                </li>
              ))}
            </ul>
          </div>
        )}
      </div>
    </Card>
  );
}

type CivicTab = 'congress' | 'pac' | 'fara' | 'muni' | 'exec' | 'safety' | 'env' | 'grants' | 'cms' | 'cyber';

const CIVIC_TABS: { id: CivicTab; label: string }[] = [
  { id: 'congress', label: 'Congress Trades' },
  { id: 'pac', label: 'Corporate PACs' },
  { id: 'fara', label: 'Foreign Agents' },
  { id: 'muni', label: 'Police Contracts' },
  { id: 'exec', label: 'CEO Pay' },
  { id: 'grants', label: 'CHIPS & Grants' },
  { id: 'cms', label: 'Pharma & Medicare' },
  { id: 'cyber', label: 'Cyber & Red Flags' },
  { id: 'safety', label: 'Complaints & Recalls' },
  { id: 'env', label: 'EPA / OSHA & 990s' },
];

export function FollowMoneyExpansion() {
  const [tab, setTab] = useState<CivicTab>('congress');
  const { data, isLoading, error, mutate } = useSWR<CivicPublicDataResponse>('/public-data/civic?limit=16', fetcher, {
    refreshInterval: POLL.rare,
  });

  if (error) {
    return (
      <PanelError inline what="the public filings" onRetry={() => void mutate()} />
    );
  }
  if (isLoading) return <LoadingLines lines={4} label="Loading public accountability filings" />;
  if (!data) return null;

  const tabCounts: Record<CivicTab, number> = {
    congress: data.congress_trades.length,
    pac: data.pac_contributions.length,
    fara: data.fara_agents.length,
    muni: data.municipal_surveillance.length,
    exec: data.executive_comp.length,
    grants: data.federal_grants?.length ?? 0,
    cms: data.healthcare_money?.length ?? 0,
    cyber:
      (data.cyber_breaches?.length ?? 0) +
      (data.sec_red_flags?.length ?? 0) +
      (data.trade_labor_policy?.length ?? 0) +
      (data.sec_capital_events?.length ?? 0),
    safety: data.cfpb_spikes.length + data.safety_recalls.length,
    env: data.environmental_safety.length + data.foundations_990.length,
  };

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap gap-1.5">
        {CIVIC_TABS.map((t) => (
          <Button
            key={t.id}
            size="sm"
            variant={tab === t.id ? 'secondary' : 'outline'}
            pressed={tab === t.id}
            onClick={() => setTab(t.id)}
          >
            <span>{t.label}</span>
            {tabCounts[t.id] > 0 && (
              <span className="ml-1.5 font-mono text-micro text-ink-mute">{tabCounts[t.id]}</span>
            )}
          </Button>
        ))}
      </div>

      {tab === 'congress' && (
        <div className="space-y-2">
          {data.congress_trades.length === 0 ? (
            <p className="text-sm text-ink-mute">No Congressional STOCK Act disclosures ingested yet. House Clerk XML polls every 12 hours.</p>
          ) : (
            <div className="grid grid-cols-1 md:grid-cols-2 gap-2.5">
              {data.congress_trades.slice(0, 12).map((t) => (
                <div key={t.doc_id} className="border-t border-line py-2.5 text-xs space-y-1">
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-semibold text-ink truncate">
                      {t.member} {t.party ? `(${t.party}${t.state ? `-${t.state}` : ''})` : ''}
                    </span>
                    {t.ticker ? <TickerPill ticker={t.ticker} /> : <span className="font-mono text-micro text-ink-mute">{t.chamber}</span>}
                  </div>
                  <div className="flex items-center justify-between gap-2 text-micro text-ink-mute">
                    <span>{tradeWords(t)} {t.amount_range ? `· ${t.amount_range}` : ''}</span>
                    <span className="font-mono">filed {t.filed_date}</span>
                  </div>
                  {t.committee_conflict && (
                    <div className="text-micro text-caution">Committee overlap: {t.committee_conflict}</div>
                  )}
                </div>
              ))}
            </div>
          )}
        </div>
      )}

      {tab === 'pac' && (
        <div className="space-y-2">
          {data.pac_contributions.length === 0 ? (
            <p className="text-sm text-ink-mute">No OpenFEC corporate PAC donations stored yet. Polls daily via api.open.fec.gov.</p>
          ) : (
            <div className="grid grid-cols-1 md:grid-cols-2 gap-2.5">
              {data.pac_contributions.slice(0, 12).map((p, i) => (
                <div key={`${p.committee_name}-${p.recipient_name}-${i}`} className="border-t border-line py-2.5 text-xs flex items-center justify-between gap-3">
                  <div className="min-w-0">
                    <div className="font-medium text-ink truncate">{p.recipient_name}</div>
                    <div className="text-micro text-ink-mute truncate">
                      from {p.committee_name} {p.ticker ? `(${p.ticker})` : ''} · {p.contribution_date}
                    </div>
                  </div>
                  <span className="shrink-0 font-mono font-semibold text-civic">{moneyLabel(p.amount_usd)}</span>
                </div>
              ))}
            </div>
          )}
        </div>
      )}

      {tab === 'fara' && (
        <div className="space-y-2">
          {data.fara_agents.length === 0 ? (
            <p className="text-sm text-ink-mute">No DOJ FARA active foreign-agent registrations stored yet. Bulk archive syncs weekly.</p>
          ) : (
            <div className="grid grid-cols-1 md:grid-cols-2 gap-2.5">
              {data.fara_agents.slice(0, 12).map((f) => (
                <div key={`${f.reg_num}-${f.foreign_principal}`} className="border-t border-line py-2.5 text-xs space-y-1">
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-semibold text-ink truncate">{f.foreign_principal}</span>
                    <Badge variant="neutral">{f.country}</Badge>
                  </div>
                  <div className="text-micro text-ink-mute truncate">
                    Lobbyist / Agent: {f.registrant_name} · Reg #{f.reg_num}
                  </div>
                </div>
              ))}
            </div>
          )}
        </div>
      )}

      {tab === 'muni' && (
        <div className="space-y-2">
          {data.municipal_surveillance.length === 0 ? (
            <p className="text-sm text-ink-mute">No municipal police contracts or MuckRock FOIA surveillance releases stored yet.</p>
          ) : (
            <div className="grid grid-cols-1 md:grid-cols-2 gap-2.5">
              {data.municipal_surveillance.slice(0, 12).map((m, i) => (
                <div key={`${m.record_id ?? m.agency}-${i}`} className="border-t border-line py-2.5 text-xs space-y-1">
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-semibold text-ink truncate">{m.vendor}</span>
                    <span className="shrink-0 font-mono text-civic">{moneyLabel(m.amount_usd)}</span>
                  </div>
                  <div className="text-micro text-ink-mute truncate">
                    {m.agency}{m.city ? ` · ${m.city}, ${m.state ?? ''}` : ''} · {m.source.toUpperCase()}
                  </div>
                  {m.description && <p className="text-micro text-ink-dim line-clamp-2">{m.description}</p>}
                </div>
              ))}
            </div>
          )}
        </div>
      )}

      {tab === 'exec' && (
        <div className="space-y-2">
          {data.executive_comp.length === 0 ? (
            <p className="text-sm text-ink-mute">No SEC DEF 14A executive pay disclosures stored yet.</p>
          ) : (
            <div className="grid grid-cols-1 md:grid-cols-2 gap-2.5">
              {data.executive_comp.slice(0, 12).map((e) => (
                <div key={`${e.ticker}-${e.fiscal_year}`} className="border-t border-line py-2.5 text-xs flex items-center justify-between gap-3">
                  <div>
                    <div className="flex items-center gap-2">
                      {e.ticker && <TickerPill ticker={e.ticker} />}
                      <span className="font-mono text-micro text-ink-mute">FY {e.fiscal_year}</span>
                    </div>
                    <div className="text-micro text-ink-mute mt-0.5">
                      CEO {moneyLabel(e.ceo_comp_usd)} · Median worker {moneyLabel(e.median_worker_usd)}
                    </div>
                  </div>
                  <span className="shrink-0 font-mono font-semibold text-caution">
                    {e.pay_ratio != null ? `${formatNumber(e.pay_ratio, { decimals: 0 })}:1` : '—'}
                  </span>
                </div>
              ))}
            </div>
          )}
        </div>
      )}

      {tab === 'safety' && (
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
          <div className="space-y-2">
            <div className="text-micro font-semibold text-ink-mute">
              CFPB Consumer Complaint Spikes
            </div>
            {data.cfpb_spikes.length === 0 ? (
              <p className="text-xs text-ink-mute">No CFPB complaint buckets stored yet.</p>
            ) : (
              data.cfpb_spikes.slice(0, 6).map((c, i) => (
                <div key={`${c.ticker}-${c.day}-${i}`} className="border-t border-line py-2 text-xs flex items-center justify-between gap-2">
                  <div className="min-w-0">
                    <div className="flex items-center gap-2">
                      {c.ticker && <TickerPill ticker={c.ticker} />}
                      <span className="truncate text-ink">{c.product}</span>
                    </div>
                    <div className="text-micro text-ink-mute">{c.day}</div>
                  </div>
                  <span className="shrink-0 font-mono text-ink">
                    {c.complaint_count}
                    {c.velocity_z != null ? ` (${c.velocity_z >= 0 ? '+' : ''}${formatNumber(c.velocity_z, { decimals: 1 })}σ)` : ''}
                  </span>
                </div>
              ))
            )}
          </div>
          <div className="space-y-2">
            <div className="text-micro font-semibold text-ink-mute">
              Recent NHTSA &amp; FDA Safety Recalls
            </div>
            {data.safety_recalls.length === 0 ? (
              <p className="text-xs text-ink-mute">No vehicle or FDA recalls stored yet.</p>
            ) : (
              data.safety_recalls.slice(0, 6).map((r) => (
                <div key={r.recall_id} className="border-t border-line py-2 text-xs space-y-0.5">
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-medium text-ink truncate">
                      {r.company_name || r.ticker || 'Issuer'}
                    </span>
                    <Badge variant={r.severity === 'high' ? 'anomaly' : 'warning'}>{r.category}</Badge>
                  </div>
                  <p className="text-micro text-ink-dim line-clamp-2">{r.hazard_summary || 'Safety enforcement recall'}</p>
                </div>
              ))
            )}
          </div>
        </div>
      )}

      {tab === 'grants' && (
        <div className="space-y-2">
          {(data.federal_grants?.length ?? 0) === 0 ? (
            <p className="text-sm text-ink-mute">No large CHIPS Act, IRA, or DOE federal grants/loans stored yet.</p>
          ) : (
            <div className="grid grid-cols-1 md:grid-cols-2 gap-2.5">
              {(data.federal_grants ?? []).slice(0, 12).map((g) => (
                <div key={g.award_id} className="border-t border-line py-2.5 text-xs flex items-center justify-between gap-3">
                  <div className="min-w-0">
                    <div className="flex items-center gap-2">
                      {g.ticker && <TickerPill ticker={g.ticker} />}
                      <span className="truncate font-medium text-ink">{g.recipient}</span>
                    </div>
                    <div className="text-micro text-ink-mute truncate">{g.agency} · {g.award_kind}</div>
                  </div>
                  <span className="shrink-0 font-mono font-semibold text-positive">{moneyLabel(g.amount_usd)}</span>
                </div>
              ))}
            </div>
          )}
        </div>
      )}

      {tab === 'cms' && (
        <div className="space-y-2">
          {(data.healthcare_money?.length ?? 0) === 0 ? (
            <p className="text-sm text-ink-mute">No CMS Medicare Part D drug spend or Open Payments records stored yet.</p>
          ) : (
            <div className="grid grid-cols-1 md:grid-cols-2 gap-2.5">
              {(data.healthcare_money ?? []).slice(0, 12).map((h) => (
                <div key={h.record_id} className="border-t border-line py-2.5 text-xs flex items-center justify-between gap-3">
                  <div className="min-w-0">
                    <div className="flex items-center gap-2">
                      {h.ticker && <TickerPill ticker={h.ticker} />}
                      <span className="truncate font-medium text-ink">{h.drug_or_product || h.manufacturer}</span>
                    </div>
                    <div className="text-micro text-ink-mute truncate">
                      {h.manufacturer}{h.program_year ? ` · ${h.program_year}` : ''}
                    </div>
                  </div>
                  <span className="shrink-0 font-mono font-semibold text-civic">{moneyLabel(h.amount_usd)}</span>
                </div>
              ))}
            </div>
          )}
        </div>
      )}

      {tab === 'cyber' && (
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
          <div className="space-y-2">
            <div className="text-micro font-semibold text-ink-mute">
              CISA Zero-Days (KEV) &amp; HIPAA Breaches
            </div>
            {(data.cyber_breaches?.length ?? 0) === 0 ? (
              <p className="text-xs text-ink-mute">No CISA KEV or HIPAA breaches stored yet.</p>
            ) : (
              (data.cyber_breaches ?? []).slice(0, 6).map((cb) => (
                <div key={cb.event_id} className="border-t border-line py-2 text-xs space-y-0.5">
                  <div className="flex items-center justify-between gap-2">
                    <div className="flex items-center gap-2 min-w-0">
                      {cb.ticker && <TickerPill ticker={cb.ticker} />}
                      <span className="truncate font-medium text-ink">{cb.entity_name}</span>
                    </div>
                    <Badge variant={cb.severity === 'critical' ? 'anomaly' : 'warning'}>{cb.severity}</Badge>
                  </div>
                  <p className="text-micro text-ink-dim line-clamp-2">{cb.summary}</p>
                </div>
              ))
            )}
          </div>
          <div className="space-y-2">
            <div className="text-micro font-semibold text-ink-mute">
              SEC Accounting Red Flags &amp; Labor / Trade Actions
            </div>
            {(data.sec_red_flags?.length ?? 0) === 0 && (data.trade_labor_policy?.length ?? 0) === 0 && (data.sec_capital_events?.length ?? 0) === 0 ? (
              <p className="text-xs text-ink-mute">No NT 10-K/Q, Item 4.01/4.02 red flags, capital events, or labor/sanction filings stored yet.</p>
            ) : (
              <>
                {(data.sec_red_flags ?? []).slice(0, 4).map((rf) => (
                  <div key={rf.accession} className="rounded-md border border-negative/30 bg-negative/10 px-3 py-2 text-xs space-y-0.5">
                    <div className="flex items-center justify-between gap-2">
                      {rf.ticker && <TickerPill ticker={rf.ticker} />}
                      <span className="font-mono text-micro text-negative">{rf.form} · {rf.filed_date}</span>
                    </div>
                    <p className="text-micro text-ink-dim line-clamp-2">{rf.summary}</p>
                  </div>
                ))}
                {(data.trade_labor_policy ?? []).slice(0, 4).map((tl) => (
                  <div key={tl.event_id} className="border-t border-line py-2 text-xs space-y-0.5">
                    <div className="flex items-center justify-between gap-2">
                      <span className="truncate font-medium text-ink">{tl.entity_or_subject}</span>
                      <span className="font-mono text-micro text-ink-mute">{tl.category}</span>
                    </div>
                    <p className="text-micro text-ink-dim line-clamp-2">{tl.summary}</p>
                  </div>
                ))}
                {(data.sec_capital_events ?? []).slice(0, 3).map((ce) => (
                  <div key={ce.accession} className="rounded-md border border-caution/30 bg-caution/10 px-3 py-2 text-xs space-y-0.5">
                    <div className="flex items-center justify-between gap-2">
                      {ce.ticker && <TickerPill ticker={ce.ticker} />}
                      <span className="font-mono text-micro text-caution">{ce.form} · {ce.filed_date}</span>
                    </div>
                    <p className="text-micro text-ink-dim line-clamp-2">{ce.summary}</p>
                  </div>
                ))}
              </>
            )}
          </div>
        </div>
      )}

      {tab === 'env' && (
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
          <div className="space-y-2">
            <div className="text-micro font-semibold text-ink-mute">
              EPA ECHO &amp; OSHA Enforcement
            </div>
            {data.environmental_safety.length === 0 ? (
              <p className="text-xs text-ink-mute">No EPA ECHO or OSHA enforcement records stored yet.</p>
            ) : (
              data.environmental_safety.slice(0, 6).map((e, i) => (
                <div key={`${e.case_id ?? e.facility_name}-${i}`} className="border-t border-line py-2 text-xs flex items-center justify-between gap-2">
                  <div className="min-w-0">
                    <div className="truncate font-medium text-ink">{e.company_name || e.facility_name}</div>
                    <div className="text-micro text-ink-mute truncate">{e.summary}</div>
                  </div>
                  <span className="shrink-0 font-mono text-negative">{moneyLabel(e.penalty_usd)}</span>
                </div>
              ))
            )}
          </div>
          <div className="space-y-2">
            <div className="text-micro font-semibold text-ink-mute">
              Corporate &amp; Police Foundations (IRS Form 990)
            </div>
            {data.foundations_990.length === 0 ? (
              <p className="text-xs text-ink-mute">No IRS Form 990 records stored yet.</p>
            ) : (
              data.foundations_990.slice(0, 6).map((f) => (
                <div key={f.ein} className="border-t border-line py-2 text-xs flex items-center justify-between gap-2">
                  <div className="min-w-0">
                    <div className="truncate font-medium text-ink">{f.org_name}</div>
                    <div className="text-micro text-ink-mute">
                      EIN {f.ein}{f.state ? ` · ${f.state}` : ''}{f.tax_year ? ` · ${f.tax_year}` : ''}
                    </div>
                  </div>
                  <span className="shrink-0 font-mono text-ink-dim">{moneyLabel(f.assets_usd)}</span>
                </div>
              ))
            )}
          </div>
        </div>
      )}
    </div>
  );
}

export function MacroExpansionStrip() {
  const { data, isLoading, error } = useSWR<MacroPublicDataResponse>('/public-data/macro', fetcher, {
    refreshInterval: POLL.rare,
  });

  if (error) {
    return (
      <Card className="p-4">
        <p className="text-xs text-ink-mute">
          Public macro and physical-world series are temporarily unavailable.
        </p>
      </Card>
    );
  }
  if (isLoading) return <LoadingLines lines={3} label="Loading power grid, river gauges, AI adoption, and stablecoins" />;
  if (!data) return null;

  const devRows = [...data.hf_models, ...data.pypi_downloads, ...data.github_stars].slice(0, 6);
  const gridRows = [...data.eia_grid, ...data.eia_natgas].slice(0, 6);
  const stableRows = [...data.defillama_stables, ...data.defillama_fees].slice(0, 6);

  return (
    <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
      <Card className="p-4 space-y-2.5">
        <div className="text-micro font-semibold text-ink-mute">
          US Power Grid &amp; Gas Storage (EIA)
        </div>
        {gridRows.length === 0 ? (
          <p className="text-xs text-ink-mute">Set free EIA_API_KEY to stream hourly ERCOT/PJM/CAISO load and weekly gas storage.</p>
        ) : (
          <ul className="space-y-1.5 text-xs">
            {gridRows.map((r) => (
              <li key={`${r.feed}-${r.series}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1 last:border-none">
                <span className="truncate text-ink-dim">{cleanSeriesLabel(r.series)}</span>
                <span className="font-mono text-ink">{formatNumber(r.value, { decimals: 0 })}</span>
              </li>
            ))}
          </ul>
        )}
      </Card>

      <Card className="p-4 space-y-2.5">
        <div className="text-micro font-semibold text-ink-mute">
          River Freight Gauges (USGS) &amp; Crops (USDA)
        </div>
        {data.usgs_water.length === 0 && data.usda_crops.length === 0 ? (
          <p className="text-xs text-ink-mute">USGS Mississippi/Ohio/Colorado river gauges refresh every 6 hours.</p>
        ) : (
          <ul className="space-y-1.5 text-xs">
            {data.usgs_water.slice(0, 5).map((w) => (
              <li key={w.series} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1 last:border-none">
                <span className="truncate text-ink-dim">{w.label || cleanSeriesLabel(w.series)}</span>
                <span className={`font-mono ${w.low_water_alert ? 'text-negative font-semibold' : 'text-ink'}`}>
                  {formatNumber(w.stage_ft ?? w.value ?? 0, { decimals: 1 })} ft
                  {w.low_water_alert ? ' · LOW' : ''}
                </span>
              </li>
            ))}
            {data.usda_crops.slice(0, 3).map((c) => (
              <li key={c.series} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1 last:border-none">
                <span className="truncate text-ink-dim">{cleanSeriesLabel(c.series)}</span>
                <span className="font-mono text-ink">{formatNumber(c.value, { decimals: 0 })}% G/E</span>
              </li>
            ))}
          </ul>
        )}
      </Card>

      <Card className="p-4 space-y-2.5">
        <div className="text-micro font-semibold text-ink-mute">
          AI &amp; Cloud Developer Adoption (HF · PyPI · GitHub)
        </div>
        {devRows.length === 0 ? (
          <p className="text-xs text-ink-mute">Hugging Face model downloads, PyPI SDK installs, and GitHub stars refresh every 6 hours.</p>
        ) : (
          <ul className="space-y-1.5 text-xs">
            {devRows.map((r) => (
              <li key={`${r.feed}-${r.series}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1 last:border-none">
                <span className="truncate text-ink-dim">{cleanSeriesLabel(r.series)}</span>
                <span className="font-mono text-ink">{formatNumber(r.value, { decimals: 0 })}</span>
              </li>
            ))}
          </ul>
        )}
      </Card>

      <Card className="p-4 space-y-2.5">
        <div className="text-micro font-semibold text-ink-mute">
          Stablecoin Supply &amp; On-Chain Fees (DeFiLlama)
        </div>
        {stableRows.length === 0 ? (
          <p className="text-xs text-ink-mute">Stablecoin mint/burn flows and protocol revenue refresh every 6 hours.</p>
        ) : (
          <ul className="space-y-1.5 text-xs">
            {stableRows.map((r) => (
              <li key={`${r.feed}-${r.series}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1 last:border-none">
                <span className="truncate text-ink-dim">{cleanSeriesLabel(r.series)}</span>
                <span className="font-mono text-ink">{moneyLabel(r.value)}</span>
              </li>
            ))}
          </ul>
        )}
      </Card>

      <Card className="p-4 space-y-2.5">
        <div className="text-micro font-semibold text-ink-mute">
          US Dollar Liquidity Plumbing (Treasury TGA · NY Fed)
        </div>
        {!data.dollar_liquidity && (data.treasury_dts?.length ?? 0) === 0 ? (
          <p className="text-xs text-ink-mute">Daily Treasury cash balance, ON RRP, and Standing Repo Facility refresh every 4 hours.</p>
        ) : (
          <ul className="space-y-1.5 text-xs">
            {data.dollar_liquidity && (
              <>
                <li className="flex items-center justify-between gap-2 border-b border-line/50 pb-1">
                  <span className="text-ink-dim">Treasury TGA cash</span>
                  <span className="font-mono text-ink">${formatNumber(data.dollar_liquidity.tga_billions, { decimals: 1 })}B</span>
                </li>
                <li className="flex items-center justify-between gap-2 border-b border-line/50 pb-1">
                  <span className="text-ink-dim">NY Fed ON RRP</span>
                  <span className="font-mono text-ink">${formatNumber(data.dollar_liquidity.rrp_billions, { decimals: 1 })}B</span>
                </li>
                <li className="flex items-center justify-between gap-2 border-b border-line/50 pb-1">
                  <span className="text-ink-dim">Net plumbing drain</span>
                  <span className="font-mono font-semibold text-accent">${formatNumber(data.dollar_liquidity.plumbing_drain_billions, { decimals: 1 })}B</span>
                </li>
              </>
            )}
            {(data.treasury_dts ?? []).slice(0, 3).map((r) => (
              <li key={`${r.feed}-${r.series}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1 last:border-none">
                <span className="truncate text-ink-dim">{cleanSeriesLabel(r.series)}</span>
                <span className="font-mono text-ink">
                  {r.series.endsWith('_m') ? `$${formatNumber(r.value, { decimals: 0 })}M` : moneyLabel(r.value)}
                </span>
              </li>
            ))}
          </ul>
        )}
      </Card>

      <Card className="p-4 space-y-2.5">
        <div className="text-micro font-semibold text-ink-mute">
          US Nuclear Fleet (NRC) &amp; Local Rents (Zillow)
        </div>
        {(data.nrc_nuclear?.length ?? 0) === 0 && (data.housing_markets?.length ?? 0) === 0 ? (
          <p className="text-xs text-ink-mute">Daily NRC reactor capacity and Zillow metro rent indices refresh automatically.</p>
        ) : (
          <ul className="space-y-1.5 text-xs">
            {(data.nrc_nuclear ?? []).slice(0, 4).map((r) => (
              <li key={`${r.feed}-${r.series}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1 last:border-none">
                <span className="truncate text-ink-dim">{cleanSeriesLabel(r.series)}</span>
                <span className="font-mono text-ink">{formatNumber(r.value, { decimals: 1 })}{r.series.includes('pct') ? '%' : ''}</span>
              </li>
            ))}
            {(data.housing_markets ?? []).slice(0, 3).map((r) => (
              <li key={`${r.feed}-${r.series}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1 last:border-none">
                <span className="truncate text-ink-dim">{cleanSeriesLabel(r.series)}</span>
                <span className="font-mono text-ink">{moneyLabel(r.value)}</span>
              </li>
            ))}
          </ul>
        )}
      </Card>

      <Card className="p-4 space-y-2.5 md:col-span-2">
        <div className="text-micro font-semibold text-ink-mute">
          Real-Economy Pulse (TSA Travel · Rail · Power LMP · Consumer Apps)
        </div>
        {(data.tsa_travel?.length ?? 0) === 0 &&
        (data.lmp_power?.length ?? 0) === 0 &&
        (data.stb_rail?.length ?? 0) === 0 &&
        (data.steam_players?.length ?? 0) === 0 &&
        (data.consumer_apps?.length ?? 0) === 0 ? (
          <p className="text-xs text-ink-mute">
            TSA daily flyers, ERCOT real-time wholesale power ($/MWh), Steam concurrency, and Apple App Store charts refresh every 4 hours.
          </p>
        ) : (
          <div className="grid grid-cols-1 md:grid-cols-2 gap-3 text-xs">
            <ul className="space-y-1.5">
              {(data.tsa_travel ?? []).slice(0, 2).map((r) => (
                <li key={`${r.feed}-${r.series}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1 last:border-none">
                  <span className="truncate text-ink-dim">{cleanSeriesLabel(r.series)}</span>
                  <span className="font-mono text-ink">
                    {r.series.includes('yoy') ? `${formatNumber(r.value, { decimals: 1 })}%` : formatNumber(r.value, { decimals: 0 })}
                  </span>
                </li>
              ))}
              {(data.lmp_power ?? []).slice(0, 3).map((r) => (
                <li key={`${r.feed}-${r.series}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1 last:border-none">
                  <span className="truncate text-ink-dim">{cleanSeriesLabel(r.series)}</span>
                  <span className={`font-mono ${r.value >= 100 ? 'text-negative font-semibold' : 'text-ink'}`}>
                    ${formatNumber(r.value, { decimals: 1 })}/MWh
                  </span>
                </li>
              ))}
              {(data.stb_rail ?? []).slice(0, 2).map((r) => (
                <li key={`${r.feed}-${r.series}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1 last:border-none">
                  <span className="truncate text-ink-dim">{cleanSeriesLabel(r.series)}</span>
                  <span className="font-mono text-ink">{formatNumber(r.value, { decimals: 1 })}</span>
                </li>
              ))}
            </ul>
            <ul className="space-y-1.5">
              {(data.steam_players ?? []).slice(0, 3).map((r) => (
                <li key={`${r.feed}-${r.series}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1 last:border-none">
                  <span className="truncate text-ink-dim">{cleanSeriesLabel(r.series)}</span>
                  <span className="font-mono text-ink">{formatNumber(r.value, { decimals: 0 })} live</span>
                </li>
              ))}
              {(data.consumer_apps ?? []).slice(0, 4).map((r) => (
                <li key={`${r.feed}-${r.series}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1 last:border-none">
                  <span className="truncate text-ink-dim">{cleanSeriesLabel(r.series)}</span>
                  <span className="font-mono text-accent">#{formatNumber(r.value, { decimals: 0 })}</span>
                </li>
              ))}
            </ul>
          </div>
        )}
      </Card>

      <Card className="p-4 space-y-2.5 md:col-span-2">
        <div className="text-micro font-semibold text-ink-mute">
          Physical Hazards (USGS Earthquakes · NIFC Wildfires · NHC Storms · FEMA)
        </div>
        {!Array.isArray(data.physical_hazards) || data.physical_hazards.length === 0 ? (
          <p className="text-xs text-ink-mute">
            Significant earthquakes (M5+), active wildfires, tropical storms, and FEMA disaster declarations refresh every 4 hours.
          </p>
        ) : (
          <ul className="space-y-1.5 text-xs">
            {data.physical_hazards.slice(0, 6).map((h: Record<string, unknown>, idx: number) => {
              const sev = String(h.severity ?? '').toLowerCase();
              const tone = sev === 'critical' || sev === 'high' ? 'text-negative' : sev === 'moderate' ? 'text-caution' : 'text-ink-dim';
              const dateLabel = String(h.event_date ?? h.observed_date ?? '').slice(0, 10);
              return (
                <li
                  key={String(h.hazard_id ?? h.event_id ?? `${h.source}-${idx}`)}
                  className="flex items-baseline justify-between gap-3 border-b border-line/50 pb-1 last:border-none"
                >
                  <span className="min-w-0 truncate text-ink">
                    <span className="font-mono text-micro text-ink-mute">[{String(h.source ?? h.kind ?? 'hazard')}]</span>{' '}
                    {String(h.title ?? h.headline ?? h.summary ?? h.details ?? 'Physical hazard event')}
                  </span>
                  <span className={`shrink-0 font-mono text-micro tabular-nums ${tone}`}>
                    {h.magnitude != null ? `M${Number(h.magnitude).toFixed(1)}` : [sev, dateLabel].filter(Boolean).join(' · ')}
                  </span>
                </li>
              );
            })}
          </ul>
        )}
      </Card>

      <PublicDataOverviewStrip />

      <Card className="p-4 space-y-2.5 md:col-span-2">
        <div className="text-micro font-semibold text-ink-mute">
          Live Cloud &amp; AI Infrastructure Status · Space Weather
        </div>
        {(data.cloud_outages?.length ?? 0) === 0 && (data.space_weather?.length ?? 0) === 0 ? (
          <p className="text-xs text-ink-mute">OpenAI, Anthropic, Cloudflare, GitHub, Snowflake, Datadog, and NOAA Kp index refresh every 4 hours.</p>
        ) : (
          <div className="flex flex-wrap gap-2">
            {(data.cloud_outages ?? []).map((c) => (
              <span
                key={c.outage_id}
                className={`inline-flex items-center gap-1.5 rounded-md border px-2.5 py-1 text-xs ${
                  c.active_incidents > 0 || c.indicator !== 'none'
                    ? 'border-negative/40 bg-negative/10 text-negative'
                    : 'border-line bg-inset text-ink-dim'
                }`}
              >
                <span className="font-semibold">{c.provider}</span>
                <span className="font-mono text-micro">
                  {c.active_incidents > 0 ? `${c.active_incidents} incident` : 'OK'}
                </span>
              </span>
            ))}
            {(data.space_weather ?? []).slice(0, 1).map((sw) => (
              <span
                key={sw.series}
                className={`inline-flex items-center gap-1.5 rounded-md border px-2.5 py-1 text-xs ${
                  sw.value >= 5
                    ? 'border-caution/40 bg-caution/10 text-caution'
                    : 'border-line bg-inset text-ink-dim'
                }`}
              >
                <span className="font-semibold">NOAA Geomagnetic Kp</span>
                <span className="font-mono text-micro">{formatNumber(sw.value, { decimals: 1 })}</span>
              </span>
            ))}
          </div>
        )}
      </Card>
    </div>
  );
}

interface PublicDataOverviewResp {
  counts: Record<string, number>;
  series_feeds: Record<string, { count: number; latest_date: string | null }>;
  total_records: number;
}

export function PublicDataOverviewStrip() {
  const { data } = useSWR<PublicDataOverviewResp>('/public-data/overview', fetcher, {
    refreshInterval: POLL.rare,
    revalidateOnFocus: false,
  });
  if (!data) return null;
  const activeTables = Object.entries(data.counts ?? {}).filter(([, n]) => n > 0).sort((a, b) => b[1] - a[1]);
  const activeSeries = Object.entries(data.series_feeds ?? {}).filter(([, v]) => v.count > 0);
  const totalSources = Object.keys(data.counts ?? {}).length + Object.keys(data.series_feeds ?? {}).length;
  const populatedSources = activeTables.length + activeSeries.length;
  return (
    <Card className="p-4 space-y-2.5 md:col-span-2">
      <div className="flex flex-wrap items-baseline justify-between gap-2">
        <div className="text-micro font-semibold text-ink-mute">
          Free Public-Data Coverage ({populatedSources} of {totalSources} feeds populated)
        </div>
        <span className="font-mono text-micro tabular-nums text-ink">
          {formatCompact(data.total_records, { decimals: 1 })} stored records
        </span>
      </div>
      {activeTables.length === 0 && activeSeries.length === 0 ? (
        <p className="text-xs text-ink-mute">No public-data records stored yet.</p>
      ) : (
        <div className="flex flex-wrap gap-1.5 text-micro">
          {activeTables.slice(0, 10).map(([k, n]) => (
            <span key={k} className="rounded border border-line bg-inset px-2 py-0.5 font-mono tabular-nums text-ink-dim">
              {k.replace(/_/g, ' ')}: <span className="text-ink">{formatCompact(n, { decimals: 1 })}</span>
            </span>
          ))}
          {activeSeries.slice(0, 6).map(([k, v]) => (
            <span key={k} className="rounded border border-line bg-inset px-2 py-0.5 font-mono tabular-nums text-ink-dim">
              {k.replace(/_/g, ' ')}: <span className="text-ink">{formatCompact(v.count, { decimals: 1 })}</span>
            </span>
          ))}
        </div>
      )}
    </Card>
  );
}


/** Rows asked for per domain; a full list means there may be more. */
const RADAR_LIMIT = 15;

/**
 * Cross-domain early-warning radar: GET /api/v1/public-data/risk-radar.
 *
 * Six feeds that rarely move together and matter most when they do -- bank
 * stress, accounting red flags, disclosed breaches, trial readouts, tracked
 * aircraft and live cloud outages. The endpoint returns each as its own list;
 * what a reader needs first is which domain is lit at all, so each gets one
 * line with its count and its newest item rather than six separate tables.
 */
export function RiskRadarPanel() {
  const { data, isLoading, error } = useSWR<RiskRadarResponse>(`/public-data/risk-radar?limit=${RADAR_LIMIT}`, fetcher, {
    refreshInterval: POLL.rare,
  });

  if (error) {
    return (
      <Card className="p-4">
        <p className="text-xs text-ink-mute">The cross-domain risk radar is temporarily unavailable.</p>
      </Card>
    );
  }
  if (isLoading) return <LoadingLines lines={3} label="Loading bank stress, red flags, breaches, trials, jets, and outages" />;
  if (!data) return null;

  const domains: { key: string; label: string; count: number; lead: string | null; variant: 'warning' | 'info' | 'neutral' }[] = [
    {
      key: 'fdic_bank_stress',
      label: 'Bank stress (FDIC)',
      count: data.fdic_bank_stress.length,
      lead: data.fdic_bank_stress[0]
        ? `${data.fdic_bank_stress[0].bank_name} · ${data.fdic_bank_stress[0].stress_flag}`
        : null,
      variant: 'warning',
    },
    {
      key: 'sec_red_flags',
      label: 'Accounting red flags (SEC)',
      count: data.sec_red_flags.length,
      lead: data.sec_red_flags[0]
        ? `${data.sec_red_flags[0].ticker || data.sec_red_flags[0].form} · ${data.sec_red_flags[0].flag_type}`
        : null,
      variant: 'warning',
    },
    {
      key: 'cyber_breaches',
      label: 'Disclosed breaches',
      count: data.cyber_breaches.length,
      lead: data.cyber_breaches[0]
        ? `${data.cyber_breaches[0].entity_name} · ${data.cyber_breaches[0].severity}`
        : null,
      variant: 'warning',
    },
    {
      key: 'clinical_trials',
      label: 'Trials reading out',
      count: data.clinical_trials.length,
      lead: data.clinical_trials[0]
        ? `${data.clinical_trials[0].sponsor} · ${data.clinical_trials[0].phase || data.clinical_trials[0].status || 'listed'}`
        : null,
      variant: 'info',
    },
    {
      key: 'aviation_sightings',
      label: 'Tracked aircraft',
      count: data.aviation_sightings.length,
      lead: data.aviation_sightings[0]
        ? `${data.aviation_sightings[0].operator || data.aviation_sightings[0].tail_number || 'unidentified'} · ${data.aviation_sightings[0].kind}`
        : null,
      variant: 'info',
    },
    {
      key: 'active_cloud_outages',
      label: 'Cloud outages live',
      count: data.active_cloud_outages.length,
      lead: data.active_cloud_outages[0]
        ? `${data.active_cloud_outages[0].provider} · ${data.active_cloud_outages[0].indicator}`
        : null,
      variant: 'warning',
    },
  ];

  const lit = domains.filter((d) => d.count > 0);
  const unread = domains.filter((d) => (data.unavailable ?? []).includes(d.key));

  return (
    <Card className="p-4 space-y-2.5">
      <div className="flex items-center justify-between gap-2">
        <div className="text-micro font-semibold text-ink-mute">
          Cross-Domain Risk Radar
        </div>
        <Badge variant={lit.length > 0 ? 'warning' : 'neutral'}>
          {lit.length} of {domains.length} lit
        </Badge>
      </div>
      {lit.length === 0 && unread.length === 0 ? (
        <p className="text-xs text-ink-mute">
          No current bank stress, accounting red flags, breaches, trial readouts, tracked aircraft, or cloud outages.
        </p>
      ) : null}
      {lit.length > 0 ? (
        <ul className="space-y-1.5 text-xs">
          {lit.map((d) => (
            <li key={d.label} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1 last:border-none">
              <span className="min-w-0 flex-1">
                <span className="text-ink-dim">{d.label}</span>
                {d.lead ? <span className="block truncate text-ink-mute">{d.lead}</span> : null}
              </span>
              <Badge variant={d.variant}>{formatNumber(d.count, { decimals: 0 })}{d.count >= RADAR_LIMIT ? '+' : ''}</Badge>
            </li>
          ))}
        </ul>
      ) : null}
      {unread.length > 0 ? (
        <p className="text-xs text-ink-mute">Could not be read: {unread.map((d) => d.label).join(', ')}.</p>
      ) : null}
    </Card>
  );
}
