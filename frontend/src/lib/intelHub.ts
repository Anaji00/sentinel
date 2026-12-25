/**
 * Typed contracts and pure helpers for SENTINEL's Desk Hub (/api/v1/intel/*).
 */

export type HubTab =
  | 'brief'
  | 'blast'
  | 'ripple'
  | 'timeline'
  | 'energy'
  | 'catalysts'
  | 'receipts'
  | 'osint'
  | 'civic';

export interface RipplePreset {
  id: string;
  label: string;
}

export const RIPPLE_PRESETS: RipplePreset[] = [
  { id: 'fab:tsmc_hsinchu', label: 'TSMC Hsinchu Fabs' },
  { id: 'chokepoint:hormuz', label: 'Strait of Hormuz' },
  { id: 'chokepoint:bab_el_mandeb', label: 'Bab-el-Mandeb' },
  { id: 'refinery:abqaiq', label: 'Abqaiq Processing' },
  { id: 'lng:sabine_pass', label: 'Sabine Pass LNG' },
  { id: 'NVDA', label: 'NVDA' },
  { id: 'XOM', label: 'XOM' },
];

export const CATEGORY_LABELS: Record<string, string> = {
  federal_register: 'Federal Register',
  sec_enforcement: 'SEC Enforcement',
  federal_litigation: 'PACER Litigation',
  macro_release: 'Macro / Kalshi',
  osint: 'Verified OSINT',
  litigation: 'PACER Docket',
  regulatory: 'Regulatory Rule',
  contract: 'Federal Contract',
  filing: 'SEC Filing',
};

export function parseWatchlistTickers(input: string): string[] {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const part of input.split(/[\s,;]+/)) {
    const clean = part.trim().toUpperCase().replace(/[^A-Z0-9.=^-]/g, '');
    if (clean && !seen.has(clean)) {
      seen.add(clean);
      out.push(clean);
    }
    if (out.length >= 25) break;
  }
  return out;
}

export function categoryLabel(key: string): string {
  return CATEGORY_LABELS[key] ?? key.replace(/_/g, ' ');
}

export interface MorningBriefResponse {
  generated_at: string;
  top_osint: Array<{
    ticker: string;
    admiralty_code: string;
    horizon: string;
    headline: string;
    source: string;
    observed_at?: string | null;
    primary_ref?: string | null;
  }>;
  /** False or absent: the hotspot readings were missing, so an empty list says nothing. */
  hotspots_read?: boolean;
  elevated_hotspots: Array<{
    key: string;
    name: string;
    tier: string;
    composite_score: number;
    active_corroborating_feeds?: string[];
  }>;
  sector_excitations: Array<{ source: string; target: string; ratio: number }>;
  notable_chokepoints: Array<{
    chokepoint: string;
    direction: string;
    transit_z_30d: number | null;
    obs_date: string;
  }>;
  recent_patterns: Array<{
    rule_name: string;
    primary_entity_id: string;
    summary_headline: string;
    detected_at: string;
  }>;
  trust_strip: {
    /** The hourly check of event scores against the last two weeks; null when it has not run. Not the market's regime. */
    score_drift_detected: boolean | null;
    score_samples: number | null;
    domains_tracked: number;
    drifted_domains: string[];
  };
}

export interface BlastRadiusResponse {
  tickers: string[];
  total_tickers: number;
  total_exposures: number;
  concentrated_nodes: Array<{ node: string; tickers: string[]; count: number }>;
  items: Array<{
    ticker: string;
    exposure_count: number;
    physical_assets: Array<{
      asset_id: string;
      name: string;
      category: string;
      iso3: string;
      global_capacity_share_pct: number;
    }>;
    verified_osint: Array<{ admiralty_code: string; headline: string; horizon: string }>;
    litigation: Array<{ case_name: string; nos_code: string; date_filed: string }>;
    regulatory_rules: Array<{ title: string; publication_date: string }>;
    federal_contracts: Array<{ agency: string; revenue_pct: number; start_date: string }>;
    supply_chain: Array<{ ticker: string; role: string; pct?: number | null }>;
  }>;
}

export interface ShockRippleResponse {
  origin: {
    id: string;
    label: string;
    kind: string;
    iso3?: string | null;
    global_capacity_share_pct?: number | null;
  };
  commodities: string[];
  hop1: Array<{ target: string; relation: string; weight: number; basis: string }>;
  hop2: Array<{ via: string; target: string; relation: string; weight: number; basis: string }>;
  sector_spillovers: Array<{
    sector: string;
    top_exciting: Array<{ source: string; ratio: number }>;
  }>;
}

export interface TickerTimelineResponse {
  ticker: string;
  asset_class: string | null;
  series: Array<{ day: string; close: number | null; kalman: number | null; volume: number | null }>;
  markers: Array<{
    day: string;
    kind: string;
    admiralty_code: string;
    headline: string;
    source: string;
    ref?: string | null;
  }>;
}

export interface EnergyFreightResponse {
  updated_at: string;
  stressed_chokepoint_count: number;
  thermal_alert_count: number;
  chokepoints: Array<{
    chokepoint: string;
    obs_date: string;
    transit_volume: number;
    transit_z_30d: number | null;
    queue_wait_z_30d: number | null;
    direction: string;
    /** The page about this place, and its share of traffic from a fixed stretch before the crisis. Null: nothing to compare with. */
    place: string | null;
    level: number | null;
    normal_per_day: number | null;
    normal_label: string | null;
  }>;
  thermal_alerts: Array<{
    occurred_at: string;
    headline: string;
    iso3?: string | null;
    reliability_grade: string;
  }>;
  energy_assets: Array<{
    asset_id: string;
    name: string;
    category: string;
    iso3: string;
    operator_tickers: string[];
    commodity_exposure: string[];
    global_capacity_share_pct: number;
  }>;
  exposed_tickers: string[];
  exposed_commodities: string[];
}

export interface CatalystCalendarResponse {
  as_of: string;
  upcoming_count: number;
  recent_count: number;
  upcoming: Array<{
    date: string;
    category: string;
    admiralty_code: string;
    title: string;
    tickers: string[];
    ref?: string | null;
  }>;
  recent: Array<{
    date: string;
    category: string;
    admiralty_code: string;
    title: string;
    tickers: string[];
    ref?: string | null;
  }>;
  iv_divergences?: Array<{
    indicator: string;
    proxy_ticker: string;
    yes_prob: number;
    event_uncertainty: number;
    atm_iv_pct: number;
    signal: string;
    close_time?: string | null;
  }>;
}

export interface ReceiptsResponse {
  include_context: boolean;
  agents: Array<{
    agent_name: string;
    resolved: number;
    accuracy: number | null;
    brier_score: number | null;
    consensus_weight: number | null;
    standing: string;
  }>;
  patterns: Array<{
    family: string;
    sessions: number;
    n: number;
    held: number;
    hit_rate: number | null;
    proven: boolean;
  }>;
}

/** Whether an upstream feed is answering. An empty list from a feed that is not "ok" says nothing about the world. */
export interface FeedStatus {
  state: 'ok' | 'failing' | 'not_set_up';
  reason: string | null;
  since: string;
  last_ok_at: string | null;
  failures: number;
}

export interface OsintFeedsResponse {
  updated_at: string | null;
  feeds?: Record<string, FeedStatus>;
  ioda_outages: Array<{
    entity_code: string;
    entity_name: string;
    datasource: string;
    level: string;
    drop_pct: number | null;
    occurred_at: string;
    started_at?: string | null;
  }>;
  gdacs_disasters: Array<{
    event_id: string;
    event_label: string;
    name: string;
    alert_level: string;
    country: string;
    iso3?: string | null;
  }>;
  space_weather: {
    scales: { G: number; R: number; S: number; G_text?: string; R_text?: string; S_text?: string };
    kp: { latest_kp?: number | null; max_kp_24h?: number | null; observed_at?: string | null };
    alerts: Array<{ product_id: string; issue_datetime: string; headline: string }>;
    geomagnetic_gnss_interference: boolean;
  };
  eonet_events: Array<{
    event_id: string;
    title: string;
    categories: string[];
    date: string;
  }>;
  reliefweb_disasters: Array<{
    id: string;
    name: string;
    glide?: string | null;
    status: string;
    countries: string[];
    types: string[];
  }>;
  gpsjam: {
    date: string | null;
    elevated_hexes: Array<{
      h3_index: string;
      bad_aircraft: number;
      total_aircraft: number;
      bad_pct: number;
      tier: string;
      lat?: number | null;
      lon?: number | null;
    }>;
    red_count: number;
    yellow_count: number;
    solar_confounder_active: boolean;
  };
  counts: {
    /** null when the feed did not answer. */
    ioda: number | null;
    gdacs: number | null;
    eonet: number | null;
    reliefweb: number | null;
    gpsjam_elevated: number | null;
    swpc_alerts: number | null;
  };
}

export interface CorporateOsintLeaderboardResponse {
  count: number;
  leaders: Array<{
    ticker: string;
    converging_fronts: number;
    dockets: number;
    enforcement_dockets: number;
    sec_enforcements: number;
    federal_rules: number;
    lobbying_spikes: number;
    contracts: number;
    contract_usd: number;
  }>;
}

export interface CorporateOsintDossierResponse {
  ticker: string;
  profile: {
    ticker: string;
    pressure_score: number;
    active_fronts: string[];
    converging_fronts_count: number;
    scores: Record<string, number>;
    total_contract_usd: number;
    sanctions: {
      highest_tier: string;
      legally_sanctioned: boolean;
      counts: Record<string, number>;
    };
    highlights: string[];
  };
}

export interface CivicGrowthResponse {
  total: number;
  active: number;
  stale_or_removed: number;
  retention_rate: number;
  top_manufacturers: Array<{
    manufacturer: string;
    active: number;
    stale_or_removed: number;
    total: number;
  }>;
}

export interface StockSignalsResponse {
  ticker: string;
  event_stack: {
    ticker: string;
    pills: Array<{ label: string; value: string; tone: string }>;
    iv_rv_spread_pts: number | null;
    sanction_tier: string;
    pressure_score: number;
  };
  squeeze: {
    squeeze_score: number;
    regime: string;
    short_veto_recommended: boolean;
    drivers: string[];
  };
  options_skew: {
    skew_25d_pts: number | null;
    term_spread_pts: number | null;
    term_inverted: boolean;
    regime: string;
  };
  crowding_13f: {
    /** 'crowded_exit_risk' is a warning about how hard it could fall, not a view on direction. */
    regime: 'unknown' | 'normal' | 'crowded_exit_risk';
    /** All 13F shares over average daily volume. */
    days_to_exit: number | null;
    /** 0 to 1, among the companies measured that day. */
    exit_percentile: number | null;
    filer_count: number;
    /** Change on the quarter in the share of 13F filers holding it. */
    holder_change_pct: number | null;
    top5_share_pct: number | null;
    hhi: number | null;
    top_holders: Array<{ name: string; share_pct: number }>;
    period: string | null;
    public_day: string | null;
  };
  revenue_at_risk: {
    revenue_at_risk_pct: number;
    customer_concentration_pct: number;
    geo_asset_risk_pct: number;
  };
}

export interface VendorFootprintResponse {
  vendor: string;
  mapped_devices: number;
  agency_count: number;
  state_count: number;
  technologies: string[];
  federal_contracts_count: number;
  federal_contracts_usd: number;
  lobbying_filings_count: number;
  lobbying_usd: number;
  court_cases_count: number;
}

/** What a strait's row says: its level against normal traffic first, because a strait that has been empty for a month looks steady. */
export function chokepointWords(c: EnergyFreightResponse['chokepoints'][number]): { text: string; tone: 'bad' | 'watch' | 'plain' } {
  const z = c.transit_z_30d;
  const lately = z == null ? 'no recent comparison' : z <= -1.2 ? 'falling' : z >= 1.2 ? 'rising' : 'steady this month';
  if (c.level != null) {
    const pct = `${Math.round(c.level * 100)}% of normal`;
    return { text: `${pct}, ${lately}`, tone: c.level < 0.7 ? 'bad' : z != null && Math.abs(z) >= 1.2 ? 'watch' : 'plain' };
  }
  const word = lately.charAt(0).toUpperCase() + lately.slice(1);
  return { text: word, tone: z != null && z <= -1.2 ? 'bad' : z != null && z >= 1.2 ? 'watch' : 'plain' };
}

/** Why a feed's empty list says nothing, or null when the feed is answering and empty means none. */
export function feedProblem(data: Pick<OsintFeedsResponse, 'feeds'>, name: string): string | null {
  const status = data.feeds?.[name];
  if (status?.state === 'ok') return null;
  if (status?.state === 'not_set_up') return 'Not read: this source is not set up yet.';
  const last = status?.last_ok_at ? ` It last answered on ${status.last_ok_at.slice(0, 10)}.` : '';
  return `Not read: the source is not answering.${last} This does not mean there is nothing.`;
}
