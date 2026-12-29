/**
 * Single plain-English vocabulary for maritime, aviation, and orbital activity
 * types shared across map layers, conflict zones, and event stories.
 */

export const MARITIME_ACTIVITY_LABELS: Record<string, string> = {
  vessel_dark: 'Dark vessels',
  vessel_spoof: 'Ship position spoofing',
  vessel_sts: 'Ship-to-ship transfers',
  flight_anomaly: 'Unusual flights',
  supply_chain_metric: 'Radar satellite passes',
  viirs_lit_vessels: 'Lit vessels at night (VIIRS)',
};

export function maritimeActivityLabel(kind: string): string {
  return MARITIME_ACTIVITY_LABELS[kind] ?? kind.replace(/_/g, ' ');
}
