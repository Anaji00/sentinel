/** The nine Markets views in four groups. Every old `?view=` address still names the same view. */

export interface MarketGroup {
  label: string;
  views: readonly string[];
}

export const MARKET_GROUPS: readonly MarketGroup[] = [
  { label: 'Prices', views: ['prices', 'commodities', 'chips', 'indices'] },
  { label: 'Economy', views: ['economy', 'altdata'] },
  { label: 'Crypto', views: ['crypto'] },
  { label: 'Flows', views: ['flow', 'radar'] },
];

export const groupOf = (view: string): MarketGroup => MARKET_GROUPS.find((g) => g.views.includes(view)) ?? MARKET_GROUPS[0];
