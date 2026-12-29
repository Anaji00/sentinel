'use client';

/**
 * The signed-in person's own settings (services/api_gateway/routes/me.py):
 * the stocks they follow, their town, and what home leads with. Saved on the
 * account, so they follow the person across browsers.
 */

import useSWR from 'swr';
import { apiClient, fetcher } from './api';
import type { NotifyPrefs } from './notifications';

export interface MyTown {
  agency: string;
  state: string;
}

export type Focus = 'stocks' | 'civic' | 'both';

export interface Preferences {
  saved: boolean;
  email_configured?: boolean;
  tickers: string[];
  town: MyTown | null;
  focus: Focus;
  welcomed: boolean;
  notify?: NotifyPrefs;
  /** When this person last pressed "mark all as seen" on the digest; the cut-off for what changed since. */
  last_seen_at?: string | null;
  /** Small yes/no flags kept on the account, such as which introductions have been seen. */
  flags?: Record<string, boolean>;
  /** User-saved filter presets keyed by preset id. */
  saved_filters?: Record<string, Record<string, unknown>>;
}

export const PREFERENCES_KEY = '/me/preferences';

/** A followed-stocks list with one symbol added or removed, order kept. */
export function toggleTicker(list: string[], ticker: string): string[] {
  const t = ticker.trim().toUpperCase();
  return list.includes(t) ? list.filter((x) => x !== t) : [...list, t];
}

/** How many followed stocks are on today's calls, in a sentence. */
export function callsLine(onCalls: number, followed: number): string {
  if (!followed) return 'Follow stocks from any stock page to see them here.';
  if (!onCalls)
    return followed === 1 ? "Your stock isn't on today's calls." : `None of your ${followed} stocks is on today's calls.`;
  return `${onCalls} of your ${followed} stock${followed === 1 ? ' is' : 's are'} on today's calls.`;
}

export function usePreferences() {
  const { data, error, mutate } = useSWR<Preferences>(PREFERENCES_KEY, fetcher, {
    revalidateOnFocus: false,
  });
  const save = async (patch: Partial<Omit<Preferences, 'saved'>>): Promise<void> => {
    // Optimistic: merge against latest cache entry (safe under rapid concurrent toggles),
    // and revalidate from server if the write fails rather than overwriting with a stale closure.
    await mutate((cur) => (cur ? { ...cur, ...patch } : cur), { revalidate: false });
    try {
      const res = await apiClient.patch<Preferences>(PREFERENCES_KEY, patch);
      await mutate(res.data, { revalidate: false });
    } catch (err) {
      await mutate();
      throw err;
    }
  };
  return { prefs: data, error, save };
}
