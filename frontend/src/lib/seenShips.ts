import useSWR from 'swr';
import { POLL } from '../components/ui/DataProvider';
import { fetcher } from './api';
import { shipsSeen, type SearchedWater, type SeenHull } from './places';

/** Ships in the newest pictures of a place's waters. A water that failed is left out here and named under the map. */
export function useSeenShips(areas: string[] | undefined): { waters: SearchedWater[]; loaded: boolean; failed: number } {
  const { data } = useSWR<{ waters: SearchedWater[]; failed: number }>(
    areas?.length ? ['place-waters', ...areas] : null,
    async () => {
      const read = await Promise.allSettled((areas ?? []).map((a) => fetcher(`/ships/areas/${a}`) as Promise<SearchedWater>));
      return { waters: read.flatMap((r) => (r.status === 'fulfilled' ? [r.value] : [])), failed: read.filter((r) => r.status === 'rejected').length };
    },
    { refreshInterval: POLL.rare },
  );
  return { waters: data?.waters ?? [], loaded: !areas?.length || data !== undefined, failed: data?.failed ?? 0 };
}

/** The longest ship of each water first, then the next longest anywhere, so the photos are not all of one anchorage. */
export function pickForPhotos(waters: SearchedWater[], n: number): SeenHull[] {
  const seen = waters.map(shipsSeen).filter((s) => s.length > 0);
  const first = seen.map((s) => s[0]);
  const rest = seen.flatMap((s) => s.slice(1)).sort((a, b) => b.length_m - a.length_m);
  return [...first, ...rest].slice(0, n);
}
