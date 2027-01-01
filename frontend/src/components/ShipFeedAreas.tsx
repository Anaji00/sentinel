'use client';

/** Each area of the live ship feed and how many ships it delivered, so an area with no receiver does not read as an empty sea (/radar/ship-areas). */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { ClockTime } from './ui/ClockTime';
import { POLL } from './ui/DataProvider';

export interface ShipFeed {
  read: boolean;
  source: string | null;
  credit: string | null;
  areas: { area: string; state: string; last_heard_at: string | null; days: { day: string; messages: number; ships: number }[] }[];
}

export function ShipFeedAreas() {
  const { data, error } = useSWR<ShipFeed>('/radar/ship-areas', fetcher, { refreshInterval: POLL.slow, revalidateOnFocus: false });
  if (!data && !error) return null;
  return (
    <section aria-label="Ship feed by area" className="panel space-y-2 text-sm">
      <h2 className="title-3">Ship feed by area</h2>
      {!data?.read ? (
        <p className="text-caution">Not read: the ship collector has left no record, or it could not be opened.</p>
      ) : (
        <>
          <p className="text-ink-dim">Different ships heard each day (UTC) from {data.source}. An area marked silent is one we cannot see, not an empty sea.
            The Strait of Hormuz area also takes in the waters off Dubai and Fujairah, and its ships are heard there, seldom in the strait itself.</p>
          <div className="overflow-x-auto">
            <table className="w-full text-left">
              <thead className="text-ink-mute">
                <tr>
                  <th scope="col" className="py-1 pr-3 font-medium">Area</th>
                  <th scope="col" className="py-1 pr-3 font-medium">Now</th>
                  <th scope="col" className="py-1 pr-3 font-medium">Last heard</th>
                  <th scope="col" className="py-1 pr-3 font-medium">Today</th>
                  <th scope="col" className="py-1 font-medium">Seven days before, newest first</th>
                </tr>
              </thead>
              <tbody>
                {data.areas.map((a) => (
                  <tr key={a.area} className="border-t border-line">
                    <th scope="row" className="py-1 pr-3 font-medium text-ink">{a.area}</th>
                    <td className={`py-1 pr-3 ${a.state === 'delivering' ? 'text-ink-dim' : 'text-caution'}`}>{a.state}</td>
                    <td className="py-1 pr-3 text-ink-dim">{a.last_heard_at ? <ClockTime value={a.last_heard_at} withDate seconds={false} /> : 'never'}</td>
                    <td className="py-1 pr-3 tabular-nums text-ink">{a.days[0]?.ships ?? 0}</td>
                    <td className="py-1 tabular-nums text-ink-dim">{a.days.slice(1).map((d) => d.ships).join(', ')}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          {data.credit && <p className="text-micro text-ink-mute">{data.credit}</p>}
        </>
      )}
    </section>
  );
}

export default ShipFeedAreas;
