'use client';

/** Real ships in the newest satellite pictures of a place's waters (services/collector-ships), each cut out of the picture it was found in. */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../../lib/api';
import { failedWithout } from '../../lib/dataHealth';
import { capitalised } from '../../lib/format';
import { hullWords, lengthNote, lengthWords, shipsSeen, type SearchedWater, type SeenHull } from '../../lib/places';
import { Button } from '../ui/Button';
import { ClockTime } from '../ui/ClockTime';
import { POLL } from '../ui/DataProvider';
import { LoadingLines } from '../ui/Skeleton';

const FIRST = 6;

function Hull({ hull }: { hull: SeenHull }) {
  const { data, error } = useSWR<{ picture: string | null }>(`/ships/contacts/${hull.label}`, fetcher, { revalidateOnFocus: false });
  const words = hullWords(hull);
  return (
    <figure className="space-y-1.5">
      {data?.picture?.startsWith('data:image/png;base64,') ? (
        // eslint-disable-next-line @next/next/no-img-element -- a small stored picture sent as text
        <img src={data.picture} alt={`Ship ${hull.label} from above, ${lengthWords(hull)}`} className="aspect-square w-full" style={{ imageRendering: 'pixelated' }} />
      ) : (
        <div className="flex aspect-square unsurveyed w-full items-center justify-center text-sm text-ink-dim">
          <span className="bg-page px-1.5">{error ? 'picture not read' : data ? 'no picture kept' : 'loading'}</span>
        </div>
      )}
      <figcaption className="text-sm leading-snug text-ink-dim">
        <span className="font-semibold text-ink">{capitalised(lengthWords(hull))}.</span> {words}
        {hull.verdict === 'one' && hull.ship?.vessel_type && `, ${hull.ship.vessel_type.toLowerCase()}`}
        {lengthNote(hull) && <span className="block">{lengthNote(hull)}</span>}
        {hull.verdict === 'one' && hull.ship?.marks[0] && <span className="block text-caution">{hull.ship.marks[0].why}</span>}
      </figcaption>
    </figure>
  );
}

function Water({ area }: { area: string }) {
  const [all, setAll] = React.useState(false);
  const { data, error } = useSWR<SearchedWater>(`/ships/areas/${area}`, fetcher, { refreshInterval: POLL.rare });
  if (failedWithout(error, data)) return <p className="text-ink-dim">Not read: the ship pictures for {area.replace(/_/g, ' ')} did not load.</p>;
  if (!data) return <LoadingLines lines={3} label="Loading ship pictures" />;
  const ships = shipsSeen(data);
  const looked = data.passes.length > 0;
  return (
    <div className="space-y-4">
      <h3 className="title-3 text-ink">{data.name}</h3>
      {ships.length === 0 ? (
        <p className="max-w-[44em] text-ink-dim">
          {looked ? 'No ship was found in a clear picture of the last ten days. Cloud can hide them.' : 'Not read: no satellite picture of this water is stored yet.'}
        </p>
      ) : (
        <>
          <p className="max-w-[44em] text-ink-dim">
            {ships.length} ships in the {ships[0].source === 'photo' ? 'photo' : 'radar picture'} of <ClockTime value={ships[0].seen_at} withDate seconds={false} withZone />,{' '}
            {ships.filter((s) => s.length_m >= 100).length} of them over 100 metres.
          </p>
          <div className="grid grid-cols-2 gap-3 sm:grid-cols-3 lg:grid-cols-6">
            {(all ? ships : ships.slice(0, FIRST)).map((s) => (
              <Hull key={s.label} hull={s} />
            ))}
          </div>
          {ships.length > FIRST && (
            <Button variant="link" size="sm" onClick={() => setAll((v) => !v)}>
              {all ? 'Show the longest only' : `Show all ${ships.length}`}
            </Button>
          )}
        </>
      )}
    </div>
  );
}

export function ShipsSection({ areas }: { areas: string[] }) {
  return (
    <section aria-label="Ships seen from space" className="space-y-8">
      <h2 className="title-2 text-ink">Ships seen from space</h2>
      {areas.length === 0 ? (
        <p className="text-ink-dim">Not surveyed: this water is not searched by satellite.</p>
      ) : (
        <>
          {areas.map((a) => (
            <Water key={a} area={a} />
          ))}
          <p className="max-w-[60em] text-sm text-ink-dim">
            Lengths are measured from the picture. A radar length is usually right to within 40 metres, and glare can add more on large ships. Radar leaves out ships tied up at a jetty or terminal, because it can&apos;t tell them apart from it. A name is the ship that reported a position nearest in place, time and size. A ship with no name is one that none of
            our sources placed there, which does not mean it is hiding. Copernicus Sentinel-2 and Sentinel-1, European Space Agency; names partly from
            hormuz.data-tracking.net (CC BY 4.0).
          </p>
        </>
      )}
    </section>
  );
}
