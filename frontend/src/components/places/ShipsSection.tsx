'use client';

/** Real ships in the newest satellite pictures of a place's waters (services/collector-ships), each cut out of the picture it was found in. */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../../lib/api';
import { failedWithout } from '../../lib/dataHealth';
import { capitalised } from '../../lib/format';
import { hullWords, lengthNote, lengthWords, shipsSeen, type SearchedWater, type SeenHull } from '../../lib/places';
import { insideLowWords, trackerLowWords } from '../../lib/ships';
import { HeardShips } from '../ships/HeardShips';
import { Button } from '../ui/Button';
import { ClockTime } from '../ui/ClockTime';
import { POLL } from '../ui/DataProvider';
import { LoadingLines } from '../ui/Skeleton';

const FIRST = 6;

interface FilmstripFrame {
  id: number;
  source: string;
  seen_at: string;
  length_m: number | null;
  width_m: number | null;
  axis_deg: number | null;
  heading_deg: number | null;
  speed_kn: number | null;
  strength: number | null;
  fast_craft: boolean;
  picture: string;
}

interface ContactDetailResp {
  picture: string | null;
  fixed?: boolean;
  fast_craft?: boolean;
  candidates?: { ship_key: string; name: string | null; distance_m: number; score: number }[];
  filmstrip?: FilmstripFrame[];
}

function Hull({ hull }: { hull: SeenHull }) {
  const { data, error } = useSWR<ContactDetailResp>(`/ships/contacts/${hull.label}`, fetcher, { revalidateOnFocus: false });
  const [stripOpen, setStripOpen] = React.useState(false);
  const words = hullWords(hull);
  const frames = data?.filmstrip ?? [];
  const candidates = data?.candidates ?? [];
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
      <figcaption className="space-y-1 text-sm leading-snug text-ink-dim">
        <div className="flex flex-wrap items-center gap-1">
          <span className="font-semibold text-ink">{capitalised(lengthWords(hull))}.</span>
          {data?.fixed && (
            <span className="rounded border border-line bg-inset px-1.5 py-0.5 text-micro text-ink-mute" title="Matches fixed structure within 60 m">
              Fixed structure
            </span>
          )}
          {data?.fast_craft && (
            <span className="rounded border border-caution/40 bg-caution/10 px-1.5 py-0.5 text-micro text-caution">
              Fast craft
            </span>
          )}
        </div>
        <div>
          {words}
          {hull.verdict === 'one' && hull.ship?.vessel_type && `, ${hull.ship.vessel_type.toLowerCase()}`}
        </div>
        {lengthNote(hull) && <span className="block">{lengthNote(hull)}</span>}
        {hull.verdict === 'one' && hull.ship?.marks[0] && <span className="block text-caution">{hull.ship.marks[0].why}</span>}
        {hull.verdict === 'shortlist' && candidates.length > 0 && (
          <div className="text-micro text-ink-mute">
            Shortlist: {candidates.slice(0, 3).map((c) => `${c.name ?? c.ship_key} (${Math.round(c.distance_m)}m)`).join(', ')}
          </div>
        )}
        {frames.length > 1 && (
          <div className="pt-1">
            <Button variant="link" size="sm" onClick={() => setStripOpen((v) => !v)}>
              {stripOpen ? 'Hide filmstrip' : `Filmstrip (${frames.length} passes)`}
            </Button>
            {stripOpen && (
              <div className="mt-2 grid grid-cols-2 gap-1.5" aria-label={`Satellite filmstrip for ${hull.label}`}>
                {frames.map((f) => (
                  <div key={f.id} className="space-y-0.5 rounded border border-line bg-inset p-1">
                    {f.picture.startsWith('data:image/png;base64,') ? (
                      /* eslint-disable-next-line @next/next/no-img-element -- small base64 satellite chip */
                      <img
                        src={f.picture}
                        alt={`${hull.label} ${f.source} pass on ${f.seen_at.slice(0, 10)}`}
                        className="aspect-square w-full"
                        style={{ imageRendering: 'pixelated' }}
                      />
                    ) : (
                      <div className="flex aspect-square w-full items-center justify-center bg-page text-micro text-ink-mute">
                        no picture
                      </div>
                    )}
                    <div className="font-mono text-micro tabular-nums text-ink-dim">
                      {f.seen_at.slice(5, 10)} · {f.source}
                    </div>
                    <div className="font-mono text-micro tabular-nums text-ink-mute">
                      {f.length_m != null ? `${Math.round(f.length_m)}m` : ''}
                      {f.width_m != null ? `×${Math.round(f.width_m)}m` : ''}
                      {f.strength != null ? ` · ${f.strength.toFixed(1)}dB` : ''}
                    </div>
                  </div>
                ))}
              </div>
            )}
          </div>
        )}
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
  const trackerLow = trackerLowWords(data.tracker_low) ?? insideLowWords(data.inside_low);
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
      {trackerLow && <p className="max-w-[44em] text-sm text-caution">{trackerLow}</p>}
      <HeardShips heard={data.heard_last} />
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
