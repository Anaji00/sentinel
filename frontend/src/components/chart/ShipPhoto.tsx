'use client';

/**
 * One ship cut out of the satellite picture it was found in, laid beside the chart with a line to where it was. Nothing
 * is drawn until the picture has arrived, and nothing at all when none is kept, so a line never points at an empty box.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../../lib/api';
import type { PhotoSpot } from '../../lib/chart';
import { capitalised } from '../../lib/format';
import { PALETTE } from '../../lib/palette';
import { hullWords, lengthNote, lengthWords, type SeenHull } from '../../lib/places';
import { ClockTime } from '../ui/ClockTime';

export function useShipPicture(label: string): { picture: string | null; state: 'loading' | 'failed' | 'none' | 'read' } {
  const { data, error } = useSWR<{ picture: string | null }>(`/ships/contacts/${label}`, fetcher, { revalidateOnFocus: false });
  const picture = data?.picture?.startsWith('data:image/png;base64,') ? data.picture : null;
  return { picture, state: picture ? 'read' : data ? 'none' : error ? 'failed' : 'loading' };
}

export function ShipPhoto({ spot, size, captionHeight }: { spot: PhotoSpot<SeenHull>; size: number; captionHeight: number }) {
  const hull = spot.item;
  const { picture } = useShipPicture(hull.label);
  if (!picture) return null;
  const fromLeft = spot.left > spot.x;
  const edgeX = fromLeft ? spot.left : spot.left + size;
  const edgeY = Math.min(spot.top + size - 12, Math.max(spot.top + 12, spot.y));
  const stop = Math.hypot(edgeX - spot.x, edgeY - spot.y) || 1;
  const ring = 7;
  const x1 = spot.x + ((edgeX - spot.x) / stop) * ring;
  const y1 = spot.y + ((edgeY - spot.y) / stop) * ring;
  return (
    <>
      <svg className="pointer-events-none absolute inset-0 h-full w-full overflow-visible" aria-hidden="true">
        <line x1={x1} y1={y1} x2={edgeX} y2={edgeY} stroke={PALETTE.caution} strokeWidth={2} />
        <circle cx={spot.x} cy={spot.y} r={ring} fill="none" stroke={PALETTE.caution} strokeWidth={2.5} />
        <circle cx={spot.x} cy={spot.y} r={2} fill={PALETTE.caution} />
      </svg>
      <ShipFigure hull={hull} picture={picture} captionHeight={captionHeight} className="absolute" style={{ left: spot.left, top: spot.top, width: size }} />
    </>
  );
}

function ShipFigure({ hull, picture, captionHeight, className = '', style }: { hull: SeenHull; picture: string; captionHeight: number; className?: string; style?: React.CSSProperties }) {
  return (
    <figure className={`m-0 bg-black ${className}`} style={style}>
      {/* eslint-disable-next-line @next/next/no-img-element -- a small stored picture sent as text */}
      <img src={picture} alt={`Ship ${hull.label} from space, ${lengthWords(hull)}`} className="block aspect-square w-full object-cover" />
      <figcaption className="overflow-hidden px-2 py-1.5 text-micro leading-tight text-band-ink" style={{ height: captionHeight }}>
        <span className="block truncate font-semibold" title={[hullWords(hull), lengthNote(hull)].filter(Boolean).join('. ')}>
          {capitalised(lengthWords(hull))}{hull.verdict === 'one' && hull.ship?.name ? `, probably ${hull.ship.name}` : ''}
        </span>
        <span className="block truncate">
          <ClockTime value={hull.seen_at} withDate seconds={false} />
        </span>
      </figcaption>
    </figure>
  );
}

function RowPhoto({ hull }: { hull: SeenHull }) {
  const { picture } = useShipPicture(hull.label);
  return picture ? <ShipFigure hull={hull} picture={picture} captionHeight={48} /> : null;
}

/** The same photos on a phone, where there is no room beside the chart. */
export function ShipPhotoRow({ hulls }: { hulls: SeenHull[] }) {
  return (
    <div className="grid grid-cols-3 gap-1 bg-black empty:hidden">
      {hulls.map((h) => (
        <RowPhoto key={h.label} hull={h} />
      ))}
    </div>
  );
}
