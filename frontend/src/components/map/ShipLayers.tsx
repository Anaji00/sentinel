'use client';

/**
 * Ships on the world map. A watched strait is a few dozen screen pixels wide at the closest zoom, so each place is one badge with its
 * count of large ships, and the hulls themselves are on that place's own chart (components/ships). Marked ships are drawn where they last reported.
 */

import React from 'react';
import { Marker, useMapContext, useZoomPanContext } from 'react-simple-maps';
import { formatNumber } from '../../lib/format';
import { PALETTE } from '../../lib/palette';
import { gravestMark, MARK_LABEL, passWords, shipName, type Ship, type ShipArea } from '../../lib/ships';

/** The size of one screen unit inside the zoomed group. */
function useUnit(): number {
  return 1 / Math.max(1, useZoomPanContext().k);
}

/** A hull seen from above, pointing right. */
const HULL = 'M-6,-2.2 L3,-2.2 L6.5,0 L3,2.2 L-6,2.2 Z';

/** The badges that fit without covering one another, first come first kept: the places arrive most sensitive first. */
export function badgesThatFit<T>(badges: { item: T; x: number; y: number; wide: number }[], unit: number): T[] {
  const kept: { x: number; y: number; wide: number }[] = [];
  return badges.flatMap((b) => {
    if (kept.some((k) => Math.abs(k.x - b.x) < ((k.wide + b.wide) / 2) * unit && Math.abs(k.y - b.y) < 16 * unit)) return [];
    kept.push(b);
    return [b.item];
  });
}

const badgeWords = (a: ShipArea) => (a.latest?.status === 'done' ? formatNumber(a.latest.large_hulls ?? 0, { decimals: 0 }) : '');
const badgeWidth = (words: string) => (words ? 22 + words.length * 6 : 20);

export function ShipAreasLayer({ areas, onSelect }: { areas: ShipArea[]; onSelect: (key: string) => void }) {
  const s = useUnit();
  const { projection } = useMapContext();
  const shown = badgesThatFit(
    areas.flatMap((a) => {
      const at = projection([(a.box[1] + a.box[3]) / 2, (a.box[0] + a.box[2]) / 2]);
      return at ? [{ item: a, x: at[0], y: at[1], wide: badgeWidth(badgeWords(a)) }] : [];
    }),
    s,
  );
  return (
    <g>
      {shown.map((a) => {
        const [south, west, north, east] = a.box;
        const words = badgeWords(a);
        const wide = badgeWidth(words);
        return (
          <Marker key={a.key} coordinates={[(west + east) / 2, (south + north) / 2]} onClick={() => onSelect(a.key)}>
            <g
              transform={`scale(${s}) translate(0,14)`}
              className="cursor-pointer"
              role="button"
              tabIndex={0}
              aria-label={`${a.name}. ${passWords(a.latest)}`}
              onKeyDown={(e) => {
                if (e.key === 'Enter' || e.key === ' ') {
                  e.preventDefault();
                  onSelect(a.key);
                }
              }}
            >
              <rect x={-wide / 2} y={-7} width={wide} height={14} rx={7} fill={PALETTE.bgOverlay} stroke={PALETTE.info} strokeWidth={1} />
              <path d={HULL} transform={`translate(${-wide / 2 + 10},0) scale(0.85)`} fill={PALETTE.info} />
              <text x={-wide / 2 + 18} y={3.4} fontSize={10} fontWeight={600} fill={PALETTE.textPrimary}>
                {words}
              </text>
              <title>{`${a.name}. ${passWords(a.latest)}`}</title>
            </g>
          </Marker>
        );
      })}
    </g>
  );
}

/** Ships with a grave mark, as ringed diamonds: the shape tells them from the round dots of the live feed. */
export function MarkedShipsLayer({ ships, onSelect }: { ships: Ship[]; onSelect: (ship: Ship) => void }) {
  const s = useUnit();
  return (
    <g>
      {ships.map((ship) => {
        const mark = gravestMark(ship);
        if (!mark || ship.lat === null || ship.lon === null) return null;
        const colour = mark === 'sanctioned' ? PALETTE.negative : PALETTE.caution;
        return (
          <Marker key={ship.ship_key} coordinates={[ship.lon, ship.lat]} onClick={() => onSelect(ship)}>
            <g transform={`scale(${s})`} className="cursor-pointer">
              <circle r={7} fill="transparent" />
              <path d="M0,-4 L4,0 L0,4 L-4,0 Z" fill={colour} stroke={PALETTE.bgBase} strokeWidth={1} />
              <title>{`${shipName(ship)}: ${MARK_LABEL[mark]}`}</title>
            </g>
          </Marker>
        );
      })}
    </g>
  );
}
