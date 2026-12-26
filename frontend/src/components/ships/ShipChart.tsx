'use client';

/** One watched place from above: its coast, every hull in the newest usable pass, and the ships that reported a position there. */

import React from 'react';
import land from '../../lib/shipAreaLand.json';
import { PALETTE } from '../../lib/palette';
import { lengthWords } from '../../lib/places';
import { gravestMark, onChart, shipName, verdictWords, type Ship, type ShipAreaResponse, type ShipContact } from '../../lib/ships';

const COAST: Record<string, { width: number; height: number; land: string }> = land;

function colourOf(ship: Ship | null, otherwise: string): string {
  const mark = gravestMark(ship);
  return mark === 'sanctioned' ? PALETTE.negative : mark ? PALETTE.caution : otherwise;
}

/** Pointed at the bow when the wake shows which end that is; the same at both ends when only the axis is known. */
function hullPath(length: number, bowKnown: boolean): string {
  const l = length / 2;
  const w = Math.max(0.7, length * 0.17);
  const stern = bowKnown ? `L${w},${l} L${-w},${l}` : `L${w},${l * 0.6} L0,${l} L${-w},${l * 0.6}`;
  return `M0,${-l} L${w},${-l * 0.5} ${stern} L${-w},${-l * 0.5} Z`;
}

export function ShipChart({
  area,
  selected,
  onContact,
  onShip,
}: {
  area: Pick<ShipAreaResponse, 'key' | 'name' | 'box' | 'contacts' | 'ships'>;
  selected: string | null;
  onContact: (label: string) => void;
  onShip: (shipKey: string) => void;
}) {
  const coast = COAST[area.key];
  if (!coast) return null;
  const { width, height } = coast;
  // A busy anchorage holds hundreds of hulls: they are drawn smaller there so that they stay apart.
  const size = area.contacts.length > 120 ? 0.6 : 1;
  const onHull = new Set(area.contacts.filter((c) => c.verdict === 'one' && c.ship).map((c) => c.ship?.ship_key));
  const at = (lat: number, lon: number) => onChart(area.box, width, height, lat, lon);

  return (
    <svg
      viewBox={`0 0 ${width} ${height}`}
      role="img"
      aria-label={`Chart of ${area.name} with ${area.contacts.length} objects seen from space`}
      className="mx-auto block max-h-[70vh] w-full rounded-md border border-line bg-inset"
    >
      <path d={coast.land} fill={PALETTE.bgOverlay} stroke={PALETTE.bgOverlay} strokeWidth={0.5} fillRule="evenodd" />
      {area.ships.map((ship) => {
        if (onHull.has(ship.ship_key) || ship.lat === null || ship.lon === null) return null;
        const p = at(ship.lat, ship.lon);
        if (!p) return null;
        return (
          <g key={ship.ship_key} className="cursor-pointer" onClick={() => onShip(ship.ship_key)}>
            <circle cx={p.x} cy={p.y} r={4} fill="transparent" />
            <circle
              cx={p.x}
              cy={p.y}
              r={selected === ship.ship_key ? 2.2 : 1.3}
              fill="none"
              stroke={colourOf(ship, PALETTE.positive)}
              strokeWidth={0.7}
            />
            <title>{`${shipName(ship)}, where it last reported`}</title>
          </g>
        );
      })}
      {area.contacts.map((c: ShipContact) => {
        const p = at(c.lat, c.lon);
        if (!p) return null;
        const length = size * Math.min(9, Math.max(3, (c.length_m / 330) * 9));
        const named = c.verdict === 'one' && c.ship;
        const chosen = selected === c.label;
        return (
          <g key={c.label} className="cursor-pointer" transform={`translate(${p.x.toFixed(2)},${p.y.toFixed(2)})`} onClick={() => onContact(c.label)}>
            <circle r={Math.max(3.5, length / 2)} fill="transparent" stroke={chosen ? PALETTE.accent : 'none'} strokeWidth={0.8} />
            {c.fixed ? (
              <rect x={-1.1} y={-1.1} width={2.2} height={2.2} fill={PALETTE.textMuted} />
            ) : (
              <path
                d={hullPath(length, c.heading_deg !== null)}
                transform={`rotate(${c.heading_deg ?? c.axis_deg ?? 0})`}
                fill={colourOf(c.ship, named ? PALETTE.accent : PALETTE.textPrimary)}
                fillOpacity={c.fast_craft ? 0.45 : 1}
              />
            )}
            <title>{`${c.label}${c.fixed ? '' : `, ${lengthWords(c)}`}. ${verdictWords(c)}`}</title>
          </g>
        );
      })}
    </svg>
  );
}
