'use client';

/**
 * Map layers shared by the world map and the place pages: military aircraft, GPS jamming, airspace warnings and attacks
 * on ships. Each has its own shape, so none is told apart by colour alone.
 */

import React, { useMemo } from 'react';
import { Geographies, Geography, Marker, useMapContext, useZoomPanContext } from 'react-simple-maps';
import {
  attackOutcome,
  hullWords, lengthWords,
  warnedCountries,
  type AirspaceWarning,
  type JammedCell,
  type MilitaryAircraft,
  type SeenHull,
  type ShipAttack,
} from '../../lib/places';
import { PALETTE } from '../../lib/palette';

/** The size of one screen unit inside the zoomed group. */
function useUnit(): number {
  return 1 / Math.max(1, useZoomPanContext().k);
}

/** An aircraft seen from above, nose up. */
const PLANE = 'M0,-6 L1,-2 L6,1.5 L6,2.8 L1,1.4 L0.7,4.2 L2.2,5.4 L2.2,6.2 L0,5.6 L-2.2,6.2 L-2.2,5.4 L-0.7,4.2 L-1,1.4 L-6,2.8 L-6,1.5 L-1,-2 Z';

export function MilitaryAircraftLayer({ aircraft, onSelect }: { aircraft: MilitaryAircraft[]; onSelect: (a: MilitaryAircraft) => void }) {
  const s = useUnit();
  return (
    <g>
      {aircraft.map((a) => (
        <Marker key={a.icao24} coordinates={[a.lon, a.lat]} onClick={() => onSelect(a)}>
          <g className="cursor-pointer">
            <circle r={8 * s} fill="transparent" stroke={a.circling ? PALETTE.accent : 'none'} strokeWidth={s} strokeDasharray={`${3 * s} ${2 * s}`} />
            <path
              d={PLANE}
              transform={`rotate(${a.track_deg ?? 0}) scale(${0.9 * s})`}
              fill={PALETTE.accent}
              stroke={PALETTE.bgBase}
              strokeWidth={0.8}
            />
            <title>{`${a.role}: ${a.type_name ?? a.type_code ?? 'type unknown'}${a.operator ? `, ${a.operator}` : ''}${a.circling ? ', circling' : ''}`}</title>
          </g>
        </Marker>
      ))}
    </g>
  );
}

/** The width of a GPSJam cell in degrees of latitude: about 45 km across. */
const CELL_DEG = 0.42;

export function JammingLayer({ cells }: { cells: JammedCell[] }) {
  const { projection } = useMapContext();
  const drawn = useMemo(
    () =>
      cells.flatMap((c) => {
        const at = projection([c.lon, c.lat]);
        const up = projection([c.lon, Math.min(89, c.lat + CELL_DEG / 2)]);
        if (!at || !up) return [];
        const r = Math.abs(at[1] - up[1]);
        const points = Array.from({ length: 6 }, (_, i) => {
          const t = (Math.PI / 3) * i;
          return `${(at[0] + r * Math.cos(t)).toFixed(2)},${(at[1] + r * Math.sin(t)).toFixed(2)}`;
        });
        return [{ cell: c, points: points.join(' ') }];
      }),
    [cells, projection],
  );
  return (
    <g>
      {drawn.map(({ cell, points }) => (
        <polygon key={cell.h3_index} points={points} fill={PALETTE.caution} fillOpacity={cell.tier === 'red' ? 0.42 : 0.16}>
          <title>{`GPS interference: ${cell.bad_aircraft} of ${cell.bad_aircraft + cell.good_aircraft} aircraft lost accuracy`}</title>
        </polygon>
      ))}
    </g>
  );
}

/** Countries under an airspace warning, hatched. `geography` is the same file the base map draws. */
export function AirspaceLayer({ warnings, geography }: { warnings: AirspaceWarning[]; geography: string }) {
  const s = useUnit();
  const id = React.useId();
  return (
    <g pointerEvents="none">
      <defs>
        <pattern id={id} width={5 * s} height={5 * s} patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
          <line x1={0} y1={0} x2={0} y2={5 * s} stroke={PALETTE.info} strokeWidth={1.2 * s} strokeOpacity={0.55} />
        </pattern>
      </defs>
      <Geographies geography={geography}>
        {({ geographies }) => {
          const names = geographies.map((g) => String(g.properties.name ?? ''));
          const warned = warnedCountries(warnings, names);
          return geographies
            .filter((g) => warned.has(String(g.properties.name ?? '')))
            .map((g) => (
              <Geography key={g.rsmKey} geography={g} fill={`url(#${id})`} stroke={PALETTE.info} strokeWidth={0.8 * s} style={{ default: { outline: 'none' } }} />
            ));
        }}
      </Geographies>
    </g>
  );
}

export function ShipAttacksLayer({ attacks, onSelect }: { attacks: ShipAttack[]; onSelect: (a: ShipAttack) => void }) {
  const s = useUnit();
  const r = 3.4 * s;
  return (
    <g>
      {attacks.map((a) => (
        <Marker key={a.incident_id} coordinates={[a.lon, a.lat]} onClick={() => onSelect(a)}>
          <g className="cursor-pointer">
            <circle r={8 * s} fill="transparent" />
            <path d={`M${-r},${-r}L${r},${r}M${r},${-r}L${-r},${r}`} stroke={PALETTE.bgBase} strokeWidth={4 * s} strokeLinecap="round" />
            <path d={`M${-r},${-r}L${r},${r}M${r},${-r}L${-r},${r}`} stroke={PALETTE.caution} strokeWidth={2.4 * s} strokeLinecap="round" />
            <title>{`${a.kind}, ${a.occurred_at.slice(0, 10)}${attackOutcome(a) ? `: ${attackOutcome(a)}` : ''}`}</title>
          </g>
        </Marker>
      ))}
    </g>
  );
}

/** Hulls found in the newest satellite pictures, as open diamonds: seen, not reported. */
export function SeenShipsLayer({ hulls, onSelect }: { hulls: SeenHull[]; onSelect: (h: SeenHull) => void }) {
  const s = useUnit();
  return (
    <g>
      {hulls.map((h) => (
        <Marker key={h.label} coordinates={[h.lon, h.lat]} onClick={() => onSelect(h)}>
          <rect
            x={-3 * s}
            y={-3 * s}
            width={6 * s}
            height={6 * s}
            transform="rotate(45)"
            fill={PALETTE.bgBase}
            fillOpacity={0.6}
            stroke={PALETTE.textPrimary}
            strokeWidth={1.2 * s}
            className="cursor-pointer"
          />
          <title>{`Ship, ${lengthWords(h)}. ${hullWords(h)}`}</title>
        </Marker>
      ))}
    </g>
  );
}

/** One frame of a replay, as two paths: thousands of ships would be too many elements to redraw on every step. */
export function ReplayShipsLayer({ ships }: { ships: [number, number, number][] }) {
  const { projection } = useMapContext();
  const r = 1.6 * useUnit();
  const [others, tankers] = useMemo(() => {
    const paths = ['', ''];
    for (const [lon, lat, tanker] of ships) {
      const at = projection([lon, lat]);
      if (at) paths[tanker ? 1 : 0] += `M${(at[0] - r).toFixed(2)},${at[1].toFixed(2)}a${r},${r} 0 1,0 ${2 * r},0a${r},${r} 0 1,0 ${-2 * r},0`;
    }
    return paths;
  }, [ships, projection, r]);
  return (
    <g pointerEvents="none">
      <path d={others} fill={PALETTE.textPrimary} fillOpacity={0.75} />
      <path d={tankers} fill={PALETTE.caution} />
    </g>
  );
}
