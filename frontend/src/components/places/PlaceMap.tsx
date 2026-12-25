'use client';

/** The map of one place: detailed coast, then the shared layers, then either the ships of a replay or the ones known now. */

import React, { useMemo } from 'react';
import { ComposableMap, Geographies, Geography, Marker, useMapContext, useZoomPanContext } from 'react-simple-maps';
import type { MilitaryAircraft, PlacePage, SeenHull, ShipAttack } from '../../lib/places';
import { PALETTE } from '../../lib/palette';
import { useWidth } from '../../lib/useWidth';
import { AirspaceLayer, JammingLayer, MilitaryAircraftLayer, ReplayShipsLayer, SeenShipsLayer, ShipAttacksLayer } from '../map/PlaceLayers';
import { PanZoomGroup } from '../map/PanZoomGroup';

const mercator = (lat: number) => Math.log(Math.tan(Math.PI / 4 + (lat * Math.PI) / 360));

export type LayerKey = 'ships' | 'attacks' | 'aircraft' | 'jamming' | 'airspace';

/** Centre, scale and height that fit a box to a map's width, no taller than square. */
export function fitBox([south, west, north, east]: PlacePage['box'], width: number): { center: [number, number]; scale: number; height: number } {
  const wide = ((east - west) * Math.PI) / 180;
  const tall = mercator(north) - mercator(south);
  const height = Math.round(Math.min(width, Math.max(width * 0.5, (width * tall) / wide)));
  const middle = (mercator(north) + mercator(south)) / 2;
  return {
    center: [(west + east) / 2, ((2 * Math.atan(Math.exp(middle)) - Math.PI / 2) * 180) / Math.PI],
    scale: Math.min(width / wide, height / tall),
    height,
  };
}

const LABEL_PX = 13;

/** Which side of its dot each name goes on: right, else left, else not written, so names never cover each other or leave the map. */
export function labelSides(dots: { x: number; y: number; name: string }[], width: number, k: number): ('start' | 'end' | null)[] {
  const taken: [number, number, number][] = [];
  return dots.map(({ x, y, name }) => {
    const long = (name.length * LABEL_PX * 0.56 + 8) / k;
    for (const side of ['start', 'end'] as const) {
      const [from, to] = side === 'start' ? [x, x + long] : [x - long, x];
      const free = taken.every(([a, b, at]) => to < a || from > b || Math.abs(at - y) > (LABEL_PX + 2) / k);
      if (from >= 0 && to <= width && free) {
        taken.push([from, to, y]);
        return side;
      }
    }
    return null;
  });
}

function PlaceLabels({ labels, width }: { labels: PlacePage['labels']; width: number }) {
  const { projection } = useMapContext();
  const k = Math.max(1, useZoomPanContext().k);
  const s = 1 / k;
  const sides = labelSides(
    labels.map((l) => {
      const at = projection([l.lon, l.lat]);
      return { x: at?.[0] ?? -1, y: at?.[1] ?? -1, name: l.name };
    }),
    width,
    k,
  );
  return (
    <g pointerEvents="none">
      {labels.map((l, i) => (
        <Marker key={l.name} coordinates={[l.lon, l.lat]}>
          <circle r={2 * s} fill={PALETTE.textSecondary} />
          {sides[i] && (
            <text
              x={(sides[i] === 'end' ? -5 : 5) * s}
              y={4 * s}
              textAnchor={sides[i] ?? undefined}
              fontSize={LABEL_PX * s}
              fill={PALETTE.textPrimary}
              stroke={PALETTE.bgBase}
              strokeWidth={3 * s}
              paintOrder="stroke"
            >
              {l.name}
            </text>
          )}
        </Marker>
      ))}
    </g>
  );
}

export function PlaceMap({
  place,
  shown,
  replayShips,
  hulls,
  onAircraft,
  onAttack,
  onHull,
}: {
  place: PlacePage;
  shown: Record<LayerKey, boolean>;
  replayShips: [number, number, number][] | null;
  onAircraft: (a: MilitaryAircraft) => void;
  hulls: SeenHull[];
  onAttack: (a: ShipAttack) => void;
  onHull: (h: SeenHull) => void;
}) {
  const [measure, width] = useWidth<HTMLDivElement>(800);
  const fit = useMemo(() => fitBox(place.box, width), [place.box, width]);
  const config = useMemo(() => ({ scale: fit.scale, center: fit.center }), [fit]);
  const coast = `/places/${place.key}.json`;
  return (
    <div ref={measure}>
      <ComposableMap projection="geoMercator" projectionConfig={config} width={width} height={fit.height} className="w-full rounded-md border border-line bg-inset">
        <PanZoomGroup center={fit.center} minZoom={1} maxZoom={16}>
          <Geographies geography={coast}>
            {({ geographies }) =>
              geographies.map((g) => (
                <Geography
                  key={g.rsmKey}
                  geography={g}
                  fill={PALETTE.bgOverlay}
                  stroke={PALETTE.borderStrong}
                  strokeWidth={0.6}
                  style={{ default: { outline: 'none' }, hover: { outline: 'none' }, pressed: { outline: 'none' } }}
                />
              ))
            }
          </Geographies>
          {!replayShips && shown.airspace && place.airspace.read && <AirspaceLayer warnings={place.airspace.items} geography={coast} />}
          {!replayShips && shown.jamming && place.jamming.read && <JammingLayer cells={place.jamming.items} />}
          {replayShips && <ReplayShipsLayer ships={replayShips} />}
          <PlaceLabels labels={place.labels} width={width} />
          {!replayShips && shown.ships && <SeenShipsLayer hulls={hulls} onSelect={onHull} />}
          {!replayShips && shown.attacks && place.attacks?.read && (
            <ShipAttacksLayer attacks={place.attacks.items.filter((a) => a.attack)} onSelect={onAttack} />
          )}
          {!replayShips && shown.aircraft && place.aircraft.read && <MilitaryAircraftLayer aircraft={place.aircraft.items} onSelect={onAircraft} />}
        </PanZoomGroup>
      </ComposableMap>
    </div>
  );
}
