'use client';

/** The map of one place: detailed coast, then the shared layers, then either the ships of a replay or the ones known now. */

import React, { useMemo } from 'react';
import { ComposableMap, Geographies, Geography, Marker, useZoomPanContext } from 'react-simple-maps';
import type { MilitaryAircraft, PlacePage, ShipAttack } from '../../lib/places';
import { PALETTE } from '../../lib/palette';
import { AirspaceLayer, JammingLayer, MilitaryAircraftLayer, ReplayShipsLayer, ShipAttacksLayer } from '../map/PlaceLayers';
import { PanZoomGroup } from '../map/PanZoomGroup';

const WIDTH = 800;
const mercator = (lat: number) => Math.log(Math.tan(Math.PI / 4 + (lat * Math.PI) / 360));

export type LayerKey = 'attacks' | 'aircraft' | 'jamming' | 'airspace';

/** Centre, scale and height that fit a box to the map's width, no taller than square. */
export function fitBox([south, west, north, east]: PlacePage['box']): { center: [number, number]; scale: number; height: number } {
  const wide = ((east - west) * Math.PI) / 180;
  const tall = mercator(north) - mercator(south);
  const height = Math.round(Math.min(WIDTH, Math.max(WIDTH * 0.5, (WIDTH * tall) / wide)));
  const middle = (mercator(north) + mercator(south)) / 2;
  return {
    center: [(west + east) / 2, ((2 * Math.atan(Math.exp(middle)) - Math.PI / 2) * 180) / Math.PI],
    scale: Math.min(WIDTH / wide, height / tall),
    height,
  };
}

function PlaceLabels({ labels }: { labels: PlacePage['labels'] }) {
  const s = 1 / Math.max(1, useZoomPanContext().k);
  return (
    <g pointerEvents="none">
      {labels.map((l) => (
        <Marker key={l.name} coordinates={[l.lon, l.lat]}>
          <circle r={2 * s} fill={PALETTE.textSecondary} />
          <text x={5 * s} y={4 * s} fontSize={13 * s} fill={PALETTE.textPrimary} stroke={PALETTE.bgBase} strokeWidth={3 * s} paintOrder="stroke">
            {l.name}
          </text>
        </Marker>
      ))}
    </g>
  );
}

export function PlaceMap({
  place,
  shown,
  replayShips,
  onAircraft,
  onAttack,
}: {
  place: PlacePage;
  shown: Record<LayerKey, boolean>;
  replayShips: [number, number, number][] | null;
  onAircraft: (a: MilitaryAircraft) => void;
  onAttack: (a: ShipAttack) => void;
}) {
  const fit = useMemo(() => fitBox(place.box), [place.box]);
  const config = useMemo(() => ({ scale: fit.scale, center: fit.center }), [fit]);
  const coast = `/places/${place.key}.json`;
  return (
    <ComposableMap projection="geoMercator" projectionConfig={config} width={WIDTH} height={fit.height} className="w-full rounded-md border border-line bg-inset">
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
        {shown.airspace && place.airspace.read && <AirspaceLayer warnings={place.airspace.items} geography={coast} />}
        {shown.jamming && place.jamming.read && <JammingLayer cells={place.jamming.items} />}
        {replayShips && <ReplayShipsLayer ships={replayShips} />}
        <PlaceLabels labels={place.labels} />
        {!replayShips && shown.attacks && place.attacks?.read && (
          <ShipAttacksLayer attacks={place.attacks.items.filter((a) => a.attack)} onSelect={onAttack} />
        )}
        {!replayShips && shown.aircraft && place.aircraft.read && <MilitaryAircraftLayer aircraft={place.aircraft.items} onSelect={onAircraft} />}
      </PanZoomGroup>
    </ComposableMap>
  );
}
