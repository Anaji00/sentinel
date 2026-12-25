'use client';

/**
 * The front page's picture: the water in most trouble today, edge to edge, with this week's attacks and photos of ships
 * seen there from space. The coast is drawn from a file on this site, so the chart is there before any reading is.
 */

import React, { useMemo } from 'react';
import { ComposableMap, Marker } from 'react-simple-maps';
import { CHART_NAMES, coverBox, photoSpots, PLACE_BOX, project } from '../../lib/chart';
import { PALETTE } from '../../lib/palette';
import { attackOutcome, type PlacePage, type ShipAttack } from '../../lib/places';
import { pickForPhotos, useSeenShips } from '../../lib/seenShips';
import { useWidth } from '../../lib/useWidth';
import { ChartNames, Coast } from '../chart/Coast';
import { ShipPhoto, ShipPhotoRow } from '../chart/ShipPhoto';

const HORMUZ_FOCUS = { lat: 27.05, lon: 53.8 };
const WEEK = 7 * 86_400_000;

function AttackCross({ attack, r = 7 }: { attack: ShipAttack; r?: number }) {
  return (
    <Marker coordinates={[attack.lon, attack.lat]}>
      <path d={`M${-r},${-r}L${r},${r}M${r},${-r}L${-r},${r}`} stroke={PALETTE.bgBase} strokeWidth={6} />
      <path d={`M${-r},${-r}L${r},${r}M${r},${-r}L${-r},${r}`} stroke={PALETTE.caution} strokeWidth={2.75} />
      <title>{`${attack.kind}, ${attack.occurred_at.slice(0, 10)}${attackOutcome(attack) ? `: ${attackOutcome(attack)}` : ''}`}</title>
    </Marker>
  );
}

export function LeadChart({ placeKey, place, children }: { placeKey: string; place: PlacePage | undefined; children: React.ReactNode }) {
  const [measure, width] = useWidth<HTMLDivElement>(1440);
  const phone = width < 720;
  const height = Math.round(phone ? width * 0.86 : Math.min(720, Math.max(420, width * 0.45)));
  const view = useMemo(() => {
    const box = place?.box ?? PLACE_BOX[placeKey] ?? PLACE_BOX.hormuz;
    const middle = { lat: (box[0] + box[2]) / 2, lon: (box[1] + box[3]) / 2 };
    const main = place?.labels[0] ?? middle;
    const wide = placeKey === 'hormuz' ? HORMUZ_FOCUS : middle;
    return coverBox(box, width, height, phone ? (placeKey === 'hormuz' ? { lat: 26.6, lon: 55.6 } : main) : wide);
  }, [place, placeKey, width, height, phone]);
  const config = useMemo(() => ({ scale: view.scale, center: view.center }), [view]);
  const { waters } = useSeenShips(place?.ship_areas);

  const size = Math.round(Math.min(176, width * 0.12));
  const captionHeight = 48;
  const photographed = pickForPhotos(waters, 4);
  const spots = photoSpots(
    photographed.map((h) => ({ item: h, ...project(view, h.lon, h.lat) })),
    view,
    { w: size, h: size + captionHeight, gap: 14, edge: Math.round(Math.max(16, width * 0.02)) },
    2,
  );
  const [newest] = React.useState(() => Date.now() - WEEK);
  const attacks = place?.attacks?.read ? place.attacks.items.filter((a) => a.attack && Date.parse(a.occurred_at) >= newest) : [];

  return (
    <div ref={measure} className="relative w-full overflow-hidden bg-sea" style={{ minHeight: phone ? undefined : height }}>
      <div className="relative z-[1] bg-page md:absolute md:left-[30%] md:right-[14%] md:top-[4%] md:bg-transparent">
        <div className="gutter pb-6 pt-7 md:p-0">{children}</div>
      </div>
      <div className="relative" style={{ height }}>
        <ComposableMap projection="geoMercator" projectionConfig={config} width={width} height={height} className="block h-full w-full" role="img" aria-label={`Sea chart of ${place?.name ?? 'the Strait of Hormuz'}${attacks.length ? `, with ${attacks.length} attacks on ships in the last seven days` : ''}`}>
          <Coast geography={`/places/${placeKey}.json`} rim={phone ? 14 : 26} />
          <ChartNames names={CHART_NAMES[placeKey] ?? []} size={phone ? 13 : 17} />
          {attacks.map((a) => (
            <AttackCross key={a.incident_id} attack={a} r={phone ? 5 : 7} />
          ))}
        </ComposableMap>
        {attacks.length > 0 && (
          <p className="absolute bottom-2 left-1/2 flex -translate-x-1/2 items-center gap-2 whitespace-nowrap bg-page px-2.5 py-0.5 text-micro text-ink max-md:left-2 max-md:translate-x-0">
            <svg width="12" height="12" viewBox="0 0 12 12" aria-hidden="true">
              <path d="M2,2L10,10M10,2L2,10" stroke={PALETTE.caution} strokeWidth="2.5" />
            </svg>
            Attack reported in the last seven days
          </p>
        )}
        {!phone && spots.map((s) => <ShipPhoto key={s.item.label} spot={s} size={size} captionHeight={captionHeight} />)}
      </div>
      {phone && <ShipPhotoRow hulls={photographed.slice(0, 3)} />}
    </div>
  );
}
