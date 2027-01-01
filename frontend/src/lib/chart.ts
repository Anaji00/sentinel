/**
 * The arithmetic of the site's charts: where a point falls on a Mercator chart that covers a box of any shape, which
 * photos are shown beside it, and the names of land and water printed on it.
 */

export type Box = [south: number, west: number, north: number, east: number];

/** The water each chart covers, the same boxes as shared/utils/sensitive_places.py, for drawing before the reading arrives. */
export const PLACE_BOX: Record<string, Box> = {
  hormuz: [23.0, 47.5, 30.6, 60.0],
  'bab-el-mandeb': [10.5, 38.5, 20.0, 48.5],
  suez: [27.0, 31.0, 32.5, 36.0],
  'black-sea': [40.5, 27.5, 47.8, 42.0],
  taiwan: [21.5, 117.0, 26.8, 123.5],
  cuba: [18.8, -87.5, 24.3, -73.5],
};

export interface ChartView {
  width: number;
  height: number;
  scale: number;
  center: [lon: number, lat: number];
}

const RAD = Math.PI / 180;
const up = (lat: number) => Math.log(Math.tan(Math.PI / 4 + (lat * RAD) / 2));
const down = (y: number) => (2 * Math.atan(Math.exp(y)) - Math.PI / 2) / RAD;

/**
 * The view that covers the whole drawing with a box, like a photo cropped to a frame: no edge of the coast file shows.
 * `focus` is kept in sight when a side has to be cut.
 */
export function coverBox([south, west, north, east]: Box, width: number, height: number, focus?: { lat: number; lon: number }): ChartView {
  const wide = (east - west) * RAD;
  const tall = up(north) - up(south);
  const scale = Math.max(width / wide, height / tall);
  const halfW = width / scale / 2;
  const halfH = height / scale / 2;
  const clamp = (v: number, lo: number, hi: number) => (lo > hi ? (lo + hi) / 2 : Math.min(hi, Math.max(lo, v)));
  const lon = clamp((focus ? focus.lon : (west + east) / 2) * RAD, west * RAD + halfW, east * RAD - halfW);
  const y = clamp(focus ? up(focus.lat) : (up(north) + up(south)) / 2, up(south) + halfH, up(north) - halfH);
  return { width, height, scale, center: [lon / RAD, down(y)] };
}

/** Where a position falls on the drawing, the same answer d3's Mercator gives. */
export function project(view: ChartView, lon: number, lat: number): { x: number; y: number } {
  return {
    x: view.width / 2 + view.scale * (lon - view.center[0]) * RAD,
    y: view.height / 2 - view.scale * (up(lat) - up(view.center[1])),
  };
}

export interface PhotoSpot<T> {
  item: T;
  /** The thing photographed. */
  x: number;
  y: number;
  left: number;
  top: number;
}

/**
 * Photos go down the side nearest to what they show, in the order they lie on the water, so the lines to them do not
 * cross. At most `perSide` on a side; the rest are left for the list below the map.
 */
export function photoSpots<T>(
  points: { item: T; x: number; y: number }[],
  view: ChartView,
  size: { w: number; h: number; gap: number; edge: number },
  perSide = 3,
): PhotoSpot<T>[] {
  const inside = points.filter((p) => p.x > 0 && p.x < view.width && p.y > 0 && p.y < view.height);
  const sides = [inside.filter((p) => p.x < view.width * 0.42), inside.filter((p) => p.x >= view.width * 0.42)];
  return sides.flatMap((side, right) => {
    const shown = side.slice(0, perSide).sort((a, b) => a.y - b.y);
    const stack = shown.length * size.h + (shown.length - 1) * size.gap;
    const start = view.height - size.edge - stack;
    const left = right ? view.width - size.edge - size.w : size.edge;
    return shown.map((p, i) => ({ ...p, left, top: start + i * (size.h + size.gap) }));
  });
}

export interface ChartName {
  text: string;
  lat: number;
  lon: number;
  water?: boolean;
}

/** Names printed on each chart, placed by hand where there is room for them. */
export const CHART_NAMES: Record<string, ChartName[]> = {
  hormuz: [
    { text: 'Saudi Arabia', lat: 24.95, lon: 50.05 },
    { text: 'UAE', lat: 23.95, lon: 54.3 },
    { text: 'Iran', lat: 28.9, lon: 59.0 },
    { text: 'Persian Gulf', lat: 26.75, lon: 52.1, water: true },
    { text: 'Gulf of Oman', lat: 24.3, lon: 58.4, water: true },
  ],
  'bab-el-mandeb': [
    { text: 'Yemen', lat: 15.4, lon: 45.4 },
    { text: 'Saudi Arabia', lat: 18.6, lon: 44.6 },
    { text: 'Ethiopia', lat: 12.4, lon: 40.0 },
    { text: 'Red Sea', lat: 17.2, lon: 40.6, water: true },
    { text: 'Gulf of Aden', lat: 12.1, lon: 46.7, water: true },
  ],
  suez: [
    { text: 'Egypt', lat: 29.4, lon: 31.7 },
    { text: 'Sinai', lat: 29.6, lon: 33.7 },
    { text: 'Mediterranean Sea', lat: 31.95, lon: 33.0, water: true },
    { text: 'Red Sea', lat: 27.5, lon: 34.4, water: true },
  ],
  'black-sea': [
    { text: 'Ukraine', lat: 47.2, lon: 33.2 },
    { text: 'Russia', lat: 46.4, lon: 40.4 },
    { text: 'Turkey', lat: 40.95, lon: 33.5 },
    { text: 'Black Sea', lat: 43.2, lon: 34.3, water: true },
    { text: 'Sea of Azov', lat: 46.05, lon: 36.7, water: true },
  ],
  taiwan: [
    { text: 'China', lat: 25.6, lon: 118.0 },
    { text: 'Taiwan', lat: 23.75, lon: 121.0 },
    { text: 'Philippine Sea', lat: 23.4, lon: 122.6, water: true },
  ],
  cuba: [
    { text: 'Cuba', lat: 21.9, lon: -78.9 },
    { text: 'Gulf of Mexico', lat: 23.6, lon: -85.9, water: true },
    { text: 'Caribbean Sea', lat: 19.6, lon: -82.6, water: true },
  ],
};
