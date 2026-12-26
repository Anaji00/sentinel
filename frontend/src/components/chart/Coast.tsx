'use client';

/** Land on a sea chart: a pale rim of shallow water, sand, and a thin coast. Used by every map of one place. */

import React from 'react';
import { Geographies, Geography, useMapContext, useZoomPanContext } from 'react-simple-maps';
import { PALETTE } from '../../lib/palette';
import type { ChartName } from '../../lib/chart';

const STILL = { default: { outline: 'none' }, hover: { outline: 'none' }, pressed: { outline: 'none' } };

export function Coast({ geography, rim = 26 }: { geography: string; rim?: number }) {
  const s = 1 / Math.max(1, useZoomPanContext()?.k ?? 1);
  return (
    <Geographies geography={geography}>
      {({ geographies }) => (
        <>
          <g pointerEvents="none">
            {geographies.map((g) => (
              <Geography key={`rim-${g.rsmKey}`} geography={g} tabIndex={-1} fill="none" stroke={PALETTE.shoal} strokeWidth={rim * s} strokeLinejoin="round" style={STILL} />
            ))}
          </g>
          {geographies.map((g) => (
            <Geography key={g.rsmKey} geography={g} tabIndex={-1} fill={PALETTE.land} stroke={PALETTE.coast} strokeWidth={1.1 * s} strokeLinejoin="round" style={STILL} />
          ))}
        </>
      )}
    </Geographies>
  );
}

export function ChartNames({ names, size = 16 }: { names: ChartName[]; size?: number }) {
  const s = 1 / Math.max(1, useZoomPanContext()?.k ?? 1);
  const { projection } = useMapContext();
  return (
    <g pointerEvents="none">
      {names.map((n) => {
        const at = projection([n.lon, n.lat]);
        if (!at) return null;
        // Rounded: the server and the browser differ in the last digit of a projected position, which React reports as a mismatch.
        return (
          <text
            key={n.text}
            x={at[0].toFixed(1)}
            y={at[1].toFixed(1)}
            textAnchor="middle"
            fontSize={size * s}
            fontWeight={500}
            fontStyle={n.water ? 'italic' : undefined}
            fill={n.water ? PALETTE.seaLabel : PALETTE.landLabel}
          >
            {n.text}
          </text>
        );
      })}
    </g>
  );
}
