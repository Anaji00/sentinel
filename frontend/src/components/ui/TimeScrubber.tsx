'use client';

/** The shared play button and day slider. Arrow keys move the slider, as on any range input. */

import React from 'react';
import { Button } from './Button';
import { Input } from './Input';
import type { Replay } from '../../lib/useReplay';

export function TimeScrubber({ replay, count, label, valueText, playLabel = 'Play', resetLabel = 'Back to now' }: { replay: Replay; count: number; label: string; valueText: string; playLabel?: string; resetLabel?: string }) {
  if (count < 2) return null;
  const at = replay.index ?? count - 1;
  return (
    <div className="flex items-center gap-3">
      <Button variant="secondary" size="sm" onClick={replay.toggle} className="min-w-20 rounded-full px-3 py-1 text-xs">
        {replay.playing ? 'Pause' : playLabel}
      </Button>
      <Input
        label={label}
        hideLabel
        type="range"
        min={0}
        max={count - 1}
        value={at}
        aria-valuetext={valueText}
        onChange={(e) => replay.pick(Number(e.target.value))}
        containerClassName="flex-1"
        className="border-0 bg-transparent p-0 accent-[var(--accent)]"
      />
      {replay.index !== null && (
        <Button variant="link" onClick={() => replay.pick(null)} className="text-micro">
          {resetLabel}
        </Button>
      )}
    </div>
  );
}

export default TimeScrubber;
