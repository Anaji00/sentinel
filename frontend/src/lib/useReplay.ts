'use client';

/**
 * Play, pause and scrub through a series of days: the one set of controls every replay in the app shares. `index` is null
 * when nothing is picked (show the latest standing). Playing steps one day at a time and stops by itself on the last day.
 * Under "reduce motion" pressing play jumps straight to the end.
 */

import { useCallback, useEffect, useState } from 'react';

export interface Replay {
  index: number | null;
  playing: boolean;
  /** Pick a day, which also pauses. Null clears the pick. */
  pick: (index: number | null) => void;
  toggle: () => void;
}

export function useReplay(count: number, totalMs = 10_000): Replay {
  const [index, setIndex] = useState<number | null>(null);
  const [wanted, setWanted] = useState(false);
  const playing = wanted && count > 1 && (index ?? 0) < count - 1;

  useEffect(() => {
    if (!playing) return;
    const step = Math.max(80, Math.round(totalMs / Math.max(1, count - 1)));
    const id = window.setInterval(() => setIndex((i) => Math.min(count - 1, (i ?? 0) + 1)), step);
    return () => window.clearInterval(id);
  }, [playing, count, totalMs]);

  const pick = useCallback((i: number | null) => {
    setWanted(false);
    setIndex(i);
  }, []);

  const toggle = useCallback(() => {
    if (playing) {
      setWanted(false);
      return;
    }
    if (window.matchMedia?.('(prefers-reduced-motion: reduce)').matches) {
      setIndex(Math.max(0, count - 1));
      return;
    }
    setIndex((i) => (i === null || i >= count - 1 ? 0 : i));
    setWanted(true);
  }, [playing, count]);

  return { index: index === null ? null : Math.min(index, Math.max(0, count - 1)), playing, pick, toggle };
}
