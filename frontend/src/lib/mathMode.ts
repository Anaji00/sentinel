'use client';

/**
 * Shared preference toggling between Plain-English summaries and Exact-Math
 * quantitative metrics (Sharpe, IC, t-stat, ATR multiples) inline.
 */

import React from 'react';

export type MathDisplayMode = 'plain' | 'exact';

const STORAGE_KEY = 'sentinel:math-mode';
const CHANGE_EVENT = 'sentinel:math-mode-change';

export function readMathMode(): MathDisplayMode {
  if (typeof window === 'undefined') return 'plain';
  try {
    const raw = window.localStorage.getItem(STORAGE_KEY);
    return raw === 'exact' ? 'exact' : 'plain';
  } catch {
    return 'plain';
  }
}

export function writeMathMode(mode: MathDisplayMode): void {
  if (typeof window === 'undefined') return;
  try {
    window.localStorage.setItem(STORAGE_KEY, mode);
    window.dispatchEvent(new CustomEvent(CHANGE_EVENT, { detail: mode }));
  } catch {
    /* ignore storage quota/privacy mode failures */
  }
}

export function useMathMode(): [MathDisplayMode, (next: MathDisplayMode) => void] {
  const [mode, setMode] = React.useState<MathDisplayMode>('plain');

  React.useEffect(() => {
    setMode(readMathMode());
    const onCustom = (e: Event) => {
      const detail = (e as CustomEvent<MathDisplayMode>).detail;
      setMode(detail === 'exact' ? 'exact' : 'plain');
    };
    const onStorage = (e: StorageEvent) => {
      if (e.key === STORAGE_KEY) setMode(readMathMode());
    };
    window.addEventListener(CHANGE_EVENT, onCustom);
    window.addEventListener('storage', onStorage);
    return () => {
      window.removeEventListener(CHANGE_EVENT, onCustom);
      window.removeEventListener('storage', onStorage);
    };
  }, []);

  const update = React.useCallback((next: MathDisplayMode) => {
    setMode(next);
    writeMathMode(next);
  }, []);

  return [mode, update];
}
