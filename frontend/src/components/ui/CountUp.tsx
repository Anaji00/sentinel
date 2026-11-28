'use client';

/**
 * A whole number that counts up to its value the first time it shows, and glides to a new value when it changes. Under
 * "reduce motion" it simply shows the value. A missing value shows a dash, never zero, and a screen reader always gets the
 * final number, not the one in flight.
 */

import React, { useEffect, useRef, useState } from 'react';
import { countValue } from '../../lib/countUp';
import { ABSENT, formatNumber } from '../../lib/format';

export function CountUp({ value }: { value: number | null | undefined }) {
  const [shown, setShown] = useState<number | null>(null);
  const current = useRef<number>(0);
  const [reduce] = useState(() => typeof window !== 'undefined' && !!window.matchMedia?.('(prefers-reduced-motion: reduce)').matches);

  useEffect(() => {
    if (reduce || value == null || !Number.isFinite(value)) return;
    const from = current.current;
    const start = performance.now();
    let raf = 0;
    const tick = (now: number) => {
      const v = countValue(from, value, now - start);
      current.current = v;
      setShown(v);
      if (v !== value) raf = requestAnimationFrame(tick);
    };
    raf = requestAnimationFrame(tick);
    return () => cancelAnimationFrame(raf);
  }, [value, reduce]);

  if (value == null) return <>{ABSENT}</>;
  const text = formatNumber(Math.round(reduce ? value : (shown ?? 0)), { decimals: 0 });
  return (
    <>
      <span aria-hidden>{text}</span>
      <span className="sr-only">{formatNumber(value, { decimals: 0 })}</span>
    </>
  );
}

export default CountUp;
