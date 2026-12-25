import React from 'react';

/** The width of an element in pixels, so a drawing keeps readable text on a phone. `initial` until it is measured. */
export function useWidth<E extends Element>(initial: number): [React.RefCallback<E>, number] {
  const [el, setEl] = React.useState<E | null>(null);
  const [width, setWidth] = React.useState(initial);
  React.useEffect(() => {
    if (!el || typeof ResizeObserver === 'undefined') return;
    const watch = new ResizeObserver(([entry]) => {
      const now = Math.round(entry.contentRect.width);
      if (now > 0) setWidth(now);
    });
    watch.observe(el);
    return () => watch.disconnect();
  }, [el]);
  return [setEl, width];
}
