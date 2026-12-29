'use client';

/**
 * A technical word with its plain-English meaning one hover, focus or tap away.
 *
 * `<Term word="sharpe">Net Sharpe</Term>` draws the text with a dotted underline; the meaning appears in a
 * bubble on hover or keyboard focus and is linked with aria-describedby, so a screen reader reads it too.
 * With no definition on file it draws the text plain, never an empty bubble.
 */

import React from 'react';
import { defineTerm } from '../../lib/glossary';

export function Term({
  word,
  align = 'left',
  children,
}: {
  word: string;
  align?: 'left' | 'right';
  children: React.ReactNode;
}) {
  const id = React.useId();
  const [dismissed, setDismissed] = React.useState(false);
  const [edgeRight, setEdgeRight] = React.useState(align === 'right');
  const wrapRef = React.useRef<HTMLSpanElement>(null);
  const meaning = defineTerm(word);

  React.useEffect(() => {
    setEdgeRight(align === 'right');
  }, [align]);

  if (!meaning) return <>{children}</>;

  const checkEdge = () => {
    setDismissed(false);
    if (align === 'right') {
      setEdgeRight(true);
      return;
    }
    const el = wrapRef.current;
    if (!el || typeof window === 'undefined') return;
    const rect = el.getBoundingClientRect();
    setEdgeRight(rect.left + 256 > window.innerWidth - 12);
  };

  const onKeyDown = (e: React.KeyboardEvent) => {
    if (e.key === 'Escape') {
      setDismissed(true);
    }
  };

  return (
    <span
      ref={wrapRef}
      className="group relative inline-block"
      onMouseEnter={checkEdge}
      onFocus={checkEdge}
      onMouseLeave={() => setDismissed(false)}
      onKeyDown={onKeyDown}
    >
      <span
        tabIndex={0}
        aria-describedby={id}
        className="cursor-help underline decoration-dotted decoration-ink-mute underline-offset-2 outline-none focus-visible:ring-1 focus-visible:ring-accent/60"
      >
        {children}
      </span>
      <span
        id={id}
        role="tooltip"
        className={`absolute top-full z-30 w-60 pt-1 text-left transition-opacity ${
          edgeRight ? 'right-0' : 'left-0'
        } ${
          dismissed
            ? 'pointer-events-none invisible opacity-0'
            : 'pointer-events-none invisible opacity-0 group-focus-within:pointer-events-auto group-focus-within:visible group-focus-within:opacity-100 group-hover:pointer-events-auto group-hover:visible group-hover:opacity-100'
        }`}
      >
        <span className="block border border-line-strong bg-inset px-3 py-2 text-micro font-normal normal-case leading-snug tracking-normal text-ink-dim shadow-overlay">
          {meaning}
        </span>
      </span>
    </span>
  );
}

export default Term;
