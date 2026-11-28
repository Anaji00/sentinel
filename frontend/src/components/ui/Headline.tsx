/**
 * The page's headline, as a line you read: the number leads, then what it is, then a line of context. It sits under the page
 * title so the first thing a reader sees is the answer. The number is the only large type, and its colour is the direction
 * it points, never decoration. It is a sentence, not a boxed tile.
 */

import React from 'react';
import type { HeadlineTone, HeadlineView } from '../../lib/headlines';

const TONE: Record<HeadlineTone, string> = { positive: 'text-positive', negative: 'text-negative', neutral: 'text-ink' };

export function Headline({ view }: { view: HeadlineView }) {
  return (
    <section aria-label="Headline" className="space-y-0.5 px-1">
      <p className="text-lead font-semibold text-ink">
        <span className={`font-mono text-display leading-none ${TONE[view.tone]}`}>{view.value}</span> {view.label}
      </p>
      <p className="text-sm text-ink-dim">{view.detail}</p>
    </section>
  );
}

export default Headline;
