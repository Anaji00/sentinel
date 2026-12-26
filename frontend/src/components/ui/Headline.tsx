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
    <section aria-label="Headline" className="space-y-3">
      <p className="title-1 !text-[clamp(38px,5.8vw,84px)] text-ink">
        {view.before && `${view.before} `}
        <span className={`tabular-nums ${TONE[view.tone]}`}>{view.value}</span> {view.label}
      </p>
      <p className="text-lg text-ink">{view.detail}</p>
    </section>
  );
}

export default Headline;
