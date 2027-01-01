/** Who was heard by radio in a water, by name, about four days ago. Kept apart from the ships in the pictures: no position comes with a name. */

import React from 'react';
import { gravestMark, heardWords, MARK_LABEL, shipName, type HeardDay } from '../../lib/ships';

const SHOWN = 12;

export function HeardShips({ heard }: { heard: HeardDay | null | undefined }) {
  if (!heard) return null;
  return (
    <section aria-label="Ships heard by radio" className="space-y-1 text-xs">
      <h3 className="text-head font-bold leading-tight text-ink">Ships heard by radio</h3>
      <p className="text-ink-dim">{heardWords(heard)}</p>
      {heard.ships.length > 0 && (
        <ul className="divide-y divide-line">
          {heard.ships.slice(0, SHOWN).map((s) => {
            const mark = gravestMark(s);
            const why = s.marks.find((m) => m.mark === mark)?.why;
            return (
              <li key={s.ship_key} className="py-1">
                <span className="flex items-baseline justify-between gap-2">
                  <span className="min-w-0 truncate text-ink">{shipName(s)}</span>
                  <span className="shrink-0 text-ink-dim">{[s.vessel_type, s.flag].filter(Boolean).join(', ')}</span>
                </span>
                {mark && <span className={`block ${mark === 'sanctioned' ? 'text-negative' : 'text-caution'}`}>{why ? `${MARK_LABEL[mark]}: ${why}` : MARK_LABEL[mark]}</span>}
              </li>
            );
          })}
        </ul>
      )}
      {heard.total > SHOWN && <p className="text-micro text-ink-mute">The {SHOWN} shown are those with a warning first, then ships that are not fishing boats.</p>}
      <p className="text-micro text-ink-mute">
        These names can&apos;t be matched to the ships in the pictures, because no position comes with them. A ship that is not listed was not heard, which does not
        mean it was hiding. Global Fishing Watch (CC BY-NC 4.0), about four days late.
      </p>
    </section>
  );
}
