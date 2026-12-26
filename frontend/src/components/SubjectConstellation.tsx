'use client';

/**
 * The subject board as a constellation: each subject a dot, further out the more unusual it is, with one spoke per kind of data
 * that ran above usual, longer the further above. Tapping a dot picks it. Drawn from the same board as the list beside it.
 */

import React from 'react';
import { subjectName, type Subject } from '../lib/subjects';

const SIZE = 260;
const C = SIZE / 2;

export interface Placed {
  subject: string;
  x: number;
  y: number;
  spokes: { kind: string; x: number; y: number }[];
}

/** Dots spread evenly round the centre, the most unusual furthest out; spokes fan out from each dot. Pure, for testing. */
export function place(subjects: Subject[]): Placed[] {
  const scores = subjects.map((s) => (s.score != null && Number.isFinite(s.score) ? s.score : 0));
  const top = Math.max(...scores, 1);
  return subjects.map((s, i) => {
    const a = (i / Math.max(1, subjects.length)) * Math.PI * 2 - Math.PI / 2;
    const r = 30 + (scores[i] / top) * (C - 80);
    const x = C + r * Math.cos(a);
    const y = C + r * Math.sin(a);
    const spokes = s.readings.map((rd, j) => {
      const b = a + ((j - (s.readings.length - 1) / 2) * Math.PI) / 6;
      const len = 6 + Math.min(18, Math.max(0, rd.surprise ?? 0) * 2);
      return { kind: rd.kind, x: x + len * Math.cos(b), y: y + len * Math.sin(b) };
    });
    return { subject: s.subject, x, y, spokes };
  });
}

/** A label just past the dot's longest spoke, on the far side from the centre, so spokes never run through it. */
function label(d: Placed): { x: number; y: number; anchor: 'start' | 'middle' | 'end' } {
  const dx = d.x - C;
  const dy = d.y - C;
  const len = Math.hypot(dx, dy) || 1;
  return {
    x: d.x + (dx / len) * 30,
    y: d.y + (dy / len) * 30,
    anchor: dx > 8 ? 'start' : dx < -8 ? 'end' : 'middle',
  };
}

export function SubjectConstellation({
  subjects,
  picked,
  onPick,
}: {
  subjects: Subject[];
  picked: string | null;
  onPick: (s: string | null) => void;
}) {
  const dots = React.useMemo(() => place(subjects), [subjects]);
  if (dots.length === 0) return null;
  return (
    <svg
      viewBox={`0 0 ${SIZE} ${SIZE}`}
      className="mx-auto h-56 w-56 overflow-visible"
      role="group"
      aria-label="Subjects unusual on several fronts, furthest out most unusual"
    >
      <circle cx={C} cy={C} r={30} className="fill-none stroke-line" />
      <circle cx={C} cy={C} r={C - 30} className="fill-none stroke-line/50" strokeDasharray="2 4" />
      {dots.map((d) => {
        const on = picked === d.subject;
        return (
          <g
            key={d.subject}
            role="button"
            tabIndex={0}
            aria-pressed={on}
            aria-label={subjectName(d.subject)}
            className="cursor-pointer"
            onClick={() => onPick(on ? null : d.subject)}
            onKeyDown={(e) => {
              if (e.key === 'Enter' || e.key === ' ') {
                e.preventDefault();
                onPick(on ? null : d.subject);
              }
            }}
          >
            <line x1={C} y1={C} x2={d.x} y2={d.y} className="stroke-line/40" />
            {d.spokes.map((s) => (
              <line
                key={s.kind}
                x1={d.x}
                y1={d.y}
                x2={s.x}
                y2={s.y}
                strokeWidth={1.5}
                className={on ? 'stroke-accent' : 'stroke-caution'}
              />
            ))}
            <circle
              cx={d.x}
              cy={d.y}
              r={on ? 5 : 4}
              className={on ? 'fill-accent' : 'fill-caution'}
            />
            <text
              x={label(d).x}
              y={label(d).y}
              textAnchor={label(d).anchor}
              dominantBaseline="middle"
              className={`font-mono text-[13px] font-semibold ${on ? 'fill-accent' : 'fill-ink'}`}
            >
              {subjectName(d.subject)}
            </text>
          </g>
        );
      })}
    </svg>
  );
}

export default SubjectConstellation;
