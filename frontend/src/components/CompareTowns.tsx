'use client';

/** Compare the picked department with a second one, and save a picture of the first that carries its own caveats. */

import React, { useState } from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { compareRows, coverageNote, fileName, shareText, wrapText, type ShareText, type Side } from '../lib/townCompare';
import { verdictHeadline, verdictLine, type VerdictPortal } from '../lib/watchlight';
import { Button } from './ui/Button';
import { Input } from './ui/Input';
import { LoadingLines } from './ui/Skeleton';

interface Card {
  agency: string;
  state: string;
  portal_slug?: string | null;
  technologies?: { technology: string }[];
  nearby_devices?: Record<string, number>;
  oversight?: unknown | null;
}

export interface TownChoice {
  agency: string;
  state: string;
}

/** Draws the picture in the browser; nothing is sent anywhere. */
function savePicture(t: ShareText, name: string): boolean {
  const canvas = document.createElement('canvas');
  const W = 1200;
  const H = 630;
  canvas.width = W;
  canvas.height = H;
  const c = canvas.getContext('2d');
  if (!c) return false;
  c.fillStyle = '#0e131c';
  c.fillRect(0, 0, W, H);
  const block = (text: string, y: number, size: number, color: string, weight = 400, lead = 1.3) => {
    c.font = `${weight} ${size}px system-ui, sans-serif`;
    c.fillStyle = color;
    for (const line of wrapText(text, W - 144, (s) => c.measureText(s).width)) {
      c.fillText(line, 72, y);
      y += size * lead;
    }
    return y;
  };
  let y = block('WATCHLIGHT', 90, 24, '#8b9dff', 700);
  y = block(t.title, y + 18, 34, '#97a3b8', 600);
  y = block(t.claim, y + 26, 54, '#ffffff', 700, 1.2);
  block(t.detail, y + 14, 26, '#c9d2e0');
  block(t.footnote, H - 110, 19, '#97a3b8');
  const link = document.createElement('a');
  link.href = canvas.toDataURL('image/png');
  link.download = name;
  link.click();
  return true;
}

const portalKey = (slug: string | null | undefined) => (slug ? `/civic/portal?slug=${encodeURIComponent(slug)}` : null);

export function CompareTowns({ first, firstPortal, agencies }: { first: Card; firstPortal?: VerdictPortal | null; agencies: TownChoice[] }) {
  const [typed, setTyped] = useState('');
  const [other, setOther] = useState<TownChoice | null>(null);
  const [note, setNote] = useState('');
  const second = useSWR<Card>(other ? `/civic/agency?name=${encodeURIComponent(other.agency)}&state=${encodeURIComponent(other.state)}` : null, fetcher);
  const secondPortal = useSWR<VerdictPortal>(portalKey(second.data?.portal_slug), fetcher);
  const q = typed.trim().toLowerCase();
  const matches = q.length >= 3 ? agencies.filter((a) => a.agency.toLowerCase().includes(q) && !(a.agency === first.agency && a.state === first.state)).slice(0, 5) : [];
  const a: Side = { card: first, portal: firstPortal };
  const b: Side | null = second.data ? { card: second.data, portal: secondPortal.data } : null;
  const save = () => {
    const day = new Date().toISOString().slice(0, 10);
    const ok = savePicture(shareText(first.agency, verdictHeadline(first, firstPortal), verdictLine(first, firstPortal), day), fileName(first.agency, day));
    setNote(ok ? 'Picture saved to your downloads.' : 'This browser could not draw the picture.');
  };
  return (
    <section aria-label="Compare two places" className="space-y-3 border-b border-line pb-4">
      <div className="flex flex-wrap items-center gap-2">
        <h2 className="text-head font-semibold text-ink">Compare {first.agency} with another place</h2>
        <Button size="sm" onClick={save} className="ml-auto rounded-full">
          Save a picture to share
        </Button>
      </div>
      {note && <p role="status" className="text-micro text-ink-dim">{note}</p>}
      <Input
        type="search"
        label="Second police department"
        hideLabel
        value={typed}
        onChange={(e) => {
          setTyped(e.target.value);
          setOther(null);
        }}
        placeholder="Type a second department, such as a neighbouring town"
        containerClassName="max-w-md"
      />
      {!other && matches.length > 0 && (
        <ul className="flex flex-wrap gap-1.5">
          {matches.map((m) => (
            <li key={`${m.agency}|${m.state}`}>
              <Button size="sm" onClick={() => { setOther(m); setTyped(`${m.agency}, ${m.state}`); }} className="rounded-full">
                {m.agency}, {m.state}
              </Button>
            </li>
          ))}
        </ul>
      )}
      {other && second.error && <p className="text-xs text-negative">That department could not be opened.</p>}
      {other && !b && !second.error && <LoadingLines lines={3} label="Loading the second place" />}
      {b && (
        <>
          <div className="overflow-x-auto">
            <table className="w-full text-left text-sm">
              <thead>
                <tr className="border-b border-line text-ink">
                  <th className="py-1.5 pr-3 font-normal" />
                  <th className="py-1.5 pr-3 font-semibold">{first.agency}</th>
                  <th className="py-1.5 font-semibold">{b.card.agency}</th>
                </tr>
              </thead>
              <tbody>
                {compareRows(a, b).map((r) => (
                  <tr key={r.label} className="border-b border-line/60">
                    <th scope="row" className="py-1.5 pr-3 font-normal text-ink-dim">
                      {r.label}
                    </th>
                    <td className="py-1.5 pr-3 font-mono tabular-nums text-ink">{r.a}</td>
                    <td className="py-1.5 font-mono tabular-nums text-ink">{r.b}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <p className="text-micro text-ink-mute">{coverageNote(a, b)}</p>
        </>
      )}
    </section>
  );
}

export default CompareTowns;
