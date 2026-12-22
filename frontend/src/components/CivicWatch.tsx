'use client';

/**
 * Surveillance Watch (/civic/*; services/api_gateway/routes/civic.py).
 *
 * One connected place rather than a map with eight tabs underneath. Three
 * layers, each leading to the next:
 *
 *   1. Find a place: search a town or agency, or click the map.
 *   2. Its story, in the side panel: what watches here, who runs it, whether
 *      that follows the law, who gets a say (local oversight), and what you can
 *      do -- each step a click from the last, with a trail back.
 *   3. Explore: what is changing, accountability, the money, and protecting
 *      yourself. The sidebar's Civic entries open these by hash (#money).
 *
 * Agencies and vendors are the subject: nothing here looks up a plate or a
 * person, and a clicked place is not stored.
 */

import { CompareTowns } from './CompareTowns';
import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { Input } from './ui/Input';
import { Button } from './ui/Button';
import useSWR from 'swr';
import { useSearchParams } from 'next/navigation';
import { usePreferences } from '../lib/preferences';
import { TickerChip } from './ui/TickerChip';
import { IconFollow } from './ui/icons';
import 'leaflet/dist/leaflet.css';
import type * as Leaflet from 'leaflet';
import { fetcher } from '../lib/api';
import { escapeHtml } from '../lib/escapeHtml';
import { ABSENT, formatDate, formatNumber } from '../lib/format';
import { PALETTE, readToken } from '../lib/palette';
import { Disclosure } from './ui/Disclosure';
import { CountUp } from './ui/CountUp';
import { dayCaption, pinsUpTo, replayDays, type ReplayItem } from '../lib/civicReplay';
import { arc, councilQuestion, percentileBelow, trailLines, verdictHeadline, verdictLine, type VerdictPortal } from '../lib/watchlight';
import {
  CourtCases,
  DataBrokers,
  Departures,
  DroneWaivers,
  FEED_KIND,
  FederalMoney,
  Findings,
  Lobbying,
  PortalPanel,
  SearchLogs,
  Stat,
  WatchFeed,
} from './CivicLegal';
import { CivicOversight, oversightLine, type OversightLaw } from './CivicOversight';
import { PrivacyPlan } from './PrivacyPlan';

interface Count {
  name: string;
  count: number;
}

interface Summary {
  totals: { devices?: number; agencies?: number; records?: number; devices_updated?: string; agencies_updated?: string };
  devices_by_kind?: Count[];
  devices_by_maker?: Count[];
  tech_by_type?: Count[];
  vendors?: Count[];
}

interface Device {
  osm_id: number;
  lat: number;
  lon: number;
  kind: string;
  manufacturer: string | null;
  operator: string | null;
  direction: string | null;
  km?: number;
}

interface AgencyRow {
  agency: string;
  state: string;
  city: string | null;
  lat: number | null;
  lon: number | null;
  technologies: string[];
  vendors: string[];
  intensity: number;
}

interface Evidence {
  summary: string | null;
  link: string | null;
  date: string | null;
}

interface ReportCard {
  portal_slug?: string | null;
  agency: string;
  state: string;
  city: string | null;
  type: string | null;
  placed_by: string | null;
  lat?: number | null;
  lon?: number | null;
  intensity: number;
  max_intensity: number;
  vendors: string[];
  nearby_devices: Record<string, number>;
  technologies: { technology: string; what_it_means: string | null; vendors: string[]; evidence: Evidence[] }[];
  oversight?: OversightLaw | null;
  oversight_campaign?: string;
}

interface Near {
  radius_km: number;
  device_counts: Record<string, number>;
  devices: Device[];
  agencies: { agency: string; state: string; city: string | null; km: number; technologies: string[]; vendors: string[] }[];
  caveat: string;
}

/** Plain names for the mapped device kinds. */
export const KIND_LABEL: Record<string, string> = {
  ALPR: 'Licence-plate reader',
  gunshot_detector: 'Gunshot detector',
};

export const KIND_COLOR: Record<string, string> = {
  ALPR: '#f43f5e',
  gunshot_detector: '#f59e0b',
};

/**
 * Map colours that have a token, resolved to a real colour string.
 *
 * The map is created with `preferCanvas: true`, and a canvas does not resolve `var(--token, #hex)` — assigning one to `fillStyle` leaves
 * the previous colour in place, so `PALETTE` (which is what every SVG chart in this app uses) would silently break the map rather than
 * theme it. `readToken` reads the computed value instead, which is the case its doc comment describes. Called at draw time, so a redraw
 * after a theme change picks the new value up.
 *
 * The per-kind device colours above and `intensityColor` below are deliberately still literals: the intensity ramp is a four-step
 * severity scale and the palette has three tokens that could carry it, so folding it in would merge two steps and flatten a distinction
 * the map is read for. Giving the ramp real tokens means adding them to `globals.css` and `PALETTE_HEX` together, which is a design-system
 * change and belongs with its owner, not inside a parity fix.
 */
const mapToken = {
  /** An agency covered by a local oversight law. */
  oversight: () => readToken('positive'),
  /** Data-sharing arcs, replay pins with no kind colour, and the pulse. */
  trail: () => readToken('accent'),
  /** A device whose kind has no colour of its own. */
  device: () => readToken('textSecondary'),
};

/** An agency's dot: brighter the more invasive its documented toolkit. */
export function intensityColor(intensity: number): string {
  if (intensity >= 9) return '#e11d48';
  if (intensity >= 6) return '#f97316';
  if (intensity >= 3) return '#eab308';
  return '#64748b';
}

/** How much surveillance an agency's documented toolkit adds up to, in words. */
export function intensityWord(intensity: number): string {
  if (intensity >= 9) return 'Heavy';
  if (intensity >= 6) return 'Significant';
  if (intensity >= 3) return 'Moderate';
  return 'Light';
}

/** Sections of the explore area, opened by hash from the sidebar. */
export const SECTIONS = [
  { id: 'feed', label: "What's changing", blurb: 'News, new cameras, new contracts and new court cases, as they happen.' },
  { id: 'accountability', label: 'Accountability', blurb: 'Possible rule-breaking, who gets a say, the courts and the search logs.' },
  { id: 'money', label: 'Follow the money', blurb: 'Federal contracts, lobbying, drone permits and data brokers.' },
  { id: 'protect', label: 'Protect yourself', blurb: 'A short, practical privacy plan for your situation.' },
] as const;
export type SectionId = (typeof SECTIONS)[number]['id'];

const SUBVIEWS: Record<SectionId, readonly (readonly [string, string])[]> = {
  feed: [['feed', 'Timeline']],
  accountability: [
    ['findings', 'Possible rule-breaking'],
    ['oversight', 'Who gets a say'],
    ['courts', 'In court'],
    ['logs', 'Who searched the cameras'],
    ['departures', 'Places that dropped Flock'],
  ],
  money: [
    ['awards', 'Federal contracts & grants'],
    ['lobbying', 'Lobbying'],
    ['drones', 'Police drones'],
    ['brokers', 'Data brokers'],
  ],
  protect: [['plan', 'Your privacy plan']],
};

export function sectionFromHash(hash: string): SectionId | null {
  const id = hash.replace(/^#/, '');
  return SECTIONS.some((s) => s.id === id) ? (id as SectionId) : null;
}

const US_STATES = 'AK AL AR AZ CA CO CT DC DE FL GA HI IA ID IL IN KS KY LA MA MD ME MI MN MO MS MT NC ND NE NH NJ NM NV NY OH OK OR PA RI SC SD TN TX UT VA VT WA WI WV WY'.split(' ');

type Story =
  | { kind: 'near'; near: Near; label: string }
  | { kind: 'agency'; card: ReportCard; label: string }
  | { kind: 'portal'; slug: string; label: string };

const DEVICE_MIN_ZOOM = 9;
/** Tiles through this deployment's gateway (/civic/tiles), never a tile server directly. */
const TILE_BASE = '/api/proxy/api/v1/civic/tiles/';

function plural(n: number, word: string): string {
  return `${formatNumber(n, { decimals: 0 })} ${word}${n === 1 ? '' : 's'}`;
}

function deviceWords(counts: Record<string, number>): string {
  const parts = Object.entries(counts).map(([k, n]) => plural(n, (KIND_LABEL[k] ?? k).toLowerCase()));
  return parts.length ? parts.join(' and ') : 'no mapped devices';
}

// ── Story panel pieces ───────────────────────────────────────────────────────

function Step({ n, title, children }: { n: number; title: string; children: React.ReactNode }) {
  return (
    <section className="space-y-1.5">
      <h3 className="flex items-center gap-2 text-sm font-semibold text-ink">
        <span className="grid place-items-center h-5 w-5 rounded-full bg-accent-dim text-accent text-micro font-mono">{n}</span>
        {title}
      </h3>
      <div className="pl-7 space-y-1.5">{children}</div>
    </section>
  );
}

function OversightBlock({ law, campaign }: { law: OversightLaw | null | undefined; campaign?: string }) {
  return (
    <div className={`rounded-lg border p-2.5 text-xs ${law ? 'border-positive/40 bg-positive/5' : 'border-caution/40 bg-caution/5'}`}>
      <p className="text-ink-dim">{oversightLine(law)}</p>
      {law ? (
        <p className="mt-1 text-ink-mute">
          You can ask for {law.ask_for}.{' '}
          <a href={law.law_url} target="_blank" rel="noopener noreferrer" className="text-accent hover:underline">
            Read the law
          </a>
        </p>
      ) : (
        campaign && (
          <a href={campaign} target="_blank" rel="noopener noreferrer" className="mt-1 inline-block text-accent hover:underline">
            How to ask your council for one &rarr;
          </a>
        )
      )}
    </div>
  );
}

/** Saves this department as the person's own town, shown on their home page. */
function MakeMyTown({ agency, state }: { agency: string; state: string }) {
  const { prefs, save } = usePreferences();
  if (!prefs) return null;
  const mine = prefs.town?.agency === agency && prefs.town?.state === state;
  return (
    <button
      type="button"
      aria-pressed={mine}
      onClick={() => void save({ town: mine ? null : { agency, state } })}
      className={`shrink-0 rounded-full border px-2.5 py-0.5 text-micro ${
        mine ? 'border-civic/60 bg-civic-dim text-civic' : 'border-line text-ink-dim hover:text-ink'
      }`}
    >
      <IconFollow on={mine} className="mr-1 inline h-3 w-3 align-[-1px]" />
      {mine ? 'My town' : 'Make this my town'}
    </button>
  );
}

function AgencyStory({
  card,
  onOpenPortal,
  onExplore,
}: {
  card: ReportCard;
  onOpenPortal: (slug: string, label: string) => void;
  onExplore: (section: SectionId, view: string, state: string) => void;
}) {
  const pct = Math.min(100, (card.intensity / Math.max(1, card.max_intensity)) * 100);
  return (
    <div className="space-y-4">
      <header className="space-y-1">
        <div className="flex items-start justify-between gap-2">
          <h2 className="text-head font-semibold text-ink leading-tight">{card.agency}</h2>
          <MakeMyTown agency={card.agency} state={card.state} />
        </div>
        <div className="text-xs text-ink-mute">
          {[card.city, card.state, card.type].filter(Boolean).join(' · ')}
          {card.placed_by === 'county' ? ' · shown at the county centre' : ''}
        </div>
        <div className="flex items-center gap-2 pt-1">
          <div className="h-2 flex-1 rounded-full bg-inset overflow-hidden">
            <div className="h-full rounded-full" style={{ width: `${pct}%`, background: intensityColor(card.intensity) }} />
          </div>
          <span className="text-xs text-ink-dim">{intensityWord(card.intensity)} surveillance</span>
        </div>
      </header>

      <Step n={1} title="What they use">
        {card.technologies.length === 0 && <p className="text-xs text-ink-mute">Nothing documented yet.</p>}
        <ul className="space-y-2">
          {card.technologies.map((t) => (
            <li key={t.technology} className="text-xs">
              <div className="text-ink font-medium">
                {t.technology}
                {t.vendors.length ? (
                  <span className="text-ink-mute font-normal">
                    {' · '}
                    {t.vendors.map((v, i) => (
                      <React.Fragment key={v}>
                        {i ? ', ' : ''}
                        {v}
                        <TickerChip vendor={v} />
                      </React.Fragment>
                    ))}
                  </span>
                ) : null}
              </div>
              {t.what_it_means && <div className="text-ink-dim">{t.what_it_means}</div>}
              {t.evidence.slice(0, 2).map((e, i) => (
                <div key={i} className="text-ink-mute">
                  {e.date ? `${e.date}: ` : ''}
                  {e.summary}{' '}
                  {e.link && (
                    <a href={e.link} target="_blank" rel="noopener noreferrer" className="text-accent hover:underline">
                      source
                    </a>
                  )}
                </div>
              ))}
            </li>
          ))}
        </ul>
      </Step>

      <Step n={2} title="Cameras and sensors nearby">
        <p className="text-xs text-ink-dim">
          {Object.keys(card.nearby_devices).length
            ? `Volunteers have mapped ${deviceWords(card.nearby_devices)} within 15 km.`
            : 'None mapped within 15 km yet. That can mean unmapped, not unwatched.'}
        </p>
      </Step>

      <Step n={3} title="Is it by the rules?">
        {card.portal_slug ? (
          <Button variant="link"
            type="button"
            onClick={() => onOpenPortal(card.portal_slug!, 'Flock page')} className="text-xs text-left"
          >
            They publish a Flock page. See what it says, checked against {card.state}{' '}law &rarr;
          </Button>
        ) : (
          <p className="text-xs text-ink-mute">They don&apos;t publish a Flock transparency page we can check.</p>
        )}
        <Button variant="link"
          type="button"
          onClick={() => onExplore('accountability', 'findings', card.state)} className="block text-xs"
        >
          Everything flagged in {card.state}{' '}&rarr;
        </Button>
      </Step>

      <Step n={4} title="Who gets a say">
        <OversightBlock law={card.oversight} campaign={card.oversight_campaign} />
      </Step>

      <Step n={5} title="What you can do">
        <ul className="text-xs text-ink-dim list-disc pl-4 space-y-1">
          {card.portal_slug && (
            <li>
              <Button variant="link" type="button" onClick={() => onOpenPortal(card.portal_slug!, 'Records request')}>
                Draft a public-records request
              </Button>{' '}
              (you send it yourself).
            </li>
          )}
          <li>Speak at a council meeting when surveillance contracts come up for renewal.</li>
          <li>
            <Button variant="link" type="button" onClick={() => onExplore('protect', 'plan', card.state)}>
              Make your own privacy plan
            </Button>
            .
          </li>
        </ul>
      </Step>
    </div>
  );
}

function NearStory({ near, onAgency }: { near: Near; onAgency: (name: string, state: string) => void }) {
  const total = Object.values(near.device_counts).reduce((a, b) => a + b, 0);
  return (
    <div className="space-y-4">
      <header>
        <h2 className="text-head font-semibold text-ink">Within {near.radius_km} km of this spot</h2>
        <p className="text-xs text-ink-mute">A spot you click is not saved anywhere.</p>
      </header>
      <div className="grid grid-cols-3 gap-2">
        <Stat value={total} label="mapped devices" />
        <Stat value={near.device_counts.ALPR ?? 0} label="plate readers" tone="text-negative" />
        <Stat value={near.agencies.length} label="agencies on record" />
      </div>
      {near.devices[0] && (
        <p className="text-xs text-ink-dim">The nearest is {formatNumber(near.devices[0].km ?? 0, { decimals: 2 })} km away.</p>
      )}
      <ul className="space-y-1.5">
        {near.agencies.map((a) => (
          <li key={`${a.agency}-${a.state}`}>
            <button
              type="button"
              className="w-full text-left rounded-lg border border-line bg-inset px-3 py-2 hover:border-line-strong hover:bg-overlay"
              onClick={() => onAgency(a.agency, a.state)}
            >
              <div className="text-sm text-ink">{a.agency}</div>
              <div className="text-micro text-ink-mute">
                {a.km} km · {a.technologies.join(', ')}
                {a.vendors.length ? ` · ${a.vendors.join(', ')}` : ''}
              </div>
            </button>
          </li>
        ))}
      </ul>
      <p className="text-micro text-ink-mute">{near.caveat}</p>
    </div>
  );
}

const REPLAY_COLOR: Record<string, string> = {
  finding: '#f43f5e',
  court_case: '#f59e0b',
  lobbying: '#eab308',
  federal_award: '#eab308',
  portal_new: '#34d399',
  portal_dropped: '#94a3b8',
  drone_waiver: '#a78bfa',
  deployment: '#fb923c',
  news: '#60a5fa',
};

/** A figure inside a sentence that does something when pressed. A missing number shows a dash, never zero. */
function Fig({ value, tone = 'text-accent', onClick, hint }: { value: number | null | undefined; tone?: string; onClick: () => void; hint: string }) {
  return (
    <button
      type="button"
      onClick={onClick}
      title={hint}
      className={`font-mono font-semibold tabular-nums underline decoration-dotted underline-offset-4 hover:decoration-solid ${tone}`}
    >
      <CountUp value={value} />
    </button>
  );
}

function Welcome({ summary }: { summary?: Summary; onExplore?: (section: SectionId) => void }) {
  const tech = (summary?.tech_by_type ?? []).slice(0, 8);
  const max = Math.max(1, ...tech.map((c) => c.count));
  const top = tech.slice(0, 3);
  const vendors = (summary?.vendors ?? []).slice(0, 8);
  // The sentence below counts mapped devices, so it reads the series that counts devices.
  //
  // It used to read `vendors`, whose count is `count(DISTINCT agency || state)` over surveillance_agency_tech -- agencies, not devices --
  // and printed it as "<maker> is behind N of the mapped devices". Two different quantities, one label, and the wrong one was larger in
  // some states and smaller in others, so there was no reading of the page that was right. `devices_by_maker` is `count(*)` over
  // surveillance_devices, which is what the sentence claims to be reporting.
  const lead = (summary?.devices_by_maker ?? [])[0];
  return (
    <div className="space-y-4">
      <h2 className="text-head font-semibold text-ink">Across the country</h2>
      {top.length > 0 && (
        <p className="text-sm leading-relaxed text-ink">
          Police most often use {top.map((c, i) => (
            <React.Fragment key={c.name}>
              {i > 0 && (i === top.length - 1 ? ' and ' : ', ')}
              {c.name.toLowerCase()} (<span className="font-mono font-semibold tabular-nums">{formatNumber(c.count, { decimals: 0 })}</span> agencies)
            </React.Fragment>
          ))}
          .{lead && (
            <>
              {' '}
              <span className="font-semibold">{lead.name}</span> is behind <span className="font-mono font-semibold tabular-nums">{formatNumber(lead.count, { decimals: 0 })}</span> of the mapped devices.
            </>
          )}
        </p>
      )}
      <Disclosure variant="row" label="Everything police use, ranked" storageKey="civic:tech-ranking">
        <div className="space-y-3 pt-1">
          <ul className="space-y-1">
            {tech.map((c) => (
              <li key={c.name} className="text-xs">
                <div className="flex justify-between gap-2">
                  <span className="text-ink-dim truncate">{c.name}</span>
                  <span className="font-mono text-ink-mute">{formatNumber(c.count, { decimals: 0 })}</span>
                </div>
                <div className="h-1 rounded-full bg-inset overflow-hidden">
                  <div className="h-full bg-accent/70" style={{ width: `${(c.count / max) * 100}%` }} />
                </div>
              </li>
            ))}
          </ul>
          <p className="text-xs text-ink-mute">
            {vendors.map((v) => `${v.name} (${formatNumber(v.count, { decimals: 0 })})`).join(' · ') || ABSENT}
          </p>
        </div>
      </Disclosure>
    </div>
  );
}

// ── Place finder ─────────────────────────────────────────────────────────────

function PlaceFinder({
  agencies,
  onPick,
  initial = '',
}: {
  agencies: AgencyRow[];
  onPick: (a: AgencyRow) => void;
  /** A town handed over from elsewhere (home's search: /watch?town=...). */
  initial?: string;
}) {
  const [q, setQ] = useState(initial);
  const [open, setOpen] = useState(initial.length > 0);
  const matches = useMemo(() => {
    const t = q.trim().toLowerCase();
    if (t.length < 2) return [];
    const scored: [number, AgencyRow][] = [];
    for (const a of agencies) {
      const hay = `${a.agency} ${a.city ?? ''} ${a.state}`.toLowerCase();
      const i = hay.indexOf(t);
      if (i >= 0) scored.push([(a.city?.toLowerCase().startsWith(t) ? 0 : 1) + i / 100 - a.intensity / 1000, a]);
    }
    return scored.sort((x, y) => x[0] - y[0]).slice(0, 8).map(([, a]) => a);
  }, [q, agencies]);
  return (
    <div className="relative w-full max-w-md">
      <Input
        label="Search a place or agency"
        hideLabel
        containerClassName="w-full"
        type="search"
        value={q}
        onChange={(e) => {
          setQ(e.target.value);
          setOpen(true);
        }}
        onFocus={() => setOpen(true)}
        onBlur={() => window.setTimeout(() => setOpen(false), 150)}
        placeholder="Search a town, county or police department…"
      />
      {open && matches.length > 0 && (
        <ul className="absolute z-[1000] mt-1 w-full rounded-lg border border-line-strong bg-overlay shadow-overlay overflow-hidden">
          {matches.map((a) => (
            <li key={`${a.agency}-${a.state}`}>
              <button
                type="button"
                onMouseDown={(e) => e.preventDefault()}
                onClick={() => {
                  onPick(a);
                  setQ('');
                  setOpen(false);
                }}
                className="w-full text-left px-3 py-2 hover:bg-accent-dim"
              >
                <div className="text-sm text-ink">{a.agency}</div>
                <div className="text-micro text-ink-mute">
                  {[a.city, a.state].filter(Boolean).join(', ')} · {a.technologies.slice(0, 3).join(', ')}
                </div>
              </button>
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}

// ── Explore ──────────────────────────────────────────────────────────────────

function Explore({
  section,
  view,
  state,
  onSection,
  onView,
  onState,
  onOpenPortal,
}: {
  section: SectionId;
  view: string;
  state: string;
  onSection: (s: SectionId) => void;
  onView: (v: string) => void;
  onState: (s: string) => void;
  onOpenPortal: (slug: string) => void;
}) {
  const subs = SUBVIEWS[section];
  const active = subs.some(([k]) => k === view) ? view : subs[0][0];
  const meta = SECTIONS.find((s) => s.id === section)!;
  return (
    <section id="explore" className="scroll-mt-4 rounded-md border border-line bg-raised">
      <div className="sticky top-0 z-10 rounded-t-md border-b border-line bg-raised/95 px-4 pt-3">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div role="tablist" aria-label="Explore" className="flex flex-wrap gap-1">
            {SECTIONS.map((s) => (
              <button
                key={s.id}
                type="button"
                role="tab"
                aria-selected={section === s.id}
                onClick={() => onSection(s.id)}
                className={`px-3 py-1.5 rounded-lg text-sm transition-colors ${
                  section === s.id ? 'bg-accent-dim text-ink font-semibold' : 'text-ink-dim hover:text-ink hover:bg-overlay'
                }`}
              >
                {s.label}
              </button>
            ))}
          </div>
          <label className="flex items-center gap-2 text-xs text-ink-mute">
            Your state
            <select
              value={state}
              onChange={(e) => onState(e.target.value)}
              className="rounded-md border border-line bg-inset px-2 py-1 text-ink"
            >
              <option value="">Whole country</option>
              {US_STATES.map((s) => (
                <option key={s} value={s}>
                  {s}
                </option>
              ))}
            </select>
          </label>
        </div>
        <p className="py-1.5 text-xs text-ink-mute">{meta.blurb}</p>
        {subs.length > 1 && (
          <div className="flex flex-wrap gap-1 pb-2">
            {subs.map(([k, label]) => (
              <button
                key={k}
                type="button"
                aria-pressed={active === k}
                onClick={() => onView(k)}
                className={`px-3 py-1 rounded-full border text-xs ${
                  active === k ? 'border-accent bg-accent-dim text-ink' : 'border-line text-ink-dim hover:text-ink'
                }`}
              >
                {label}
              </button>
            ))}
          </div>
        )}
      </div>
      <div className="p-4 text-xs">
        {active === 'feed' ? (
          <WatchFeed state={state} onOpenPortal={onOpenPortal} />
        ) : active === 'findings' ? (
          <Findings state={state} onOpenPortal={onOpenPortal} />
        ) : active === 'oversight' ? (
          <CivicOversight onOpenPortal={onOpenPortal} />
        ) : active === 'courts' ? (
          <CourtCases />
        ) : active === 'logs' ? (
          <SearchLogs state={state} onOpenPortal={onOpenPortal} />
        ) : active === 'departures' ? (
          <Departures onOpenPortal={onOpenPortal} />
        ) : active === 'awards' ? (
          <FederalMoney />
        ) : active === 'lobbying' ? (
          <Lobbying />
        ) : active === 'drones' ? (
          <DroneWaivers state={state} />
        ) : active === 'brokers' ? (
          <DataBrokers />
        ) : (
          <div className="max-w-2xl text-sm">
            <PrivacyPlan />
          </div>
        )}
      </div>
    </section>
  );
}

// ── The page ─────────────────────────────────────────────────────────────────

export function CivicWatch() {
  const townParam = (useSearchParams()?.get('town') ?? '').slice(0, 80);
  const { data: summary } = useSWR<Summary>('/civic/summary', fetcher);
  const { data: agencyData } = useSWR<{ agencies: AgencyRow[] }>('/civic/agencies?limit=10000', fetcher);
  const { data: oversight } = useSWR<{ laws: { agencies: { agency: string; state: string }[] }[]; covered_agencies: number }>(
    '/civic/oversight',
    fetcher,
  );
  const { data: legal } = useSWR<{ counts: { severity: string; n: number }[] }>('/civic/legal?limit=1', fetcher);
  const mapEl = useRef<HTMLDivElement | null>(null);
  const mapRef = useRef<Leaflet.Map | null>(null);
  const LRef = useRef<typeof Leaflet | null>(null);
  const deviceLayer = useRef<Leaflet.LayerGroup | null>(null);
  const agencyLayer = useRef<Leaflet.LayerGroup | null>(null);
  const [mapReady, setMapReady] = useState(false);
  const [layers, setLayers] = useState({ ALPR: true, gunshot_detector: true, agencies: true, oversight: true });
  const layersRef = useRef(layers);
  const [deviceNote, setDeviceNote] = useState<string>('');
  const [trail, setTrail] = useState<Story[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [section, setSection] = useState<SectionId>('feed');
  const [view, setView] = useState<string>('feed');
  const [state, setState] = useState<string>('');
  const [trailOn, setTrailOn] = useState(false);
  const [asking, setAsking] = useState(false);
  const [copied, setCopied] = useState(false);
  const [locating, setLocating] = useState(false);
  const trailLayer = useRef<Leaflet.LayerGroup | null>(null);
  const replayLayer = useRef<Leaflet.LayerGroup | null>(null);
  // Only the newest /civic/near answer is allowed to land.
  //
  // Both the map click and "near me" start a request and then applied whatever came back. Two clicks in quick succession -- ordinary on a
  // map -- left two in flight, and if the first was slower it finished last and won, so the panel described a spot the reader had already
  // moved away from. A monotonic ticket settles it: a response holding anything but the current ticket is dropped, error included.
  const nearSeq = useRef(0);
  const [replaying, setReplaying] = useState(false);
  const [replayIdx, setReplayIdx] = useState(0);
  const [playing, setPlaying] = useState(false);
  const trailOnRef = useRef(false);
  const [more, setMore] = useState(false);
  // The opening card can be put away on any screen; after a place is picked it keeps only the search.
  const [cardHidden, setCardHidden] = useState(false);

  const story = trail[trail.length - 1];
  const push = useCallback((s: Story, reset = false) => setTrail((t) => (reset ? [s] : [...t, s].slice(-6))), []);
  const portalSlug = story?.kind === 'agency' ? (story.card.portal_slug ?? null) : story?.kind === 'portal' ? story.slug : null;
  const { data: portal } = useSWR<VerdictPortal>(portalSlug ? `/civic/portal?slug=${encodeURIComponent(portalSlug)}` : null, fetcher);
  const verdict = story?.kind === 'agency' ? verdictLine(story.card, portal) : null;
  const rank = story?.kind === 'agency' && story.card.intensity > 0 ? percentileBelow(story.card.intensity, (agencyData?.agencies ?? []).map((a) => a.intensity)) : null;
  const headline = story?.kind === 'agency' ? verdictHeadline(story.card, portal) : null;
  const question = story?.kind === 'agency' ? councilQuestion(story.card, portal) : null;
  const nearVerdict =
    story?.kind === 'near'
      ? `${deviceWords(story.near.device_counts) || 'No mapped devices'} within ${story.near.radius_km} km, and ${plural(story.near.agencies.length, 'agency')} on record nearby.`
      : null;

  // The sidebar's Civic entries open a section by hash.
  useEffect(() => {
    const read = () => {
      const s = sectionFromHash(window.location.hash);
      if (!s) return;
      setSection(s);
      setView(SUBVIEWS[s][0][0]);
      // After the map and the hero have laid out; scrolling sooner lands short.
      window.setTimeout(() => document.getElementById('explore')?.scrollIntoView({ behavior: 'smooth', block: 'start' }), 450);
    };
    read();
    window.addEventListener('hashchange', read);
    return () => window.removeEventListener('hashchange', read);
  }, []);

  const explore = useCallback((s: SectionId, v?: string, st?: string) => {
    setSection(s);
    setView(v ?? SUBVIEWS[s][0][0]);
    if (st !== undefined) setState(st);
    history.replaceState(null, '', `#${s}`);
    window.dispatchEvent(new HashChangeEvent('hashchange'));
  }, []);

  const showMap = useCallback(() => document.getElementById('civic-map')?.scrollIntoView({ behavior: 'smooth', block: 'center' }), []);
  const soloed = !(layers.ALPR && layers.gunshot_detector && layers.agencies && layers.oversight);
  const showOversight = useCallback(() => {
    setLayers({ ALPR: false, gunshot_detector: false, agencies: false, oversight: true });
    showMap();
  }, [showMap]);
  const showAll = useCallback(() => setLayers({ ALPR: true, gunshot_detector: true, agencies: true, oversight: true }), []);

  const openAgency = useCallback(
    async (name: string, st: string, reset = false) => {
      setError(null);
      try {
        const card: ReportCard = await fetcher(`/civic/agency?name=${encodeURIComponent(name)}&state=${encodeURIComponent(st)}`);
        push({ kind: 'agency', card, label: card.agency }, reset);
        setTrailOn(false);
        setAsking(false);
        setCopied(false);
        setState(card.state);
        if (card.lat != null && card.lon != null) mapRef.current?.flyTo([card.lat, card.lon], Math.max(mapRef.current.getZoom(), 11));
      } catch {
        setError("We couldn't open that agency.");
      }
    },
    [push],
  );

  const openPortal = useCallback((slug: string, label = 'Flock page') => push({ kind: 'portal', slug, label }), [push]);

  const deviceLoad = useRef(0);
  const deviceCache = useRef<{ devices: Device[]; truncated: boolean }>({ devices: [], truncated: false });

  // Drawing the devices is separate from fetching them.
  //
  // The layer toggles filter devices the browser is already holding, but flipping one called loadDevices(), which went back over the
  // network for up to 8,000 rows and rebuilt every marker on the canvas before applying that filter. Toggling two checkboxes tore the map
  // down and rebuilt it twice over, for a decision that needed no server at all. Fetching now belongs to map movement; a toggle redraws
  // from the cache.
  const drawDevices = useCallback(() => {
    const L = LRef.current;
    const layer = deviceLayer.current;
    const map = mapRef.current;
    if (!L || !layer || !map) return;
    layer.clearLayers();
    if (map.getZoom() < DEVICE_MIN_ZOOM) {
      setDeviceNote('Zoom in to street level to see individual cameras.');
      return;
    }
    const { devices, truncated } = deviceCache.current;
    const shown = devices.filter((d) => layersRef.current[d.kind as 'ALPR' | 'gunshot_detector'] !== false);
    for (const d of shown) {
      L.circleMarker([d.lat, d.lon], { radius: 4, color: KIND_COLOR[d.kind] ?? mapToken.device(), weight: 1, fillOpacity: 0.85 })
        .bindTooltip(
          escapeHtml(`${KIND_LABEL[d.kind] ?? d.kind}${d.manufacturer ? ` · ${d.manufacturer}` : ''}${d.operator ? ` · run by ${d.operator}` : ''}${d.direction ? ` · facing ${d.direction}` : ''}`),
        )
        .addTo(layer);
    }
    setDeviceNote(`${plural(shown.length, 'mapped device')} in view${truncated ? ' (the first 8,000)' : ''}.`);
  }, []);

  const loadDevices = useCallback(async () => {
    const mine = ++deviceLoad.current;            // a later pan makes this one stale: two replies used to stack their markers
    const map = mapRef.current;
    const L = LRef.current;
    if (!map || !L || !deviceLayer.current) return;
    if (map.getZoom() < DEVICE_MIN_ZOOM) {
      deviceCache.current = { devices: [], truncated: false };
      deviceLayer.current.clearLayers();
      setDeviceNote('Zoom in to street level to see individual cameras.');
      return;
    }
    const b = map.getBounds();
    try {
      const res: { devices: Device[]; truncated: boolean } = await fetcher(
        `/civic/devices?bbox=${b.getSouth()},${b.getWest()},${b.getNorth()},${b.getEast()}`,
      );
      if (mine !== deviceLoad.current || !deviceLayer.current) return;
      deviceCache.current = { devices: res.devices, truncated: res.truncated };
      drawDevices();
    } catch {
      if (mine !== deviceLoad.current) return;
      deviceCache.current = { devices: [], truncated: false };
      deviceLayer.current?.clearLayers();
      setDeviceNote("Couldn't load the cameras here.");
    }
  }, [drawDevices]);

  // The map, created once on the client.
  useEffect(() => {
    let cancelled = false;
    (async () => {
      const L = await import('leaflet');
      if (cancelled || !mapEl.current || mapRef.current) return;
      LRef.current = L;
      // The wheel scrolls the page until the reader clicks into the map: with
      // wheel zoom always on, scrolling past the map zoomed it out to the globe.
      const map = L.map(mapEl.current, {
        preferCanvas: true,
        worldCopyJump: true,
        zoomControl: false,
        scrollWheelZoom: false,
      }).setView([39.5, -98.35], 4);
      map.on('focus click', () => map.scrollWheelZoom.enable());
      map.on('blur mouseout', () => map.scrollWheelZoom.disable());
      L.control.zoom({ position: 'bottomright' }).addTo(map);
      // Tiles come through this deployment's gateway, which caches them: the
      // browser never tells a tile server where its reader is looking.
      L.tileLayer(`${TILE_BASE}{z}/{x}/{y}.png`, {
        maxZoom: 19,
        className: 'civic-tiles',
        attribution: '&copy; OpenStreetMap contributors · devices: OSM / DeFlock mappers · agencies: EFF Atlas of Surveillance',
      }).addTo(map);
      agencyLayer.current = L.layerGroup().addTo(map);
      deviceLayer.current = L.layerGroup().addTo(map);
      map.createPane('trail').style.zIndex = '450';
      trailLayer.current = L.layerGroup().addTo(map);
      replayLayer.current = L.layerGroup().addTo(map);
      map.on('moveend', () => void loadDevices());
      map.on('click', async (ev: Leaflet.LeafletMouseEvent) => {
        setError(null);
        const seq = ++nearSeq.current;
        try {
          const near: Near = await fetcher(`/civic/near?lat=${ev.latlng.lat.toFixed(5)}&lon=${ev.latlng.lng.toFixed(5)}&radius_km=5`);
          if (seq !== nearSeq.current) return;
          push({ kind: 'near', near, label: 'This spot' }, true);
        } catch {
          if (seq !== nearSeq.current) return;
          setError("We couldn't read what watches that spot.");
        }
      });
      mapRef.current = map;
      setMapReady(true);
      void loadDevices();
    })();
    return () => {
      cancelled = true;
      mapRef.current?.remove();
      mapRef.current = null;
    };
  }, [loadDevices, push]);

  const locate = useCallback(() => {
    if (!navigator.geolocation) {
      setError('This browser cannot share a location. Search for your town instead.');
      return;
    }
    setLocating(true);
    setError(null);
    navigator.geolocation.getCurrentPosition(
      async (pos) => {
        const { latitude, longitude } = pos.coords;
        const seq = ++nearSeq.current;
        try {
          const near: Near = await fetcher(`/civic/near?lat=${latitude.toFixed(3)}&lon=${longitude.toFixed(3)}&radius_km=5`);
          if (seq !== nearSeq.current) return;
          push({ kind: 'near', near, label: 'Near you' }, true);
          mapRef.current?.flyTo([latitude, longitude], 12);
        } catch {
          if (seq !== nearSeq.current) return;
          setError("We couldn't read what watches your area.");
        } finally {
          setLocating(false);
        }
      },
      () => {
        setLocating(false);
        setError('Your location was not shared. Search for your town instead.');
      },
      { timeout: 10000 },
    );
  }, [push]);

  // The data trail: arcs from the picked department to every state its plate data is shared with.
  useEffect(() => {
    const L = LRef.current;
    const layer = trailLayer.current;
    const map = mapRef.current;
    if (!mapReady || !L || !layer || !map) return;
    layer.clearLayers();
    const origin: [number, number] | null = story?.kind === 'agency' && story.card.lat != null && story.card.lon != null ? [story.card.lat, story.card.lon] : null;
    if (origin) {
      const dot = document.createElement('span');
      dot.className = 'watch-pulse';
      L.marker(origin, { icon: L.divIcon({ className: '', html: dot, iconSize: [16, 16], iconAnchor: [8, 8] }), interactive: false, keyboard: false }).addTo(layer);
    }
    if (!trailOn || !origin || !portal) return;
    const lines = trailLines(portal.shared_by_state);
    const renderer = L.svg({ pane: 'trail' });        // one for all the lines, not one each
    for (const l of lines) {
      L.polyline(arc(origin, l.to), { pane: 'trail', renderer, color: mapToken.trail(), weight: 1 + Math.min(5, Math.log2(l.count + 1)), opacity: 0.85 })
        .bindTooltip(escapeHtml(`${plural(l.count, 'agency')} in ${l.state}`))
        .addTo(layer);
    }
    if (lines.length > 0) map.flyToBounds(L.latLngBounds([origin, ...lines.map((l) => l.to)]), { padding: [50, 50], maxZoom: 6 });
  }, [trailOn, portal, story, mapReady]);

  const { data: replayFeed } = useSWR<{ items: ReplayItem[] }>(replaying ? '/civic/feed?days=30' : null, fetcher);
  const replayData = useMemo(() => replayDays(replayFeed?.items ?? []), [replayFeed]);
  const replayRunning = replaying && playing && replayData.length > 0 && replayIdx < replayData.length - 1;
  const replayDay = replayData[Math.min(replayIdx, replayData.length - 1)];
  const replayMissing = replayDay ? replayDay.items.length - pinsUpTo(replayData, replayIdx).pins.filter((p) => p.fresh).length : 0;

  const startReplay = useCallback(() => {
    const reduce = !!window.matchMedia?.('(prefers-reduced-motion: reduce)').matches;
    setTrail([]);
    setReplayIdx(0);
    setPlaying(!reduce);
    setReplaying(true);
    mapRef.current?.flyTo([39.5, -98.35], 4);
  }, []);
  const togglePlay = useCallback(() => {
    if (replayIdx >= replayData.length - 1) setReplayIdx(0);
    setPlaying((v) => !v || replayIdx >= replayData.length - 1);
  }, [replayIdx, replayData.length]);

  // Advance one day at a time while playing; it stops by itself on the last day.
  useEffect(() => {
    if (!replayRunning) return;
    const id = window.setInterval(() => setReplayIdx((i) => i + 1), 650);
    return () => window.clearInterval(id);
  }, [replayRunning]);

  // The pins for every day up to the one being shown. The newest day's pins are larger and pulse.
  useEffect(() => {
    const L = LRef.current;
    const layer = replayLayer.current;
    if (!mapReady || !L || !layer) return;
    layer.clearLayers();
    if (!replaying || replayData.length === 0) return;
    const { pins } = pinsUpTo(replayData, replayIdx);
    for (const p of pins) {
      const color = REPLAY_COLOR[p.kind] ?? mapToken.trail();
      L.circleMarker([p.lat, p.lon], { pane: 'trail', color, weight: p.fresh ? 2 : 1, fillColor: color, fillOpacity: p.fresh ? 0.9 : 0.4, radius: p.fresh ? 7 : 4 })
        .bindTooltip(escapeHtml(`${formatDate(p.day)} · ${FEED_KIND[p.kind] ?? p.kind} · ${p.title}`))
        .addTo(layer);
    }
    for (const p of pins.filter((q) => q.fresh).slice(0, 12)) {
      const dot = document.createElement('span');
      dot.className = 'watch-pulse';
      L.marker([p.lat, p.lon], { icon: L.divIcon({ className: '', html: dot, iconSize: [16, 16], iconAnchor: [8, 8] }), interactive: false, keyboard: false, pane: 'trail' }).addTo(layer);
    }
  }, [replaying, replayData, replayIdx, mapReady]);

  const covered = useMemo(() => {
    const s = new Set<string>();
    for (const l of oversight?.laws ?? []) for (const a of l.agencies) s.add(`${a.agency}|${a.state}`);
    return s;
  }, [oversight]);

  // Agencies, once they and the map are ready; redrawn when a layer toggles.
  useEffect(() => {
    layersRef.current = layers;
    trailOnRef.current = trailOn || replaying;
    const L = LRef.current;
    const layer = agencyLayer.current;
    if (!mapReady || !L || !layer) return;
    layer.clearLayers();
    for (const a of agencyData?.agencies ?? []) {
      if (a.lat == null || a.lon == null) continue;
      const watched = covered.has(`${a.agency}|${a.state}`);
      if (!layers.agencies && !(layers.oversight && watched)) continue;
      L.circleMarker([a.lat, a.lon], {
        radius: 3 + Math.min(5, a.intensity / 3),
        color: layers.oversight && watched ? mapToken.oversight() : intensityColor(a.intensity),
        fillColor: intensityColor(a.intensity),
        weight: layers.oversight && watched ? 2.5 : 1,
        fillOpacity: trailOnRef.current ? 0.12 : 0.4,
        opacity: trailOnRef.current ? 0.25 : 1,
      })
        .bindTooltip(escapeHtml(`${a.agency} (${a.state}): ${a.technologies.join(', ')}${watched ? ' · local oversight law' : ''}`))
        .on('click', (ev: Leaflet.LeafletMouseEvent) => {
          LRef.current?.DomEvent.stopPropagation(ev);
          void openAgency(a.agency, a.state, true);
        })
        .addTo(layer);
    }
    // A redraw, not a refetch: this effect runs on every toggle, and the devices in view have not changed because a checkbox moved.
    drawDevices();
  }, [agencyData, covered, layers, mapReady, openAgency, drawDevices, trailOn, replaying]);

  const t = summary?.totals;
  const conflicts = (legal?.counts ?? []).filter((c) => c.severity === 'conflict').reduce((a, c) => a + c.n, 0);
  const toggles: [keyof typeof layers, string, string][] = [
    ['ALPR', 'Plate readers', KIND_COLOR.ALPR],
    ['gunshot_detector', 'Gunshot detectors', KIND_COLOR.gunshot_detector],
    // Legend swatches are DOM, not canvas, so these take the theme-following `var()` references rather than a resolved value. The agency
    // swatch stands for the middle of the intensity ramp, which is the caution token's job.
    ['agencies', 'Police agencies', PALETTE.caution],
    ['oversight', 'Has an oversight law', PALETTE.positive],
  ];

  return (
    <div id="civic-top" className="space-y-4 pb-8">
      {/* Map tiles are dimmed to sit inside the dark interface, not glare out of it. */}
      {/* Dark tiles in the dark theme: the light basemap was the brightest thing
          on the page and competed with the dots. Inverting and turning the hue
          back keeps water blue-ish and land dark, with no second tile source. */}
      <style>{`@media (max-width:767px){.leaflet-control-zoom{display:none}}.watch-pulse{display:block;width:16px;height:16px;border-radius:9999px;background:var(--accent);border:2px solid var(--bg-base);animation:watch-pulse 1.8s infinite}@keyframes watch-pulse{0%{box-shadow:0 0 0 0 color-mix(in srgb, var(--accent) 70%, transparent)}70%{box-shadow:0 0 0 20px transparent}100%{box-shadow:0 0 0 0 transparent}}@media (prefers-reduced-motion:reduce){.watch-pulse{animation:none}}.civic-tiles{filter:invert(1) hue-rotate(180deg) brightness(.92) contrast(.88) saturate(.45)}:root[data-theme="light"] .civic-tiles{filter:saturate(.8)}.leaflet-container{background:var(--bg-inset)}`}</style>

      <section id="civic-map" aria-label="Watchlight map" className="relative isolate h-[82vh] min-h-[540px] overflow-hidden rounded-md border border-line">
        <div ref={mapEl} className="absolute inset-0" />

        {story && (
          <Button
            onClick={() => setTrail([])}
            className="absolute left-3 top-3 z-[500] rounded-full bg-overlay/95 px-3 py-1.5 text-xs text-ink shadow-overlay md:hidden"
          >
            ← Search another place
          </Button>
        )}
        {cardHidden && (
          <Button onClick={() => setCardHidden(false)} className={`absolute left-3 top-3 z-[500] rounded-full bg-overlay/95 px-3 py-1.5 text-xs text-ink shadow-overlay ${story ? 'hidden md:inline-flex' : ''}`}>
            Search a place
          </Button>
        )}
        <div className={`absolute inset-x-3 top-3 z-[500] space-y-3 rounded-lg border border-line bg-overlay/95 p-4 shadow-overlay ${story ? 'max-w-sm' : 'max-w-xl'} ${cardHidden ? 'hidden' : story || replaying ? 'hidden md:block' : ''}`}>
          <div className="flex items-center justify-between gap-3">
            <p className="text-micro font-semibold uppercase tracking-[0.18em] text-accent">Watchlight</p>
            <Button variant="link" onClick={() => setCardHidden(true)} className="text-micro">
              Hide
            </Button>
          </div>
          <h1 className={story ? 'sr-only' : 'text-lead font-semibold leading-tight text-ink'}>{story ? 'Search another place' : 'Where do you live?'}</h1>
          <PlaceFinder agencies={agencyData?.agencies ?? []} onPick={(a) => void openAgency(a.agency, a.state, true)} initial={townParam} />
          <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
            <Button variant="secondary" size="sm" onClick={locate} loading={locating} className="rounded-full px-3 py-1 text-xs">
              {locating ? 'Finding you…' : 'Use my location'}
            </Button>
            {!story && <span className="text-micro text-ink-mute">or tap anywhere on the map. Your location is used once to look up what is nearby.</span>}
          </div>
          {!story && (
            <p className="text-sm leading-relaxed text-ink">
              Volunteers have mapped <Fig value={t?.devices} onClick={showMap} hint="Look at the map" /> cameras and sensors run by{' '}
              <Fig value={t?.agencies} onClick={showMap} hint="Look at the map" /> agencies.{' '}
              <Fig value={conflicts} tone="text-negative" onClick={() => explore('accountability', 'findings')} hint="See the possible violations" />{' '}
              may be breaking their own rules, and only{' '}
              <Fig value={oversight?.covered_agencies} tone="text-positive" onClick={showOversight} hint="Show only agencies with an oversight law" />{' '}
              answer to a local oversight law.
              {soloed && (
                <>
                  {' '}
                  <Button variant="link" onClick={showAll} className="text-sm underline underline-offset-2">
                    Show everything again
                  </Button>
                </>
              )}
            </p>
          )}
          {!story && !replaying && (
            <Button size="sm" onClick={startReplay} className="rounded-full px-3 py-1 text-xs hover:border-accent">
              ▶ Replay the last 30 days
            </Button>
          )}
          {error && <p className="text-xs text-negative">{error}</p>}
        </div>

        {(verdict || nearVerdict) && !replaying && (
          <div aria-live="polite" className="absolute inset-x-3 bottom-10 z-[500] md:bottom-3 space-y-2.5 rounded-lg border border-line bg-overlay/95 p-4 shadow-overlay md:left-auto md:w-[26rem]">
            {story?.kind === 'agency' && (
              <>
                <div className="flex items-start justify-between gap-2">
                  <h2 className="text-head font-semibold leading-tight text-ink">{story.card.agency}</h2>
                  <MakeMyTown agency={story.card.agency} state={story.card.state} />
                </div>
                <div className="flex items-center gap-2">
                  <div className="h-1.5 flex-1 overflow-hidden rounded-full bg-inset">
                    <div className="h-full rounded-full" style={{ width: `${Math.min(100, (story.card.intensity / Math.max(1, story.card.max_intensity)) * 100)}%`, background: intensityColor(story.card.intensity) }} />
                  </div>
                  <span className="text-micro text-ink-dim">
                    {intensityWord(story.card.intensity)} surveillance
                    {rank != null && rank >= 50 ? `, more than ${rank}% of agencies` : ''}
                  </span>
                </div>
              </>
            )}
            {headline && <p className="text-lg font-semibold leading-snug text-ink">{headline}</p>}
            <p className={`text-sm leading-relaxed ${headline ? 'text-ink-dim' : 'text-ink'} ${headline && !more ? 'hidden md:block' : ''}`}>{verdict ?? nearVerdict}</p>
            {headline && (
              <Button variant="link" onClick={() => setMore((v) => !v)} className="text-micro underline underline-offset-2 md:hidden">
                {more ? 'Less' : 'More about this place'}
              </Button>
            )}
            {story?.kind === 'agency' && (
              <div className="flex flex-wrap gap-1.5">
                {trailLines(portal?.shared_by_state).length > 0 && (
                  <Button size="sm" pressed={trailOn} onClick={() => setTrailOn((v) => !v)} className="rounded-full px-3 py-1 text-xs aria-pressed:border-accent aria-pressed:bg-accent-dim aria-pressed:text-ink hover:border-accent">
                    {trailOn ? 'Hide the data trail' : 'Show where the data goes'}
                  </Button>
                )}
                <Button size="sm" pressed={asking} onClick={() => setAsking((v) => !v)} className="rounded-full px-3 py-1 text-xs aria-pressed:border-accent aria-pressed:bg-accent-dim aria-pressed:text-ink hover:border-accent">
                  Ask your council
                </Button>
                <Button size="sm" onClick={() => document.getElementById('civic-deeper')?.scrollIntoView({ behavior: 'smooth' })} className="rounded-full px-3 py-1 text-xs hover:border-accent">
                  The full picture ↓
                </Button>
              </div>
            )}
            {story?.kind === 'agency' && asking && question && (
              <div className="space-y-1.5">
                <textarea readOnly rows={7} value={question} className="w-full rounded-md border border-line bg-inset p-2 text-xs text-ink-dim" aria-label="A question for your council, drafted for you" />
                <div className="flex items-center gap-2">
                  <Button
                    variant="secondary"
                    size="sm"
                    onClick={() => {
                      navigator.clipboard
                        ?.writeText(question)
                        .then(() => setCopied(true))
                        .catch(() => setCopied(false));
                    }}
                    className="rounded-full px-3 py-1 text-xs"
                  >
                    {copied ? 'Copied' : 'Copy the question'}
                  </Button>
                  <span className="text-micro text-ink-mute">A draft only. Nothing is sent: you send it.</span>
                </div>
              </div>
            )}
          </div>
        )}

        {replaying && (
          <div aria-live="polite" className="absolute inset-x-3 bottom-10 z-[500] md:bottom-3 space-y-2.5 rounded-lg border border-line bg-overlay/95 p-4 shadow-overlay md:left-auto md:w-[26rem]">
            <div className="flex items-start justify-between gap-2">
              <div>
                <p className="text-micro font-semibold uppercase tracking-[0.18em] text-accent">Replay</p>
                <h2 className="text-head font-semibold leading-tight text-ink">{replayDay ? formatDate(replayDay.day) : 'The last 30 days'}</h2>
              </div>
              <Button size="sm" onClick={() => { setReplaying(false); setPlaying(false); }} className="rounded-full px-3 py-1 text-xs">
                Close
              </Button>
            </div>
            {!replayFeed ? (
              <p className="text-sm text-ink-dim">Loading the last 30 days…</p>
            ) : replayData.length === 0 ? (
              <p className="text-sm text-ink-dim">Nothing in the last 30 days.</p>
            ) : (
              <>
                <p className="text-sm leading-relaxed text-ink">{dayCaption(replayDay, (k) => FEED_KIND[k] ?? k)}</p>
                <ul className="space-y-0.5 text-micro text-ink-dim">
                  {(replayDay?.items ?? []).slice(0, 3).map((it, i) => (
                    <li key={`${it.title}-${i}`} className="truncate">
                      {it.state ? `${it.state}: ` : ''}
                      {it.title}
                    </li>
                  ))}
                </ul>
                <div className="flex items-center gap-3">
                  <Button variant="secondary" size="sm" onClick={togglePlay} className="rounded-full px-3 py-1 text-xs">
                    {replayRunning ? 'Pause' : replayIdx >= replayData.length - 1 ? 'Replay again' : 'Play'}
                  </Button>
                  <Input
                    label="Day of the replay"
                    hideLabel
                    type="range"
                    min={0}
                    max={replayData.length - 1}
                    value={Math.min(replayIdx, replayData.length - 1)}
                    onChange={(e) => {
                      setPlaying(false);
                      setReplayIdx(Number(e.target.value));
                    }}
                    containerClassName="flex-1"
                    className="border-0 bg-transparent p-0 accent-[var(--accent)]"
                  />
                </div>
                <p className="text-micro text-ink-mute">
                  {replayMissing > 0 ? `${replayMissing} of today's ${replayDay?.items.length ?? 0} have no state, so they are not on the map. ` : ''}
                  Pins sit near the middle of each state, because only the state is known.
                </p>
              </>
            )}
          </div>
        )}

        <details className={`absolute bottom-3 left-3 z-[500] rounded-md border border-line bg-overlay/95 text-xs shadow-overlay ${story ? 'hidden md:block' : ''}`}>
          <summary className="cursor-pointer select-none px-2.5 py-1.5 text-ink-dim hover:text-ink">Layers</summary>
          <div className="space-y-1.5 border-t border-line p-2.5">
            {toggles.map(([k, label, color]) => (
              <label key={k} className="flex cursor-pointer items-center gap-2 text-ink-dim hover:text-ink">
                <input type="checkbox" checked={layers[k]} onChange={(e) => setLayers((l) => ({ ...l, [k]: e.target.checked }))} className="accent-[var(--accent)]" />
                <span className="h-2.5 w-2.5 rounded-full" style={{ background: color }} />
                {label}
              </label>
            ))}
            <div className="text-micro text-ink-mute">Bigger, redder dots: more invasive tools.</div>
            {deviceNote && <div className="text-micro text-ink-mute">{deviceNote}</div>}
          </div>
        </details>
      </section>

      <section id="civic-deeper" aria-label="The full picture" className="rounded-md border border-line bg-raised p-4" aria-live="polite">
        {trail.length > 0 && (
          <nav aria-label="Trail" className="mb-3 flex flex-wrap items-center gap-1 text-micro text-ink-mute">
            <button type="button" onClick={() => setTrail([])} className="hover:text-accent">
              Start
            </button>
            {trail.map((s, i) => (
              <React.Fragment key={i}>
                <span>/</span>
                <button type="button" onClick={() => setTrail((tr) => tr.slice(0, i + 1))} className={`max-w-[10rem] truncate ${i === trail.length - 1 ? 'text-ink' : 'hover:text-accent'}`}>
                  {s.label}
                </button>
              </React.Fragment>
            ))}
          </nav>
        )}
        {!story ? (
          <Welcome summary={summary} onExplore={(s) => explore(s)} />
        ) : story.kind === 'near' ? (
          <NearStory near={story.near} onAgency={(n, st) => void openAgency(n, st)} />
        ) : story.kind === 'agency' ? (
          <div className="space-y-4">
            <CompareTowns key={`${story.card.agency}|${story.card.state}`} first={story.card} firstPortal={portal} agencies={agencyData?.agencies ?? []} />
            <AgencyStory card={story.card} onOpenPortal={openPortal} onExplore={explore} />
          </div>
        ) : (
          <div className="space-y-3 text-xs">
            <PortalPanel slug={story.slug} />
          </div>
        )}
      </section>

      <Explore
        section={section}
        view={view}
        state={state}
        onSection={(s) => explore(s)}
        onView={setView}
        onState={setState}
        onOpenPortal={(slug) => {
          openPortal(slug);
          document.getElementById('civic-top')?.scrollIntoView({ behavior: 'smooth' });
        }}
      />
    </div>
  );
}

export default CivicWatch;
