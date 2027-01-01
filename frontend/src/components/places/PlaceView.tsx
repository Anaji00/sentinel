'use client';

/**
 * One sensitive place, as a chart: the verdict beside the map, then how many ships are left, what moved with them, what a
 * satellite saw, what was reported, and last what nobody looked at. Every section takes its own slice of the data, so the
 * page can be laid out again without touching how anything is read. All wording about the data is in lib/places.ts.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher, getBaseUrl } from '../../lib/api';
import { formatNumber } from '../../lib/format';
import { failedWithout } from '../../lib/dataHealth';
import {
  attackOutcome,
  countWords,
  emptyWords,
  hullWords, lengthNote, lengthWords,
  placeUnseen,
  plantWords,
  shipsADay,
  shipsSeen,
  shipWords,
  VERDICT_WORDS,
  type MilitaryAircraft,
  type PlacePage,
  type PlantHeat,
  type PlaceReplay,
  type SeenHull,
  type ShipAttack,
} from '../../lib/places';
import { useSeenShips } from '../../lib/seenShips';
import { decidingCount } from '../../lib/today';
import { useReplay } from '../../lib/useReplay';
import { Unsurveyed } from '../chart/pieces';
import { ShipsLeft } from '../chart/ShipsLeft';
import { Button } from '../ui/Button';
import { ClockTime } from '../ui/ClockTime';
import { POLL } from '../ui/DataProvider';
import { Disclosure } from '../ui/Disclosure';
import { PanelError } from '../ui/PanelError';
import { LoadingLines } from '../ui/Skeleton';
import { TimeScrubber } from '../ui/TimeScrubber';
import { Updated } from '../ui/Updated';
import { PlaceMap, type LayerKey } from './PlaceMap';
import { ShipsSection } from './ShipsSection';
import { StartCaseButton } from '../StartCaseButton';
import { TimeChart } from './TimeChart';

const CRISES: Record<string, { day: string; label: string }[]> = {
  hormuz: [{ day: '2026-02-28', label: 'War begins' }],
  'bab-el-mandeb': [
    { day: '2023-11-19', label: 'Houthi attacks begin' },
    { day: '2026-07-22', label: 'Blockade announced' },
  ],
  suez: [
    { day: '2023-11-19', label: 'Houthi attacks begin' },
    { day: '2026-07-22', label: 'Blockade announced' },
  ],
  'black-sea': [{ day: '2022-02-24', label: 'Invasion begins' }],
  cuba: [
    { day: '2026-01-29', label: 'Oil halt' },
    { day: '2026-12-28', label: 'US strike' },
  ],
};

function Section({ title, children }: { title: string; children: React.ReactNode }) {
  return (
    <section aria-label={title} className="space-y-4">
      <h2 className="title-3 text-ink">{title}</h2>
      {children}
    </section>
  );
}

export function VerdictLine({ place }: { place: Pick<PlacePage, 'verdict' | 'headline' | 'reasons'> }) {
  const v = VERDICT_WORDS[place.verdict];
  return (
    <div className="space-y-4">
      <p className={`title-1 !text-[clamp(52px,5.7vw,88px)] ![font-stretch:76%] ${v.tone}`}>{v.word}</p>
      <p className="text-[20px] leading-[1.4] text-ink">{place.headline}</p>
      <ul className="space-y-0.5 text-sm text-ink-dim">
        {place.reasons.map((r) => (
          <li key={r}>{r}</li>
        ))}
      </ul>
      <Disclosure label="how this word is chosen">
        <p className="text-sm text-ink-dim">
          Fixed rules, not a model. Open: at least 70% of normal traffic and no attack on a ship this week. Closed: under 10% on every
          count, with at least two counts. Restricted: anything between, or normal traffic with attacks. Unclear: no fresh count, one low
          count alone, or counts that disagree completely. The highest count decides, because every count misses ships that switch off their
          signal and none invents ships.
        </p>
      </Disclosure>
    </div>
  );
}

function Picked({ aircraft, attack, hull }: { aircraft: MilitaryAircraft | null; attack: ShipAttack | null; hull: SeenHull | null }) {
  if (aircraft)
    return (
      <p>
        <span className="font-semibold text-ink">
          {aircraft.role}: {aircraft.type_name ?? aircraft.type_code ?? 'type unknown'}
        </span>
        {aircraft.operator && `, ${aircraft.operator}`}
        {aircraft.altitude_ft !== null && `, ${formatNumber(aircraft.altitude_ft, { decimals: 0 })} ft`}
        {aircraft.speed_kn !== null && `, ${aircraft.speed_kn} knots`}
        {aircraft.circling && '. Flying in circles for at least 20 minutes, which tankers and surveillance aircraft do routinely.'}
      </p>
    );
  if (attack)
    return (
      <p>
        <span className="font-semibold text-ink">{attack.kind}</span>, <ClockTime value={attack.occurred_at} withDate seconds={false} />. {attack.report}
      </p>
    );
  if (hull)
    return (
      <p>
        <span className="font-semibold text-ink">Ship, {lengthWords(hull)}</span>, <ClockTime value={hull.seen_at} withDate seconds={false} withZone />.{' '}
        {hullWords(hull)}. {lengthNote(hull)}
      </p>
    );
  return <p>Select a ship, an aircraft or a cross to read about it. Use + and − to zoom, and drag to move.</p>;
}

/** The verdict and the layers on the left, the chart on the right. On a phone the chart comes second. */
function Opening({ place }: { place: PlacePage }) {
  const [shown, setShown] = React.useState<Record<LayerKey, boolean>>({ ships: true, attacks: true, aircraft: true, jamming: true, airspace: true });
  const [replaying, setReplaying] = React.useState(false);
  const [aircraft, setAircraft] = React.useState<MilitaryAircraft | null>(null);
  const [attack, setAttack] = React.useState<ShipAttack | null>(null);
  const [hull, setHull] = React.useState<SeenHull | null>(null);
  // One failed water leaves the others on the map; the section below says which was not read.
  const { waters, loaded } = useSeenShips(place.ship_areas);
  const looked = waters.filter((w) => w.passes.length > 0);
  const hulls = looked.flatMap(shipsSeen);
  const past = useSWR<PlaceReplay>(replaying ? `/places/${place.key}/replay?days=14` : null, fetcher, { revalidateOnFocus: false });
  const frames = past.data?.frames ?? [];
  const replay = useReplay(frames.length, 14_000);
  const frame = frames[replay.index ?? frames.length - 1];
  const layers: [LayerKey, string, string][] = [
    ['ships', 'Ships by satellite', !place.ship_areas.length ? 'not surveyed' : !loaded ? '…' : looked.length ? String(hulls.length) : 'not read'],
    ['attacks', 'Attacks on ships, 30 days', place.attacks ? (place.attacks.read ? String(place.attacks.items.filter((a) => a.attack).length) : 'not read') : 'no source'],
    ['aircraft', 'Military aircraft', countWords(place.aircraft)],
    ['jamming', 'GPS jamming', countWords(place.jamming)],
    ['airspace', 'Airspace warnings', countWords(place.airspace)],
  ];
  return (
    <section aria-label={replaying ? 'Where ships were' : 'The map now'} className="lg:grid lg:grid-cols-[minmax(0,34fr)_minmax(0,66fr)]">
      <div className="flex flex-col gap-5 px-[clamp(16px,5vw,80px)] pb-6 pt-7 lg:pr-9">
        <h1 className="text-head font-bold text-ink">{place.name}</h1>
        <VerdictLine place={place} />
        <div className="mt-auto flex flex-wrap gap-2 pt-2" role="group" aria-label="Map layers">
          {!replaying &&
            layers.map(([key, label, n]) => (
              <Button key={key} variant="secondary" pressed={shown[key]} onClick={() => setShown((s) => ({ ...s, [key]: !s[key] }))} className="min-h-11">
                {label}: {n}
              </Button>
            ))}
          <Button variant="link" className="prose-link min-h-11 text-sm" onClick={() => setReplaying((v) => !v)}>
            {replaying ? 'Back to the map now' : 'Replay two weeks of ships'}
          </Button>
          <StartCaseButton
            subject={place.name}
            kind="place"
            defaultTitle={`${place.name} shipping and disruption review`}
            defaultDescription={place.headline}
            linkedEntities={[place.key]}
            tags={['place', place.key]}
          />
        </div>
      </div>
      <div className="flex min-w-0 flex-col">
        <PlaceMap
          place={place}
          shown={shown}
          replayShips={replaying ? (frame?.ships ?? []) : null}
          hulls={hulls}
          onHull={(h) => {
            setAttack(null);
            setAircraft(null);
            setHull(h);
          }}
          onAircraft={(a) => {
            setAttack(null);
            setHull(null);
            setAircraft(a);
          }}
          onAttack={(a) => {
            setAircraft(null);
            setHull(null);
            setAttack(a);
          }}
        />
        <div className="min-h-14 border-b border-line px-[clamp(16px,2vw,28px)] py-3 text-sm text-ink-dim">
          {!replaying ? (
            <Picked aircraft={aircraft} attack={attack} hull={hull} />
          ) : failedWithout(past.error, past.data) ? (
            <PanelError inline what="the stored ship positions" onRetry={() => void past.mutate()} />
          ) : !past.data ? (
            <LoadingLines lines={2} label="Loading stored ship positions" />
          ) : (
            <div className="space-y-2">
              {frame ? (
                <>
                  <p>
                    <ClockTime value={frame.at} withDate seconds={false} withZone />: {frame.ships.length} ships, {frame.ships.filter((s) => s[2]).length} of them known
                    tankers (magenta).
                  </p>
                  <TimeScrubber replay={replay} count={frames.length} label="Time of the replay" valueText={frame.at} resetLabel="Last frame" />
                </>
              ) : (
                <p>{past.data.read ? 'The feed heard no ship here in these two weeks. Ships were there; no receiver was near.' : 'Not read: no ship positions are stored.'}</p>
              )}
              <p>
                {past.data.note}
                {past.data.end && ` The last stored position is from ${past.data.end.slice(0, 10)}.`}
                {past.data.cut && ' There were too many ships to load, so the last frames are incomplete.'}
              </p>
            </div>
          )}
        </div>
      </div>
    </section>
  );
}

/** How much of the traffic is left, then every count beside the others: solid when counted recently, dashed when too old to use. */
function LeftSection({ place }: { place: PlacePage }) {
  const best = decidingCount(place);
  const most = Math.max(1, ...place.counts.map((c) => c.per_day ?? 0));
  const recent = place.counts.find((c) => c.recent_ratio !== null);
  return (
    <section aria-label="Ships left" className="gutter flex flex-wrap gap-x-[72px] gap-y-12 py-14">
      <div className="min-w-0 flex-[999_1_560px]">
        {best?.ratio != null ? (
          <>
            <h2 className="title-2 max-w-[15em]">
              {best.ratio >= 1 ? 'As many ships cross now as in a normal year' : `For every 100 ships in a normal year, about ${Math.round(best.ratio * 100)} cross now`}
            </h2>
            <div className="mt-7">
              <ShipsLeft left={Math.round(best.ratio * 100)} />
            </div>
            <p className="mt-3.5 text-sm text-ink-dim">
              {best.label}, {best.newest && `week to ${best.newest}`}. Normal is {place.normal_label}.
              {recent && place.recent_label && ` Against ${place.recent_label}, traffic is at ${Math.round((recent.recent_ratio ?? 0) * 100)}%.`}
            </p>
          </>
        ) : (
          <>
            <h2 className="title-2 max-w-[15em]">Nobody has counted the ships here lately</h2>
            <div className="unsurveyed mt-7 h-28 border border-line" />
          </>
        )}
      </div>
      <div className="min-w-0 flex-[1_1_360px]">
        <h2 className="title-3">Ships a day, by who counted</h2>
        <div className="mt-6 grid gap-5">
          {place.counts.map((c) => (
            <div key={c.source}>
              <div className="flex items-baseline justify-between gap-3">
                <span className="font-bold">{c.label}</span>
                <span className="text-lead font-bold tabular-nums">{c.fresh ? shipsADay(c.per_day) : 'not read'}</span>
              </div>
              <div
                className={`mt-1.5 h-4 ${c.fresh ? 'bg-accent' : 'unsurveyed border border-line-strong'}`}
                style={{ width: c.fresh ? `${Math.max(1, ((c.per_day ?? 0) / most) * 100)}%` : '100%' }}
              />
              <p className="mt-1 text-sm text-ink-dim">
                {c.fresh && c.ratio !== null ? `${Math.round(c.ratio * 100)}% of normal (${shipsADay(c.normal_per_day)})` : c.newest ? `Last count ${c.newest}, too old to use` : 'No count stored'}
              </p>
            </div>
          ))}
        </div>
        <p className="mt-5 text-ink-dim">Every count misses ships that switch off their signal. None of them invents ships, so the highest one decides.</p>
      </div>
    </section>
  );
}

function CargoMixStrip({ mix }: { mix: NonNullable<PlacePage['cargo_mix']> }) {
  const classes = [
    { label: 'Tankers', value: mix.tanker_per_day, tone: 'bg-accent' },
    { label: 'Containers', value: mix.container_per_day, tone: 'bg-positive' },
    { label: 'Dry bulk', value: mix.dry_bulk_per_day, tone: 'bg-caution' },
    { label: 'General cargo', value: mix.general_cargo_per_day, tone: 'bg-ink-dim' },
    { label: 'Ro-Ro', value: mix.roro_per_day, tone: 'bg-ink-mute' },
  ].filter((c) => c.value > 0);
  const total = classes.reduce((s, c) => s + c.value, 0);
  if (total <= 0 && mix.revisions.length === 0) return null;
  return (
    <div className="space-y-3 border-t border-line pt-6" aria-label="Vessel cargo mix and IMF revisions">
      <div className="flex flex-wrap items-baseline justify-between gap-2">
        <h3 className="title-3 text-ink">Vessel mix &amp; IMF PortWatch revisions</h3>
        {mix.latest_date && (
          <span className="font-mono text-micro text-ink-mute">
            {mix.days_averaged}-day avg to {mix.latest_date}
          </span>
        )}
      </div>
      {total > 0 && (
        <div className="space-y-2">
          <div className="flex h-3 w-full overflow-hidden rounded-full bg-inset" aria-hidden="true">
            {classes.map((c) => (
              <span
                key={c.label}
                className={c.tone}
                style={{ width: `${(c.value / total) * 100}%` }}
                title={`${c.label}: ${c.value.toFixed(1)}/day`}
              />
            ))}
          </div>
          <div className="flex flex-wrap gap-x-5 gap-y-1 text-micro text-ink-dim">
            {classes.map((c) => (
              <span key={c.label} className="inline-flex items-center gap-1.5 font-mono tabular-nums">
                <span className={`h-2 w-2 rounded-full ${c.tone}`} aria-hidden="true" />
                {c.label}: <span className="font-semibold text-ink">{c.value.toFixed(1)}/d</span>
              </span>
            ))}
            {mix.import_tons_per_day != null && (
              <span className="font-mono tabular-nums text-ink-mute">
                Imports {formatNumber(mix.import_tons_per_day, { decimals: 0 })} t/d
              </span>
            )}
            {mix.export_tons_per_day != null && (
              <span className="font-mono tabular-nums text-ink-mute">
                Exports {formatNumber(mix.export_tons_per_day, { decimals: 0 })} t/d
              </span>
            )}
          </div>
        </div>
      )}
      {mix.revisions.length > 0 && (
        <div className="space-y-1 text-micro">
          <div className="font-semibold text-caution">Historical counts revised by IMF PortWatch</div>
          <ul className="flex flex-wrap gap-2 font-mono tabular-nums">
            {mix.revisions.map((rev, idx) => (
              <li key={`${rev.obs_date}-${idx}`} className="rounded border border-caution/40 bg-caution/10 px-2 py-0.5 text-ink">
                {rev.obs_date}: {rev.initial_total}{' '}-&gt;{' '}{rev.latest_total} ({rev.delta > 0 ? '+' : ''}{rev.delta})
              </li>
            ))}
          </ul>
        </div>
      )}
    </div>
  );
}

function TrafficSection({
  place,
  activeDay,
  onActiveDay,
}: {
  place: PlacePage;
  activeDay: string | null;
  onActiveDay: (day: string | null) => void;
}) {
  const events = CRISES[place.key] ?? [];
  const normal = place.counts.find((c) => c.source === 'portwatch')?.normal_per_day ?? null;
  const weeks = (source: 'portwatch' | 'tracker') => (place.history[source] ?? []).map((w) => ({ day: w.week_ending, value: w.per_day }));
  const first = weeks('portwatch')[0]?.day ?? '2025-01-01';
  const oil = place.prices?.oil ?? [];
  return (
    <section aria-label="Ships passing" className="gutter space-y-8 border-t border-line py-14">
      <h2 className="title-2">{place.prices ? 'Ships, oil and gasoline on one time line' : 'Ships passing, week by week'}</h2>
      <TimeChart
        title={`Ships a day through ${place.name}`}
        unit="weekly average"
        from={first}
        events={events}
        level={normal ? { value: normal, label: `normal: ${shipsADay(normal)}` } : null}
        lines={[
          { name: 'IMF PortWatch', points: weeks('portwatch'), main: true },
          { name: 'Hormuz tracker', points: weeks('tracker') },
        ]}
        format={(n) => (n >= 10 || n === 0 ? n.toFixed(0) : n.toFixed(1))}
        activeDay={activeDay}
        onActiveDay={onActiveDay}
      />
      {place.cargo_mix && <CargoMixStrip mix={place.cargo_mix} />}
      {place.prices && (
        <>
          <TimeChart
            title="US gasoline price"
            unit="dollars a gallon, regular"
            from={first}
            events={events}
            lines={[{ name: 'average', points: place.prices.gasoline, main: true }]}
            format={(n) => `$${n.toFixed(2)}`}
            activeDay={activeDay}
            onActiveDay={onActiveDay}
          />
          <TimeChart
            title="Brent oil"
            unit="dollars a barrel"
            from={first}
            events={events}
            lines={[{ name: 'close', points: oil, main: true }]}
            format={(n) => `$${n.toFixed(0)}`}
            activeDay={activeDay}
            onActiveDay={onActiveDay}
          />
        </>
      )}
      <p className="max-w-[60em] text-sm text-ink-dim">
        {place.prices && 'The charts show what moved together, not what caused what. Hover or use arrow keys on any chart to align the date across all charts. '}
        Sources: IMF PortWatch
        {place.history.tracker && ', hormuz.data-tracking.net (CC BY 4.0)'}
        {place.prices && ', US Energy Information Administration'}.
      </p>
    </section>
  );
}

function Plant({
  plant,
  activeDay,
  onActiveDay,
}: {
  plant: PlantHeat;
  activeDay: string | null;
  onActiveDay: (day: string | null) => void;
}) {
  const lit = (day: string) => plant.days.find((d) => d.day === day)?.lit;
  const latestPass = plant.days[plant.days.length - 1];
  const steadySlots = Math.max(1, plant.steady ?? 1);
  const latestLit = latestPass?.lit ?? 0;
  const utilPct = Math.min(100, Math.round((latestLit / steadySlots) * 100));
  const beforePct = Math.min(100, Math.round((plant.before / steadySlots) * 100));
  const pictures = plant.reference_pictures.map((p, i) => ({ ...p, when: i === 0 ? 'Before the war' : 'The first weeks', src: `/places/plants/${plant.key}-${p.day.replace(/-/g, '')}.webp` }));
  if (plant.picture_day)
    pictures.push({ day: plant.picture_day, lit: lit(plant.picture_day) ?? 0, when: 'Newest clear pass', src: `${getBaseUrl()}/places/plants/${plant.key}/picture?day=${plant.picture_day}` });
  return (
    <div className="space-y-6">
      <div className="space-y-2">
        <h3 className="title-3">{plant.name}</h3>
        <p className="max-w-[44em]">
          {plantWords(plant)} {plant.what}
        </p>
        {latestPass && (
          <div className="max-w-lg space-y-1.5 pt-1" aria-label={`Thermal utilization at ${plant.name}`}>
            <div className="flex flex-wrap items-baseline justify-between gap-2 font-mono text-micro tabular-nums">
              <span>
                Thermal utilization: <strong className="text-heat">{latestLit} / {steadySlots}</strong> steady flare spots ({utilPct}%)
              </span>
              <span className="text-band-dim">
                Pre-war avg {plant.before.toFixed(1)} ({beforePct}%)
                {plant.latest_scene ? ` · ${plant.latest_scene}` : ''}
              </span>
            </div>
            <div className="relative h-2.5 w-full overflow-hidden rounded-full bg-band-dim/25" aria-hidden="true">
              <div className="h-full rounded-full bg-heat" style={{ width: `${Math.max(2, utilPct)}%` }} />
              <div
                className="absolute inset-y-0 w-0.5 bg-band-ink"
                style={{ left: `${beforePct}%` }}
                title={`Pre-war baseline: ${plant.before.toFixed(1)} of ${steadySlots}`}
              />
            </div>
          </div>
        )}
      </div>
      <div className={`grid gap-5 sm:grid-cols-2 ${pictures.length > 2 ? 'lg:grid-cols-3' : ''}`}>
        {pictures.map((p) => (
          <figure key={`${p.when}-${p.day}`}>
            {/* eslint-disable-next-line @next/next/no-img-element -- stored pictures, already at the size shown */}
            <img src={p.src} alt={`${plant.name} from space on ${p.day}, ${p.lit} flare spots marked`} loading="lazy" className="w-full" />
            <figcaption className="flex items-baseline gap-3.5 pt-3">
              <span className="title-2 text-heat">{p.lit}</span>
              <span className="leading-snug">
                burning
                <br />
                <span className="text-band-dim">
                  {p.when}, {p.day}
                </span>
              </span>
            </figcaption>
          </figure>
        ))}
      </div>
      {plant.days.length >= 2 && (
        <div className="bg-page p-4 text-ink">
          <TimeChart
            title={`Flare spots burning at ${plant.name}`}
            unit="each clear pass"
            from={plant.days[0]?.day ?? '2026-01-01'}
            events={CRISES.hormuz}
            level={{ value: plant.before, label: `before the war: ${Math.round(plant.before)}` }}
            lines={[{ name: 'burning', points: plant.days.map((d) => ({ day: d.day, value: d.lit })), main: true }]}
            format={(n) => n.toFixed(0)}
            activeDay={activeDay}
            onActiveDay={onActiveDay}
          />
        </div>
      )}
    </div>
  );
}

function PlantSection({
  place,
  activeDay,
  onActiveDay,
}: {
  place: PlacePage;
  activeDay: string | null;
  onActiveDay: (day: string | null) => void;
}) {
  if (!place.plants) return null;
  return (
    <section aria-label="Gas plants, seen from space" className="on-band gutter space-y-12 bg-black py-14">
      <h2 className="title-2">The gas plants, seen from space</h2>
      {!place.plants.read && <p>Newer passes are not read at the moment. What follows ends at the last one read.</p>}
      {place.plants.items.map((p) => (
        <Plant key={p.key} plant={p} activeDay={activeDay} onActiveDay={onActiveDay} />
      ))}
      <p className="max-w-[60em] text-sm text-band-dim">
        Infrared pictures: flames show orange, and a white frame marks each one counted. This is a sign of activity, not of output. A plant flares more when it stops
        suddenly, and one flare can serve several units. {place.plants.credit}.
      </p>
    </section>
  );
}

function AttacksSection({ place }: { place: PlacePage }) {
  if (!place.attacks) return null;
  const attacks = place.attacks.items.filter((a) => a.attack);
  return (
    <Section title="Attacks on ships, last 30 days">
      {attacks.length === 0 ? (
        <p className="text-ink-dim">{emptyWords(place.attacks, 'None reported.')}</p>
      ) : (
        <ul className="ruled">
          {attacks.slice(0, 12).map((a) => (
            <li key={a.incident_id} className="space-y-1 py-3">
              <p>
                <span className="font-semibold">{a.kind}</span> on {shipWords(a.vessel_type)}, {a.place}
                {attackOutcome(a) && <span className="text-negative">: {attackOutcome(a)}</span>}
                <span className="ml-2 text-sm text-ink-dim">
                  <ClockTime value={a.occurred_at} withDate seconds={false} />
                </span>
              </p>
              <Disclosure label="the report">
                <p className="text-sm text-ink-dim">{a.report}</p>
              </Disclosure>
            </li>
          ))}
        </ul>
      )}
      {attacks.length > 12 && <p className="text-sm text-ink-dim">The 12 newest of {attacks.length}. All are on the map.</p>}
      <p className="text-sm text-ink-dim">{place.attacks.credit}</p>
    </Section>
  );
}

function SeaSection({ place }: { place: PlacePage }) {
  const { items, note, credit } = place.sea_warnings;
  return (
    <Section title="Official warnings to ships">
      {items.length === 0 ? (
        <p className="text-ink-dim">{emptyWords(place.sea_warnings, 'No current warning about danger here.')}</p>
      ) : (
        <ul className="ruled">
          {items.slice(0, 10).map((w) => (
            <li key={w.warning_id} className="py-2.5">
              <Disclosure label={`${w.warning_id}${w.issued ? `, issued ${w.issued}` : ''}`}>
                <p className="whitespace-pre-line text-sm text-ink-dim">{w.text}</p>
              </Disclosure>
            </li>
          ))}
        </ul>
      )}
      <p className="text-sm text-ink-dim">
        {items.length > 10 && `The first 10 of ${items.length}. `}
        {note && `${note} `}
        {credit}
      </p>
    </Section>
  );
}

function AirspaceSection({ place }: { place: PlacePage }) {
  return (
    <Section title="The sky above">
      {place.airspace.items.length === 0 ? (
        <p className="text-ink-dim">{emptyWords(place.airspace, 'No active warning to airlines covers this area.')}</p>
      ) : (
        <ul className="ruled">
          {place.airspace.items.map((w) => (
            <li key={w.title} className="py-2.5">
              {w.link?.startsWith('https://') ? (
                <a href={w.link} target="_blank" rel="noreferrer" className="prose-link">
                  {w.title}
                </a>
              ) : (
                <span>{w.title}</span>
              )}
              {w.valid_until && <span className="text-sm text-ink-dim"> until {w.valid_until}</span>}
            </li>
          ))}
        </ul>
      )}
      <p className="text-sm text-ink-dim">
        {place.airspace.credit}. Advice to airlines about where not to fly. Aircraft on the map: {place.aircraft.credit}. Jamming: {place.jamming.credit}.
      </p>
    </Section>
  );
}

function BlackoutSection({ place }: { place: PlacePage }) {
  const outages = place.blackouts;
  return (
    <Section title="Internet blackouts">
      {outages.items.length === 0 ? (
        <p className="text-ink-dim">{emptyWords(outages, `None in the last 24 hours in ${Object.values(place.countries).join(', ')}.`)}</p>
      ) : (
        <ul className="ruled">
          {outages.items.map((b) => (
            <li key={b.country_code} className="py-2.5">
              {b.country}: {b.drop_pct !== null ? `down ${Math.round(b.drop_pct)}%` : b.level}
              <span className="ml-2 text-sm text-ink-dim">
                since <ClockTime value={b.since} withDate seconds={false} />
              </span>
            </li>
          ))}
        </ul>
      )}
      <p className="text-sm text-ink-dim">
        {outages.credit}. {outages.note}
      </p>
    </Section>
  );
}

export default function PlaceView({ placeKey }: { placeKey: string }) {
  const url = `/places/${placeKey}`;
  const { data: place, error, mutate } = useSWR<PlacePage>(url, fetcher, { refreshInterval: POLL.rare });
  const [activeDay, setActiveDay] = React.useState<string | null>(null);
  React.useEffect(() => {
    setActiveDay(null);
  }, [placeKey]);
  if (!place) {
    return (
      <div className="gutter space-y-6 py-10">
        <h1 className="title-2 text-ink">{failedWithout(error, place) ? 'This place could not be read' : 'Reading this place'}</h1>
        {failedWithout(error, place) ? <PanelError what="this place" onRetry={() => void mutate()} /> : <LoadingLines lines={8} label="Loading this place" />}
      </div>
    );
  }
  return (
    <div className="text-ink">
      <Opening key={place.key} place={place} />
      <LeftSection place={place} />
      <TrafficSection place={place} activeDay={activeDay} onActiveDay={setActiveDay} />
      <PlantSection place={place} activeDay={activeDay} onActiveDay={setActiveDay} />
      <div className="gutter py-14">
        <ShipsSection areas={place.ship_areas} />
      </div>
      <div className="gutter grid gap-x-16 gap-y-12 border-t border-line py-14 lg:grid-cols-2">
        <AttacksSection place={place} />
        <SeaSection place={place} />
        <AirspaceSection place={place} />
        <BlackoutSection place={place} />
      </div>
      <Unsurveyed
        title="Not surveyed"
        items={placeUnseen(place)}
        note={
          <>
            <p>{place.why} Satellites pass every few days, in daylight, and see nothing through cloud. A ship with no name is one we could not identify, which does not mean it is hiding.</p>
            <Updated source={url} pollMs={POLL.rare} />
          </>
        }
      />
    </div>
  );
}
