'use client';

/**
 * Reads the catalog from /methodology, its one source. This page used to hold its
 * own copy, which went on publishing claims the endpoint had already corrected
 * and tests/test_published_methodology_matches_code.py pins: a 5-year backtest
 * that never ran, a 15% position cap enforced at 10%.
 */

import { KellyExample } from '@/components/KellyExample';
import { Fold } from '@/components/ui/Fold';
import Link from 'next/link';
import React, { useState } from 'react';
import useSWR from 'swr';
import { PageHeader } from '@/components/ui/PageHeader';
import { EmptyState } from '@/components/ui/EmptyState';
import { IconAlert, IconShield } from '@/components/ui/icons';
import { fetcher } from '@/lib/api';

interface Parameter {
  name: string;
  description: string;
  default_value: string;
  is_learned: boolean;
  calibration_method: string;
}

interface MethodSummary {
  id: string;
  name: string;
  category: string;
}

interface SignalMethodology extends MethodSummary {
  /** What it does, for someone who has never met the maths. */
  plain: string;
  epistemic_tier: string;
  description: string;
  formula_plain: string;
  assumptions: string[];
  parameters: Parameter[];
  validation_gate: string;
  falsifiability_condition: string;
}

const STATIC_CONTENT = { revalidateOnFocus: false, revalidateIfStale: false };

function MethodDetail({ current }: { current: SignalMethodology }) {
  const noGate = current.validation_gate.startsWith('None');
  return (
    <>
      <div className="flex flex-wrap items-center justify-between gap-3 border-b border-line pb-4">
        <div>
          <span className="px-2 py-0.5 text-micro font-semibold rounded bg-accent-dim text-accent border border-line-accent">
            {current.epistemic_tier}
          </span>
          <h2 className="text-xl font-bold text-ink mt-1.5">{current.name}</h2>
          <p className="text-xs text-ink-dim mt-1">{current.description}</p>
        </div>
      </div>

      {/* Plain words first: most readers stop here, and should be able to. */}
      <div className="border-l-4 border-ink pl-4">
        <div className="text-sm font-semibold">
          In plain words
        </div>
        <p className="mt-1 text-head leading-snug text-ink">{current.plain}</p>
      </div>

      {/* The formula is one tap away: most readers do not need it. */}
      <Fold label="The formula (for specialists)">
        <div className="border-t border-line py-3 text-sm text-positive overflow-x-auto">
          {current.formula_plain}
        </div>
      </Fold>

      {/* Theoretical Assumptions */}
      <div className="flex flex-col gap-2">
        <h3 className="text-head font-bold leading-tight text-ink">
          What it assumes
        </h3>
        <ul className="list-disc list-inside text-xs text-ink-dim space-y-1 py-3 border-t border-line/60">
          {current.assumptions.map((assump, i) => (
            <li key={i}>{assump}</li>
          ))}
        </ul>
      </div>

      {/* Parameter Calibration Grid */}
      <div className="flex flex-col gap-2">
        <h3 className="text-head font-bold leading-tight text-ink">
          Its settings, and how each was chosen
        </h3>
        <div className="overflow-x-auto">
          <table className="w-full border-collapse text-left text-sm">
            <thead>
              <tr className="border-b-2 border-ink text-ink-dim">
                <th className="p-2.5">Setting</th>
                <th className="p-2.5">Value</th>
                <th className="p-2.5">How it was chosen</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-line">
              {current.parameters.map((p) => (
                <tr key={p.name} className="hover:bg-overlay/30">
                  <td className="p-2.5">
                    <span className="font-semibold text-ink">{p.name}</span>
                    <span className="mt-0.5 block text-ink-mute">{p.description}</span>
                  </td>
                  <td className="p-2.5 font-mono text-positive">
                    {p.default_value}
                    {p.is_learned && (
                      <span className="mt-0.5 block font-sans text-ink-mute">Learned from data</span>
                    )}
                  </td>
                  <td className="p-2.5 text-ink-dim">{p.calibration_method}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>

      {/* Validation Gate & Falsifiability */}
      <div className="grid grid-cols-1 md:grid-cols-2 gap-4 pt-2">
        <div
          className={`border-t-2 pt-3 ${noGate ? 'border-caution' : 'border-positive'}`}
        >
          <span
            className={`text-xs font-bold flex items-center gap-1 ${noGate ? 'text-caution' : 'text-positive'}`}
          >
            <span>
              <IconShield className="inline-block shrink-0" />
            </span>
            <span>What it must pass before we use it</span>
          </span>
          <p className={"mt-1 text-sm text-ink"}>
            {current.validation_gate}
          </p>
        </div>
        <div className="border-t-2 border-negative pt-3">
          <span className="text-xs font-bold text-negative flex items-center gap-1">
            <span>
              <IconAlert className="inline-block shrink-0" />
            </span>
            <span>What would tell us it has stopped working</span>
          </span>
          <p className="mt-1 text-sm text-ink">{current.falsifiability_condition}</p>
        </div>
      </div>
    </>
  );
}

export default function MethodologyPage() {
  const [pickedId, setPickedId] = useState<string | null>(null);
  const { data: methods, error: listError } = useSWR<MethodSummary[]>(
    '/methodology',
    fetcher,
    STATIC_CONTENT,
  );
  const selectedId = pickedId ?? methods?.[0]?.id ?? null;
  const { data: current, error: detailError } = useSWR<SignalMethodology>(
    selectedId ? `/methodology/${selectedId}` : null,
    fetcher,
    STATIC_CONTENT,
  );
  const failed = Boolean(listError || detailError);

  return (
    <div className="flex flex-col gap-8 text-ink">
      {/* Header */}
      <PageHeader
        title="How it works"
        description="Five of the methods behind the platform: each formula, what it assumes, how its settings were chosen, and what result would prove it wrong. Results from the nightly stock model are under Performance."
        related={[
          { href: '/performance?view=research', label: 'Backtests and what drives signals' },
          { href: '/calls?view=signals', label: 'Stock signals' },
        ]}
      />
      <section aria-label="The stock model in plain words" className="space-y-2 bg-land px-6 py-6">
        <h2 className="title-3 text-ink">Start here: the stock model</h2>
        <ol className="max-w-3xl list-decimal space-y-1.5 pl-5 text-sm text-ink-dim">
          <li>Every night it ranks about 1,000 heavily traded stocks by how each is expected to do against the market over the coming weeks.</li>
          <li>The paper account buys from the stocks ranked in the 90th to 99th percentile and bets against the bottom tenth, in equal amounts, rebuilt every month.</li>
          <li>No index fund is traded, and no real money.</li>
        </ol>
        <p role="note" className="max-w-3xl text-xs text-ink-dim">
          The best estimate from past data is a Sharpe near 0.4. That is not a result and not proof of skill, and the live paper record is still far too short to judge.
        </p>
        <Link href="/performance" className="inline-block text-sm text-accent hover:underline">
          How it has done so far
        </Link>
      </section>

      <h2 className="title-3 text-ink">The other methods</h2>
      {current?.id === 'half_kelly_position_sizing' && <KellyExample />}

      {/* Main Layout */}
      <div className="grid grid-cols-1 md:grid-cols-4 gap-6">
        {/* Sidebar Selector */}
        <div className="flex flex-col gap-2">
          <span className="text-xs font-bold text-ink-dim px-1">
            The methods
          </span>
          {(methods ?? []).map((m) => {
            const isSelected = m.id === selectedId;
            return (
              <button
                key={m.id}
                onClick={() => setPickedId(m.id)}
                className={`flex flex-col items-start border-b border-line px-3 py-3 text-left ${isSelected ? 'bg-sea' : 'hover:bg-overlay'}`}
              >
                <span className="text-xs font-bold text-ink">{m.name}</span>
                <span className="text-micro text-ink-dim mt-0.5">{m.category}</span>
              </button>
            );
          })}
        </div>

        {/* Detailed Methodology View */}
        <div className="md:col-span-3 flex flex-col gap-5 border-t border-line py-6">
          {failed ? (
            <EmptyState
              kind="error"
              title="Could not load this method"
              detail="The page shows only what the server publishes, so nothing older is shown in its place."
            />
          ) : current ? (
            <MethodDetail current={current} />
          ) : (
            <EmptyState kind="loading" title="Loading method" />
          )}
        </div>
      </div>
    </div>
  );
}
