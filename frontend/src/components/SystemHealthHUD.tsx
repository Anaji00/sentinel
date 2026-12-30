'use client';

import React, { useEffect, useState } from 'react';
import { Button } from './ui/Button';
import useSWR from 'swr';
import { ABSENT, formatNumber } from '../lib/format';
import { apiClient, fetcher } from '../lib/api';
import { DataGrid } from './ui/DataGrid';
import { Disclosure } from './ui/Disclosure';
import { IconAlert, IconCheck, IconClose, IconRadar, IconStore } from './ui/icons';
import { useDialog } from './ui/useDialog';
import { POLL } from './ui/DataProvider';

/** The shape /api/v1/health/ actually returns.
 *
 * This interface previously declared five fields the endpoint published none
 * of -- it serves `system_status`, this read `status` -- and because
 * useSWR<T> asserts over parsed JSON rather than checking it, the mismatch
 * compiled cleanly and rendered three red DISCONNECTED tiles against three
 * healthy datastores, with a header stuck on "CONNECTING...". The endpoint now
 * publishes the connection states and the running configuration; `system_status`
 * is read here under its real name, with `status` kept as the alias the
 * endpoint also sets.
 */
interface SystemHealthResponse {
  system_status?: string;
  status: string;
  redis_connected: boolean;
  timescale_connected: boolean;
  neo4j_connected: boolean;
  active_configuration: {
    maritime_dark_thresholds?: number;
    tracked_financial_instruments?: number;
  };
}

interface MetricsSummary {
  counters?: Record<string, number>;
  gauges?: Record<string, number>;
  latencies?: Record<string, { count?: number; avg_ms?: number; p50_ms?: number; p95_ms?: number; max_ms?: number }>;
  circuit_breakers?: Record<string, { state?: string; failures?: number; failure_count?: number }>;
  [key: string]: unknown;
}

function MetricsPanel({ metrics }: { metrics: MetricsSummary }) {
  const breakers = Object.entries(metrics.circuit_breakers ?? {});
  const latencies = Object.entries(metrics.latencies ?? {}).slice(0, 4);
  const counters = [
    ...Object.entries(metrics.counters ?? {}),
    ...Object.entries(metrics.gauges ?? {}),
  ]
    .filter(([, v]) => typeof v === 'number' && Number.isFinite(v))
    .sort((a, b) => Math.abs(b[1]) - Math.abs(a[1]))
    .slice(0, 6);
  const hasStructured = breakers.length > 0 || latencies.length > 0 || counters.length > 0;
  return (
    <div className="space-y-2.5 text-micro">
      {breakers.length > 0 && (
        <div className="space-y-1">
          <div className="text-ink-mute">Circuit breakers</div>
          <div className="flex flex-wrap gap-1.5">
            {breakers.map(([name, info]) => {
              const state = String(info?.state ?? 'unknown').toLowerCase();
              const tone =
                state === 'closed'
                  ? 'border-positive/30 text-positive'
                  : state === 'half_open' || state === 'half-open'
                    ? 'border-caution/30 text-caution'
                    : 'border-negative/30 text-negative';
              const fails = info?.failures ?? info?.failure_count;
              return (
                <span key={name} className={`rounded border bg-inset px-2 py-0.5 font-mono ${tone}`}>
                  {name.replace(/_/g, ' ')}: {state}
                  {typeof fails === 'number' && fails > 0 ? ` (${fails} err)` : ''}
                </span>
              );
            })}
          </div>
        </div>
      )}
      {latencies.length > 0 && (
        <div className="space-y-1">
          <div className="text-ink-mute">Latency summary</div>
          <ul className="space-y-0.5">
            {latencies.map(([name, stat]) => (
              <li key={name} className="flex items-baseline justify-between gap-2">
                <span className="truncate text-ink-dim">{name.replace(/_/g, ' ')}</span>
                <span className="shrink-0 font-mono tabular-nums text-ink">
                  {stat.p95_ms != null
                    ? `p95 ${formatNumber(stat.p95_ms, { decimals: 0 })} ms`
                    : stat.avg_ms != null
                      ? `avg ${formatNumber(stat.avg_ms, { decimals: 0 })} ms`
                      : ABSENT}
                </span>
              </li>
            ))}
          </ul>
        </div>
      )}
      {counters.length > 0 && (
        <div className="space-y-1">
          <div className="text-ink-mute">Key counters</div>
          <dl className="grid grid-cols-1 gap-x-3 gap-y-0.5 sm:grid-cols-2">
            {counters.map(([name, value]) => (
              <div key={name} className="flex items-baseline justify-between gap-2">
                <dt className="truncate text-ink-dim">{name.replace(/[._]+/g, ' ')}</dt>
                <dd className="shrink-0 font-mono tabular-nums text-ink">{formatNumber(value, { decimals: 0 })}</dd>
              </div>
            ))}
          </dl>
        </div>
      )}
      {!hasStructured && <p className="text-ink-mute">No active counters or circuit breakers reported yet.</p>}
      <Disclosure label="recorded fields">
        <div className="max-h-36 overflow-y-auto">
          <DataGrid data={metrics} emptyLabel="No metrics reported" />
        </div>
      </Disclosure>
    </div>
  );
}

/** One datastore, and whether it is answering. */
interface StoreProps {
  name: string;
  connected: boolean | undefined;
}

function Store({ name, connected }: StoreProps) {
  // Three states, not two. `undefined` is "the health probe has not answered",
  // which is not the same as "this store is down" -- and rendering it red was
  // how this component previously reported three healthy datastores as failed.
  const unknown = connected === undefined;
  return (
    <div
      className={`flex flex-col items-center gap-1 rounded-lg border p-3 ${
        unknown
          ? 'border-line text-ink-mute'
          : connected
            ? 'border-positive/40 text-positive'
            : 'border-negative/40 text-negative'
      }`}
    >
      <IconStore size={16} />
      <span className="text-micro font-semibold text-ink">{name}</span>
      <span className="text-micro">{unknown ? ABSENT : connected ? 'Connected' : 'Down'}</span>
    </div>
  );
}

export default function SystemHealthHUD() {
  const [isOpen, setIsOpen] = useState(false);

  // Escape, focus trap, focus restore, backdrop dismiss. This overlay had
  // none of them: a keyboard user could tab out of it into the page behind,
  // which is still focusable and now invisible under the backdrop.
  const dialog = useDialog(isOpen, () => setIsOpen(false), 'Platform health');

  // No trailing slash, despite the gateway wanting one.
  //
  // The gateway answers `/api/v1/health/` and 307s `/api/v1/health`. Reaching
  // for the slash here looks right and is wrong: Next normalises trailing
  // slashes on the proxy route, so `/api/proxy/api/v1/health/` 308s to the
  // slashless form in the *browser* before anything is forwarded -- a client
  // round trip, on a refresh timer. Without it the proxy's own server-side
  // fetch follows the gateway's 307 internally and the browser sees one 200.
  //
  // Measured through the deployment: `health` -> 200, `health/` -> 308.
  // Every 15 s: this is the header's status light, on every page. At 5 s it
  // and the metrics below cost every open page 24 requests a minute.
  const { data: healthData } = useSWR<SystemHealthResponse>('/health', fetcher, {
    refreshInterval: POLL.standard,
  });

  // The telemetry table is only inside the dialog, so it is only fetched there.
  const { data: metricsData } = useSWR<MetricsSummary>(isOpen ? '/health/metrics/json' : null, fetcher, {
    refreshInterval: POLL.live,
  });

  // Operator readings, moved here from the header, where they sat on every
  // page for every user. Fetched only while the dialog is open: nobody reads
  // them otherwise, and the header probe sent a request every ten seconds.
  const { data: processes } = useSWR<{ active_agents_count: number }>(
    isOpen ? '/agents/processes' : null,
    fetcher,
    { refreshInterval: POLL.standard },
  );
  const agentCount = processes?.active_agents_count;

  // undefined: not measured yet. null: the probe failed.
  const [latency, setLatency] = useState<number | null | undefined>(undefined);
  useEffect(() => {
    if (!isOpen) return;
    let live = true;
    const measureLatency = async () => {
      const start = Date.now();
      try {
        await apiClient.get('/health');
        if (live) setLatency(Date.now() - start);
      } catch {
        // A failed probe is not a latency reading. Reporting the elapsed time of
        // a request that never completed would present an outage as a number.
        if (live) setLatency(null);
      }
    };
    void measureLatency();
    const timer = setInterval(measureLatency, 10000);
    return () => {
      live = false;
      clearInterval(timer);
    };
  }, [isOpen]);

  const systemStatus = healthData?.system_status ?? healthData?.status;
  const isHealthy =
    typeof systemStatus === 'string' &&
    ['online', 'healthy', 'operational'].includes(systemStatus.toLowerCase());

  const config = healthData?.active_configuration;
  const darkHours = config?.maritime_dark_thresholds;
  const instruments = config?.tracked_financial_instruments;

  return (
    <>
      {/* The status control in the header.
          This was the loudest element on every page: an amber pill in bold
          monospace reading "CONNECTING...", larger and brighter than
          the page title beside it. A status that is fine should be quiet --
          the whole point of a status light is that you notice it when it
          changes, and a permanently shouting one trains you not to look. */}
      <button
        onClick={() => setIsOpen(true)}
        aria-label="Platform status"
        className={`flex cursor-pointer items-center gap-2 rounded-lg border border-line px-2.5 py-1.5 text-micro transition-colors hover:border-line-strong ${
          isHealthy ? 'text-ink-dim' : 'text-caution'
        }`}
      >
        <span
          aria-hidden
          className={`h-1.5 w-1.5 rounded-full ${isHealthy ? 'bg-positive' : 'bg-caution'}`}
        />
        <span className="font-medium">{isHealthy ? 'Systems normal' : systemStatus ? 'Check status' : 'Connecting'}</span>
      </button>

      {isOpen && (
        <div
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/80 p-4"
          {...dialog.overlayProps}
        >
          <div
            className="panel w-full max-w-lg space-y-4 rounded-lg border border-line-strong bg-raised p-5 text-xs text-ink shadow-overlay"
            {...dialog.panelProps}
          >
            <div className="flex items-center justify-between border-b border-line pb-3">
              <div className="flex items-center gap-2">
                <IconRadar className="text-accent" size={16} />
                <span className="text-head font-semibold">Platform health</span>
              </div>
              <Button variant="ghost" size="icon"
                onClick={() => setIsOpen(false)}
                aria-label="Close" className="cursor-pointer"
              >
                <IconClose />
              </Button>
            </div>

            <div className="grid grid-cols-2 gap-2">
              <div className="border-t border-line py-3">
                <span className="stat-label block">Gateway response</span>
                <span
                  className={`font-mono text-head font-semibold ${latency === null ? 'text-negative' : 'text-ink'}`}
                >
                  {latency === undefined ? ABSENT : latency === null ? 'unreachable' : `${latency} ms`}
                </span>
              </div>
              <div className="border-t border-line py-3">
                <span className="stat-label block">AI analysts running</span>
                <span className="font-mono text-head font-semibold text-ink">
                  {typeof agentCount === 'number' ? agentCount : ABSENT}
                </span>
              </div>
            </div>

            <div className="space-y-2">
              <span className="stat-label">Datastores</span>
              <div className="grid grid-cols-3 gap-2">
                <Store name="Redis" connected={healthData?.redis_connected} />
                <Store name="TimescaleDB" connected={healthData?.timescale_connected} />
                <Store name="Neo4j" connected={healthData?.neo4j_connected} />
              </div>
            </div>

            {/* The units were eaten along with the emoji: a whitespace regex
                turned `' hours'` into `'hours'`, so this read "4Hours" and
                "26Assets". */}
            <div className="space-y-1.5 border-t border-line py-3">
              <span className="stat-label block">Running configuration</span>
              <div className="flex items-center justify-between text-micro">
                <span className="text-ink-dim">Maritime dark threshold</span>
                <span className="font-mono font-semibold text-ink">
                  {darkHours == null ? ABSENT : `${darkHours} hours`}
                </span>
              </div>
              <div className="flex items-center justify-between text-micro">
                <span className="text-ink-dim">Instruments tracked</span>
                <span className="font-mono font-semibold text-ink">
                  {instruments == null ? ABSENT : `${instruments} symbols`}
                </span>
              </div>
            </div>

            <div className="space-y-2.5 border-t border-line py-3">
              <span className="stat-label flex items-center gap-1.5">
                {metricsData ? <IconCheck /> : <IconAlert />}
                Service metrics
              </span>
              {!metricsData ? (
                <p className="text-micro text-ink-mute">No metrics reported</p>
              ) : (
                <MetricsPanel metrics={metricsData} />
              )}
            </div>

            <button
              onClick={() => setIsOpen(false)}
              className="w-full cursor-pointer rounded-lg border border-line py-2 text-xs font-medium text-ink-dim transition-colors hover:border-line-strong hover:text-ink"
            >
              Close
            </button>
          </div>
        </div>
      )}
    </>
  );
}
