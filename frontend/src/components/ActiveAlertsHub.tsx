'use client';

/**
 * Central Active Alerts hub: manage price alerts, opt-in non-price alert rules
 * (earnings 48h, Congress trades, FDA Phase 3, dark-ship/maritime, local town),
 * and daily email digest preview with an honest `email_configured` status flag.
 */

import React from 'react';
import useSWR from 'swr';
import { apiClient, describeApiError, fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { ABSENT, formatCurrency } from '../lib/format';
import { DEFAULT_NOTIFY, EXTRA_KIND_LABELS, KIND_LABELS, type NotifyPrefs } from '../lib/notifications';
import { usePreferences } from '../lib/preferences';
import { StockLink } from './StockDrawer';
import { Badge } from './ui/Badge';
import { Button } from './ui/Button';
import { Input } from './ui/Input';
import { POLL } from './ui/DataProvider';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

export interface PriceAlertRow {
  id: number;
  ticker: string;
  direction: 'above' | 'below';
  level: number;
  note: string | null;
  created_at: string;
  triggered_at: string | null;
  triggered_price: number | null;
}

export interface DigestPreviewResponse {
  email_configured: boolean;
  recipient: string | null;
  item_count: number;
  subject: string;
  text: string;
  html: string;
}

export function DigestPreviewPanel({
  preview,
}: {
  preview: DigestPreviewResponse;
}) {
  const [mode, setMode] = React.useState<'html' | 'text'>('html');

  return (
    <div className="rounded-lg border border-line bg-inset p-3 space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="space-y-0.5">
          <div className="text-xs font-semibold text-ink">{preview.subject}</div>
          <div className="text-micro text-ink-mute">
            {preview.item_count} {preview.item_count === 1 ? 'item' : 'items'} in the last 7 days
            {preview.recipient ? ` · To ${preview.recipient}` : ''}
          </div>
        </div>
        <div className="flex items-center gap-1.5">
          <Badge variant={preview.email_configured ? 'success' : 'warning'}>
            {preview.email_configured ? 'Email delivery configured' : 'Email transport not configured'}
          </Badge>
          <Button
            variant={mode === 'html' ? 'primary' : 'outline'}
            size="sm"
            onClick={() => setMode('html')}
          >
            HTML
          </Button>
          <Button
            variant={mode === 'text' ? 'primary' : 'outline'}
            size="sm"
            onClick={() => setMode('text')}
          >
            Plain text
          </Button>
        </div>
      </div>

      {!preview.email_configured && (
        <p className="text-xs text-caution">
          SMTP is not configured on this server, so daily digest emails are not sent yet. You can still preview your digest here and read alerts in the inbox bell.
        </p>
      )}

      {mode === 'html' ? (
        <iframe
          title="Daily email digest preview"
          srcDoc={preview.html}
          sandbox=""
          className="h-64 w-full rounded border border-line bg-page"
        />
      ) : (
        <pre className="max-h-64 overflow-y-auto whitespace-pre-wrap rounded border border-line bg-page p-3 font-mono text-xs text-ink-dim">
          {preview.text}
        </pre>
      )}
    </div>
  );
}

export function ActiveAlertsHub() {
  const { prefs, save } = usePreferences();
  const { data: alertsData, error: alertsError, mutate: mutateAlerts } = useSWR<{ alerts: PriceAlertRow[] }>(
    '/alerts',
    fetcher,
    { refreshInterval: POLL.slow, revalidateOnFocus: false },
  );
  const [showDigest, setShowDigest] = React.useState(false);
  const {
    data: digestPreview,
    error: digestError,
    mutate: mutateDigest,
  } = useSWR<DigestPreviewResponse>(
    showDigest ? '/me/digest-preview' : null,
    fetcher,
    { revalidateOnFocus: false },
  );

  const [ticker, setTicker] = React.useState('');
  const [direction, setDirection] = React.useState<'above' | 'below'>('above');
  const [level, setLevel] = React.useState('');
  const [note, setNote] = React.useState('');
  const [busy, setBusy] = React.useState(false);
  const [statusMsg, setStatusMsg] = React.useState<string | null>(null);

  const notify: NotifyPrefs = { ...DEFAULT_NOTIFY, ...(prefs?.notify ?? {}) };
  const emailConfigured = prefs?.email_configured;
  const alerts = alertsData?.alerts ?? [];
  const activeAlerts = alerts.filter((a) => !a.triggered_at);
  const triggeredAlerts = alerts.filter((a) => Boolean(a.triggered_at));

  const toggleRule = async (key: keyof NotifyPrefs) => {
    const next = { ...notify, [key]: !notify[key] };
    setStatusMsg(null);
    try {
      await save({ notify: next });
    } catch (err) {
      setStatusMsg(describeApiError(err) || 'Could not save alert preference.');
    }
  };

  const addAlert = async (e: React.FormEvent) => {
    e.preventDefault();
    const sym = ticker.trim().toUpperCase();
    const lvl = Number(level);
    if (!sym || !Number.isFinite(lvl) || lvl <= 0) {
      setStatusMsg('Enter a valid ticker and positive price level.');
      return;
    }
    setBusy(true);
    setStatusMsg(null);
    try {
      await apiClient.post('/alerts', {
        ticker: sym,
        direction,
        level: lvl,
        note: note.trim() || undefined,
      });
      setTicker('');
      setLevel('');
      setNote('');
      await mutateAlerts();
    } catch (err) {
      setStatusMsg(describeApiError(err) || 'Could not create alert.');
    } finally {
      setBusy(false);
    }
  };

  const removeAlert = async (id: number) => {
    try {
      await apiClient.delete(`/alerts/${id}`);
      await mutateAlerts();
    } catch (err) {
      setStatusMsg(describeApiError(err) || 'Could not remove alert.');
    }
  };

  return (
    <section id="alerts" aria-label="Active alerts and digest settings" className="gutter space-y-6 pb-12 pt-8">
      <div className="flex flex-wrap items-baseline justify-between gap-2 border-b border-line pb-3">
        <div>
          <h2 className="title-2 text-ink">Active alerts and digest</h2>
          <p className="text-xs text-ink-dim">
            Manage your price targets, opt-in non-price alert rules, and daily email digest in one place.
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          {emailConfigured === true && <Badge variant="success">SMTP ready</Badge>}
          {emailConfigured === false && <Badge variant="warning">Email off on server</Badge>}
          <Button variant="outline" size="sm" onClick={() => setShowDigest((v) => !v)}>
            {showDigest ? 'Hide digest preview' : 'Preview daily digest'}
          </Button>
        </div>
      </div>

      {statusMsg && (
        <p role="alert" className="text-xs text-caution">
          {statusMsg}
        </p>
      )}

      {showDigest && (
        failedWithout(digestError, digestPreview) ? (
          <PanelError inline what="the daily digest preview" onRetry={() => void mutateDigest()} />
        ) : digestPreview ? (
          <DigestPreviewPanel preview={digestPreview} />
        ) : (
          <LoadingLines lines={3} label="Loading digest preview" />
        )
      )}

      <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
        {/* Price alerts */}
        <div className="rounded-md border border-line bg-raised p-4 space-y-4">
          <div className="flex items-baseline justify-between gap-2">
            <h3 className="text-head font-bold text-ink">Price alerts ({activeAlerts.length} active)</h3>
            <span className="text-micro text-ink-mute">Checked every 5 min server-side</span>
          </div>

          <form onSubmit={addAlert} className="grid grid-cols-2 gap-2 sm:grid-cols-4 items-end">
            <Input
              label="Ticker symbol"
              hideLabel
              value={ticker}
              onChange={(e) => setTicker(e.target.value)}
              placeholder="NVDA"
              className="font-mono uppercase text-xs"
            />
            <select
              value={direction}
              onChange={(e) => setDirection(e.target.value as 'above' | 'below')}
              aria-label="Price direction"
              className="h-9 rounded-md border border-line bg-page px-2 py-1.5 text-xs text-ink outline-none focus:border-line-accent"
            >
              <option value="above">Rises above</option>
              <option value="below">Falls below</option>
            </select>
            <Input
              label="Target price"
              hideLabel
              type="number"
              step="any"
              min="0.01"
              value={level}
              onChange={(e) => setLevel(e.target.value)}
              placeholder="Price ($)"
              className="font-mono text-xs"
            />
            <Button type="submit" variant="primary" size="sm" disabled={busy}>
              {busy ? 'Adding…' : 'Add alert'}
            </Button>
            <div className="col-span-2 sm:col-span-4">
              <Input
                label="Alert note"
                hideLabel
                value={note}
                onChange={(e) => setNote(e.target.value)}
                placeholder="Optional note (why this level matters)"
                className="text-xs"
              />
            </div>
          </form>

          {failedWithout(alertsError, alertsData) ? (
            <PanelError inline what="your price alerts" onRetry={() => void mutateAlerts()} />
          ) : !alertsData ? (
            <LoadingLines lines={2} label="Loading price alerts" />
          ) : activeAlerts.length === 0 ? (
            <p className="text-xs text-ink-mute">
              No active price alerts. Add a symbol and target above to watch it even while tabs are closed.
            </p>
          ) : (
            <ul className="divide-y divide-line/60">
              {activeAlerts.map((a) => (
                <li key={a.id} className="flex items-center justify-between gap-2 py-2 text-xs">
                  <div className="min-w-0">
                    <StockLink ticker={a.ticker} className="font-mono font-semibold text-ink hover:text-accent" />
                    <span className="ml-2 text-ink-dim">
                      {a.direction === 'above' ? 'above' : 'below'} {formatCurrency(a.level)}
                    </span>
                    {a.note && <span className="ml-2 text-ink-mute">· {a.note}</span>}
                  </div>
                  <Button variant="ghost" size="sm" onClick={() => void removeAlert(a.id)}>
                    Remove
                  </Button>
                </li>
              ))}
            </ul>
          )}

          {triggeredAlerts.length > 0 && (
            <div className="border-t border-line pt-3 space-y-1.5">
              <div className="text-micro font-semibold text-ink-dim">Recently triggered ({triggeredAlerts.length})</div>
              <ul className="divide-y divide-line/60">
                {triggeredAlerts.slice(0, 5).map((a) => (
                  <li key={a.id} className="flex items-center justify-between gap-2 py-1.5 text-xs text-ink-dim">
                    <span>
                      <StockLink ticker={a.ticker} className="font-mono text-ink hover:text-accent" />{' '}
                      {a.direction} {formatCurrency(a.level)} (hit {a.triggered_price != null ? formatCurrency(a.triggered_price) : ABSENT})
                    </span>
                    <Button variant="ghost" size="sm" onClick={() => void removeAlert(a.id)}>
                      Dismiss
                    </Button>
                  </li>
                ))}
              </ul>
            </div>
          )}
        </div>

        {/* Non-price rules & Email digest */}
        <div className="rounded-md border border-line bg-raised p-4 space-y-4">
          <div>
            <h3 className="text-head font-bold text-ink">Event and catalyst rules</h3>
            <p className="text-xs text-ink-dim">
              Choose which changes reach your inbox and daily digest.
            </p>
          </div>

          <div className="space-y-2">
            <div className="text-micro font-semibold text-ink-mute">Core stock alerts</div>
            {KIND_LABELS.map((item) => {
              const on = Boolean(notify[item.key]);
              return (
                <div key={item.key} className="flex items-start justify-between gap-3 py-1 text-xs">
                  <span>
                    <span className="font-medium text-ink block">{item.label}</span>
                    <span className="text-ink-mute">{item.hint}</span>
                  </span>
                  <Button
                    size="sm"
                    variant={on ? 'outline' : 'ghost'}
                    pressed={on}
                    aria-label={`${item.label}: ${on ? 'On' : 'Off'}`}
                    onClick={() => void toggleRule(item.key)}
                  >
                    {on ? 'On' : 'Off'}
                  </Button>
                </div>
              );
            })}
          </div>

          <div className="space-y-2 border-t border-line pt-3">
            <div className="text-micro font-semibold text-ink-mute">Opt-in catalyst and regional rules</div>
            {EXTRA_KIND_LABELS.map((item) => {
              const on = Boolean(notify[item.key]);
              return (
                <div key={item.key} className="flex items-start justify-between gap-3 py-1 text-xs">
                  <span>
                    <span className="font-medium text-ink block">{item.label}</span>
                    <span className="text-ink-mute">{item.hint}</span>
                  </span>
                  <Button
                    size="sm"
                    variant={on ? 'outline' : 'ghost'}
                    pressed={on}
                    aria-label={`${item.label}: ${on ? 'On' : 'Off'}`}
                    onClick={() => void toggleRule(item.key)}
                  >
                    {on ? 'On' : 'Off'}
                  </Button>
                </div>
              );
            })}
          </div>

          <div className="border-t border-line pt-3 space-y-1.5">
            <div className="flex items-start justify-between gap-3 text-xs">
              <span>
                <span className="font-semibold text-ink block">Daily email digest (9 AM ET)</span>
                <span className="text-ink-mute">
                  {emailConfigured === false
                    ? 'Preference saved; emails send once SMTP is configured on the server.'
                    : 'One morning summary combining unread stock, catalyst, and price alerts.'}
                </span>
              </span>
              <Button
                size="sm"
                variant={notify.email_digest ? 'outline' : 'ghost'}
                pressed={Boolean(notify.email_digest)}
                aria-label={`Daily email digest: ${notify.email_digest ? 'On' : 'Off'}`}
                onClick={() => void toggleRule('email_digest')}
              >
                {notify.email_digest ? 'On' : 'Off'}
              </Button>
            </div>
          </div>
        </div>
      </div>
    </section>
  );
}

export default ActiveAlertsHub;
