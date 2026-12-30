import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it, vi } from 'vitest';

vi.mock('next/link', () => ({
  default: ({ href, children, ...rest }: { href: string; children: React.ReactNode }) => (
    <a href={href} {...rest}>
      {children}
    </a>
  ),
}));

vi.mock('next/navigation', () => ({
  usePathname: () => '/account',
  useSearchParams: () => new URLSearchParams(),
  useRouter: () => ({ push: () => undefined }),
}));

import { DigestPreviewPanel, type DigestPreviewResponse } from '../components/ActiveAlertsHub';
import { caseToMarkdown, type InvestigationCase } from '../components/CaseBoard';
import { CollectorTransparencyView, type CollectorTransparencyResponse } from '../components/CollectorTransparencyStrip';
import { PublicPreviewView, type PublicPreviewResponse } from '../components/PublicPreview';
import { PUBLIC_PREVIEW_GET_PATHS, isPublicPreviewGet, publicPreviewOn } from '../lib/publicPreviewGuard';

describe('Wave 5 retention, collector transparency, and public preview', () => {
  it('renders DigestPreviewPanel with honest email_configured=false banner', () => {
    const preview: DigestPreviewResponse = {
      email_configured: false,
      recipient: 'alice@example.com',
      item_count: 2,
      subject: 'Sentinel: 2 updates on stocks you follow',
      text: 'Sentinel: 2 updates on stocks you follow\n- Earnings ahead for NVDA',
      html: '<html><body><p>Earnings ahead for NVDA</p></body></html>',
    };

    const html = renderToStaticMarkup(<DigestPreviewPanel preview={preview} />);
    expect(html).toContain('Email transport not configured');
    expect(html).toContain('SMTP is not configured on this server');
    expect(html).toContain('alice@example.com');
  });

  it('exports a case to portable Markdown brief via caseToMarkdown', () => {
    const c: InvestigationCase = {
      case_id: 'CASE-42',
      title: 'Hormuz tanker detour surge',
      description: 'Daily VLCC crossings dropped sharply while STNG outperformed.',
      status: 'IN_INVESTIGATION',
      priority: 'HIGH',
      lead_analyst: 'alice@example.com',
      created_at: '2026-12-28T10:00:00Z',
      updated_at: '2026-12-29T08:00:00Z',
      linked_event_ids: ['evt-1'],
      linked_correlation_ids: ['corr-1'],
      linked_entities: ['STNG', 'FRO'],
      notes: [
        { note_id: 'n1', author: 'alice@example.com', content: 'Verified via Sentinel-1 pass.', created_at: '2026-12-29T08:00:00Z' },
      ],
      tags: ['hormuz', 'tankers'],
    };

    const md = caseToMarkdown(c);
    expect(md).toContain('# Hormuz tanker detour surge (CASE-42)');
    expect(md).toContain('- **Priority:** High');
    expect(md).toContain('- **Linked entities:** STNG, FRO');
    expect(md).toContain('Verified via Sentinel-1 pass.');
  });

  it('renders CollectorTransparencyView with collector counts, DLQ depths, and integrity badge', () => {
    const data: CollectorTransparencyResponse = {
      collector_count: 14,
      fetcher_count: 12,
      collectors: [
        {
          service: 'collector-tradfi',
          domain: 'Equities, options & shorts',
          sources: 'Finnhub, CBOE, FINRA, IBKR',
          events_24h: 420,
          newest_at: '2026-12-29T08:00:00Z',
          status: 'live',
        },
      ],
      external_fetchers: [
        { name: 'SEC Bulk FTD & N-PORT', table: 'fails_to_deliver', rows: 15000, latest: '2026-12-28', status: 'populated' },
      ],
      dlq: { deferred: 2, replay_queue: 0 },
      integrity: { ok: true },
      unavailable: [],
    };

    const html = renderToStaticMarkup(<CollectorTransparencyView data={data} />);
    expect(html).toContain('Collector and data-feed transparency');
    expect(html).toContain('collector-tradfi');
    expect(html).toContain('Deferred queue: 2');
    expect(html).toContain('Integrity check passed');
  });

  it('renders PublicPreviewView with chokepoint cards, methodology, and sign-in CTAs', () => {
    const preview: PublicPreviewResponse = {
      mode: 'read_only_preview',
      coverage: { collector_services: 14, public_data_fetchers: 12, chokepoints_watched: 5 },
      places: [
        {
          key: 'hormuz',
          name: 'Strait of Hormuz',
          verdict: 'restricted',
          headline: 'Tanker volume sits well below normal.',
          attacks_7d: 2,
        },
      ],
      methodology: [
        { title: 'Deterministic, paper-only risk controls', detail: 'No LLM sizes positions.' },
      ],
      disclaimer: 'Read-only public preview. Paper trading only; not financial advice.',
      unavailable: [],
    };

    const html = renderToStaticMarkup(<PublicPreviewView data={preview} />);
    expect(html).toContain('Strait of Hormuz');
    expect(html).toContain('Restricted');
    expect(html).toContain('Deterministic, paper-only risk controls');
    expect(html).toContain('Sign in');
  });

  it('keeps every public-preview path closed until PUBLIC_PREVIEW_PAGES=1', () => {
    vi.stubEnv('PUBLIC_PREVIEW_PAGES', '');
    expect(publicPreviewOn()).toBe(false);
    for (const path of PUBLIC_PREVIEW_GET_PATHS) expect(isPublicPreviewGet('GET', path)).toBe(false);
    vi.unstubAllEnvs();
  });

  it('enforces exact GET-only public-preview allowlist in BFF proxy guard', () => {
    vi.stubEnv('PUBLIC_PREVIEW_PAGES', '1');
    expect(isPublicPreviewGet('GET', 'api/v1/public-preview')).toBe(true);
    expect(isPublicPreviewGet('GET', '/api/v1/places/')).toBe(true);
    expect(isPublicPreviewGet('GET', 'api/v1/methodology')).toBe(true);

    // Mutating methods and non-allowlisted paths MUST be refused
    expect(isPublicPreviewGet('POST', 'api/v1/public-preview')).toBe(false);
    expect(isPublicPreviewGet('GET', 'api/v1/places/hormuz/replay')).toBe(false);
    expect(isPublicPreviewGet('GET', 'api/v1/health/secrets')).toBe(false);
    expect(isPublicPreviewGet('GET', 'api/v1/health/collectors')).toBe(false);
    expect(isPublicPreviewGet('POST', 'api/v1/stocks/NVDA/thesis')).toBe(false);
    expect(isPublicPreviewGet('DELETE', 'api/v1/alerts/1')).toBe(false);
    vi.unstubAllEnvs();
  });
});
