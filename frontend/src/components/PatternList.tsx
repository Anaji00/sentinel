'use client';

/** The Patterns filter on the alerts feed: the newest daily digest as one readable list, then each finding with its cause and the checks still to come. */

import React from 'react';
import { digestParts, patternLines, patternTitle, splitPatterns, type PatternAlert } from '../lib/patterns';
import { AlertEvidence, AlertRecord } from './AlertEvidence';
import { RuleVerdict } from './RuleVerdict';
import { StockLink } from './StockDrawer';
import { ClockTime } from './ui/ClockTime';
import { EmptyState } from './ui/EmptyState';
import { Fold } from './ui/Fold';

function DigestBody({ description }: { description: string }) {
  const d = digestParts(description);
  return (
    <div className="space-y-2 text-xs">
      {d.intro.map((l) => (
        <p key={l} className="text-ink-dim">
          {l}
        </p>
      ))}
      {d.found.length > 0 && (
        <ul className="list-disc space-y-1 pl-4 text-ink">
          {d.found.map((l, i) => (
            <li key={i}>{l}</li>
          ))}
        </ul>
      )}
      {d.dueNote && (
        <>
          <p className="text-ink-dim">{d.dueNote}</p>
          <ul className="list-disc space-y-1 pl-4 text-ink">
            {d.due.map((l, i) => (
              <li key={i}>{l}</li>
            ))}
          </ul>
        </>
      )}
    </div>
  );
}

export default function PatternList({ alerts }: { alerts: readonly PatternAlert[] }) {
  const { digest, older, findings } = splitPatterns(alerts);
  if (!digest && findings.length === 0) {
    return <EmptyState kind="empty" title="No pattern findings among the latest alerts" detail="Findings are recorded as the pattern checks run, with a digest after each trading day." />;
  }
  return (
    <div className="space-y-3">
      <p role="note" className="text-micro text-ink-mute">
        A pattern finding is recorded and checked later. It does not say which way a price will move.
      </p>
      {digest && (
        <section aria-label="Pattern digest" className="space-y-2 rounded-md border border-line-accent bg-raised p-4">
          <div className="flex flex-wrap items-baseline justify-between gap-2">
            <h3 className="text-head font-semibold text-ink">Pattern digest</h3>
            <span className="text-micro text-ink-mute">
              <ClockTime value={digest.detected_at} withDate seconds={false} />
            </span>
          </div>
          <DigestBody description={digest.description} />
          {older.length > 0 && (
            <Fold label={`Earlier digests (${older.length})`}>
              {older.map((d) => (
                <DigestBody key={d.correlation_id} description={d.description} />
              ))}
            </Fold>
          )}
        </section>
      )}
      <ul className="grid gap-3 md:grid-cols-2">
        {findings.map((c) => {
          const { cause, checks } = patternLines(c.description);
          return (
            <li key={c.correlation_id} className="min-w-0 space-y-1.5 rounded-md border border-line bg-raised p-3 text-xs">
              <div className="flex flex-wrap items-baseline justify-between gap-2">
                <span className="font-semibold text-ink">{patternTitle(c.rule_name)}</span>
                <span className="text-micro text-ink-mute">
                  <ClockTime value={c.detected_at} withDate seconds={false} />
                </span>
              </div>
              {/* What the finding is about: a stock links to its page; a rule family or a place is only named. */}
              {c.primary_entity_id &&
                (/^[A-Z][A-Z0-9.-]{0,9}$/.test(c.primary_entity_id) ? (
                  <StockLink ticker={c.primary_entity_id} className="block font-mono text-ink hover:text-ink-dim">
                    {c.primary_entity_id}
                  </StockLink>
                ) : (
                  <p className="text-sm text-ink">{c.primary_entity_id}</p>
                ))}
              {c.summary_headline && <p className="text-sm text-ink">{c.summary_headline}</p>}
              {cause.map((l, i) => (
                <p key={i} className="text-ink-dim">
                  {l}
                </p>
              ))}
              {checks.length > 0 && (
                <ul className="list-disc space-y-0.5 pl-4 text-ink-mute">
                  {checks.map((l, i) => (
                    <li key={i}>{l}</li>
                  ))}
                </ul>
              )}
              <AlertRecord record={c.record} />
              <AlertEvidence id={c.correlation_id} support={c.support} />
              <RuleVerdict correlationId={c.correlation_id} ruleName={c.rule_name} />
            </li>
          );
        })}
      </ul>
    </div>
  );
}
