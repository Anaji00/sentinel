'use client';

import React, { useEffect } from 'react';
import { usePathname } from 'next/navigation';
import { isFullWidth } from '@/components/ui/PageFrame';
import { Button } from '@/components/ui/Button';

/**
 * Route-level error boundary for the dashboard.
 *
 * Must be a client component -- Next.js passes it a reset callback. It contains
 * the failure to the view rather than blanking the shell, and states what
 * happened plainly instead of surfacing a stack trace to an operator.
 *
 * The digest is shown because it is the only handle that ties what the operator
 * saw to what the server logged; the underlying message is deliberately not
 * rendered, since production errors are opaque by design and a raw one is more
 * likely to mislead than to help.
 */
export default function DashboardError({
  error,
  reset,
}: {
  error: Error & { digest?: string };
  reset: () => void;
}) {
  const pathname = usePathname() || '/';
  useEffect(() => {
    // Surfaced in the browser console for local diagnosis; the server has the
    // full trace under the same digest.
    console.error('Dashboard view failed to render:', error);
  }, [error]);

  return (
    <div role="alert" className={isFullWidth(pathname) ? 'gutter py-14' : 'py-6'}>
      <h1 className="title-2">This page did not open</h1>
      <p className="mt-4 max-w-[34em] text-base leading-relaxed">
        Something on it failed while it was being drawn. The other pages still work. If trying again does not help, one
        of the sources behind it is probably down.
      </p>
      {error.digest && (
        <p className="mt-3 text-sm text-ink-dim">
          Reference <code>{error.digest}</code>
        </p>
      )}
      <Button variant="primary" onClick={reset} className="mt-6">
        Try again
      </Button>
    </div>
  );
}
