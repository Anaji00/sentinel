/** One tap to open: a table, or the longer half of a caveat whose first line stays on screen. */

import React from 'react';

export function Fold({ label, children }: { label: React.ReactNode; children: React.ReactNode }) {
  return (
    <details className="min-w-0 text-xs">
      <summary className="cursor-pointer select-none text-accent hover:underline">{label}</summary>
      <div className="space-y-2 overflow-x-auto pt-2">{children}</div>
    </details>
  );
}

export default Fold;
