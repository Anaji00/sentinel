'use client';

/** The foot of every page: the record first, then the way to everything the top bar does not carry. */

import React from 'react';
import Link from 'next/link';
import { Button } from './Button';
import { OPEN_SHORTCUTS_EVENT } from './ShortcutsSheet';

export function Footer() {
  return (
    <footer className="gutter mt-auto flex flex-wrap items-center gap-x-7 gap-y-3 pb-9 pt-7 text-sm text-ink-dim">
      <span className="min-w-0 flex-[1_1_300px]">Were we right? Every call Sentinel has made is on record.</span>
      <Link href="/performance" className="prose-link">
        Our record
      </Link>
      <Link href="/methodology" className="prose-link">
        How it works
      </Link>
      <Link href="/workbench" className="prose-link">
        Workbench
      </Link>
      <Button
        variant="link"
        className="prose-link hidden md:inline"
        onClick={() => window.dispatchEvent(new Event(OPEN_SHORTCUTS_EVENT))}
        title="Keyboard shortcuts (press ?)"
      >
        Shortcuts
      </Button>
    </footer>
  );
}
