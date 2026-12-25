'use client';

/**
 * Pages rebuilt as a chart run the full width and set their own margins with `gutter`. Every other page sits in one
 * centred column with the same margins, so the two kinds line up.
 */

import React from 'react';
import { usePathname } from 'next/navigation';

const FULL_WIDTH = [/^\/$/, /^\/places(\/|$)/, /^\/money$/, /^\/watch$/, /^\/workbench$/];

export function isFullWidth(pathname: string): boolean {
  return FULL_WIDTH.some((r) => r.test(pathname));
}

export function PageFrame({ children }: { children: React.ReactNode }) {
  const pathname = usePathname() || '/';
  if (isFullWidth(pathname)) return <>{children}</>;
  return (
    <div className="gutter w-full py-7">
      <div className="mx-auto w-full max-w-[1280px]">{children}</div>
    </div>
  );
}
