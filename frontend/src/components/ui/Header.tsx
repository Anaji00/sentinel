'use client';

/**
 * The top of every page: the name, the six links and the workbench, one search, and the reader's own controls. Under it,
 * the other pages of the section being read.
 */

import React, { useState } from 'react';
import Link from 'next/link';
import { usePathname } from 'next/navigation';
import { IconLock } from './icons';
import { ThemeToggle } from './ThemeToggle';
import { NotificationBell } from './NotificationBell';
import { AccountProfileModal } from '../AccountProfileModal';
import { SectionNav, TopNav } from './MainNav';
import { useSession } from './SessionContext';
import { HeaderSearch } from './HeaderSearch';

function initialsFor(email?: string | null): string {
  if (!email) return '··';
  const local = email.split('@')[0] || '';
  const parts = local.split(/[._-]+/).filter(Boolean);
  if (parts.length >= 2) return (parts[0][0] + parts[1][0]).toUpperCase();
  return local.slice(0, 2).toUpperCase() || '··';
}

export const Header: React.FC = () => {
  const pathname = usePathname();
  const [isProfileOpen, setIsProfileOpen] = useState<boolean>(false);
  const { email, role, status } = useSession();
  const signInHref = `/login?next=${encodeURIComponent(pathname || '/')}`;

  return (
    <header className="z-40 w-full shrink-0 border-b border-line bg-page">
      <div className="gutter flex min-h-14 items-center gap-x-4 md:min-h-16 xl:gap-x-8">
        <Link href="/" className="shrink-0 text-2xl font-extrabold tracking-[-0.02em] text-ink [font-stretch:78%]">
          Sentinel
        </Link>
        <React.Suspense fallback={<div className="hidden flex-1 md:block" />}>
          <TopNav />
        </React.Suspense>
        {/* Ctrl K opens the palette, which also finds pages. */}
        <div className="ml-auto flex shrink-0 sm:w-40 lg:w-52 xl:w-64" title="Press / to search, or Ctrl K for the finder that also lists pages">
          <HeaderSearch />
        </div>
        <div className="flex shrink-0 items-center gap-1.5 sm:gap-2">
        {status !== 'loading' && status !== 'anonymous' && <NotificationBell />}
        <ThemeToggle />

        {status === 'loading' ? (
          <div aria-hidden className="h-8 w-8 rounded-full border border-line bg-raised" />
        ) : status === 'anonymous' ? (
          <Link
            href={signInHref}
            className="flex min-h-10 cursor-pointer items-center gap-1.5 bg-ink px-3 text-sm font-semibold text-page"
          >
            <IconLock />
            Sign in
          </Link>
        ) : (
          <button
            type="button"
            onClick={() => setIsProfileOpen(true)}
            aria-label={`Account: ${email ?? 'signed in'}`}
            title={`${email ?? 'Account'}${role ? ` (${role})` : ''}`}
            className="flex h-8 w-8 cursor-pointer items-center justify-center rounded-full border border-line bg-raised text-micro font-semibold text-ink transition-colors hover:border-line-accent hover:text-accent"
          >
            {initialsFor(email)}
          </button>
        )}
        </div>
      </div>
      <React.Suspense fallback={null}>
        <SectionNav />
      </React.Suspense>

      <AccountProfileModal isOpen={isProfileOpen} onClose={() => setIsProfileOpen(false)} />
    </header>
  );
};

export default Header;
