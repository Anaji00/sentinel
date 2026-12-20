'use client';

/**
 * Minimal, calm application header.
 *
 * Left: Sentinel brand mark.
 * Center: One unified stock & command search box.
 * Right: Quiet alerts bell, theme toggle, system status, and compact circular account avatar.
 */

import React, { useState } from 'react';
import { Menu } from 'lucide-react';
import Link from 'next/link';
import { usePathname } from 'next/navigation';
import { IconLock } from './icons';
import SystemHealthHUD from '../SystemHealthHUD';
import { ThemeToggle } from './ThemeToggle';
import { NotificationBell } from './NotificationBell';
import { AccountProfileModal } from '../AccountProfileModal';
import { useNav } from './NavContext';
import { useSession } from './SessionContext';
import { HeaderSearch } from './HeaderSearch';
import { MarketMood } from './MarketMood';

function initialsFor(email?: string | null): string {
  if (!email) return '··';
  const local = email.split('@')[0] || '';
  const parts = local.split(/[._-]+/).filter(Boolean);
  if (parts.length >= 2) return (parts[0][0] + parts[1][0]).toUpperCase();
  return local.slice(0, 2).toUpperCase() || '··';
}

export const Header: React.FC = () => {
  const { drawerOpen, toggleDrawer } = useNav();
  const pathname = usePathname();
  const [isProfileOpen, setIsProfileOpen] = useState<boolean>(false);
  const { email, role, status } = useSession();
  const signInHref = `/login?next=${encodeURIComponent(pathname || '/')}`;

  return (
    <header
      className="h-14 min-h-[56px] w-full shrink-0 z-40 flex items-center justify-between gap-4
                 px-4 sm:px-6 lg:px-8 bg-page border-b border-line/60"
    >
      {/* Left: Mobile menu + Brand */}
      <div className="flex items-center gap-2.5 shrink-0 min-w-0">
        <button
          type="button"
          onClick={toggleDrawer}
          aria-label={drawerOpen ? 'Close navigation' : 'Open navigation'}
          aria-expanded={drawerOpen}
          className="md:hidden -ml-1 flex h-8 w-8 items-center justify-center rounded-md
                     text-ink-dim hover:text-ink hover:bg-raised
                     transition-colors outline-none focus-visible:ring-1 focus-visible:ring-accent"
        >
          <Menu className="h-4 w-4" />
        </button>
        <Link
          href="/"
          className="group flex items-center gap-2.5 min-w-0 rounded-md focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-accent"
        >
          <span
            className="h-7 w-7 rounded-lg bg-accent-dim border border-line-accent
                       flex items-center justify-center shrink-0 transition-transform group-hover:scale-[1.03]"
          >
            <svg
              viewBox="0 0 24 24"
              className="h-3.5 w-3.5 text-accent"
              fill="none"
              stroke="currentColor"
              strokeWidth="2"
              strokeLinecap="round"
              strokeLinejoin="round"
              aria-hidden="true"
            >
              <circle cx="12" cy="12" r="8.5" opacity="0.4" />
              <polygon points="12,6.5 15.5,12 12,17.5 8.5,12" fill="currentColor" stroke="none" />
            </svg>
          </span>
          <span className="text-sm font-semibold tracking-tight text-ink group-hover:text-accent transition-colors">
            Sentinel
          </span>
        </Link>
      </div>

      {/* Center: Single clean search */}
      <div className="flex flex-1 items-center justify-center gap-2 max-w-md mx-2">
        <HeaderSearch />
        <kbd
          className="hidden xl:inline-flex items-center rounded border border-line px-1.5 py-0.5 font-sans text-micro text-ink-mute"
          title="Open the command palette, which also finds pages"
        >
          Ctrl K
        </kbd>
      </div>

      {/* Right: the market's mood, then quiet controls */}
      <div className="flex items-center gap-1.5 sm:gap-2 shrink-0">
        <div className="hidden xl:block whitespace-nowrap text-micro">
          <MarketMood />
        </div>
        <div className="hidden lg:block">
          <SystemHealthHUD />
        </div>
        {status !== 'loading' && status !== 'anonymous' && <NotificationBell />}
        <ThemeToggle />

        {status === 'loading' ? (
          <div aria-hidden className="h-8 w-8 rounded-full border border-line bg-raised" />
        ) : status === 'anonymous' ? (
          <Link
            href={signInHref}
            className="flex cursor-pointer items-center gap-1.5 rounded-lg border border-line-accent bg-accent-dim px-3 py-1.5 text-xs font-medium text-accent transition-colors hover:border-accent"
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

      <AccountProfileModal isOpen={isProfileOpen} onClose={() => setIsProfileOpen(false)} />
    </header>
  );
};

export default Header;
