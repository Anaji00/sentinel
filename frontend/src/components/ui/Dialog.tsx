'use client';

/**
 * Shared modal Dialog primitive wrapping useDialog.ts with opaque surfaces,
 * keyboard focus trap, Escape/backdrop dismissal, and accessible headings.
 */

import React from 'react';
import { X } from 'lucide-react';
import { useDialog } from './useDialog';

export type DialogSize = 'sm' | 'md' | 'lg' | 'xl';

const WIDTH: Record<DialogSize, string> = {
  sm: 'max-w-md',
  md: 'max-w-lg',
  lg: 'max-w-2xl',
  xl: 'max-w-4xl',
};

export interface DialogContainerProps {
  open: boolean;
  onClose: () => void;
  title: string;
  subtitle?: string;
  size?: DialogSize;
  footer?: React.ReactNode;
  children: React.ReactNode;
  className?: string;
}

export function Dialog({
  open,
  onClose,
  title,
  subtitle,
  size = 'md',
  footer,
  children,
  className,
}: DialogContainerProps) {
  const headingId = React.useId();
  const { overlayProps, panelProps } = useDialog(open, onClose, title);
  const { 'aria-label': _omitAriaLabel, ...restPanelProps } = panelProps;
  void _omitAriaLabel;

  if (!open) return null;

  return (
    <div
      {...overlayProps}
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/75 p-4"
    >
      <div
        {...restPanelProps}
        aria-labelledby={headingId}
        className={`flex max-h-[88vh] w-full flex-col border border-line-strong bg-page text-ink shadow-overlay ${WIDTH[size]} ${className ?? ''}`}
      >
        <div className="flex items-start justify-between gap-4 border-b border-line px-5 py-4">
          <div className="min-w-0">
            <h2 id={headingId} className="panel-title truncate">
              {title}
            </h2>
            {subtitle && <p className="mt-1 text-micro text-ink-mute">{subtitle}</p>}
          </div>
          <button
            type="button"
            onClick={onClose}
            aria-label={`Close ${title}`}
            className="inline-flex min-h-6 min-w-6 shrink-0 cursor-pointer items-center justify-center p-1 text-ink-dim transition-colors hover:text-ink"
          >
            <X className="h-4 w-4" aria-hidden="true" />
          </button>
        </div>

        <div className="min-h-0 flex-1 overflow-y-auto px-5 py-4">{children}</div>

        {footer && (
          <div className="flex flex-wrap items-center justify-end gap-2 border-t border-line bg-raised px-5 py-3">
            {footer}
          </div>
        )}
      </div>
    </div>
  );
}

export default Dialog;
