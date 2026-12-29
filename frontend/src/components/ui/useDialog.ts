'use client';

/**
 * What a dialog owes anyone who is not using a mouse.
 *
 * Measured across the application before this existed: fourteen
 * `fixed inset-0` overlays, two of which declared `role="dialog"`, none of
 * which trapped focus, and `tabIndex` appearing zero times in the entire
 * codebase. Three Escape handlers existed and all three were on non-modal
 * surfaces -- the nav drawer, the command palette, the confirm toast.
 *
 * So for twelve dialogs, a keyboard user could tab out of the open dialog into
 * the page behind it -- which is still there, still focusable, and now
 * invisible under an 80%-black overlay -- with no way to close what they had
 * opened and no way to see where their focus had gone. That is not a polish
 * item; it is a surface a person can enter and not leave.
 *
 * Four things, which is what "modal" actually means:
 *
 *   1. Escape closes it.
 *   2. Focus moves into it when it opens, so the next Tab is inside.
 *   3. Tab and Shift+Tab cycle within it rather than escaping behind it.
 *   4. Focus returns to whatever opened it when it closes, so the operator is
 *      not dropped at the top of the document.
 *
 * Clicking the backdrop closes it too, which is conventional and which the
 * overlays were inconsistent about.
 */

import React from 'react';

/** Everything focusable, in document order, excluding anything disabled. */
const FOCUSABLE = [
  'a[href]',
  'button:not([disabled])',
  'input:not([disabled]):not([type="hidden"])',
  'select:not([disabled])',
  'textarea:not([disabled])',
  'summary',
  '[tabindex]:not([tabindex="-1"])',
].join(',');

/** Module-level open-dialog stack so Escape only closes the topmost stacked modal. */
const DIALOG_STACK: symbol[] = [];

export interface DialogProps {
  /** Spread on the full-screen backdrop element. */
  overlayProps: {
    onMouseDown: (e: React.MouseEvent) => void;
  };
  /** Spread on the dialog panel itself. */
  panelProps: {
    ref: React.RefObject<HTMLDivElement | null>;
    role: 'dialog';
    'aria-modal': true;
    'aria-label'?: string;
    tabIndex: -1;
    onMouseDown: (e: React.MouseEvent) => void;
  };
}

/**
 * @param isOpen   Whether the dialog is showing. Taken as an argument rather
 *                 than inferred from mounting, because every one of these
 *                 overlays is rendered inline as `{isOpen && <div .../>}` --
 *                 the hook has to be called unconditionally from the component
 *                 body, which is not the moment the dialog opens.
 * @param onClose  What closing means for this dialog. Called by Escape and by
 *                 a backdrop click.
 * @param label    The dialog's accessible name. Pass one whenever the visible
 *                 heading is not the first thing inside.
 */
export function useDialog(isOpen: boolean, onClose: () => void, label?: string): DialogProps {
  const panelRef = React.useRef<HTMLDivElement | null>(null);
  const openerRef = React.useRef<Element | null>(null);
  const idRef = React.useRef<symbol>(Symbol('dialog'));

  // Captured when it opens, restored when it closes.
  React.useEffect(() => {
    if (!isOpen) return;
    const id = idRef.current;
    DIALOG_STACK.push(id);
    openerRef.current = document.activeElement;

    const panel = panelRef.current;
    if (panel) {
      const first = panel.querySelector<HTMLElement>(FOCUSABLE);
      (first ?? panel).focus();
    }

    return () => {
      const idx = DIALOG_STACK.lastIndexOf(id);
      if (idx >= 0) DIALOG_STACK.splice(idx, 1);
      const opener = openerRef.current;
      if (opener instanceof HTMLElement && document.contains(opener)) opener.focus();
    };
  }, [isOpen]);

  React.useEffect(() => {
    if (!isOpen) return;
    const id = idRef.current;
    const onKeyDown = (e: KeyboardEvent) => {
      if (DIALOG_STACK[DIALOG_STACK.length - 1] !== id) return;
      if (e.key === 'Escape') {
        if (e.defaultPrevented) return;
        const active = document.activeElement;
        if (active instanceof HTMLElement && active.getAttribute('aria-expanded') === 'true' && active.getAttribute('role') === 'combobox') {
          return;
        }
        e.stopPropagation();
        onClose();
        return;
      }
      if (e.key !== 'Tab') return;

      const panel = panelRef.current;
      if (!panel) return;
      const items = Array.from(panel.querySelectorAll<HTMLElement>(FOCUSABLE)).filter(
        // offsetParent is null for anything display:none, so a collapsed
        // section inside the dialog does not become a focus black hole.
        (el) => el.offsetParent !== null || el === document.activeElement,
      );
      if (items.length === 0) {
        // Nothing to cycle between; keep focus on the panel rather than
        // letting Tab walk into the page underneath.
        e.preventDefault();
        panel.focus();
        return;
      }

      const first = items[0];
      const last = items[items.length - 1];
      const active = document.activeElement;

      if (!e.shiftKey && active === last) {
        e.preventDefault();
        first.focus();
      } else if (e.shiftKey && (active === first || active === panel)) {
        e.preventDefault();
        last.focus();
      } else if (!panel.contains(active)) {
        // Focus was outside to begin with -- a click on the backdrop, or a
        // programmatic move. Pull it back in rather than continuing behind.
        e.preventDefault();
        first.focus();
      }
    };

    document.addEventListener('keydown', onKeyDown);
    return () => document.removeEventListener('keydown', onKeyDown);
  }, [isOpen, onClose]);

  // mousedown rather than click: a click that starts inside the panel and ends
  // on the backdrop -- selecting text and releasing outside -- would otherwise
  // close the dialog and lose whatever was being read.
  const onOverlayMouseDown = React.useCallback(
    (e: React.MouseEvent) => {
      if (e.target === e.currentTarget) onClose();
    },
    [onClose],
  );

  const stop = React.useCallback((e: React.MouseEvent) => {
    e.stopPropagation();
  }, []);

  return {
    overlayProps: { onMouseDown: onOverlayMouseDown },
    panelProps: {
      ref: panelRef,
      role: 'dialog',
      'aria-modal': true,
      'aria-label': label,
      tabIndex: -1,
      onMouseDown: stop,
    },
  };
}
