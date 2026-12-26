/**
 * Light or dark, per browser.
 *
 * Light is the default since the sea-chart redesign (25 Dec 2026): the site is
 * a paper chart, read by visitors in daylight. The night version is one tap
 * away for anyone who reads it for hours. The choice is a `data-theme` attribute on <html>, which `globals.css` keys the light tokens
 * off; nothing else in the application knows which theme is on.
 */

export type Theme = 'dark' | 'light';

export const THEME_KEY = 'sentinel.theme';

/** A stored value as a theme; anything unexpected is the default. */
export function parseTheme(value: string | null | undefined): Theme {
  return value === 'dark' ? 'dark' : 'light';
}

/** Sets the theme on the document and remembers it. Storage may be unavailable. */
export function applyTheme(theme: Theme): void {
  const root = document.documentElement;
  root.dataset.theme = theme;
  root.classList.toggle('dark', theme === 'dark');
  try {
    window.localStorage.setItem(THEME_KEY, theme);
  } catch {
    /* private mode: the choice lasts for this page */
  }
  window.dispatchEvent(new Event(THEME_EVENT));
}

/** Fired on window whenever the theme changes, for useSyncExternalStore. */
export const THEME_EVENT = 'sentinel:theme';

export function subscribeTheme(onChange: () => void): () => void {
  window.addEventListener(THEME_EVENT, onChange);
  return () => window.removeEventListener(THEME_EVENT, onChange);
}

/** The theme currently on the document. */
export function currentTheme(): Theme {
  return parseTheme(document.documentElement.dataset.theme);
}

/**
 * Runs in <head> before the first paint, so a night reader never sees a
 * white frame first. Kept tiny and dependency-free: it is inlined as a string.
 */
export const THEME_BOOT = `(function(){try{var t=localStorage.getItem('${THEME_KEY}')==='dark'?'dark':'light';var r=document.documentElement;r.dataset.theme=t;r.classList.toggle('dark',t==='dark');}catch(e){document.documentElement.dataset.theme='light';}})();`;
