/** Where the brand picks for "Who owns your day" are kept: this browser only, and for the visit alone if storage is blocked. */

const KEY = 'sentinel:your-day';
const EVENT = 'sentinel:your-day-changed';

export const subscribeStored = (f: () => void) => {
  window.addEventListener(EVENT, f);
  window.addEventListener('storage', f);
  return () => {
    window.removeEventListener(EVENT, f);
    window.removeEventListener('storage', f);
  };
};
let memory = '[]';
export const readStored = () => {
  try {
    return window.localStorage.getItem(KEY) ?? memory;
  } catch {
    return memory;
  }
};
export const writeStored = (v: string[]) => {
  memory = JSON.stringify(v);
  try {
    window.localStorage.setItem(KEY, memory);
  } catch {
    // A private window or blocked storage: the picks last for this visit only.
  }
  window.dispatchEvent(new Event(EVENT));
};
