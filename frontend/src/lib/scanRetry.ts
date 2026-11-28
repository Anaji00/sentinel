import { buildingWait } from './scan';

/** Retry a route the server is still building for the first time after the wait it asks for; other errors use the usual back-off. */
export const retryWhenWarm = (err: unknown, _key: string, _config: unknown, revalidate: (o: { retryCount: number }) => void, o: { retryCount: number }) => {
  const wait = buildingWait(err);
  // A 503 is the server still building it: keep asking, up to about ten times. Anything else gets three tries.
  if (o.retryCount >= (wait == null ? 3 : 10)) return;
  window.setTimeout(() => revalidate({ retryCount: o.retryCount + 1 }), (wait ?? 10) * 1000);
};
