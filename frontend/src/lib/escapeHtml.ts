/**
 * Escapes text for places that read a string as HTML. Leaflet's bindTooltip and
 * bindPopup do, and some of that text comes from outside sources anyone can edit.
 */
const ENTITIES: Record<string, string> = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' };

export function escapeHtml(text: string): string {
  return text.replace(/[&<>"']/g, (c) => ENTITIES[c]);
}
