'use client';

/**
 * Zero-dependency "Copy Receipt Card" button.
 *
 * Generates either:
 *   1. A crisp 1200x675 PNG card rendered via HTML5 Canvas (copied to clipboard or downloaded)
 *      carrying the Sentinel mark, editorial headline, key stat chips, and source timestamp.
 *   2. Clean Reddit / GitHub-flavored Markdown ready to paste into DD threads.
 */

import React from 'react';
import { Check, Copy, Image as ImageIcon } from 'lucide-react';
import { PALETTE_HEX } from '../../lib/palette';
import { Button } from './Button';

export interface ReceiptStat {
  label: string;
  value: string;
  tone?: 'positive' | 'negative' | 'caution' | 'civic' | 'neutral';
}

export interface ReceiptPayload {
  kicker: string;
  headline: string;
  subtitle?: string;
  stats: ReceiptStat[];
  source: string;
  urlPath?: string;
}

export function buildReceiptMarkdown(p: ReceiptPayload): string {
  const lines: string[] = [
    `### ${p.headline}`,
    `_${p.kicker}${p.subtitle ? ` — ${p.subtitle}` : ''}_`,
    '',
    '| Metric | Value |',
    '| :--- | ---: |',
    ...p.stats.map((s) => `| ${s.label} | **${s.value}** |`),
    '',
    `Source: ${p.source} · Generated via Sentinel`,
  ];
  return lines.join('\n');
}

function wrapText(ctx: CanvasRenderingContext2D, text: string, maxWidth: number): string[] {
  const words = text.split(/\s+/);
  const lines: string[] = [];
  let line = '';
  for (const word of words) {
    const test = line ? `${line} ${word}` : word;
    if (ctx.measureText(test).width > maxWidth && line) {
      lines.push(line);
      line = word;
    } else {
      line = test;
    }
  }
  if (line) lines.push(line);
  return lines;
}

function renderReceiptCanvas(p: ReceiptPayload): HTMLCanvasElement {
  const W = 1200;
  const H = 675;
  const canvas = document.createElement('canvas');
  canvas.width = W;
  canvas.height = H;
  const ctx = canvas.getContext('2d');
  if (!ctx) return canvas;

  // Base surface
  ctx.fillStyle = PALETTE_HEX.bgBase;
  ctx.fillRect(0, 0, W, H);

  // Subtle top accent bar
  ctx.fillStyle = PALETTE_HEX.accent;
  ctx.fillRect(0, 0, W, 6);

  // Inner card border
  ctx.strokeStyle = 'rgba(160, 174, 200, 0.22)';
  ctx.lineWidth = 2;
  ctx.strokeRect(36, 36, W - 72, H - 72);

  // Brand mark + kicker
  ctx.fillStyle = PALETTE_HEX.accent;
  ctx.font = '700 18px "JetBrains Mono", monospace';
  ctx.fillText(`SENTINEL  //  ${p.kicker.toUpperCase()}`, 72, 92);

  // Editorial headline
  ctx.fillStyle = PALETTE_HEX.textPrimary;
  ctx.font = '600 44px Georgia, "Times New Roman", serif';
  const headlineLines = wrapText(ctx, p.headline, W - 144).slice(0, 3);
  let y = 162;
  for (const ln of headlineLines) {
    ctx.fillText(ln, 72, y);
    y += 56;
  }

  // Optional subtitle
  if (p.subtitle) {
    ctx.fillStyle = PALETTE_HEX.textSecondary;
    ctx.font = '400 22px "Inter", system-ui, sans-serif';
    const subLines = wrapText(ctx, p.subtitle, W - 144).slice(0, 2);
    y += 10;
    for (const ln of subLines) {
      ctx.fillText(ln, 72, y);
      y += 32;
    }
  }

  // Stat cards row
  const stats = p.stats.slice(0, 4);
  if (stats.length > 0) {
    const gap = 20;
    const totalW = W - 144;
    const cardW = (totalW - gap * (stats.length - 1)) / stats.length;
    const cardY = H - 228;
    const cardH = 116;

    stats.forEach((s, i) => {
      const x = 72 + i * (cardW + gap);
      ctx.fillStyle = PALETTE_HEX.bgRaised;
      ctx.fillRect(x, cardY, cardW, cardH);
      ctx.strokeStyle = 'rgba(160, 174, 200, 0.24)';
      ctx.lineWidth = 1.5;
      ctx.strokeRect(x, cardY, cardW, cardH);

      ctx.fillStyle = PALETTE_HEX.textMuted;
      ctx.font = '600 14px "Inter", system-ui, sans-serif';
      ctx.fillText(s.label.toUpperCase().slice(0, 26), x + 18, cardY + 34);

      const toneColor =
        s.tone === 'positive'
          ? PALETTE_HEX.positive
          : s.tone === 'negative'
            ? PALETTE_HEX.negative
            : s.tone === 'caution'
              ? PALETTE_HEX.caution
              : s.tone === 'civic'
                ? '#e879f9'
                : PALETTE_HEX.textPrimary;
      ctx.fillStyle = toneColor;
      ctx.font = '700 28px "JetBrains Mono", monospace';
      ctx.fillText(s.value.slice(0, 18), x + 18, cardY + 84);
    });
  }

  // Footer receipt line
  ctx.fillStyle = PALETTE_HEX.textMuted;
  ctx.font = '400 15px "JetBrains Mono", monospace';
  const stamp = new Date().toISOString().slice(0, 16).replace('T', ' ') + ' UTC';
  ctx.fillText(`${p.source}  ·  ${stamp}`, 72, H - 64);

  return canvas;
}

export function CopyReceiptButton({
  receipt,
  compact = false,
}: {
  receipt: ReceiptPayload;
  compact?: boolean;
}) {
  const [copied, setCopied] = React.useState<'md' | 'png' | null>(null);

  const flash = (kind: 'md' | 'png') => {
    setCopied(kind);
    window.setTimeout(() => setCopied((cur) => (cur === kind ? null : cur)), 2000);
  };

  const copyMarkdown = async () => {
    try {
      await navigator.clipboard.writeText(buildReceiptMarkdown(receipt));
      flash('md');
    } catch {
      /* clipboard blocked in insecure context */
    }
  };

  const copyOrDownloadPng = async () => {
    const canvas = renderReceiptCanvas(receipt);
    const blob = await new Promise<Blob | null>((resolve) => canvas.toBlob(resolve, 'image/png'));
    if (!blob) return;
    try {
      if (typeof ClipboardItem !== 'undefined' && navigator.clipboard?.write) {
        await navigator.clipboard.write([new ClipboardItem({ 'image/png': blob })]);
        flash('png');
        return;
      }
    } catch {
      /* fall through to clean PNG download */
    }
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `sentinel-${receipt.kicker.toLowerCase().replace(/[^a-z0-9]+/g, '-')}.png`;
    a.click();
    URL.revokeObjectURL(url);
    flash('png');
  };

  return (
    <span className="inline-flex items-center gap-1">
      <Button variant="ghost"
        type="button"
        onClick={() => void copyOrDownloadPng()}
        className="inline-flex cursor-pointer items-center gap-1 rounded-md border border-line bg-inset px-2 py-1 text-micro font-medium text-ink-dim hover:border-line-accent hover:text-ink"
        title="Copy shareable 1200x675 receipt card as PNG (or download)"
      >
        {copied === 'png' ? <Check className="h-3 w-3 text-positive" /> : <ImageIcon className="h-3 w-3" />}
        <span>{copied === 'png' ? 'Card copied' : compact ? 'Card' : 'Receipt card'}</span>
      </Button>
      <Button variant="ghost"
        type="button"
        onClick={() => void copyMarkdown()}
        className="inline-flex cursor-pointer items-center gap-1 rounded-md border border-line bg-inset px-2 py-1 text-micro font-medium text-ink-dim hover:border-line-accent hover:text-ink"
        title="Copy clean Reddit / Markdown table with source citations"
      >
        {copied === 'md' ? <Check className="h-3 w-3 text-positive" /> : <Copy className="h-3 w-3" />}
        <span>{copied === 'md' ? 'Copied MD' : compact ? 'MD' : 'Reddit MD'}</span>
      </Button>
    </span>
  );
}

export default CopyReceiptButton;
