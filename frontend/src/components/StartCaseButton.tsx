'use client';

/**
 * Reusable "Start case" action: opens a pre-populated investigation case modal
 * from any stock, place, or event, posts to `/cases`, and jumps to `/intel?case=<id>`.
 */

import React from 'react';
import { useRouter } from 'next/navigation';
import { apiClient, describeApiError } from '../lib/api';
import { Button } from './ui/Button';
import { Input } from './ui/Input';
import { IconClose } from './ui/icons';
import { useDialog } from './ui/useDialog';
import { useSession } from './ui/SessionContext';

export interface StartCaseButtonProps {
  subject: string;
  kind: 'stock' | 'place' | 'event';
  defaultTitle?: string;
  defaultDescription?: string;
  linkedEntities?: string[];
  linkedEvents?: string[];
  tags?: string[];
  label?: string;
}

export function StartCaseButton({
  subject,
  kind,
  defaultTitle,
  defaultDescription,
  linkedEntities = [],
  linkedEvents = [],
  tags = [],
  label = 'Start case',
}: StartCaseButtonProps) {
  const router = useRouter();
  const { role } = useSession();
  const canCreate = role === 'ANALYST' || role === 'ADMIN';
  const initialTitle = defaultTitle ?? `${subject} investigation`;
  const initialDesc = defaultDescription ?? `Opened from ${kind} view for ${subject}.`;
  const [open, setOpen] = React.useState(false);
  const [title, setTitle] = React.useState(initialTitle);
  const [description, setDescription] = React.useState(initialDesc);
  const [priority, setPriority] = React.useState<'LOW' | 'MEDIUM' | 'HIGH' | 'CRITICAL'>('MEDIUM');
  const [busy, setBusy] = React.useState(false);
  const [err, setErr] = React.useState<string | null>(null);

  React.useEffect(() => {
    if (!open) {
      setTitle(initialTitle);
      setDescription(initialDesc);
      setErr(null);
    }
  }, [initialTitle, initialDesc, open]);

  const dialog = useDialog(open, () => setOpen(false), `Start case for ${subject}`);

  const submit = async () => {
    setBusy(true);
    setErr(null);
    try {
      const res = await apiClient.post<{ case_id?: string }>('/cases', {
        title: title.trim(),
        description: description.trim(),
        priority,
        linked_entities: linkedEntities.length ? linkedEntities : [subject],
        linked_event_ids: linkedEvents,
        tags: tags.length ? tags : [kind],
      });
      const id = res.data?.case_id;
      setOpen(false);
      router.push(id ? `/intel?view=cases&case=${encodeURIComponent(id)}` : '/intel?view=cases');
    } catch (e) {
      setErr(describeApiError(e) || 'Could not create case.');
    } finally {
      setBusy(false);
    }
  };

  if (!canCreate) return null;

  return (
    <>
      <Button variant="outline" size="sm" onClick={() => setOpen(true)}>
        {label}
      </Button>
      {open && (
        <div
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/80 p-4"
          {...dialog.overlayProps}
        >
          <div
            className="w-full max-w-md space-y-4 rounded-md border border-line-strong bg-raised p-5 text-ink"
            {...dialog.panelProps}
          >
            <div className="flex items-center justify-between border-b border-line pb-2.5">
              <h2 className="title-3 text-ink">Start a case on {subject}</h2>
              <Button variant="ghost" size="icon" aria-label="Close" onClick={() => setOpen(false)}>
                <IconClose />
              </Button>
            </div>

            <Input
              label="Title"
              value={title}
              onChange={(e) => setTitle(e.target.value)}
              maxLength={200}
            />

            <label className="block space-y-1">
              <span className="stat-label">Observation</span>
              <textarea
                value={description}
                onChange={(e) => setDescription(e.target.value)}
                rows={3}
                className="w-full resize-y rounded-md border border-line bg-page px-2.5 py-1.5 text-xs text-ink outline-none focus:border-line-accent"
              />
            </label>

            <div className="flex flex-wrap items-center gap-1.5">
              <span className="stat-label mr-1">Priority</span>
              {(['LOW', 'MEDIUM', 'HIGH', 'CRITICAL'] as const).map((p) => (
                <Button
                  key={p}
                  size="sm"
                  variant={priority === p ? 'outline' : 'ghost'}
                  pressed={priority === p}
                  onClick={() => setPriority(p)}
                >
                  {p.charAt(0) + p.slice(1).toLowerCase()}
                </Button>
              ))}
            </div>

            {err && (
              <p role="alert" className="text-xs text-negative">
                {err}
              </p>
            )}

            <div className="flex items-center justify-end gap-2 border-t border-line pt-3">
              <Button variant="ghost" size="sm" onClick={() => setOpen(false)}>
                Cancel
              </Button>
              <Button
                variant="primary"
                size="sm"
                disabled={busy || title.trim().length < 3 || !description.trim()}
                onClick={() => void submit()}
              >
                {busy ? 'Creating…' : 'Open case'}
              </Button>
            </div>
          </div>
        </div>
      )}
    </>
  );
}

export default StartCaseButton;
