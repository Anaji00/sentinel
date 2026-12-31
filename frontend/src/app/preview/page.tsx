import React from 'react';
import { redirect } from 'next/navigation';
import PublicPreview from '@/components/PublicPreview';
import { publicPreviewOn } from '@/lib/publicPreviewGuard';

// The switch is read on each request, not when the site is built.
export const dynamic = 'force-dynamic';

export default function PreviewPage() {
  if (!publicPreviewOn()) redirect('/login');
  return <PublicPreview />;
}
