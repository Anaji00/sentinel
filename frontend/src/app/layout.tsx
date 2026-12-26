import './globals.css';
import { Archivo } from 'next/font/google';
import type { Metadata, Viewport } from 'next';
import { SessionProvider } from '@/components/ui/SessionContext';
import { ServiceWorkerRegistrar } from '@/components/ServiceWorkerRegistrar';
import { THEME_BOOT } from '@/lib/theme';

// Self-hosted at build time by Next, so no request to Google when a page loads. One family with a width axis: headlines are
// set narrow and heavy, text at normal width, and figures use its equal-width digits.
const archivo = Archivo({ subsets: ['latin'], axes: ['wdth'], variable: '--font-archivo', display: 'swap' });

export const metadata: Metadata = {
  title: 'Sentinel: the world, the market and your town',
  description:
    'Stock signals graded on real prices, and a public map of who is watching your town.',
  applicationName: 'Sentinel',
  // iOS ignores the manifest's icons and standalone flag; it reads these.
  appleWebApp: { capable: true, title: 'Sentinel', statusBarStyle: 'default' },
  icons: {
    icon: [{ url: '/icons/icon-192.png', sizes: '192x192', type: 'image/png' }],
    apple: [{ url: '/icons/apple-touch-icon.png', sizes: '180x180' }],
  },
};

export const viewport: Viewport = {
  width: 'device-width',
  initialScale: 1,
  themeColor: [
    { media: '(prefers-color-scheme: light)', color: '#fbfcfa' },
    { media: '(prefers-color-scheme: dark)', color: '#0a181f' },
  ],
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    // The boot script sets data-theme before React hydrates, so the attribute
    // differs from the server's markup by design.
    <html lang="en" className={archivo.variable} data-theme="light" suppressHydrationWarning>
      <head>
        <script dangerouslySetInnerHTML={{ __html: THEME_BOOT }} />
      </head>
      <body className="bg-page text-ink font-sans antialiased">
        <SessionProvider>{children}</SessionProvider>
        <ServiceWorkerRegistrar />
      </body>
    </html>
  );
}
