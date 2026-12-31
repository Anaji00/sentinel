import React from 'react';
import { Header } from '../../components/ui/Header';
import { PhoneNav } from '../../components/ui/MainNav';
import { Footer } from '../../components/ui/Footer';
import { PageFrame } from '../../components/ui/PageFrame';
import { CommandPalette } from '../../components/ui/CommandPalette';
import { FeedbackProvider } from '../../components/ui/Feedback';
import { TimeZoneProvider } from '../../components/ui/TimeZoneContext';
import { DataProvider } from '../../components/ui/DataProvider';
import { StockDrawer } from '../../components/StockDrawer';
import { DataHealthStrip } from '../../components/ui/DataHealthStrip';
import { ShortcutsSheet } from '../../components/ui/ShortcutsSheet';
import AlertWatcher from '../../components/AlertWatcher';
import { Welcome } from '../../components/Welcome';

export default function DashboardLayout({ children }: { children: React.ReactNode }) {
  return (
    <DataProvider>
      <TimeZoneProvider>
        <FeedbackProvider>
          <div className="flex h-dvh w-full flex-col overflow-hidden bg-page text-ink">
            <CommandPalette />
            <ShortcutsSheet />
            <AlertWatcher />
            <Welcome />
            {/* Any page's ?t=TICKER opens the stock drawer over it. useSearchParams
                needs a Suspense boundary under the app router. */}
            <React.Suspense fallback={null}>
              <StockDrawer />
            </React.Suspense>
            <Header />
            {/* relative: without it, hidden labels inside are placed against the document and give it a second scrollbar. */}
            <main className="relative flex min-h-0 flex-1 flex-col overflow-y-auto overflow-x-hidden">
              <DataHealthStrip />
              <PageFrame>{children}</PageFrame>
              <Footer />
            </main>
            <React.Suspense fallback={null}>
              <PhoneNav />
            </React.Suspense>
          </div>
        </FeedbackProvider>
      </TimeZoneProvider>
    </DataProvider>
  );
}
