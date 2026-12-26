'use client';

import React, { Component, ErrorInfo, ReactNode } from 'react';
import { Button } from '@/components/ui/Button';

interface Props {
  children: ReactNode;
  fallbackTitle?: string;
}

interface State {
  hasError: boolean;
  error: Error | null;
}

export class ErrorBoundary extends Component<Props, State> {
  public state: State = {
    hasError: false,
    error: null,
  };

  public static getDerivedStateFromError(error: Error): State {
    return { hasError: true, error };
  }

  public componentDidCatch(error: Error, errorInfo: ErrorInfo) {
    console.error('[Sentinel UI ErrorBoundary Caught Exception]:', error, errorInfo);
  }

  private handleReset = () => {
    this.setState({ hasError: false, error: null });
  };

  public render() {
    if (this.state.hasError) {
      return (
        <div role="alert" className="unsurveyed flex h-full w-full flex-col items-start justify-center p-6">
          <h3 className="text-lg font-bold">{this.props.fallbackTitle || 'This part did not open'}</h3>
          <p className="mt-1 max-w-[34em] text-sm">It failed while it was being drawn. The rest of the page still works.</p>
          <Button variant="secondary" onClick={this.handleReset} className="mt-4">
            Try again
          </Button>
        </div>
      );
    }

    return this.props.children;
  }
}
