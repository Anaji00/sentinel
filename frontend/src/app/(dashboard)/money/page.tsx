import React from 'react';
import FollowTheMoney from '@/components/FollowTheMoney';
import IntelHub from '@/components/IntelHub';

export default function MoneyPage() {
  return (
    <div className="gutter w-full space-y-10 py-7">
      <FollowTheMoney />
      <section aria-label="Lawsuit and lobbying pressure" className="space-y-3">
        <h2 className="font-serif text-2xl text-ink">Lawsuit and lobbying pressure</h2>
        <IntelHub section="civic" />
      </section>
    </div>
  );
}
