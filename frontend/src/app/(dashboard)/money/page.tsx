import React from 'react';
import FollowTheMoney from '@/components/FollowTheMoney';
import IntelHub from '@/components/IntelHub';

export default function MoneyPage() {
  return (
    <div className="w-full">
      <FollowTheMoney />
      <section aria-label="Lawsuit and lobbying pressure" className="gutter space-y-6 border-t border-line py-14">
        <h2 className="title-2 text-ink">Lawsuit and lobbying pressure</h2>
        <IntelHub section="civic" />
      </section>
    </div>
  );
}
