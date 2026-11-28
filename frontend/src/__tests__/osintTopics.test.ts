import { describe, expect, it } from 'vitest';
import { leadWithWorld, topicOf } from '../lib/osintTopics';

describe('topicOf', () => {
  it('says which words put a story there', () => {
    expect(topicOf('US adds firm to sanctions list', 'x')).toEqual({ topic: 'sanctions', because: 'mentions “sanctions”' });
    expect(topicOf('Missiles hit port city', 'x').topic).toBe('conflict');
    expect(topicOf('Tanker detained in the strait', 'x').topic).toBe('shipping');
    expect(topicOf('Weekly rates report', 'hellenic_shipping')).toEqual({ topic: 'shipping', because: 'from a shipping or satellite source' });
  });
  it('does not match a word inside another word', () => {
    expect(topicOf('French actor to stand trial after Paris court rejects appeal', 'scmp').topic).toBe('general');
    expect(topicOf('Aisle seats and warm welcomes for the holiday', 'x').topic).toBe('general');
    expect(topicOf('A wardrobe for the navy blue season', 'x').topic).toBe('conflict');
    expect(topicOf(null, null).topic).toBe('general');
  });
});

describe('leadWithWorld', () => {
  const items = ['Holiday travel peaks', 'Tanker detained', 'New sanctions announced', 'Troops move north', 'Second tanker detained'].map((headline) => ({ headline, source: 'x' }));
  it('leads with sanctions, then conflict, then shipping, keeping order within each', () => {
    expect(leadWithWorld(items, false).map((i) => i.headline)).toEqual(['New sanctions announced', 'Troops move north', 'Tanker detained', 'Second tanker detained']);
  });
  it('never drops general news when asked for it', () => {
    expect(leadWithWorld(items, true)).toHaveLength(5);
    expect(leadWithWorld(items, true)[4].headline).toBe('Holiday travel peaks');
  });
});
