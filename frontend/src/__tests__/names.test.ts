import { describe, expect, it } from 'vitest';
import { readableTags, securityName } from '../lib/format';
import { shownName } from '../lib/connections';

// 18 Dec 2026: names and tags as a reader sees them (the stock hero, signal rows, OSINT story tags, the network diagram).
describe('securityName', () => {
  it('drops the share-class wording and the legal suffix', () => {
    expect(securityName('NVIDIA Corporation Common Stock')).toBe('NVIDIA');
    expect(securityName('Alphabet Inc. Class A Common Stock')).toBe('Alphabet');
    expect(securityName('Taiwan Semiconductor Manufacturing Company Ltd. American Depositary Shares')).toBe(
      'Taiwan Semiconductor Manufacturing Company',
    );
    expect(securityName('Shell plc')).toBe('Shell');
  });

  it('decodes entities and keeps a name that is only a suffix', () => {
    expect(securityName('AT&amp;T Inc.')).toBe('AT&T');
    expect(securityName('Corp.')).toBe('Corp.');
    expect(securityName(null)).toBe('');
  });
});

describe('readableTags', () => {
  it('keeps names and drops pipeline labels, lowercase words and repeats', () => {
    expect(
      readableTags(['semantic:negative', 'source_type', 'ems', 'Iran', '#Strait of Hormuz', 'iran', 'IRAN', 'Maersk']),
    ).toEqual(['Iran', 'Strait of Hormuz', 'Maersk']);
  });

  it('stops at the limit and copes with nothing', () => {
    expect(readableTags(['A1', 'B2', 'C3', 'D4', 'E5'], 2)).toEqual(['A1', 'B2']);
    expect(readableTags(undefined)).toEqual([]);
  });
});

describe('shownName for ships', () => {
  it('names a ship kept under its radio id by the last four digits', () => {
    expect(shownName('636019825', 'Vessel')).toBe('Ship 9825');
    expect(shownName('636019825')).toBe('Ship 9825');
  });

  it('leaves a nine-digit id of another kind alone', () => {
    expect(shownName('123456789', 'Company')).toBe('123456789');
  });
});
