/** What each 8-K item number means, in plain words. */
const ITEMS: Record<string, string> = {
  '1.01': 'New major agreement',
  '1.02': 'Major agreement ended',
  '1.03': 'Bankruptcy',
  '1.05': 'Cyber incident',
  '2.01': 'Purchase or sale completed',
  '2.02': 'Results',
  '2.03': 'New debt',
  '2.04': 'Debt due early',
  '2.05': 'Restructuring',
  '2.06': 'Write-down',
  '3.01': 'Delisting notice',
  '3.02': 'Shares sold privately',
  '3.03': 'Shareholder rights changed',
  '4.01': 'Auditor changed',
  '4.02': 'Past accounts can no longer be relied on',
  '5.01': 'Change of control',
  '5.02': 'Director or officer change',
  '5.03': 'Company rules changed',
  '5.07': 'Shareholder vote',
  '7.01': 'Shared with investors',
  '8.01': 'Other news',
};

export function itemName(item: string): string {
  return ITEMS[item] ?? `Item ${item}`;
}
