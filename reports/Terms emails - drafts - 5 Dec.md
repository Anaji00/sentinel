# Draft emails on data terms, 5 December 2026

Drafts only. Nothing has been sent. Fill the bracketed parts, and send from your own address. Neither email should say Sentinel is sold or shown to others, because
it is not. Both are plain questions; neither admits a breach.

## 1. To Alpaca: `marketdata@alpaca.markets`

**Subject:** Which agreement governs my free market data, and does a paper-only account get SIP history?

Hello,

I use an Alpaca paper trading account with the free (Basic) market data plan for private research. I run software on my own computer that reads market data
through the API, stores daily history, and does analysis, including automated analysis. Nobody else has access to the data or the software.

I read your Master Market Data Services User Agreement (last updated 19 October 2026). Its section 2(b) says data that comes with a brokerage account stays
under the brokerage agreements unless you notify me. Could you tell me:

1. Which agreement governs my free-plan data: that agreement, or the Customer Agreement and Terms and Conditions?
2. Is a paper-only account a "Brokerage Account" for that purpose?
3. Your paper trading page says paper-only accounts are entitled to IEX data only. My account can retrieve consolidated (SIP) daily history older than 15
   minutes. Is that permitted for my account type?
4. Section 9(i) of the Master Agreement restricts giving market data to AI tools and using it to evaluate AI tools. If it applied to me, would prices
   or price-derived statistics in prompts to a hosted language model, or grading a model's forecasts against stored prices, fall under it?
5. Do I need to do anything (notice, a form, an upgrade) to keep using the data this way?

Thank you,
[your name]
[your Alpaca account email, if you choose to give it]

## 2. To FINRA: `finradata@finra.org` or the contact on developer.finra.org (check which is current)

**Subject:** Automated use of the daily short sale volume files and the consolidated short interest API

Hello,

I do private, non-commercial research on US equities. I would like to confirm that I am using FINRA data as intended.

1. **Daily short sale volume files** (`cdn.finra.org/equity/regsho/daily/CNMSshvol{date}.txt`): the page for these files states no terms. May I download
   them automatically once a day and keep a copy for my own research? Your website terms prohibit robots and storing content without consent, so I
   want to be sure those terms do not apply to the files.
2. **Consolidated short interest** (`otcMarket` group, `consolidatedShortInterest`): I understand the equity data terms require API credentials and
   non-commercial use. I will create an individual account and a Public credential. Is that the right route for private research that stores the
   semi-monthly values in a local database?
3. Is attribution required, and in what wording?

Thank you,
[your name]

## 3. To Nasdaq (optional): `DataOps@nasdaqomx.com` or the contact on nasdaqtrader.com

**Subject:** Automated download of the Regulation SHO threshold list

Hello,

The Reg SHO threshold list page (`nasdaqtrader.com/trader.aspx?id=regshothreshold`) offers a dated text file each day. Your site terms say content may not
be copied or stored without written consent beyond limited personal copies. May I download this file daily by script and keep a private copy for
non-commercial research? If not, is there a permitted route?

Thank you,
[your name]

## Notes

- Keep any reply with the date. If a source says no, the matching switch is: FINRA short interest, add the credential; FINRA daily files and the Nasdaq
  list, stop collecting (the model's short-volume inputs would then need a decision, because they come from the FINRA files).
- A reply from a support desk is not a licence. If an answer matters (for example, before Sentinel is shown to anyone), ask for it in writing and keep it.
