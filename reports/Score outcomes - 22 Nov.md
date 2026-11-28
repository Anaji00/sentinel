# Score outcomes, events from 2026-10-14 to 2026-11-13 (313575 scored events; 50 producers with at least 200)

Outcome: |5-session move| / (sd of the 60 prior daily log returns x sqrt(5)), from `daily_bars`. rho = Spearman of the stored score with it; interval from 1,000 resamples of dates (stride-sampled above 30,000 rows). Top decile = mean outcome of the top 10% by score (ties as a group mean) against all rows. Producers whose entities are not stocks show no outcome.

| Type | Source | n | distinct | top value (share) | at 0.8+ | with outcome | rho [95%] | top decile / all |
|---|---|---|---|---|---|---|---|---|
| vessel_position | aisstream | 69446 | 695 | 0.000 (19%) | 57.4% | 0 | n/a | n/a |
| prediction_market_trade | kalshi | 55277 | 840 | 0.300 (55%) | 7.3% | 0 | n/a | n/a |
| market_anomaly | coinbase_candles | 42194 | 906 | 0.167 (0%) | 1.0% | 0 | n/a | n/a |
| market_anomaly | alpaca_quant_radar | 29957 | 597 | 0.500 (9%) | 0.1% | 29904 | +0.014 [-0.014, +0.042] | 1.02 / 0.98 |
| vessel_dark | gap_detector | 22041 | 808 | 0.936 (2%) | 10.3% | 0 | n/a | n/a |
| filing | sec_edgar | 10465 | 22 | 0.200 (50%) | 36.0% | 9992 | +0.063 [-0.002, +0.122] | 1.25 / 1.14 |
| options_flow | alpaca_options | 8544 | 786 | 0.500 (2%) | 2.6% | 8540 | +0.032 [-0.017, +0.087] | 1.25 / 1.06 |
| equity_block | finnhub_equities | 8271 | 647 | 0.500 (27%) | 17.9% | 8271 | +0.055 [-0.055, +0.157] | 1.06 / 1.05 |
| headline | seekingalpha_currents | 8249 | 479 | 0.436 (1%) | 1.1% | 4234 | +0.012 [-0.045, +0.082] | 1.12 / 1.11 |
| vessel_sts | aisstream | 8110 | 62 | 0.780 (99%) | 0.3% | 0 | n/a | n/a |
| headline | alpaca_news | 4746 | 1 | 0.500 (100%) | 0.0% | 3828 | +0.000 [+0.000, +0.000] | 1.16 / 1.16 |
| insider_trade | sec_form4 | 4677 | 550 | 0.145 (17%) | 1.7% | 4313 | +0.013 [-0.020, +0.046] | 0.81 / 0.97 |
| social_signal | telegram | 4518 | 592 | 0.995 (10%) | 20.3% | 602 | +0.102 [-0.044, +0.244] | 1.42 / 1.07 |
| social_signal | reddit | 2458 | 365 | 0.413 (3%) | 6.7% | 773 | +0.074 [-0.025, +0.169] | 1.20 / 1.30 |
| earnings_reaction | sentinel_earnings_reaction | 2285 | 703 | 1.000 (13%) | 47.1% | 2279 | -0.055 [-0.111, +0.014] | 0.85 / 0.93 |
| headline | aljazeera | 2225 | 469 | 0.995 (6%) | 10.8% | 350 | -0.040 [-0.158, +0.073] | 0.99 / 1.03 |
| prediction_market_trade | polymarket | 2100 | 647 | 0.995 (1%) | 29.0% | 0 | n/a | n/a |
| vessel_spoof | aisstream | 1924 | 2 | 0.820 (98%) | 97.8% | 0 | n/a | n/a |
| filing | sec_13d | 1877 | 37 | 0.250 (45%) | 5.0% | 1718 | -0.007 [-0.041, +0.038] | 1.08 / 1.02 |
| headline | scmp_markets | 1774 | 484 | 0.995 (6%) | 15.7% | 429 | +0.073 [-0.059, +0.173] | 0.97 / 1.03 |
| headline | guardian_world | 1773 | 483 | 0.995 (5%) | 11.0% | 501 | +0.113 [-0.007, +0.227] | 0.87 / 0.97 |
| equity_block | alpaca_extended_hours | 1751 | 492 | 0.500 (26%) | 38.5% | 1750 | +0.026 [-0.042, +0.098] | 0.98 / 0.90 |
| headline | yahoo_finance | 1220 | 317 | 0.475 (1%) | 1.6% | 747 | +0.044 [-0.033, +0.154] | 1.21 / 1.09 |
| headline | cnbc_world | 1176 | 394 | 0.995 (2%) | 6.1% | 505 | +0.127 [+0.003, +0.242] | 1.36 / 1.00 |
| earnings_report | finnhub_earnings | 1145 | 9 | 0.231 (60%) | 0.0% | 1143 | +0.005 [-0.082, +0.098] | 1.12 / 1.11 |
| trade_signal | signal_engine | 1143 | 70 | 0.678 (12%) | 0.3% | 1143 | +0.059 [-0.042, +0.160] | 0.87 / 1.05 |
| headline | france24 | 1110 | 357 | 0.995 (3%) | 11.2% | 224 | -0.064 [-0.182, +0.088] | 0.68 / 0.98 |
| headline | hellenic_shipping | 1060 | 403 | 0.995 (6%) | 11.5% | 382 | +0.138 [+0.011, +0.263] | 1.51 / 1.06 |
| headline | zerohedge | 970 | 278 | 0.850 (8%) | 19.3% | 236 | +0.106 [-0.023, +0.225] | 1.22 / 0.94 |
| headline | al_monitor | 722 | 320 | 0.995 (31%) | 44.6% | 124 | n/a | 1.15 / 1.02 |
| crypto_liquidation | okx_swap | 681 | 218 | 0.900 (53%) | 59.5% | 681 | +0.034 [-0.062, +0.134] | 0.95 / 0.91 |
| headline | nikkei_asia | 630 | 215 | 0.400 (1%) | 3.3% | 155 | n/a | 0.97 / 1.09 |
| headline | ft_markets | 580 | 253 | 0.850 (2%) | 9.7% | 197 | n/a | 1.45 / 1.08 |
| headline | bbc_world | 569 | 239 | 0.415 (1%) | 4.0% | 100 | n/a | 1.22 / 0.92 |
| filing | filing_extract | 551 | 2 | 0.300 (72%) | 0.0% | 548 | +0.111 [+0.021, +0.168] | 1.25 / 1.06 |
| headline | nyt_world | 511 | 220 | 0.850 (2%) | 8.2% | 30 | n/a | n/a |
| headline | oilprice | 480 | 247 | 0.995 (28%) | 40.2% | 177 | n/a | 1.22 / 1.11 |
| market_anomaly | finra_short_volume | 442 | 177 | 0.950 (21%) | 75.1% | 442 | -0.006 [-0.113, +0.089] | 1.00 / 1.00 |
| headline | maritime_exec | 401 | 238 | 0.995 (5%) | 12.7% | 98 | n/a | 1.38 / 0.88 |
| headline | realclear_defense | 391 | 205 | 0.800 (2%) | 10.2% | 97 | n/a | 1.46 / 1.39 |
| headline | cointelegraph | 390 | 216 | 0.430 (2%) | 1.5% | 107 | n/a | 1.68 / 1.07 |
| headline | coindesk | 385 | 232 | 0.577 (1%) | 1.8% | 98 | n/a | 1.06 / 1.09 |
| headline | decrypt | 357 | 227 | 0.613 (1%) | 3.9% | 165 | n/a | 0.88 / 1.03 |
| headline | splash247 | 346 | 219 | 0.995 (5%) | 10.1% | 102 | n/a | 1.42 / 1.05 |
| supply_chain_metric | copernicus_sentinel1 | 342 | 22 | 0.000 (82%) | 5.6% | 0 | n/a | n/a |
| earnings_surprise | finnhub_earnings | 317 | 240 | 0.012 (2%) | 8.8% | 317 | +0.119 [-0.095, +0.280] | 1.49 / 1.20 |
| headline | hacker_news | 281 | 199 | 0.475 (1%) | 8.5% | 135 | n/a | 1.71 / 1.12 |
| headline | bbc_business | 260 | 144 | 0.433 (2%) | 0.8% | 72 | n/a | 0.96 / 0.96 |
| headline | bleeping_comp | 219 | 162 | 0.559 (2%) | 4.6% | 92 | n/a | 0.90 / 0.87 |
| headline | gcaptain | 216 | 142 | 0.850 (9%) | 18.5% | 52 | n/a | 1.49 / 1.05 |

2018 events from producers with fewer than 200 events in the window are not listed.

Reading note (22 Nov): almost every producer's rho has an interval that includes zero; the exceptions are small (`cnbc_world` +0.127, `hellenic_shipping` +0.138). The two large stock producers closest to the decision, `filing` sec_edgar (+0.063 [-0.002, +0.122]) and `equity_block` finnhub (+0.055 [-0.055, +0.157]), are not distinguishable from no information over this window. Crypto, vessel and prediction producers have no price outcome here.
