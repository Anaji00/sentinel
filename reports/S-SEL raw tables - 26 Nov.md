# S-SEL results

Events 2026-08-24 to 2026-11-17; entry sessions 2026-08-27 to 2026-11-18 (59). Grouped day rows with a ticker in daily_bars: 91137; 16192 dropped as not eligible stocks that day.
Eligible control stocks per day: min 3985, median 4085, max 4197.

Producers: market_anomaly 32316 rows; headline 7428 rows; filing 6043 rows; options_flow 5464 rows; insider_trade 3240 rows; equity_block 3149 rows; earnings_reaction 1686 rows; earnings_report 1522 rows; trade_signal 829 rows; social_signal 751 rows; thirteen_f 416 rows; earnings_surprise 382 rows; regulatory_event 49 rows; insider_cluster 37 rows; ransomware 1 rows

Not judgeable (under 300 rows or 15 days at a horizon): insider_cluster, ransomware, regulatory_event, thirteen_f

### T1: does a higher score pick bigger moves? top third minus bottom third (20 cells)

| Producer | h | rows | days | excess vs all stocks (own units) | t | q | matched control | both halves | pass |
|---|---|---|---|---|---|---|---|---|---|
| earnings_reaction | 1 | 1685 | 28 | -0.071 | -0.95 | 0.629 | -0.023 | yes | fail |
| earnings_reaction | 5 | 1682 | 28 | +0.033 | +0.28 | 0.862 | +0.069 | no | fail |
| earnings_report | 1 | 1522 | 23 | +0.529 | +4.69 | 0.002 | +0.495 | yes | **PASS** |
| earnings_report | 5 | 1520 | 23 | +0.017 | +0.23 | 0.862 | +0.006 | no | fail |
| earnings_surprise | 1 | 382 | 19 | +0.075 | +0.73 | 0.729 | +0.099 | no | fail |
| earnings_surprise | 5 | 382 | 19 | +0.138 | +1.55 | 0.539 | +0.181 | yes | fail |
| equity_block | 1 | 3148 | 40 | -0.013 | -0.29 | 0.862 | -0.016 | no | fail |
| equity_block | 5 | 3147 | 40 | -0.017 | -0.39 | 0.862 | -0.011 | yes | fail |
| filing | 1 | 6038 | 41 | +0.071 | +0.89 | 0.629 | +0.084 | no | fail |
| filing | 5 | 6025 | 41 | -0.116 | -1.06 | 0.629 | -0.074 | no | fail |
| headline | 1 | 7427 | 57 | +0.050 | +1.58 | 0.539 | +0.039 | no | fail |
| headline | 5 | 7425 | 57 | +0.052 | +1.42 | 0.539 | +0.049 | yes | fail |
| insider_trade | 1 | 3240 | 33 | +0.098 | +2.01 | 0.524 | +0.073 | yes | fail |
| insider_trade | 5 | 3239 | 33 | +0.054 | +1.30 | 0.583 | +0.027 | yes | fail |
| market_anomaly | 1 | 32307 | 42 | +0.002 | +0.13 | 0.896 | +0.004 | no | fail |
| market_anomaly | 5 | 32283 | 42 | +0.029 | +1.74 | 0.539 | +0.024 | yes | fail |
| options_flow | 1 | 5462 | 45 | -0.039 | -0.94 | 0.629 | -0.028 | yes | fail |
| options_flow | 5 | 5460 | 45 | -0.016 | -0.33 | 0.862 | -0.008 | no | fail |
| social_signal | 1 | 751 | 31 | +0.236 | +0.90 | 0.629 | +0.228 | yes | fail |
| social_signal | 5 | 751 | 31 | +0.082 | +0.59 | 0.802 | +0.073 | no | fail |

### T2: does the event matter at all? all rows against random stocks (22 cells)

| Producer | h | rows | days | excess vs all stocks (own units) | t | q | matched control | both halves | pass |
|---|---|---|---|---|---|---|---|---|---|
| earnings_reaction | 1 | 1685 | 35 | -0.025 | -0.59 | 0.680 | -0.002 | no | fail |
| earnings_reaction | 5 | 1682 | 35 | -0.138 | -3.10 | 0.029 | -0.100 | yes | **PASS** |
| earnings_report | 1 | 1522 | 44 | +0.113 | +1.45 | 0.307 | +0.137 | yes | fail |
| earnings_report | 5 | 1520 | 44 | +0.129 | +1.73 | 0.268 | +0.161 | yes | fail |
| earnings_surprise | 1 | 382 | 32 | +0.297 | +3.19 | 0.029 | +0.304 | yes | **PASS** |
| earnings_surprise | 5 | 382 | 32 | +0.055 | +0.76 | 0.643 | +0.095 | no | fail |
| equity_block | 1 | 3148 | 49 | -0.035 | -1.69 | 0.268 | -0.012 | yes | fail |
| equity_block | 5 | 3147 | 49 | -0.030 | -1.09 | 0.516 | +0.002 | yes | fail |
| filing | 1 | 6038 | 45 | +0.009 | +0.25 | 0.888 | +0.030 | yes | fail |
| filing | 5 | 6025 | 45 | -0.010 | -0.17 | 0.908 | +0.016 | no | fail |
| headline | 1 | 7427 | 59 | -0.009 | -0.65 | 0.672 | +0.014 | no | fail |
| headline | 5 | 7425 | 59 | -0.045 | -2.70 | 0.040 | -0.009 | yes | **PASS** |
| insider_trade | 1 | 3240 | 38 | -0.090 | -4.31 | 0.003 | -0.044 | yes | **PASS** |
| insider_trade | 5 | 3239 | 38 | -0.121 | -2.88 | 0.036 | -0.057 | yes | **PASS** |
| market_anomaly | 1 | 32307 | 52 | +0.001 | +0.05 | 0.962 | +0.010 | no | fail |
| market_anomaly | 5 | 32283 | 52 | -0.042 | -1.89 | 0.238 | -0.023 | yes | fail |
| options_flow | 1 | 5462 | 46 | -0.017 | -0.73 | 0.643 | +0.032 | yes | fail |
| options_flow | 5 | 5460 | 46 | -0.023 | -0.89 | 0.596 | +0.040 | yes | fail |
| social_signal | 1 | 751 | 46 | -0.039 | -0.92 | 0.596 | +0.002 | no | fail |
| social_signal | 5 | 751 | 46 | -0.060 | -1.55 | 0.281 | -0.014 | no | fail |
| trade_signal | 1 | 829 | 25 | -0.058 | -1.62 | 0.281 | -0.014 | yes | fail |
| trade_signal | 5 | 829 | 25 | +0.019 | +0.25 | 0.888 | +0.087 | no | fail |

### T3a: direction, top third minus bottom third (20 cells)

| Producer | h | rows | days | excess vs all stocks (pp) | t | q | matched control | both halves | pass |
|---|---|---|---|---|---|---|---|---|---|
| earnings_reaction | 1 | 1685 | 28 | -0.391 | -0.91 | 0.698 | -0.268 | yes | fail |
| earnings_reaction | 5 | 1682 | 28 | +1.213 | +0.90 | 0.698 | +1.692 | no | fail |
| earnings_report | 1 | 1522 | 23 | -0.542 | -0.90 | 0.698 | -0.462 | yes | fail |
| earnings_report | 5 | 1520 | 23 | -1.429 | -1.58 | 0.698 | -1.290 | yes | fail |
| earnings_surprise | 1 | 382 | 19 | +0.934 | +1.08 | 0.698 | +0.955 | yes | fail |
| earnings_surprise | 5 | 382 | 19 | +0.388 | +0.73 | 0.731 | +0.208 | yes | fail |
| equity_block | 1 | 3148 | 40 | -0.049 | -0.31 | 0.889 | -0.018 | no | fail |
| equity_block | 5 | 3147 | 40 | +0.074 | +0.18 | 0.889 | +0.047 | no | fail |
| filing | 1 | 6038 | 41 | +0.309 | +1.44 | 0.698 | +0.303 | yes | fail |
| filing | 5 | 6025 | 41 | +1.267 | +2.34 | 0.491 | +1.313 | yes | fail |
| headline | 1 | 7427 | 57 | -0.127 | -0.65 | 0.737 | -0.159 | yes | fail |
| headline | 5 | 7425 | 57 | -0.549 | -1.28 | 0.698 | -0.609 | yes | fail |
| insider_trade | 1 | 3240 | 33 | -0.027 | -0.14 | 0.889 | -0.079 | no | fail |
| insider_trade | 5 | 3239 | 33 | +0.156 | +0.42 | 0.889 | -0.142 | no | fail |
| market_anomaly | 1 | 32307 | 42 | +0.014 | +0.25 | 0.889 | +0.019 | yes | fail |
| market_anomaly | 5 | 32283 | 42 | -0.053 | -0.17 | 0.889 | -0.088 | no | fail |
| options_flow | 1 | 5462 | 45 | +0.159 | +0.79 | 0.724 | +0.168 | yes | fail |
| options_flow | 5 | 5460 | 45 | -0.629 | -1.21 | 0.698 | -0.685 | no | fail |
| social_signal | 1 | 751 | 31 | -1.117 | -1.10 | 0.698 | -1.223 | no | fail |
| social_signal | 5 | 751 | 31 | -0.817 | -0.88 | 0.698 | -1.048 | yes | fail |

### T3b: direction, all rows (22 cells)

| Producer | h | rows | days | excess vs all stocks (pp) | t | q | matched control | both halves | pass |
|---|---|---|---|---|---|---|---|---|---|
| earnings_reaction | 1 | 1685 | 35 | +0.007 | +0.05 | 0.993 | +0.066 | no | fail |
| earnings_reaction | 5 | 1682 | 35 | +1.310 | +3.63 | 0.020 | +1.272 | yes | **PASS** |
| earnings_report | 1 | 1522 | 44 | +0.059 | +0.20 | 0.977 | -0.012 | no | fail |
| earnings_report | 5 | 1520 | 44 | +0.299 | +0.40 | 0.895 | -0.100 | no | fail |
| earnings_surprise | 1 | 382 | 32 | +0.968 | +1.99 | 0.245 | +0.866 | yes | fail |
| earnings_surprise | 5 | 382 | 32 | +2.288 | +2.17 | 0.206 | +1.924 | yes | fail |
| equity_block | 1 | 3148 | 49 | +0.122 | +1.53 | 0.362 | +0.060 | yes | fail |
| equity_block | 5 | 3147 | 49 | +0.510 | +1.84 | 0.267 | +0.255 | yes | fail |
| filing | 1 | 6038 | 45 | -0.076 | -0.79 | 0.725 | -0.072 | no | fail |
| filing | 5 | 6025 | 45 | -0.211 | -0.66 | 0.753 | -0.189 | no | fail |
| headline | 1 | 7427 | 59 | +0.069 | +0.79 | 0.725 | +0.052 | yes | fail |
| headline | 5 | 7425 | 59 | +0.371 | +2.80 | 0.050 | +0.232 | yes | **PASS** |
| insider_trade | 1 | 3240 | 38 | +0.166 | +1.60 | 0.362 | +0.183 | yes | fail |
| insider_trade | 5 | 3239 | 38 | +0.458 | +1.06 | 0.595 | +0.492 | yes | fail |
| market_anomaly | 1 | 32307 | 52 | +0.061 | +1.44 | 0.378 | +0.002 | yes | fail |
| market_anomaly | 5 | 32283 | 52 | +0.222 | +3.06 | 0.039 | +0.008 | yes | **PASS** |
| options_flow | 1 | 5462 | 46 | -0.055 | -0.43 | 0.895 | -0.080 | yes | fail |
| options_flow | 5 | 5460 | 46 | -0.421 | -0.74 | 0.725 | -0.497 | yes | fail |
| social_signal | 1 | 751 | 46 | +0.049 | +0.20 | 0.977 | +0.076 | no | fail |
| social_signal | 5 | 751 | 46 | -0.039 | -0.09 | 0.993 | -0.173 | no | fail |
| trade_signal | 1 | 829 | 25 | +0.002 | +0.01 | 0.993 | +0.028 | no | fail |
| trade_signal | 5 | 829 | 25 | +2.481 | +1.40 | 0.382 | +2.520 | yes | fail |

## Fixed score buckets (descriptive; day means of excess over all eligible stocks)

| Producer | h | bucket | rows | days | move, own units | absolute move, pp | signed move, pp |
|---|---|---|---|---|---|---|---|
| earnings_reaction | 1 | <0.3 | 113 | 18 | +0.067 | -0.01 | -0.04 |
| earnings_reaction | 1 | 0.3-0.5 | 323 | 32 | -0.012 | +0.01 | +0.12 |
| earnings_reaction | 1 | 0.5-0.65 | 254 | 26 | -0.058 | -0.03 | +0.02 |
| earnings_reaction | 1 | 0.65-0.8 | 254 | 26 | +0.062 | +0.33 | +0.04 |
| earnings_reaction | 1 | >=0.8 | 741 | 30 | -0.050 | +1.00 | +0.01 |
| earnings_reaction | 5 | <0.3 | 113 | 18 | -0.110 | -0.54 | -0.73 |
| earnings_reaction | 5 | 0.3-0.5 | 322 | 32 | -0.151 | -0.50 | +0.57 |
| earnings_reaction | 5 | 0.5-0.65 | 252 | 26 | -0.206 | -0.42 | +1.52 |
| earnings_reaction | 5 | 0.65-0.8 | 254 | 26 | -0.092 | +0.55 | +1.92 |
| earnings_reaction | 5 | >=0.8 | 741 | 30 | -0.081 | +2.82 | +2.49 |
| earnings_report | 1 | <0.3 | 862 | 38 | -0.100 | +0.11 | -0.35 |
| earnings_report | 1 | 0.3-0.5 | 660 | 30 | +0.532 | +1.87 | +0.16 |
| earnings_report | 5 | <0.3 | 860 | 38 | +0.058 | +1.35 | +0.34 |
| earnings_report | 5 | 0.3-0.5 | 660 | 30 | +0.296 | +2.55 | +0.18 |
| earnings_surprise | 1 | <0.3 | 246 | 28 | +0.330 | +0.91 | +0.61 |
| earnings_surprise | 1 | 0.3-0.5 | 76 | 21 | +0.137 | +1.34 | +1.25 |
| earnings_surprise | 1 | 0.5-0.65 | 12 | 8 | +0.375 | +1.39 | -0.23 |
| earnings_surprise | 1 | 0.65-0.8 | 18 | 11 | +0.348 | +1.61 | +1.24 |
| earnings_surprise | 1 | >=0.8 | 30 | 13 | +0.160 | +1.45 | -0.42 |
| earnings_surprise | 5 | <0.3 | 246 | 28 | -0.035 | +0.14 | +1.75 |
| earnings_surprise | 5 | 0.3-0.5 | 76 | 21 | +0.122 | +2.29 | +2.23 |
| earnings_surprise | 5 | 0.5-0.65 | 12 | 8 | -0.167 | +0.52 | +0.46 |
| earnings_surprise | 5 | 0.65-0.8 | 18 | 11 | +0.106 | +2.46 | +3.24 |
| earnings_surprise | 5 | >=0.8 | 30 | 13 | -0.097 | +3.54 | -2.26 |
| equity_block | 1 | 0.3-0.5 | 265 | 45 | +0.012 | +0.28 | +0.14 |
| equity_block | 1 | 0.5-0.65 | 605 | 48 | -0.030 | -0.05 | +0.36 |
| equity_block | 1 | 0.65-0.8 | 341 | 39 | -0.052 | -0.03 | +0.05 |
| equity_block | 1 | >=0.8 | 1937 | 42 | -0.015 | +0.03 | +0.07 |
| equity_block | 5 | 0.3-0.5 | 265 | 45 | +0.076 | +1.02 | -0.10 |
| equity_block | 5 | 0.5-0.65 | 604 | 48 | -0.017 | +0.00 | +0.61 |
| equity_block | 5 | 0.65-0.8 | 341 | 39 | -0.038 | -0.35 | +0.68 |
| equity_block | 5 | >=0.8 | 1937 | 42 | -0.038 | +0.03 | +0.64 |
| filing | 1 | <0.3 | 1513 | 42 | -0.032 | +0.09 | -0.24 |
| filing | 1 | 0.3-0.5 | 834 | 36 | -0.052 | +0.74 | +0.12 |
| filing | 1 | 0.5-0.65 | 995 | 38 | -0.023 | +0.36 | -0.25 |
| filing | 1 | 0.65-0.8 | 75 | 26 | -0.002 | +1.15 | -1.34 |
| filing | 1 | >=0.8 | 2621 | 42 | +0.051 | +0.70 | +0.09 |
| filing | 5 | <0.3 | 1512 | 42 | +0.025 | +0.32 | -0.81 |
| filing | 5 | 0.3-0.5 | 830 | 36 | -0.101 | +0.98 | -0.14 |
| filing | 5 | 0.5-0.65 | 991 | 38 | -0.093 | +0.60 | -0.34 |
| filing | 5 | 0.65-0.8 | 74 | 26 | -0.211 | +1.49 | -1.78 |
| filing | 5 | >=0.8 | 2618 | 42 | -0.085 | +1.13 | +0.61 |
| headline | 1 | 0.3-0.5 | 1295 | 58 | -0.000 | +0.22 | +0.08 |
| headline | 1 | 0.5-0.65 | 4416 | 59 | -0.036 | +0.12 | +0.08 |
| headline | 1 | 0.65-0.8 | 1018 | 55 | -0.000 | +0.16 | -0.10 |
| headline | 1 | >=0.8 | 698 | 55 | +0.039 | -0.00 | +0.02 |
| headline | 5 | 0.3-0.5 | 1295 | 58 | -0.071 | +0.07 | +0.14 |
| headline | 5 | 0.5-0.65 | 4414 | 59 | -0.048 | +0.25 | +0.48 |
| headline | 5 | 0.65-0.8 | 1018 | 55 | -0.016 | +0.77 | -0.37 |
| headline | 5 | >=0.8 | 698 | 55 | -0.024 | -0.31 | -0.12 |
| insider_trade | 1 | <0.3 | 2305 | 38 | -0.117 | +0.14 | +0.19 |
| insider_trade | 1 | 0.3-0.5 | 256 | 32 | -0.024 | +0.04 | -0.10 |
| insider_trade | 1 | 0.5-0.65 | 547 | 33 | -0.052 | +0.18 | +0.04 |
| insider_trade | 1 | 0.65-0.8 | 50 | 23 | -0.183 | +0.18 | -0.05 |
| insider_trade | 1 | >=0.8 | 82 | 23 | -0.146 | +0.00 | +0.24 |
| insider_trade | 5 | <0.3 | 2304 | 38 | -0.130 | +0.48 | +0.37 |
| insider_trade | 5 | 0.3-0.5 | 256 | 32 | -0.164 | -0.07 | -0.18 |
| insider_trade | 5 | 0.5-0.65 | 547 | 33 | -0.124 | +0.35 | +0.44 |
| insider_trade | 5 | 0.65-0.8 | 50 | 23 | -0.130 | +0.65 | +2.30 |
| insider_trade | 5 | >=0.8 | 82 | 23 | -0.194 | -0.07 | -1.24 |
| market_anomaly | 1 | <0.3 | 8587 | 42 | -0.013 | -0.04 | +0.06 |
| market_anomaly | 1 | 0.3-0.5 | 14033 | 47 | -0.005 | -0.04 | +0.01 |
| market_anomaly | 1 | 0.5-0.65 | 5588 | 50 | -0.013 | -0.15 | +0.08 |
| market_anomaly | 1 | 0.65-0.8 | 1214 | 49 | +0.055 | +0.15 | +0.03 |
| market_anomaly | 1 | >=0.8 | 2885 | 50 | -0.025 | -0.21 | +0.13 |
| market_anomaly | 5 | <0.3 | 8580 | 42 | -0.028 | -0.09 | +0.30 |
| market_anomaly | 5 | 0.3-0.5 | 14024 | 47 | -0.028 | -0.14 | +0.16 |
| market_anomaly | 5 | 0.5-0.65 | 5583 | 50 | -0.011 | -0.39 | +0.25 |
| market_anomaly | 5 | 0.65-0.8 | 1214 | 49 | +0.019 | +0.24 | +0.42 |
| market_anomaly | 5 | >=0.8 | 2882 | 50 | +0.009 | -0.44 | +0.64 |
| options_flow | 1 | <0.3 | 3553 | 45 | -0.010 | +0.38 | -0.09 |
| options_flow | 1 | 0.3-0.5 | 793 | 45 | -0.093 | +0.33 | -0.28 |
| options_flow | 1 | 0.5-0.65 | 422 | 44 | -0.021 | +0.31 | -0.32 |
| options_flow | 1 | 0.65-0.8 | 179 | 37 | -0.050 | +0.75 | -0.17 |
| options_flow | 1 | >=0.8 | 515 | 41 | -0.005 | +0.29 | -0.08 |
| options_flow | 5 | <0.3 | 3552 | 45 | -0.052 | +0.77 | -0.32 |
| options_flow | 5 | 0.3-0.5 | 793 | 45 | -0.124 | +0.71 | -0.57 |
| options_flow | 5 | 0.5-0.65 | 421 | 44 | +0.009 | +1.39 | -1.32 |
| options_flow | 5 | 0.65-0.8 | 179 | 37 | +0.005 | +2.15 | -0.82 |
| options_flow | 5 | >=0.8 | 515 | 41 | +0.057 | +1.09 | -0.79 |
| social_signal | 1 | 0.3-0.5 | 301 | 40 | -0.074 | +0.24 | +0.52 |
| social_signal | 1 | 0.5-0.65 | 253 | 43 | -0.060 | -0.01 | +0.19 |
| social_signal | 1 | 0.65-0.8 | 88 | 25 | -0.201 | -0.18 | -0.45 |
| social_signal | 1 | >=0.8 | 109 | 34 | +0.154 | +0.72 | -0.50 |
| social_signal | 5 | 0.3-0.5 | 301 | 40 | -0.098 | +0.54 | -0.01 |
| social_signal | 5 | 0.5-0.65 | 253 | 43 | -0.137 | -0.11 | -0.11 |
| social_signal | 5 | 0.65-0.8 | 88 | 25 | -0.116 | -0.20 | +0.02 |
| social_signal | 5 | >=0.8 | 109 | 34 | +0.216 | +2.47 | -1.99 |
| trade_signal | 1 | 0.5-0.65 | 284 | 14 | +0.025 | +0.71 | -0.78 |
| trade_signal | 1 | 0.65-0.8 | 543 | 24 | -0.074 | +0.20 | +0.30 |
| trade_signal | 1 | >=0.8 | 2 | 2 | -0.217 | -0.04 | -0.03 |
| trade_signal | 5 | 0.5-0.65 | 284 | 14 | +0.106 | +4.58 | +3.53 |
| trade_signal | 5 | 0.65-0.8 | 543 | 24 | +0.031 | +1.65 | +1.98 |
| trade_signal | 5 | >=0.8 | 2 | 2 | -0.593 | -2.68 | +1.60 |

## By type and source (secondary, same tests, own BH families; not part of the registered verdict)

### T1 by source (34 cells)

| Producer | h | rows | days | excess vs all stocks (own units) | t | q | matched control | both halves | pass |
|---|---|---|---|---|---|---|---|---|---|
| earnings_reaction / sentinel_earnings_reaction | 1 | 1685 | 28 | -0.071 | -0.95 | 0.849 | -0.023 | yes | fail |
| earnings_reaction / sentinel_earnings_reaction | 5 | 1682 | 28 | +0.033 | +0.28 | 0.870 | +0.069 | no | fail |
| earnings_report / finnhub_earnings | 1 | 1522 | 23 | +0.529 | +4.69 | 0.004 | +0.495 | yes | **PASS** |
| earnings_report / finnhub_earnings | 5 | 1520 | 23 | +0.017 | +0.23 | 0.870 | +0.006 | no | fail |
| earnings_surprise / finnhub_earnings | 1 | 382 | 19 | +0.075 | +0.73 | 0.870 | +0.099 | no | fail |
| earnings_surprise / finnhub_earnings | 5 | 382 | 19 | +0.138 | +1.55 | 0.671 | +0.181 | yes | fail |
| equity_block / alpaca_extended_hours | 1 | 2181 | 34 | +0.044 | +0.49 | 0.870 | +0.036 | yes | fail |
| equity_block / alpaca_extended_hours | 5 | 2180 | 34 | -0.039 | -0.59 | 0.870 | -0.024 | no | fail |
| equity_block / finnhub_equities | 1 | 1413 | 33 | +0.042 | +0.56 | 0.870 | +0.037 | no | fail |
| equity_block / finnhub_equities | 5 | 1413 | 33 | -0.028 | -0.28 | 0.870 | -0.008 | yes | fail |
| filing / sec_13d | 1 | 1665 | 29 | +0.021 | +0.40 | 0.870 | +0.010 | no | fail |
| filing / sec_13d | 5 | 1662 | 29 | -0.042 | -1.16 | 0.849 | -0.052 | yes | fail |
| filing / sec_edgar | 1 | 4346 | 42 | -0.019 | -0.29 | 0.870 | +0.016 | no | fail |
| filing / sec_edgar | 5 | 4336 | 42 | -0.063 | -0.81 | 0.849 | -0.007 | no | fail |
| headline / cnbc_world | 1 | 517 | 34 | -0.061 | -0.82 | 0.849 | -0.040 | yes | fail |
| headline / cnbc_world | 5 | 517 | 34 | -0.043 | -0.36 | 0.870 | +0.007 | no | fail |
| headline / guardian_world | 1 | 336 | 33 | +0.036 | +0.43 | 0.870 | +0.049 | no | fail |
| headline / guardian_world | 5 | 335 | 33 | +0.394 | +2.51 | 0.293 | +0.407 | yes | fail |
| headline / scmp_markets | 1 | 302 | 33 | -0.054 | -0.26 | 0.870 | -0.007 | no | fail |
| headline / scmp_markets | 5 | 302 | 33 | +0.221 | +1.18 | 0.849 | +0.233 | no | fail |
| headline / seekingalpha_currents | 1 | 2107 | 28 | -0.130 | -1.90 | 0.460 | -0.141 | yes | fail |
| headline / seekingalpha_currents | 5 | 2107 | 28 | -0.017 | -0.44 | 0.870 | -0.025 | no | fail |
| headline / yahoo_finance | 1 | 1893 | 29 | +0.034 | +0.89 | 0.849 | +0.039 | yes | fail |
| headline / yahoo_finance | 5 | 1893 | 29 | -0.031 | -0.60 | 0.870 | -0.007 | yes | fail |
| insider_trade / sec_form4 | 1 | 3240 | 33 | +0.098 | +2.01 | 0.445 | +0.073 | yes | fail |
| insider_trade / sec_form4 | 5 | 3239 | 33 | +0.054 | +1.30 | 0.849 | +0.027 | yes | fail |
| market_anomaly / alpaca_quant_radar | 1 | 31990 | 42 | -0.002 | -0.15 | 0.909 | -0.000 | no | fail |
| market_anomaly / alpaca_quant_radar | 5 | 31966 | 42 | +0.024 | +1.63 | 0.627 | +0.019 | yes | fail |
| market_anomaly / finra_short_volume | 1 | 576 | 28 | -0.003 | -0.04 | 0.965 | -0.023 | no | fail |
| market_anomaly / finra_short_volume | 5 | 576 | 28 | +0.205 | +2.25 | 0.374 | +0.151 | yes | fail |
| options_flow / alpaca_options | 1 | 5462 | 45 | -0.039 | -0.94 | 0.849 | -0.028 | yes | fail |
| options_flow / alpaca_options | 5 | 5460 | 45 | -0.016 | -0.33 | 0.870 | -0.008 | no | fail |
| social_signal / reddit | 1 | 514 | 22 | +0.084 | +1.10 | 0.849 | +0.101 | yes | fail |
| social_signal / reddit | 5 | 514 | 22 | +0.073 | +1.06 | 0.849 | +0.066 | no | fail |

### T2 by source (40 cells)

| Producer | h | rows | days | excess vs all stocks (own units) | t | q | matched control | both halves | pass |
|---|---|---|---|---|---|---|---|---|---|
| earnings_reaction / sentinel_earnings_reaction | 1 | 1685 | 35 | -0.025 | -0.59 | 0.696 | -0.002 | no | fail |
| earnings_reaction / sentinel_earnings_reaction | 5 | 1682 | 35 | -0.138 | -3.10 | 0.031 | -0.100 | yes | **PASS** |
| earnings_report / finnhub_earnings | 1 | 1522 | 44 | +0.113 | +1.45 | 0.279 | +0.137 | yes | fail |
| earnings_report / finnhub_earnings | 5 | 1520 | 44 | +0.129 | +1.73 | 0.201 | +0.161 | yes | fail |
| earnings_surprise / finnhub_earnings | 1 | 382 | 32 | +0.297 | +3.19 | 0.031 | +0.304 | yes | **PASS** |
| earnings_surprise / finnhub_earnings | 5 | 382 | 32 | +0.055 | +0.76 | 0.645 | +0.095 | no | fail |
| equity_block / alpaca_extended_hours | 1 | 2181 | 39 | -0.025 | -0.85 | 0.614 | +0.001 | yes | fail |
| equity_block / alpaca_extended_hours | 5 | 2180 | 39 | -0.013 | -0.34 | 0.839 | +0.016 | no | fail |
| equity_block / finnhub_equities | 1 | 1413 | 49 | -0.060 | -2.43 | 0.076 | -0.036 | yes | **PASS** |
| equity_block / finnhub_equities | 5 | 1413 | 49 | -0.061 | -2.18 | 0.102 | -0.027 | yes | fail |
| filing / filing_extract | 1 | 550 | 19 | +0.102 | +1.98 | 0.168 | +0.140 | yes | fail |
| filing / filing_extract | 5 | 550 | 19 | -0.084 | -3.13 | 0.033 | -0.027 | yes | **PASS** |
| filing / sec_13d | 1 | 1665 | 31 | -0.117 | -3.53 | 0.018 | -0.057 | yes | **PASS** |
| filing / sec_13d | 5 | 1662 | 31 | -0.113 | -3.95 | 0.009 | -0.051 | yes | **PASS** |
| filing / sec_edgar | 1 | 4346 | 45 | +0.029 | +0.82 | 0.616 | +0.044 | yes | fail |
| filing / sec_edgar | 5 | 4336 | 45 | -0.009 | -0.16 | 0.921 | +0.010 | no | fail |
| headline / alpaca_news | 1 | 2370 | 25 | +0.002 | +0.07 | 0.944 | +0.044 | no | fail |
| headline / alpaca_news | 5 | 2369 | 25 | -0.050 | -2.27 | 0.102 | -0.002 | yes | fail |
| headline / cnbc_world | 1 | 517 | 50 | -0.060 | -1.79 | 0.191 | -0.041 | yes | fail |
| headline / cnbc_world | 5 | 517 | 50 | -0.044 | -1.78 | 0.191 | -0.023 | yes | fail |
| headline / guardian_world | 1 | 336 | 52 | -0.045 | -1.20 | 0.392 | -0.022 | yes | fail |
| headline / guardian_world | 5 | 335 | 52 | -0.085 | -2.16 | 0.102 | -0.037 | yes | fail |
| headline / scmp_markets | 1 | 302 | 51 | -0.032 | -0.61 | 0.696 | -0.025 | no | fail |
| headline / scmp_markets | 5 | 302 | 51 | -0.023 | -0.44 | 0.780 | +0.006 | no | fail |
| headline / seekingalpha_currents | 1 | 2107 | 31 | +0.042 | +1.53 | 0.258 | +0.077 | yes | fail |
| headline / seekingalpha_currents | 5 | 2107 | 31 | -0.050 | -2.92 | 0.033 | -0.015 | yes | **PASS** |
| headline / yahoo_finance | 1 | 1893 | 29 | -0.067 | -2.25 | 0.102 | -0.033 | no | fail |
| headline / yahoo_finance | 5 | 1893 | 29 | -0.040 | -1.55 | 0.258 | +0.015 | no | fail |
| insider_trade / sec_form4 | 1 | 3240 | 38 | -0.090 | -4.31 | 0.005 | -0.044 | yes | **PASS** |
| insider_trade / sec_form4 | 5 | 3239 | 38 | -0.121 | -2.88 | 0.033 | -0.057 | yes | **PASS** |
| market_anomaly / alpaca_quant_radar | 1 | 31990 | 50 | -0.001 | -0.13 | 0.921 | +0.015 | no | fail |
| market_anomaly / alpaca_quant_radar | 5 | 31966 | 50 | -0.017 | -1.38 | 0.301 | +0.004 | yes | fail |
| market_anomaly / finra_short_volume | 1 | 576 | 31 | +0.022 | +0.45 | 0.780 | +0.032 | no | fail |
| market_anomaly / finra_short_volume | 5 | 576 | 31 | -0.033 | -0.68 | 0.666 | -0.023 | no | fail |
| options_flow / alpaca_options | 1 | 5462 | 46 | -0.017 | -0.73 | 0.645 | +0.032 | yes | fail |
| options_flow / alpaca_options | 5 | 5460 | 46 | -0.023 | -0.89 | 0.607 | +0.040 | yes | fail |
| social_signal / reddit | 1 | 514 | 33 | -0.018 | -0.23 | 0.884 | +0.051 | yes | fail |
| social_signal / reddit | 5 | 514 | 33 | -0.114 | -2.83 | 0.036 | -0.043 | yes | **PASS** |
| trade_signal / signal_engine | 1 | 829 | 25 | -0.058 | -1.62 | 0.247 | -0.014 | yes | fail |
| trade_signal / signal_engine | 5 | 829 | 25 | +0.019 | +0.25 | 0.884 | +0.087 | no | fail |

## Agent calls (descriptive, calls dated before 18 Nov)

graded calls 4390; with a correlation_id 254; resolved to stored events 240; with a same-ticker event in the prior 24 h (proxy) 3547
trigger event types of lineage calls: {'vessel_position': 52, 'vessel_sts': 28, 'flight_anomaly': 28, 'vessel_dark': 25, 'headline': 19, 'equity_block': 16, 'crypto_transfer': 13, 'market_anomaly': 13}
event types present in the lineage calls' clusters: {'vessel_position': 90, 'vessel_dark': 76, 'flight_anomaly': 68, 'vessel_sts': 47, 'headline': 47, 'equity_block': 34, 'market_anomaly': 27, 'social_signal': 20}
lineage calls by agent: {'adversarial_wargamer': 158, 'adversarial_wargamer_v2_hosted': 60, None: 20, 'stock_correlation_agent.baseline': 2}

**lineage (max score in the cluster)**

| score third | calls | days | score range | hit rate | signed beta-adj excess, day mean (pp) | t |
|---|---|---|---|---|---|---|
| bottom | 80 | 10 | 0.43-0.82 | 67.5% | n/a | n/a |
| middle | 81 | 10 | 0.82-0.96 | 70.4% | n/a | n/a |
| top | 79 | 9 | 0.96-1.00 | 64.6% | n/a | n/a |

**proxy (max same-ticker score, prior 24 h)**

| score third | calls | days | score range | hit rate | signed beta-adj excess, day mean (pp) | t |
|---|---|---|---|---|---|---|
| bottom | 1183 | 33 | 0.00-0.46 | 47.8% | -1.29 | -1.58 |
| middle | 1147 | 41 | 0.46-0.70 | 47.4% | +0.23 | +0.81 |
| top | 1217 | 43 | 0.70-1.00 | 48.9% | -0.20 | -0.71 |
