import asyncio
import sys
import logging

import asyncpg

from shared.db import get_timescale

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("db.migrate")

# Centralized migrations list.
# 0001 is handled by init.sql on fresh container startup.
MIGRATIONS = [
    {
        "version": "0001_initial_schema",
        "sql": None,
        "transactional": True
    },
    {
        "version": "0002_add_trace_id",
        "sql": """
            ALTER TABLE events ADD COLUMN IF NOT EXISTS trace_id UUID;
            ALTER TABLE correlations ADD COLUMN IF NOT EXISTS trace_id UUID;
            ALTER TABLE scenarios ADD COLUMN IF NOT EXISTS trace_id UUID;
        """,
        "transactional": True
    },
    {
        "version": "0003_add_lat_lon_columns",
        "sql": """
            ALTER TABLE events ADD COLUMN IF NOT EXISTS latitude FLOAT;
            ALTER TABLE events ADD COLUMN IF NOT EXISTS longitude FLOAT;
        """,
        "transactional": True
    },
    {
        "version": "0004_create_tradfi_bars_hypertable",
        "sql": """
            -- ── TRADFI BARS HYPERTABLE (§2.1) ───────────────────────────────────
            -- Durable equity-bar history across sessions
            CREATE TABLE IF NOT EXISTS tradfi_bars (
                ticker TEXT NOT NULL,
                time TIMESTAMPTZ NOT NULL,
                open DOUBLE PRECISION NOT NULL,
                high DOUBLE PRECISION NOT NULL,
                low DOUBLE PRECISION NOT NULL,
                close DOUBLE PRECISION NOT NULL,
                volume DOUBLE PRECISION NOT NULL,
                session TEXT DEFAULT 'REGULAR',
                PRIMARY KEY (ticker, time)
            );

            SELECT create_hypertable('tradfi_bars', 'time', if_not_exists => TRUE);
            CREATE INDEX IF NOT EXISTS tradfi_bars_ticker_time_idx ON tradfi_bars(ticker, time DESC);
        """,
        "transactional": True
    },
    {
        "version": "0005_create_tradfi_bars_continuous_aggregates",
        "sql": """
            -- ─────────────────────────────────────────────────────────────────────────────
            -- RECONCILIATION OF MULTI-TIMEFRAME CANDLE ARCHITECTURE (§2.5):
            -- Redis / Lua multi-timeframe candle aggregator serves exclusively as the low-latency
            -- hot path for UI/chart rendering.
            -- TimescaleDB Continuous Aggregates (tradfi_bars_5m, 15m, 1h, 1d, 1w, 1mth) and the
            -- rolling Z-score view (tradfi_bars_5m_zscore) serve as the authoritative, durable,
            -- and replayable source of truth for alerts, risk signals, and statistical significance gating.
            -- ─────────────────────────────────────────────────────────────────────────────

            -- 1. 5-Minute Continuous Aggregate (Materialized View)
            CREATE MATERIALIZED VIEW IF NOT EXISTS tradfi_bars_5m
            WITH (timescaledb.continuous) AS
            SELECT
                ticker,
                time_bucket('5 minutes', time) AS bucket_time,
                FIRST(open, time) AS open,
                MAX(high) AS high,
                MIN(low) AS low,
                LAST(close, time) AS close,
                SUM(volume) AS volume
            FROM tradfi_bars
            GROUP BY ticker, time_bucket('5 minutes', time)
            WITH NO DATA;

            SELECT add_continuous_aggregate_policy('tradfi_bars_5m',
                start_offset => INTERVAL '1 day',
                end_offset => INTERVAL '5 minutes',
                schedule_interval => INTERVAL '5 minutes',
                if_not_exists => TRUE);

            -- 2. 15-Minute Continuous Aggregate
            CREATE MATERIALIZED VIEW IF NOT EXISTS tradfi_bars_15m
            WITH (timescaledb.continuous) AS
            SELECT
                ticker,
                time_bucket('15 minutes', time) AS bucket_time,
                FIRST(open, time) AS open,
                MAX(high) AS high,
                MIN(low) AS low,
                LAST(close, time) AS close,
                SUM(volume) AS volume
            FROM tradfi_bars
            GROUP BY ticker, time_bucket('15 minutes', time)
            WITH NO DATA;

            SELECT add_continuous_aggregate_policy('tradfi_bars_15m',
                start_offset => INTERVAL '3 days',
                end_offset => INTERVAL '15 minutes',
                schedule_interval => INTERVAL '15 minutes',
                if_not_exists => TRUE);

            -- 3. 1-Hour Continuous Aggregate
            CREATE MATERIALIZED VIEW IF NOT EXISTS tradfi_bars_1h
            WITH (timescaledb.continuous) AS
            SELECT
                ticker,
                time_bucket('1 hour', time) AS bucket_time,
                FIRST(open, time) AS open,
                MAX(high) AS high,
                MIN(low) AS low,
                LAST(close, time) AS close,
                SUM(volume) AS volume
            FROM tradfi_bars
            GROUP BY ticker, time_bucket('1 hour', time)
            WITH NO DATA;

            SELECT add_continuous_aggregate_policy('tradfi_bars_1h',
                start_offset => INTERVAL '7 days',
                end_offset => INTERVAL '1 hour',
                schedule_interval => INTERVAL '1 hour',
                if_not_exists => TRUE);

            -- 4. 1-Day Daily Continuous Aggregate
            CREATE MATERIALIZED VIEW IF NOT EXISTS tradfi_bars_1d
            WITH (timescaledb.continuous) AS
            SELECT
                ticker,
                time_bucket('1 day', time) AS bucket_time,
                FIRST(open, time) AS open,
                MAX(high) AS high,
                MIN(low) AS low,
                LAST(close, time) AS close,
                SUM(volume) AS volume
            FROM tradfi_bars
            GROUP BY ticker, time_bucket('1 day', time)
            WITH NO DATA;

            SELECT add_continuous_aggregate_policy('tradfi_bars_1d',
                start_offset => INTERVAL '30 days',
                end_offset => INTERVAL '1 day',
                schedule_interval => INTERVAL '1 day',
                if_not_exists => TRUE);

            -- 5. 1-Week Weekly Continuous Aggregate
            CREATE MATERIALIZED VIEW IF NOT EXISTS tradfi_bars_1w
            WITH (timescaledb.continuous) AS
            SELECT
                ticker,
                time_bucket('1 week', time) AS bucket_time,
                FIRST(open, time) AS open,
                MAX(high) AS high,
                MIN(low) AS low,
                LAST(close, time) AS close,
                SUM(volume) AS volume
            FROM tradfi_bars
            GROUP BY ticker, time_bucket('1 week', time)
            WITH NO DATA;

            SELECT add_continuous_aggregate_policy('tradfi_bars_1w',
                start_offset => INTERVAL '180 days',
                end_offset => INTERVAL '1 week',
                schedule_interval => INTERVAL '1 day',
                if_not_exists => TRUE);

            -- 6. 1-Month Monthly Continuous Aggregate
            CREATE MATERIALIZED VIEW IF NOT EXISTS tradfi_bars_1mth
            WITH (timescaledb.continuous) AS
            SELECT
                ticker,
                time_bucket('30 days', time) AS bucket_time,
                FIRST(open, time) AS open,
                MAX(high) AS high,
                MIN(low) AS low,
                LAST(close, time) AS close,
                SUM(volume) AS volume
            FROM tradfi_bars
            GROUP BY ticker, time_bucket('30 days', time)
            WITH NO DATA;

            -- The offsets of init.sql, which has already made this policy on a new database: other offsets are an error, not a skip (1 Jan 2027).
            SELECT add_continuous_aggregate_policy('tradfi_bars_1mth',
                start_offset => INTERVAL '365 days',
                end_offset => INTERVAL '1 month',
                schedule_interval => INTERVAL '1 day',
                if_not_exists => TRUE);

            -- 7. Rolling 20-Bucket Z-Score View over 5-Minute CAGG (§2.3)
            -- Frame strictly uses 'ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING' to exclude the current bucket from its own baseline
            CREATE OR REPLACE VIEW tradfi_bars_5m_zscore AS
            WITH rolling_stats AS (
                SELECT
                    ticker,
                    bucket_time,
                    open,
                    high,
                    low,
                    close,
                    volume,
                    AVG(close) OVER (
                        PARTITION BY ticker 
                        ORDER BY bucket_time 
                        ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING
                    ) AS rolling_mean_20,
                    STDDEV_SAMP(close) OVER (
                        PARTITION BY ticker 
                        ORDER BY bucket_time 
                        ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING
                    ) AS rolling_std_20,
                    COUNT(close) OVER (
                        PARTITION BY ticker 
                        ORDER BY bucket_time 
                        ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING
                    ) AS sample_count
                FROM tradfi_bars_5m
            )
            SELECT
                ticker,
                bucket_time,
                open,
                high,
                low,
                close,
                volume,
                rolling_mean_20,
                rolling_std_20,
                sample_count,
                CASE
                    WHEN rolling_std_20 IS NOT NULL AND rolling_std_20 > 1e-6 AND sample_count >= 10 THEN
                        (close - rolling_mean_20) / rolling_std_20
                    ELSE 0.0
                END AS z_score
            FROM rolling_stats;
        """,
        "transactional": False
    },
    {
        "version": "0006_account_email_verification",
        "sql": """
            -- Open signup means the address on an account is a claim until it is
            -- proven. An unverified account still gets the free tier immediately
            -- -- the whole analyst platform -- but cannot be charged and cannot
            -- reset a password, because both of those trust the mailbox.
            ALTER TABLE users ADD COLUMN IF NOT EXISTS email_verified BOOLEAN NOT NULL DEFAULT FALSE;
            ALTER TABLE users ADD COLUMN IF NOT EXISTS email_verified_at TIMESTAMPTZ;

            -- Existing accounts predate verification. The operator seeded from
            -- environment credentials is trusted by construction; marking it
            -- verified avoids locking the owner out of their own deployment.
            UPDATE users SET email_verified = TRUE, email_verified_at = NOW()
             WHERE role = 'ADMIN' AND email_verified = FALSE;

            -- One table for both purposes. Tokens are stored as a SHA-256 digest
            -- and never in the form that was emailed: a database read must not
            -- yield a working password-reset link for every account.
            CREATE TABLE IF NOT EXISTS auth_tokens (
                id           BIGSERIAL PRIMARY KEY,
                user_id      BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                token_hash   TEXT NOT NULL UNIQUE,
                purpose      TEXT NOT NULL CHECK (purpose IN ('verify_email', 'reset_password')),
                created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                expires_at   TIMESTAMPTZ NOT NULL,
                consumed_at  TIMESTAMPTZ
            );

            CREATE INDEX IF NOT EXISTS auth_tokens_user_idx ON auth_tokens(user_id, purpose);
            -- Expiry sweeps scan on this.
            CREATE INDEX IF NOT EXISTS auth_tokens_expiry_idx ON auth_tokens(expires_at)
                WHERE consumed_at IS NULL;

            -- Interest in the paid tier while billing is switched off. Kept
            -- separate from `users` so that turning payments on later is a
            -- config change and not a data migration.
            CREATE TABLE IF NOT EXISTS pro_waitlist (
                id          BIGSERIAL PRIMARY KEY,
                user_id     BIGINT REFERENCES users(id) ON DELETE CASCADE,
                email       TEXT NOT NULL UNIQUE,
                created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                notified_at TIMESTAMPTZ
            );
        """,
        "transactional": True
    },
    {
        "version": "0007_event_corroboration",
        "sql": """
            -- Independent corroboration of a claim across sources, for the
            -- events where that is meaningful (news, OSINT). Deliberately
            -- separate from source_reliability: that is a source's historical
            -- record, this is whether anyone else is reporting the same thing
            -- right now. A trusted outlet reporting alone and four outlets
            -- agreeing are different situations, and conflating them is how a
            -- single source comes to look like consensus.
            ALTER TABLE events ADD COLUMN IF NOT EXISTS corroboration JSONB;

            -- Single-sourced claims are the ones worth surfacing to an analyst,
            -- so they get an index rather than a scan.
            CREATE INDEX IF NOT EXISTS events_single_sourced_idx
                ON events ((corroboration->>'is_single_sourced'))
                WHERE corroboration IS NOT NULL;
        """,
        "transactional": True
    },
    {
        "version": "0008_domain_payload_indexes",
        "sql": """
            -- One partial index per domain payload column.
            --
            -- /events/{domain} filters on "<column> IS NOT NULL" and then takes
            -- the most recent rows. Nothing indexed that predicate, so finding
            -- the newest matching rows meant scanning back through the whole
            -- hypertable ordered by time. Measured on a 50-row request against
            -- ~700k events: tradfi 15.6s, cyber 18.2s, prediction 9.6s -- the
            -- sparse domains, where matches are rare and the scan runs longest.
            -- The dense ones (crypto, maritime) came back in ~0.1s because a
            -- match turns up almost immediately.
            --
            -- Partial and ordered by time, because that is exactly the access
            -- pattern: "the newest N rows carrying this payload".
            CREATE INDEX IF NOT EXISTS events_financial_time_idx
                ON events (occurred_at DESC) WHERE financial_data IS NOT NULL;
            CREATE INDEX IF NOT EXISTS events_crypto_time_idx
                ON events (occurred_at DESC) WHERE crypto_data IS NOT NULL;
            CREATE INDEX IF NOT EXISTS events_security_time_idx
                ON events (occurred_at DESC) WHERE security_data IS NOT NULL;
            CREATE INDEX IF NOT EXISTS events_prediction_time_idx
                ON events (occurred_at DESC) WHERE prediction_market_data IS NOT NULL;
            CREATE INDEX IF NOT EXISTS events_vessel_time_idx
                ON events (occurred_at DESC) WHERE vessel_data IS NOT NULL;
            CREATE INDEX IF NOT EXISTS events_flight_time_idx
                ON events (occurred_at DESC) WHERE flight_data IS NOT NULL;
        """,
        "transactional": True
    },
    {
        "version": "0009_entity_case_insensitive_lookup",
        "sql": """
            -- Case-insensitive entity lookup, without rewriting the hypertable.
            --
            -- primary_entity_id is not one identifier space. tradfi writes
            -- upper-cased tickers; crypto upper-cases the asset on most paths
            -- and not on one; wallet addresses arrive EIP-55 mixed-case
            -- straight from the RPC; Polymarket slugs are lowercase kebab;
            -- maritime writes a numeric MMSI; and correlation writes the
            -- literals 'HAWKES' and 'CORRELATION'. Six namespaces, one TEXT
            -- column, and no rule saying which casing wins.
            --
            -- So any reader comparing with `=` matches or misses depending on
            -- which collector happened to write the row. /market-series
            -- returned an empty series -- a blank chart -- for every symbol
            -- stored in a casing other than the caller's.
            --
            -- Matching on upper(column) settles it at read time. The index is
            -- what makes that affordable: events_entity_time_idx cannot serve a
            -- function-wrapped predicate, so the obvious fix would otherwise
            -- turn the query behind every chart into a scan of the hypertable.
            --
            -- An expression index and not a GENERATED ALWAYS ... STORED column,
            -- deliberately: a stored generated column rewrites every chunk, and
            -- nothing needs to select this key -- only match on it. The key
            -- stays derived either way, so it cannot drift out of agreement
            -- with the column it comes from, and no collector has to be changed
            -- for it to hold.
            CREATE INDEX IF NOT EXISTS events_entity_id_upper_time_idx
                ON events (upper(primary_entity_id), occurred_at DESC);

            -- The same query ORs against the name. An OR needs both sides
            -- indexed, or Postgres falls back to scanning whichever chunks the
            -- time predicate admits.
            CREATE INDEX IF NOT EXISTS events_entity_name_upper_time_idx
                ON events (upper(primary_entity_name), occurred_at DESC);
        """,
        "transactional": True
    },
    {
        "version": "0010_oidc_identity",
        "sql": """
            -- Federated identity, alongside passwords rather than instead of
            -- them. Both columns null on every existing row, so a deployment
            -- with no OIDC_ISSUER configured is unaffected by this migration.
            ALTER TABLE users ADD COLUMN IF NOT EXISTS oidc_issuer  TEXT;
            ALTER TABLE users ADD COLUMN IF NOT EXISTS oidc_subject TEXT;

            -- password_hash becomes nullable, because an account that only ever
            -- signs in through the IdP has no password and should not be given
            -- a placeholder one. A placeholder is a credential: it either
            -- verifies against something, or it is a row that looks like it has
            -- a password and silently cannot be used to sign in. Null says
            -- exactly what is true -- there is no password on this account --
            -- and verify_password already returns False for a null hash, so the
            -- password login path rejects these accounts without a change.
            ALTER TABLE users ALTER COLUMN password_hash DROP NOT NULL;

            -- The pair is the identity, not the subject alone: `sub` is only
            -- promised to be unique within an issuer, so two providers can
            -- legitimately both call someone "12345". Unique, because two
            -- accounts answering to one federated identity means whichever row
            -- the query happens to return decides who you are signed in as.
            CREATE UNIQUE INDEX IF NOT EXISTS users_oidc_identity_idx
                ON users (oidc_issuer, oidc_subject)
                WHERE oidc_subject IS NOT NULL;
        """,
        "transactional": True
    },
    {
        "version": "0011_canonical_entity_ids",
        "sql": """
            -- Backfills primary_entity_id to the spelling Entity now enforces.
            --
            -- shared/models/events.canonical_entity_id() canonicalises at
            -- construction, so every row written from here on is already
            -- correct. This is the history: rows written before the rule
            -- existed, by collectors that each chose their own casing.
            --
            -- The predicate is "differs from its canonical form", NOT "is of
            -- this type". That distinction is the whole cost of this migration.
            -- Measured here: 1.4M rows carry one of these types and exactly
            -- 5,728 of them are spelled wrongly, so the type-based predicate
            -- rewrote 1.4M rows to change 5,728 -- it had not finished after
            -- seven minutes and held a lock on a live hypertable the whole
            -- time. Scanning for the 5,728 and writing only those is the same
            -- result in a fraction of the work.
            --
            -- primary_entity_name is deliberately untouched. It is what a
            -- person reads, and several of these rows carry the same string in
            -- both columns -- "kreysler & associates" -- so folding the display
            -- copy would turn a company name into shouting to fix an
            -- identifier nobody looks at.

            -- Tickers, CVE ids, ISO country codes, AS numbers.
            UPDATE events SET primary_entity_id = upper(btrim(primary_entity_id))
            WHERE primary_entity_type IN
                  ('instrument','company','vulnerability','country','infrastructure')
              AND primary_entity_id IS NOT NULL
              AND primary_entity_id <> upper(btrim(primary_entity_id));

            -- Wallet and ICAO24 addresses: the same hex, one spelling. EIP-55
            -- checksum casing is a validation artifact, not an identity.
            UPDATE events SET primary_entity_id = lower(btrim(primary_entity_id))
            WHERE primary_entity_type IN ('wallet','aircraft')
              AND primary_entity_id IS NOT NULL
              AND primary_entity_id <> lower(btrim(primary_entity_id));

            -- MMSI/IMO are numeric; some feeds decorate them. A value with no
            -- digits at all is not one of those and is left alone rather than
            -- reduced to an empty identifier.
            UPDATE events SET primary_entity_id =
                   regexp_replace(primary_entity_id, '[^0-9]', '', 'g')
            WHERE primary_entity_type = 'vessel'
              AND primary_entity_id IS NOT NULL
              AND regexp_replace(primary_entity_id, '[^0-9]', '', 'g') <> ''
              AND primary_entity_id <> regexp_replace(primary_entity_id, '[^0-9]', '', 'g');
        """,
        "transactional": True
    },
    {
        "version": "0012_prediction_market_identity",
        "sql": """
            -- Repairs what 0011 broke, and stops it recurring.
            --
            -- Prediction-market contracts were typed 'instrument' because
            -- EntityType had no member for them, so 0011's ticker rule folded
            -- them upward -- turning a Polymarket slug into
            -- WILL-THERE-BE-7-9-KNIFE-KILLS-AT-BLAST-BOUNTY-... That is not a
            -- cosmetic problem: the venue's own lowercase slug is the key this
            -- deployment writes to Redis (sentinel:prediction:outcomes:{slug})
            -- and the agents' categorical resolver reads back, so upper-casing
            -- the database's copy split one contract's identity across two
            -- stores -- the precise failure 0011 exists to close.
            --
            -- The original survives on the row, in
            -- prediction_market_data->>'market_id', so this restores from
            -- evidence rather than guessing at the previous casing. Only rows
            -- that differ from it by case alone are touched; a row whose id
            -- genuinely differs from its market_id is left alone, because that
            -- is a different problem and not one 0011 caused.
            UPDATE events
            SET primary_entity_id = prediction_market_data->>'market_id',
                primary_entity_type = 'prediction_market'
            WHERE type = 'prediction_market_trade'
              AND prediction_market_data->>'market_id' IS NOT NULL
              AND primary_entity_id <> prediction_market_data->>'market_id'
              AND upper(primary_entity_id) = upper(prediction_market_data->>'market_id');

            -- The rest keep their identifier and gain the correct type, so the
            -- casing rule never applies to them again. Measured: 239 rows.
            UPDATE events SET primary_entity_type = 'prediction_market'
            WHERE type = 'prediction_market_trade'
              AND primary_entity_type = 'instrument';
        """,
        "transactional": True
    },
    {
        "version": "0013_correlation_published_fields",
        "sql": """
            -- A correlation is published with twenty fields and persisted with
            -- thirteen. The eight below were dropped in silence on every one of
            -- 373,887 rows, because the writer names the columns it knows about
            -- and nothing raises for the ones it does not.
            --
            -- confidence_score is the costly one: the distribution measured on
            -- the wire -- 79% of clusters on one of two values, 193 published
            -- at exactly 1.0 -- exists only in Kafka, so nothing reading a
            -- correlation from the database can see how confident it was. The
            -- calibration harness had to reach through the trigger event for an
            -- anomaly score for exactly this reason.
            --
            -- summary_headline is the line the alert is identified by; a reader
            -- working from the database had to reconstruct it from description,
            -- which is a different sentence written for a different purpose.
            ALTER TABLE correlations ADD COLUMN IF NOT EXISTS confidence_score    DOUBLE PRECISION;
            ALTER TABLE correlations ADD COLUMN IF NOT EXISTS primary_domain      TEXT;
            ALTER TABLE correlations ADD COLUMN IF NOT EXISTS summary_headline    TEXT;
            ALTER TABLE correlations ADD COLUMN IF NOT EXISTS supporting_headlines TEXT[];
            ALTER TABLE correlations ADD COLUMN IF NOT EXISTS metrics_summary     JSONB;
            ALTER TABLE correlations ADD COLUMN IF NOT EXISTS primary_entity_id   TEXT;
            ALTER TABLE correlations ADD COLUMN IF NOT EXISTS primary_entity_name TEXT;
            ALTER TABLE correlations ADD COLUMN IF NOT EXISTS entity_names        TEXT[];

            -- 2,587 distinct rule_ids across 373,887 rows and no index on the
            -- column, so "what has this rule been doing" -- the natural question
            -- once the namespace grew -- was a sequential scan every time.
            CREATE INDEX IF NOT EXISTS corr_rule_time_idx
                ON correlations(rule_id, detected_at DESC);

            -- The join back to the event that caused the cluster.
            CREATE INDEX IF NOT EXISTS corr_trigger_event_idx
                ON correlations(trigger_event_id)
                WHERE trigger_event_id IS NOT NULL;

            -- Ranking by confidence is the query the new column exists for.
            CREATE INDEX IF NOT EXISTS corr_confidence_time_idx
                ON correlations(confidence_score DESC, detected_at DESC)
                WHERE confidence_score IS NOT NULL;
        """,
        "transactional": True
    },
    {
        "version": "0014_drop_indexes_covering_no_rows",
        "sql": """
            -- Two partial indexes were built for fields the enrichment layer was
            -- expected to fill and never did: corroboration is null on 100% of
            -- events and named_entities is empty on 99.9%. An index is a claim
            -- that a column will be queried and will have values in it; these
            -- two recorded an intention, cost write amplification on every
            -- insert, and covered nothing.
            --
            -- They are dropped rather than kept empty because a reader who finds
            -- them assumes the fields are populated. If either field starts
            -- being written, the index is one statement to restore.
            DROP INDEX IF EXISTS events_single_sourced_idx;
            DROP INDEX IF EXISTS events_entities_idx;
        """,
        "transactional": True
    },
    {
        # Out of number order on purpose: 0015 alters agent_predictions, which only the telemetry worker created, and that worker waits
        # for these steps, so a new database stopped at 0015 (24 Dec 2026). On a database that has the tables this does nothing.
        "version": "0160_agent_tables_before_0015",
        "sql": """
            CREATE TABLE IF NOT EXISTS agent_telemetry (
                id SERIAL PRIMARY KEY,
                agent_name VARCHAR(255) NOT NULL,
                task_id VARCHAR(255) NOT NULL,
                status VARCHAR(50) NOT NULL,
                system_prompt_length INT,
                user_prompt_length INT,
                latency_ms FLOAT,
                output_payload JSONB,
                occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE TABLE IF NOT EXISTS agent_predictions (
                id SERIAL PRIMARY KEY,
                prediction_id VARCHAR(255),
                correlation_id VARCHAR(255),
                predicted_target VARCHAR(255),
                confidence FLOAT,
                simulated_vector JSONB,
                recommendations JSONB,
                occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                agent_name VARCHAR(255)
            );
        """,
        "transactional": True
    },
    {
        "version": "0015_agent_prediction_outcomes",
        "sql": """
            -- agent_predictions had no column in which an outcome could be
            -- recorded. Resolution happened in Redis and the durable store kept
            -- only the claim, so even with the scorer working there was no
            -- persisted history of what was predicted and what happened -- which
            -- is the corpus a calibration needs.
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS agent_name    TEXT;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS ticker        TEXT;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS direction     TEXT;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS entry_price   DOUBLE PRECISION;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS horizon_hours INT;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS resolved_at   TIMESTAMPTZ;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS outcome_correct BOOLEAN;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS brier_score   DOUBLE PRECISION;

            -- Its only index was the primary key, so it could not be queried by
            -- prediction, by cause or by time without a scan.
            CREATE INDEX IF NOT EXISTS agent_pred_prediction_idx ON agent_predictions(prediction_id);
            CREATE INDEX IF NOT EXISTS agent_pred_corr_idx       ON agent_predictions(correlation_id);
            CREATE INDEX IF NOT EXISTS agent_pred_time_idx       ON agent_predictions(occurred_at DESC);
            CREATE INDEX IF NOT EXISTS agent_pred_unresolved_idx
                ON agent_predictions(occurred_at DESC)
                WHERE resolved_at IS NULL;
        """,
        "transactional": True
    },
    {
        "version": "0016_events_supply_chain_data",
        "sql": """
            -- Every other event sub-model has a column: vessel_data,
            -- flight_data, financial_data, security_data,
            -- prediction_market_data, crypto_data, cyber_data. supply_chain_data
            -- did not, so the freight feed had nowhere durable to land even once
            -- the enricher built it -- it would have travelled on Kafka and been
            -- absent from every query written against the events table.
            ALTER TABLE events ADD COLUMN IF NOT EXISTS supply_chain_data JSONB;

            -- The queries this column exists to serve ask "which freight
            -- indices moved, and when", so the index is on time within the
            -- rows that have one. Partial, because supply-chain events are a
            -- small fraction of the table and a full index would mostly store
            -- nulls.
            CREATE INDEX IF NOT EXISTS events_supply_chain_idx
                ON events(occurred_at DESC)
                WHERE supply_chain_data IS NOT NULL;
        """,
        "transactional": True
    },
    {
        "version": "0017_failed_events_created_at",
        "sql": """
            -- The table that records permanently-failed messages had no
            -- queryable timestamp, so "what has been failing since the deploy"
            -- could not be asked of it -- which is the only question anyone
            -- asks of a dead-letter table.
            ALTER TABLE failed_events ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ DEFAULT NOW();
            CREATE INDEX IF NOT EXISTS failed_events_created_idx ON failed_events(created_at DESC);
        """,
        "transactional": True
    },
    {
        "version": "0018_events_filing_data",
        "sql": """
            -- Every SEC filing's structured detail was being discarded on write.
            --
            -- The enricher builds a full FilingData for each one -- form_type,
            -- cik, accession_number, items, primary_doc_url, report_date,
            -- is_material_8k -- and events had no column to put it in, so the
            -- object was constructed on every filing and dropped by the writer.
            -- 466 filings over 48 hours were stored with the form type
            -- recoverable only by parsing it back out of the headline text.
            --
            -- This is why the filing stream could not be filtered by form: the
            -- field existed in the model, in the collector's payload and in the
            -- enricher's output, and nowhere in the table.
            ALTER TABLE events ADD COLUMN IF NOT EXISTS filing_data JSONB;

            -- The question this column exists to answer is "which filings of
            -- this form, recently", so the index is on form type and time.
            CREATE INDEX IF NOT EXISTS events_filing_form_idx
                ON events((filing_data->>'form_type'), occurred_at DESC)
                WHERE filing_data IS NOT NULL;
        """,
        "transactional": True
    },
    {
        "version": "0019_tradfi_bars_30m_4h_aggregates",
        "sql": """
            -- Two timeframes the platform evaluates but never stored.
            --
            -- TIMEFRAMES_MINUTES is [1, 5, 15, 30, 60, 240]: the streaming
            -- candle evaluator scores 30-minute and 4-hour windows on every
            -- tick. The durable side had 5m, 15m, 1h, 1d, 1w and 1mth, so
            -- those two existed only as Redis lists -- capped, volatile, and
            -- gone on restart. Any consumer wanting 30-minute or 4-hour
            -- history had nowhere to read it, and the fallback chain in the
            -- radar agent (1h, then 15m, then 5m) skipped straight past both.
            --
            -- 1-minute needs no aggregate: tradfi_bars IS the minute bar, so
            -- it is the base of every rollup here rather than a gap in them.
            --
            -- Offsets follow the convention already established: start_offset
            -- scaled to the bucket, end_offset one bucket back so a partially
            -- filled bucket is never materialised, and schedule_interval at
            -- the bucket width.
            CREATE MATERIALIZED VIEW IF NOT EXISTS tradfi_bars_30m
            WITH (timescaledb.continuous) AS
            SELECT
                ticker,
                time_bucket('30 minutes', time) AS bucket_time,
                FIRST(open, time) AS open,
                MAX(high) AS high,
                MIN(low) AS low,
                LAST(close, time) AS close,
                SUM(volume) AS volume
            FROM tradfi_bars
            GROUP BY ticker, time_bucket('30 minutes', time)
            WITH NO DATA;

            SELECT add_continuous_aggregate_policy('tradfi_bars_30m',
                start_offset => INTERVAL '7 days',
                end_offset => INTERVAL '30 minutes',
                schedule_interval => INTERVAL '30 minutes',
                if_not_exists => TRUE);

            CREATE MATERIALIZED VIEW IF NOT EXISTS tradfi_bars_4h
            WITH (timescaledb.continuous) AS
            SELECT
                ticker,
                time_bucket('4 hours', time) AS bucket_time,
                FIRST(open, time) AS open,
                MAX(high) AS high,
                MIN(low) AS low,
                LAST(close, time) AS close,
                SUM(volume) AS volume
            FROM tradfi_bars
            GROUP BY ticker, time_bucket('4 hours', time)
            WITH NO DATA;

            SELECT add_continuous_aggregate_policy('tradfi_bars_4h',
                start_offset => INTERVAL '30 days',
                end_offset => INTERVAL '4 hours',
                schedule_interval => INTERVAL '4 hours',
                if_not_exists => TRUE);
        """,
        "transactional": False
    },
    {
        "version": "0020_retention_and_compression",
        "sql": """
            -- Nothing bounded the growth of any hypertable.
            --
            -- No add_retention_policy, no compression and no drop_chunks
            -- appeared anywhere in these migrations, against 121,370 crypto
            -- transfer events in a single 24 hours, on a host whose entire
            -- allocation is 26 GiB and whose database is capped at 1.5 GiB of
            -- memory. The raw tables are also the least valuable thing in the
            -- system once they have been rolled up: the continuous aggregates
            -- carry the history the statistics actually read.
            --
            -- Compression first, retention well behind it. Chunks older than a
            -- week compress -- typically an order of magnitude on OHLCV, which
            -- is highly repetitive per ticker -- and only much older raw data
            -- is dropped, always long after every aggregate has been
            -- materialised from it.
            ALTER TABLE tradfi_bars SET (
                timescaledb.compress,
                timescaledb.compress_segmentby = 'ticker',
                timescaledb.compress_orderby = 'time DESC'
            );
            SELECT add_compression_policy('tradfi_bars', INTERVAL '7 days', if_not_exists => TRUE);
            SELECT add_retention_policy('tradfi_bars', INTERVAL '400 days', if_not_exists => TRUE);

            ALTER TABLE events SET (
                timescaledb.compress,
                timescaledb.compress_segmentby = 'type',
                timescaledb.compress_orderby = 'occurred_at DESC'
            );
            SELECT add_compression_policy('events', INTERVAL '14 days', if_not_exists => TRUE);
            -- 90 days, matching init.sql, because that is what is running.
            --
            -- This asked for 400 and got 90. init.sql already declares a
            -- 90-day retention on events, and `if_not_exists => TRUE` keeps the
            -- existing policy rather than replacing it -- so the deployment has
            -- run 90 days for the life of this migration while the line above
            -- said 400 and called itself "deliberately generous". Verified
            -- against timescaledb_information.jobs on the running database:
            -- {"drop_after": "90 days"}.
            --
            -- 90 is also the defensible number on this host. The events
            -- hypertable is 5,856 MB against a 26 GiB VM; compression at 14
            -- days is what makes even that fit, and 400 days of raw events is
            -- not something this allocation can hold. A correlation citing an
            -- event older than 90 days dangles, and that is a real cost -- it
            -- is a smaller one than the database filling.
            SELECT add_retention_policy('events', INTERVAL '90 days', if_not_exists => TRUE);
        """,
        "transactional": False
    },
    {
        "version": "0021_failed_events_resolution",
        "sql": """
            -- `failed_events.resolved` had no writer.
            --
            -- The column is declared in init.sql, is half of
            -- idx_failed_events_topic, and no statement anywhere in the tree
            -- ever set it. 11,539 rows sat at FALSE, which is the same thing as
            -- the column not existing -- except that an index was being
            -- maintained on it and an operator reading the table would take
            -- "0 resolved" as a finding rather than as an absence.
            --
            -- There was also no way to act on a dead letter. A dead-letter table
            -- with no replay path is a log file with a schema: the whole point
            -- of keeping the payload is being able to put it back.
            --
            -- These columns are what a replay writes when it succeeds.
            ALTER TABLE failed_events ADD COLUMN IF NOT EXISTS resolved_at  TIMESTAMPTZ;
            ALTER TABLE failed_events ADD COLUMN IF NOT EXISTS resolved_by  TEXT;
            ALTER TABLE failed_events ADD COLUMN IF NOT EXISTS replay_count INT DEFAULT 0;
            ALTER TABLE failed_events ADD COLUMN IF NOT EXISTS last_replay_error TEXT;

            -- The question the replay path asks is "what is still outstanding
            -- on this topic, oldest first", and the existing
            -- (original_topic, resolved) index cannot order it.
            CREATE INDEX IF NOT EXISTS failed_events_unresolved_idx
                ON failed_events (original_topic, failed_at DESC)
                WHERE resolved = FALSE;
        """,
        "transactional": True
    },
    {
        "version": "0022_correlations_index_and_retention",
        "sql": """
            -- The only query this table serves could not use either of its
            -- indexes.
            --
            -- services/api_gateway/routes/scenarios.py runs
            --   WHERE alert_tier >= $1 ORDER BY detected_at DESC LIMIT $2
            -- against corr_tier_time_idx (alert_tier, detected_at DESC). A
            -- range predicate on the leading column leaves the second column
            -- unordered across the matched range, so the planner cannot walk
            -- the index to satisfy the ORDER BY -- it reads every qualifying
            -- row and sorts. Measured at 385,000 rows on the live table, for a
            -- request that wants twenty.
            --
            -- An index on the sort column alone is what a top-N-by-time query
            -- wants: walk it backwards, drop rows failing the tier filter, stop
            -- at LIMIT. The composite index stays, because a query pinned to a
            -- single tier still uses it.
            CREATE INDEX IF NOT EXISTS corr_detected_at_idx
                ON correlations (detected_at DESC);

            -- And nothing bounded the table.
            --
            -- `events` is dropped at 90 days by migration 0020. A correlation
            -- older than that cites trigger and supporting event ids that no
            -- longer resolve, so it is not merely stale, it is unreadable --
            -- while still being scanned, indexed and backed up. Matching the
            -- events window keeps the two consistent.
            --
            -- `correlations` is a plain table, not a hypertable, so
            -- add_retention_policy does not apply; TimescaleDB's job scheduler
            -- runs the delete instead. Rows an analyst has opened an
            -- investigation on are exempt: scenarios holds a hard foreign key
            -- to correlation_id, and a human workspace outliving the raw
            -- detection is the whole point of that table.
            CREATE OR REPLACE PROCEDURE sentinel_prune_correlations(
                job_id INT, config JSONB
            )
            LANGUAGE plpgsql AS $$
            DECLARE
                keep_days INT := COALESCE((config->>'keep_days')::INT, 90);
            BEGIN
                DELETE FROM correlations c
                WHERE c.detected_at < NOW() - (keep_days || ' days')::INTERVAL
                  AND NOT EXISTS (
                      SELECT 1 FROM scenarios s WHERE s.correlation_id = c.correlation_id
                  );
            END;
            $$;

            -- Dead letters too. The table had 11,539 rows, no retention and,
            -- until migration 0021, nothing that could ever mark one done.
            -- Only resolved rows are dropped: an outstanding failure is still
            -- work to do however old it is.
            CREATE OR REPLACE PROCEDURE sentinel_prune_failed_events(
                job_id INT, config JSONB
            )
            LANGUAGE plpgsql AS $$
            DECLARE
                keep_days INT := COALESCE((config->>'keep_days')::INT, 30);
            BEGIN
                DELETE FROM failed_events
                WHERE resolved = TRUE
                  AND resolved_at IS NOT NULL
                  AND resolved_at < NOW() - (keep_days || ' days')::INTERVAL;
            END;
            $$;

            -- Registered once. add_job has no if_not_exists, so re-running this
            -- migration body outside the schema_migrations guard would schedule
            -- duplicates; the guard is what prevents that, and the lookup below
            -- makes it safe anyway.
            DO $$
            BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM timescaledb_information.jobs
                    WHERE proc_name = 'sentinel_prune_correlations'
                ) THEN
                    PERFORM add_job(
                        'sentinel_prune_correlations', INTERVAL '1 day',
                        config => '{"keep_days": 90}'::jsonb
                    );
                END IF;
                IF NOT EXISTS (
                    SELECT 1 FROM timescaledb_information.jobs
                    WHERE proc_name = 'sentinel_prune_failed_events'
                ) THEN
                    PERFORM add_job(
                        'sentinel_prune_failed_events', INTERVAL '1 day',
                        config => '{"keep_days": 30}'::jsonb
                    );
                END IF;
            END
            $$;
        """,
        "transactional": False
    },
    {
        "version": "0023_scenarios_primary_entity",
        "sql": """
            -- The subject of a scenario, carried on the model since it was
            -- written and never persisted.
            --
            -- `Scenario` resolves `primary_entity_id` and
            -- `primary_entity_name` from `entity_ids`/`entity_names` in a
            -- validator that runs on every scenario built, and the table had
            -- no column for either -- so `_save_scenario` could not have
            -- inserted them if it had tried. The feed's scenario card and its
            -- detail modal both read `primary_entity_name`, so every scenario
            -- in the product was labelled "Multi-Entity", including the ones
            -- about a single vessel or a single ticker.
            --
            -- TEXT rather than UUID: an entity id here is an MMSI, an ICAO24,
            -- a ticker or an AS number, never a generated key.
            ALTER TABLE scenarios ADD COLUMN IF NOT EXISTS primary_entity_id TEXT;
            ALTER TABLE scenarios ADD COLUMN IF NOT EXISTS primary_entity_name TEXT;

            -- "What has this platform said about NVDA" is the question the
            -- column exists to answer, so the index is on subject and time.
            CREATE INDEX IF NOT EXISTS scenarios_entity_time_idx
                ON scenarios(primary_entity_id, created_at DESC)
                WHERE primary_entity_id IS NOT NULL;
        """,
        "transactional": True
    },
    {
        "version": "0024_events_score_provenance",
        "sql": """
            -- How a score was arrived at, discarded at the database boundary.
            --
            -- `NormalizedEvent` carries `anomaly_breakdown` -- the spatial,
            -- temporal, volume and volatility sub-scores, the coverage fraction
            -- and which estimator produced the number -- and
            -- `score_adjustments`, the ordered (reason, delta) steps the scorer
            -- records as it builds the composite. Both are populated on scored
            -- events. Neither had a column, so the writer dropped them and the
            -- only thing reaching the table was the single float at the end.
            --
            -- The cost landed on /explain/event/{id}, the endpoint whose whole
            -- purpose is to show that derivation: with no real steps to read,
            -- it printed an invented four-step waterfall instead.
            ALTER TABLE events ADD COLUMN IF NOT EXISTS anomaly_breakdown JSONB;
            ALTER TABLE events ADD COLUMN IF NOT EXISTS score_adjustments JSONB;

            -- Which estimator backed a score, over time. A 0.4 from a warm-up
            -- curve and a 0.4 from a full percentile window are not the same
            -- claim, and this is the column that can tell them apart.
            CREATE INDEX IF NOT EXISTS events_score_basis_idx
                ON events((anomaly_breakdown->>'coverage_basis'), occurred_at DESC)
                WHERE anomaly_breakdown IS NOT NULL;
        """,
        "transactional": True
    },
    {
        "version": "0025_macro_column_entity_index_and_ais_retention",
        "sql": """
            -- 1. The macro payload had nowhere to land.
            --
            -- `events` carried nine payload columns -- vessel, flight,
            -- financial, security, prediction_market, crypto, cyber,
            -- supply_chain, filing -- and db_writer inserted all nine. There
            -- was no macro_data column and none in the INSERT, while
            -- collector-macro/economic_calendar.py fills the field on every
            -- release. A macro release persisted as a headline and a type with
            -- a null payload: surprise_pct, actual, forecast and previous
            -- survived the 48-hour Redis window and were gone from the durable
            -- store, so no backtest, no calibration corpus and no deep-window
            -- clause could ever see them. supply_chain_data got its column in
            -- 0016 for exactly this reason; macro was missed.
            ALTER TABLE events ADD COLUMN IF NOT EXISTS macro_data JSONB;

            -- 2. Restoring the entity index, on the condition 0014 named.
            --
            -- 0014 dropped events_entities_idx because named_entities was empty
            -- on 99.9% of events, and said: "If either field starts being
            -- written, the index is one statement to restore." It started being
            -- written -- the news enricher now writes confirmed tickers plus
            -- the affected_tickers the regulatory collector already resolved,
            -- which is what made a news-to-mover join possible at all.
            --
            -- Without it, /radar/movers runs an unindexed array-overlap scan
            -- across a ninety-day hypertable on every page load, on the request
            -- path. This is that one statement.
            CREATE INDEX IF NOT EXISTS events_entities_idx
                ON events USING GIN(named_entities);

            -- 3. Bounding the one hypertable nothing reads.
            --
            -- vessel_positions takes every AIS position report and appears in
            -- the tree only in writes -- there is no SELECT against it
            -- anywhere. It has columnar compression after seven days and, alone
            -- among the hypertables, no retention policy: 0020 set 400 days on
            -- tradfi_bars and 90 on events and did not name this one.
            --
            -- Ninety days matches `events`, which is the table a reader would
            -- join it to if one is ever written. Retention rather than a drop:
            -- the table is cheap to keep bounded and the positions are the
            -- record a track reconstruction would need.
            SELECT add_retention_policy('vessel_positions', INTERVAL '90 days', if_not_exists => TRUE);
        """,
        "transactional": False
    },
    {
        "version": "0026_daily_aggregate_is_current_and_backfilled",
        "sql": """
            -- The per-ticker standing reads tradfi_bars_1d, whose policy is
            -- `end_offset => INTERVAL '1 day'` with a daily schedule -- so it
            -- deliberately excludes the current day and refreshes once. A
            -- watchlist row therefore carried a live day_pct from the snapshot
            -- sweep beside a change_pct_week that ended a session or two
            -- earlier, with nothing saying so.
            --
            -- Real-time aggregation closes the gap without touching the
            -- materialisation policy: the view unions the materialised region
            -- with a live read of the bars past it, so a query sees today.
            ALTER MATERIALIZED VIEW tradfi_bars_1d
                SET (timescaledb.materialized_only = false);

            -- And the history behind it. `start_offset => INTERVAL '30 days'`
            -- means each scheduled refresh only rewrites the trailing month,
            -- the view was created WITH NO DATA, and nothing in this repository
            -- calls refresh_continuous_aggregate -- so on any database younger
            -- than 220 sessions the 50- and 200-day distances stayed null
            -- permanently, which is the same answer the code gives for "not
            -- enough history" and therefore indistinguishable from outside.
            --
            -- One full pass, once. tradfi_bars is retained for 400 days
            -- precisely so a 200-day average is reachable; this is what makes
            -- it reachable.
            CALL refresh_continuous_aggregate('tradfi_bars_1d', NULL, NULL);
        """,
        "transactional": False
    },
    {
        "version": "0027_headline_trigram_index",
        "sql": """
            -- Scenario resolution reads headlines with ILIKE and nothing could
            -- serve it.
            --
            -- `_match_signals` asks "has any event in the last 48 hours got a
            -- headline containing all of these keywords". `events` already
            -- carries GIN indexes on `tags` and `named_entities`, but those two
            -- conditions sit in an OR beside `headline ILIKE ...`, and an
            -- unindexable branch in a disjunction forces a sequential scan of
            -- the whole window regardless of what the other branches could
            -- have used. Measured on this deployment: 21.2 seconds per signal
            -- over 917,000 rows, returning nothing. The tracker runs up to ten
            -- signals for each of a hundred active scenarios, so the work it
            -- asked for was hours per cycle; what actually happened is that the
            -- client cancelled at sixty seconds, 51 times, logging an
            -- asyncpg QueryCanceledError whose str() is empty -- so the log
            -- read "Signal match query failed for 'X': " with no reason after
            -- the colon.
            --
            -- pg_trgm is already installed here, so this adds no dependency.
            -- The index takes roughly two and a half minutes to build across
            -- the hypertable's 24 chunks, 16 of which are compressed.
            --
            -- The index on its own does nothing: a trigram index cannot serve
            -- `headline ILIKE ALL($1)`, because a ScalarArrayOp is not an
            -- indexable operator. Measured on a 200,000-row copy, that form
            -- stays a sequential scan at 229ms while the equivalent AND-chain
            -- drops to 0.281ms on the same index. scenario_tracker.py issues
            -- the AND-chain for exactly this reason; changing it back to ALL()
            -- would silently return this query to a sequential scan.
            CREATE EXTENSION IF NOT EXISTS pg_trgm;

            CREATE INDEX IF NOT EXISTS events_headline_trgm_idx
                ON events USING GIN (headline gin_trgm_ops);
        """,
        "transactional": False,
        # Measured at 2m19s against the live hypertable; the pool's default
        # command_timeout of 60 cancels it less than half way through.
        "timeout": 900
    },
    {
        "version": "0028_vessel_region_recency_index",
        "sql": """
            -- "The newest vessels in each watched region" had no index behind it.
            --
            -- The global map asks /events/maritime for the newest 250 rows.
            -- Measured on this deployment, those 250 span 184 seconds and
            -- contain seven regions: Taiwan Territorial, Singapore Approach,
            -- Suez, the Black Sea, the Turkish Straits, the South China Sea and
            -- Malacca. Singapore and Taiwan alone produce roughly 4,400 vessel
            -- events an hour, so a chokepoint reporting four a day cannot
            -- appear in a three-minute window however large the limit gets --
            -- which is why the Strait of Hormuz and Bab-el-Mandeb were absent
            -- from the map even in the hours when they did report.
            --
            -- Reserving a few rows per region is the fix, and it needs an index
            -- that can seek to one region and walk backwards in time.
            -- events_region_time_idx is (region, occurred_at DESC) but carries
            -- no vessel predicate, so the planner preferred
            -- events_vessel_time_idx and filtered a rare region out of the whole
            -- stream: 82.7 seconds for twelve regions. With this index the same
            -- query is 5.6ms, and it builds in 16 seconds.
            CREATE INDEX IF NOT EXISTS events_vessel_region_time_idx
                ON events (region, occurred_at DESC)
                WHERE vessel_data IS NOT NULL;

            -- The aviation layer of the same map has the same shape and the
            -- same gap.
            CREATE INDEX IF NOT EXISTS events_flight_region_time_idx
                ON events (region, occurred_at DESC)
                WHERE flight_data IS NOT NULL;
        """,
        "transactional": False,
        "timeout": 900
    },
    {
        "version": "0029_tradfi_bars_volume_nullable",
        "sql": """
            -- Volume is not always known, and NOT NULL forced the writer to
            -- choose between inventing a number and dropping the bar. It had
            -- been dropping the bar.
            --
            -- The eleven GICS sector ETFs are served from Finnhub's quote
            -- endpoint, which returns a price and no volume. The collector was
            -- corrected once already for answering that with a hardcoded
            -- 1000.0 -- the five-minute aggregate SUMs this column, so every
            -- macro bar read exactly 4000 or 5000, the poll count rather than
            -- the market. It now sends NULL, which is true. But the enricher
            -- tested `volume <= 0` before persisting, so the honest null became
            -- a dropped row: XLK published at $188.00 roughly once a minute for
            -- hours and tradfi_bars held not one sector ETF bar, which is why
            -- the sector arm of the Hawkes work had nothing to read.
            --
            -- SUM() skips nulls and returns NULL for an all-null bucket, so the
            -- aggregates report "unknown" instead of a fabricated zero. No
            -- existing row changes: this only permits a value that could not be
            -- written before.
            ALTER TABLE tradfi_bars ALTER COLUMN volume DROP NOT NULL;
        """,
        "transactional": True
    },
    {
        "version": "0030_signal_event_archive",
        "sql": """
            -- The signal history, kept permanently.
            --
            -- `events` drops chunks after 90 days, and it is the only record of
            -- every headline, filing, sweep, block and cluster the reaction study
            -- learns from -- so the study could never see past 90 days, and a
            -- family that fires a few times a month could never reach the twenty
            -- independent units it needs to be judged at all. Raising the events
            -- retention would keep two gigabytes of vessel pings and telemetry
            -- with it. This keeps only what the study reads, in the columns it
            -- reads, with no retention policy: it only grows.
            CREATE TABLE IF NOT EXISTS signal_event_archive (
                event_id          TEXT NOT NULL,
                type              TEXT NOT NULL,
                source            TEXT,
                created_at        TIMESTAMPTZ NOT NULL,
                occurred_at       TIMESTAMPTZ,
                headline          TEXT,
                summary           TEXT,
                tags              TEXT[],
                sentiment         DOUBLE PRECISION,
                primary_entity_id TEXT,
                financial_data    JSONB,
                region            TEXT,
                PRIMARY KEY (event_id, created_at)
            );
            SELECT create_hypertable('signal_event_archive', 'created_at',
                chunk_time_interval => INTERVAL '30 days', if_not_exists => TRUE);
            CREATE INDEX IF NOT EXISTS signal_event_archive_type_time
                ON signal_event_archive (type, created_at DESC);
            ALTER TABLE signal_event_archive SET (
                timescaledb.compress,
                timescaledb.compress_segmentby = 'type',
                timescaledb.compress_orderby = 'created_at DESC'
            );
            SELECT add_compression_policy('signal_event_archive', INTERVAL '30 days', if_not_exists => TRUE);

            -- Everything still held in events, so nothing more is lost from now.
            INSERT INTO signal_event_archive
            SELECT event_id::text, type, source, created_at, occurred_at, headline, summary,
                   tags, sentiment, primary_entity_id, financial_data, region
            FROM events
            WHERE type IN ('headline', 'social_signal', 'vessel_dark', 'vessel_sts', 'supply_chain_metric',
                           'filing', 'regulatory_event', 'insider_cluster', 'earnings_surprise', 'options_flow',
                           'market_anomaly', 'equity_block', 'thirteen_f')
              AND NOT (type = 'market_anomaly' AND source NOT IN ('alpaca_quant_radar', 'finra_short_volume'))
              AND NOT (type = 'options_flow' AND COALESCE((financial_data->>'premium_usd')::float, 0) < 50000)
            ON CONFLICT DO NOTHING;
        """,
        # Idempotent throughout (IF NOT EXISTS, ON CONFLICT), and the seed reads
        # ninety days of compressed chunks: longer than the pool's 60 seconds.
        "transactional": False,
        "timeout": 1800,
    },
    {
        "version": "0031_daily_bars",
        "sql": """
            -- Adjusted daily bars, kept permanently, years deep.
            --
            -- tradfi_bars holds one-minute bars for 400 days and began on
            -- 2026-07-13, so nothing could be measured over more than a few
            -- months: not a 200-day average from vendor history, not a daily
            -- correlation over a year, not a five-day reaction with enough
            -- episodes. Daily bars are small -- five years of 2,000 names is ten
            -- million rows at most -- and split- and dividend-adjusted from the
            -- vendor, so a split is not read as a crash.
            CREATE TABLE IF NOT EXISTS daily_bars (
                ticker  TEXT NOT NULL,
                day     DATE NOT NULL,
                open    DOUBLE PRECISION,
                high    DOUBLE PRECISION,
                low     DOUBLE PRECISION,
                close   DOUBLE PRECISION NOT NULL,
                volume  DOUBLE PRECISION,
                source  TEXT NOT NULL DEFAULT 'alpaca_adjusted',
                PRIMARY KEY (ticker, day)
            );
            CREATE INDEX IF NOT EXISTS daily_bars_day ON daily_bars (day DESC);
        """,
        "transactional": True
    },
    {
        "version": "0032_aggregates_cover_backfilled_history",
        "sql": """
            -- Roll every backfilled minute into the intraday aggregates.
            --
            -- Their refresh policies rewrite only a trailing window (1h: 7 days,
            -- 4h: 30), so 1.47M minute bars backfilled for older weeks never
            -- reached them: the median ticker had 28 hourly bars in 60 days
            -- while its minute bars held enough for 300+. 0026 did this once for
            -- the daily view; the backfill loop now refreshes what it writes.
            CALL refresh_continuous_aggregate('tradfi_bars_5m', NULL, NOW() - INTERVAL '1 hour');
            CALL refresh_continuous_aggregate('tradfi_bars_15m', NULL, NOW() - INTERVAL '1 hour');
            CALL refresh_continuous_aggregate('tradfi_bars_30m', NULL, NOW() - INTERVAL '1 hour');
            CALL refresh_continuous_aggregate('tradfi_bars_1h', NULL, NOW() - INTERVAL '2 hours');
            CALL refresh_continuous_aggregate('tradfi_bars_4h', NULL, NOW() - INTERVAL '4 hours');
            CALL refresh_continuous_aggregate('tradfi_bars_1d', NULL, NOW() - INTERVAL '1 day');
        """,
        "transactional": False,
        "timeout": 3600,
    },
    {
        "version": "0033_option_daily",
        "sql": """
            -- One row per ticker per session of option-implied measures, kept
            -- permanently (shared/utils/options_positioning.py).
            --
            -- Put/call volume, IV skew and the call-put IV spread were read
            -- live and held for 36 hours in Redis, and this feed sells no
            -- history of them: every day not written down was a day that could
            -- never be studied. Upserted through the session; the last write is
            -- the close.
            CREATE TABLE IF NOT EXISTS option_daily (
                ticker            TEXT NOT NULL,
                day               DATE NOT NULL,
                call_volume       DOUBLE PRECISION,
                put_volume        DOUBLE PRECISION,
                put_call_ratio    DOUBLE PRECISION,
                iv_skew           DOUBLE PRECISION,
                atm_iv            DOUBLE PRECISION,
                skew_expiry_days  INTEGER,
                cp_iv_spread      DOUBLE PRECISION,
                cp_pairs          INTEGER,
                updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (ticker, day)
            );
            CREATE INDEX IF NOT EXISTS option_daily_day ON option_daily (day DESC);
        """,
        "transactional": True
    },
    {
        "version": "0034_short_interest",
        "sql": """
            -- FINRA consolidated short interest, one row per ticker per
            -- settlement, since 2020 (services/collector-filings/short_interest.py).
            -- Days-to-cover is recomputed from the parts: FINRA's own figure is
            -- rounded to whole days.
            CREATE TABLE IF NOT EXISTS short_interest (
                ticker            TEXT NOT NULL,
                settlement_date   DATE NOT NULL,
                short_qty         DOUBLE PRECISION NOT NULL,
                prev_short_qty    DOUBLE PRECISION,
                avg_daily_volume  DOUBLE PRECISION,
                days_to_cover     DOUBLE PRECISION,
                change_pct        DOUBLE PRECISION,
                PRIMARY KEY (ticker, settlement_date)
            );
            CREATE INDEX IF NOT EXISTS short_interest_date ON short_interest (settlement_date DESC);
        """,
        "transactional": True
    },
    {
        "version": "0035_company_profile",
        "sql": """
            -- Each listed company's SEC industry code, from its EDGAR
            -- submissions file, for industry features in the cross-sectional
            -- model (services/collector-filings/history.py).
            CREATE TABLE IF NOT EXISTS company_profile (
                ticker           TEXT PRIMARY KEY,
                cik              TEXT,
                sic              INTEGER,
                sic_description  TEXT,
                updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
        """,
        "transactional": True
    },
    {
        "version": "0036_recommendation_log",
        "sql": """
            -- Every trade idea, once per day per horizon, ticker and direction,
            -- with the price it was given at (services/agents/recommendation_engine.py),
            -- so the ideas can be graded against what prices did.
            CREATE TABLE IF NOT EXISTS recommendation_log (
                day                  DATE NOT NULL,
                horizon              TEXT NOT NULL,
                ticker               TEXT NOT NULL,
                direction            SMALLINT NOT NULL,
                validated            BOOLEAN NOT NULL,
                entry_price          DOUBLE PRECISION,
                stop_price           DOUBLE PRECISION,
                expected_excess_bps  DOUBLE PRECISION,
                model                TEXT,
                structure            TEXT,
                option_idea          JSONB,
                as_of                DATE,
                created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (day, horizon, ticker, direction)
            );
        """,
        "transactional": True
    },
    {
        "version": "0037_track_record",
        "sql": """
            -- What the platform said, graded against what prices did
            -- (shared/utils/track_record.py, services/agents/grader.py).
            ALTER TABLE recommendation_log
                ADD COLUMN IF NOT EXISTS spy_entry_price DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS graded_at TIMESTAMPTZ,
                ADD COLUMN IF NOT EXISTS exit_day DATE,
                ADD COLUMN IF NOT EXISTS exit_price DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS ret DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS spy_ret DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS excess DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS signed_excess DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS hit BOOLEAN;

            -- The first board snapshot of each ticker each day, so the board's
            -- net vote can be tested as a predictor rather than trusted as one.
            CREATE TABLE IF NOT EXISTS signal_matrix_log (
                day              DATE NOT NULL,
                ticker           TEXT NOT NULL,
                net              DOUBLE PRECISION,
                lean             DOUBLE PRECISION,
                votes            DOUBLE PRECISION,
                proven_net       INTEGER,
                supported_net    INTEGER,
                published_net    INTEGER,
                anomaly_score    DOUBLE PRECISION,
                price            DOUBLE PRECISION,
                spy_price        DOUBLE PRECISION,
                created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                excess_1d        DOUBLE PRECISION,
                excess_5d        DOUBLE PRECISION,
                graded_1d_at     TIMESTAMPTZ,
                graded_5d_at     TIMESTAMPTZ,
                PRIMARY KEY (day, ticker)
            );

            -- Every model run kept, so drift in what it finds is visible.
            CREATE TABLE IF NOT EXISTS factor_model_runs (
                run_at           TIMESTAMPTZ NOT NULL PRIMARY KEY,
                as_of            DATE,
                primary_horizon  TEXT,
                universe         INTEGER,
                tradable         INTEGER,
                report           JSONB NOT NULL
            );
        """,
        "transactional": True
    },
    {
        "version": "0038_fundamentals",
        "sql": """
            -- Reported financials for every filer, from SEC XBRL frames
            -- (services/collector-filings/fundamentals.py): one row per company,
            -- line item and period. Read point in time by the factor model --
            -- a period's figures count only from 90 days after it ends.
            CREATE TABLE IF NOT EXISTS fundamentals (
                cik           TEXT NOT NULL,
                ticker        TEXT,
                concept       TEXT NOT NULL,
                frame         TEXT NOT NULL,
                period_start  DATE,
                period_end    DATE NOT NULL,
                value         DOUBLE PRECISION NOT NULL,
                accn          TEXT,
                PRIMARY KEY (cik, concept, frame)
            );
            CREATE INDEX IF NOT EXISTS fundamentals_ticker ON fundamentals (ticker, concept, period_end);
        """,
        "transactional": True
    },
    {
        "version": "0039_fundamental_facts",
        "sql": """
            -- Every reported value with the date it was filed, from SEC company
            -- facts (services/collector-filings/company_facts.py). Append-only,
            -- keyed by accession: a restatement is a new row with a later
            -- filing date, so "what was known when" is a query. Frames (0038)
            -- carry only the latest filing for each period and no filing date.
            CREATE TABLE IF NOT EXISTS fundamental_facts (
                cik           TEXT NOT NULL,
                concept       TEXT NOT NULL,
                unit          TEXT NOT NULL,
                period_start  DATE,
                period_end    DATE NOT NULL,
                value         DOUBLE PRECISION NOT NULL,
                fy            INTEGER,
                fp            TEXT,
                form          TEXT,
                filed         DATE NOT NULL,
                accn          TEXT NOT NULL
            );
            -- The value is part of the key: a cover page reports one share
            -- count per class under the same accession and date.
            CREATE UNIQUE INDEX IF NOT EXISTS fundamental_facts_key ON fundamental_facts
                (cik, concept, accn, period_end, (COALESCE(period_start, DATE '1900-01-01')), value);
            CREATE INDEX IF NOT EXISTS fundamental_facts_cik ON fundamental_facts (cik, concept, filed);
            -- Ticker -> issuer. Keyed by ticker, so a company with two classes
            -- (GOOGL, GOOG) maps both, and a ticker can carry an issuer's old
            -- registration as well as its new one.
            CREATE TABLE IF NOT EXISTS issuer_ticker (
                ticker      TEXT NOT NULL,
                cik         TEXT NOT NULL,
                source      TEXT NOT NULL,
                fetched_at  TIMESTAMPTZ,
                last_filed  DATE,
                PRIMARY KEY (ticker, cik)
            );
            CREATE INDEX IF NOT EXISTS issuer_ticker_cik ON issuer_ticker (cik);
        """,
        "transactional": True
    },
    {
        "version": "0040_paper_trades",
        "sql": """
            -- Every trade idea traded on paper (shared/utils/paper_ledger.py):
            -- filled at the next session's open, costed both ways, exited at
            -- its stop or its horizon's last close, net of SPY.
            CREATE TABLE IF NOT EXISTS paper_trades (
                idea_day      DATE NOT NULL,
                horizon       TEXT NOT NULL,
                ticker        TEXT NOT NULL,
                direction     SMALLINT NOT NULL,
                idea_at       TIMESTAMPTZ NOT NULL,
                model         TEXT,
                stop_price    DOUBLE PRECISION,
                notional_usd  DOUBLE PRECISION NOT NULL,
                status        TEXT NOT NULL DEFAULT 'pending',
                entry_day     DATE,
                entry_price   DOUBLE PRECISION,
                spy_entry     DOUBLE PRECISION,
                cost_bps      DOUBLE PRECISION,
                adv_usd       DOUBLE PRECISION,
                exit_day      DATE,
                exit_price    DOUBLE PRECISION,
                spy_exit      DOUBLE PRECISION,
                exit_reason   TEXT,
                gross_excess  DOUBLE PRECISION,
                net_excess    DOUBLE PRECISION,
                pnl_usd       DOUBLE PRECISION,
                PRIMARY KEY (idea_day, horizon, ticker, direction)
            );
            CREATE INDEX IF NOT EXISTS paper_trades_status ON paper_trades (status, horizon);
        """,
        "transactional": True
    },
    {
        "version": "0041_paper_trades_vol_scale",
        "sql": """
            -- Volatility-managed sizing beside fixed size (shared/utils/paper_ledger.py).
            ALTER TABLE paper_trades
                ADD COLUMN IF NOT EXISTS scale DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS pnl_scaled_usd DOUBLE PRECISION;
        """,
        "transactional": True
    },
    {
        "version": "0042_model_portfolio",
        "sql": """
            -- The actively managed model portfolio (shared/utils/model_portfolio.py):
            -- its current books, every order with its reason, and its value
            -- each session beside SPY's.
            CREATE TABLE IF NOT EXISTS model_portfolio_state (
                portfolio       TEXT PRIMARY KEY,
                long_book       JSONB NOT NULL DEFAULT '[]',
                short_book      JSONB NOT NULL DEFAULT '[]',
                pending         JSONB,
                rebalanced_on   DATE,
                scores_as_of    DATE,
                marked_through  DATE,
                started_on      DATE,
                nav             DOUBLE PRECISION NOT NULL DEFAULT 1.0,
                spy_nav         DOUBLE PRECISION NOT NULL DEFAULT 1.0,
                updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE TABLE IF NOT EXISTS model_portfolio_orders (
                portfolio   TEXT NOT NULL,
                decided_on  DATE NOT NULL,
                ticker      TEXT NOT NULL,
                action      TEXT NOT NULL,
                kind        TEXT NOT NULL,
                reason      TEXT NOT NULL,
                percentile  DOUBLE PRECISION,
                fill_day    DATE,
                fill_price  DOUBLE PRECISION,
                PRIMARY KEY (portfolio, decided_on, ticker, action)
            );
            CREATE TABLE IF NOT EXISTS model_portfolio_nav (
                portfolio   TEXT NOT NULL,
                day         DATE NOT NULL,
                nav         DOUBLE PRECISION NOT NULL,
                spy_nav     DOUBLE PRECISION NOT NULL,
                ret         DOUBLE PRECISION NOT NULL,
                spy_ret     DOUBLE PRECISION NOT NULL,
                long_ret    DOUBLE PRECISION,
                short_ret   DOUBLE PRECISION,
                cost        DOUBLE PRECISION,
                borrow      DOUBLE PRECISION,
                n_long      INTEGER,
                n_short     INTEGER,
                missing     INTEGER,
                PRIMARY KEY (portfolio, day)
            );
        """,
        "transactional": True
    },
    {
        "version": "0043_short_data",
        "sql": """
            -- Free short-side data (shared/utils/short_data.py): FINRA's daily
            -- off-exchange short sale volume (history from 2021), and Interactive
            -- Brokers' public borrow file, kept one snapshot a day from first run.
            CREATE TABLE IF NOT EXISTS finra_short_volume (
                day            DATE NOT NULL,
                ticker         TEXT NOT NULL,
                short_volume   REAL NOT NULL,
                exempt_volume  REAL,
                total_volume   REAL NOT NULL,
                PRIMARY KEY (day, ticker)
            );
            CREATE TABLE IF NOT EXISTS borrow_rates (
                day          DATE NOT NULL,
                ticker       TEXT NOT NULL,
                fee_rate     REAL,
                rebate_rate  REAL,
                available    BIGINT,
                taken_at     TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (day, ticker)
            );
        """,
        "transactional": True
    },
    {
        "version": "0044_earnings_estimates",
        "sql": """
            -- Finnhub's free earnings data, kept (services/collector-tradfi/
            -- earnings_estimates.py): the calendar's consensus snapshotted daily,
            -- so estimate revisions can be measured from our own copies, and
            -- reported quarters' actual against estimate.
            CREATE TABLE IF NOT EXISTS earnings_estimates (
                snap_day          DATE NOT NULL,
                ticker            TEXT NOT NULL,
                report_date       DATE NOT NULL,
                fiscal_year       INTEGER,
                fiscal_quarter    INTEGER,
                hour              TEXT,
                eps_estimate      DOUBLE PRECISION,
                revenue_estimate  DOUBLE PRECISION,
                eps_actual        DOUBLE PRECISION,
                revenue_actual    DOUBLE PRECISION,
                PRIMARY KEY (snap_day, ticker, report_date)
            );
            CREATE TABLE IF NOT EXISTS earnings_surprises (
                ticker        TEXT NOT NULL,
                period        DATE NOT NULL,
                eps_actual    DOUBLE PRECISION,
                eps_estimate  DOUBLE PRECISION,
                surprise_pct  DOUBLE PRECISION,
                first_seen    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (ticker, period)
            );
        """,
        "transactional": True
    },
    {
        "version": "0045_civic_surveillance",
        "sql": """
            -- Watching the watchers (shared/utils/surveillance.py): mapped
            -- licence-plate readers and gunshot detectors from OpenStreetMap,
            -- and which agency uses which surveillance technology (EFF Atlas).
            CREATE TABLE IF NOT EXISTS surveillance_devices (
                osm_id        BIGINT PRIMARY KEY,
                lat           DOUBLE PRECISION NOT NULL,
                lon           DOUBLE PRECISION NOT NULL,
                kind          TEXT NOT NULL,
                manufacturer  TEXT,
                operator      TEXT,
                direction     TEXT,
                tags          JSONB NOT NULL DEFAULT '{}',
                first_seen    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                last_seen     TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS surveillance_devices_geo ON surveillance_devices (lat, lon);
            CREATE TABLE IF NOT EXISTS surveillance_agency_tech (
                aos_id      TEXT PRIMARY KEY,
                agency      TEXT NOT NULL,
                city        TEXT,
                county      TEXT,
                state       TEXT,
                lea_type    TEXT,
                juris_type  TEXT,
                technology  TEXT NOT NULL,
                vendor      TEXT,
                summary     TEXT,
                link        TEXT,
                link_date   DATE,
                lat         DOUBLE PRECISION,
                lon         DOUBLE PRECISION,
                geo_level   TEXT,
                updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS surveillance_agency_state ON surveillance_agency_tech (state, agency);
            CREATE INDEX IF NOT EXISTS surveillance_agency_geo ON surveillance_agency_tech (lat, lon);
        """,
        "transactional": True
    },
    {
        "version": "0046_civic_legal",
        "sql": """
            -- "Is it legal here?" (shared/utils/civic_law.py): each agency's
            -- published Flock practice (transparency portals via EyesOnFlock,
            -- CC BY-SA 4.0), ICE 287(g) agreements, and the findings that
            -- check one against the state's licence-plate-reader law.
            CREATE TABLE IF NOT EXISTS flock_portals (
                slug                 TEXT PRIMARY KEY,
                portal_url           TEXT,
                city                 TEXT,
                county               TEXT,
                state                TEXT,
                agency_type          TEXT,
                population           BIGINT,
                total_cameras        INTEGER,
                total_searches       BIGINT,
                data_retention       DOUBLE PRECISION,
                vehicles_captured    BIGINT,
                hotlist_hits         BIGINT,
                hotlist_hit_rate     DOUBLE PRECISION,
                shared_with_count    INTEGER,
                received_from_count  INTEGER,
                shared_with          JSONB NOT NULL DEFAULT '[]',
                prohibited_uses      TEXT,
                public_search_audit  BOOLEAN,
                data_last_updated    TEXT,
                lat                  DOUBLE PRECISION,
                lon                  DOUBLE PRECISION,
                updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS flock_portals_state ON flock_portals (state);
            CREATE TABLE IF NOT EXISTS ice_287g_agreements (
                state         TEXT NOT NULL,
                agency        TEXT NOT NULL,
                agency_type   TEXT,
                county        TEXT,
                support_type  TEXT NOT NULL,
                signed        DATE,
                moa           TEXT,
                updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (state, agency, support_type)
            );
            CREATE TABLE IF NOT EXISTS civic_findings (
                slug        TEXT NOT NULL,
                code        TEXT NOT NULL,
                severity    TEXT NOT NULL,
                state       TEXT,
                agency      TEXT,
                title       TEXT NOT NULL,
                detail      TEXT NOT NULL,
                citation    TEXT,
                source      TEXT,
                evidence    JSONB NOT NULL DEFAULT '{}',
                first_seen  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                last_seen   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (slug, code)
            );
            CREATE INDEX IF NOT EXISTS civic_findings_state ON civic_findings (state, severity);
        """,
        "transactional": True
    },
    {
        "version": "0047_geo_places",
        "sql": """
            -- Census gazetteer centroids by state and normalised name (shared/utils/
            -- surveillance.py norm_place / norm_county), written by the Atlas
            -- pass so later passes place agencies with a lookup instead of
            -- re-parsing the gazetteers in a 160M service.
            CREATE TABLE IF NOT EXISTS geo_places (
                state  TEXT NOT NULL,
                norm   TEXT NOT NULL,
                kind   TEXT NOT NULL,
                lat    DOUBLE PRECISION NOT NULL,
                lon    DOUBLE PRECISION NOT NULL,
                PRIMARY KEY (state, norm, kind)
            );
        """,
        "transactional": True
    },
    {
        "version": "0048_unwrap_double_encoded_jsonb",
        "sql": """
            -- The pool's jsonb codec already JSON-encodes parameters; values
            -- written as json.dumps(...) were stored as JSON *strings* holding
            -- the document, invisible to SQL operators. Unwrapped here for the
            -- tables added 9-10 Oct 2026, whose writers now pass Python values.
            -- (Older tables share the pattern and are left to their own fix.)
            UPDATE model_portfolio_state SET long_book = (long_book #>> '{}')::jsonb WHERE jsonb_typeof(long_book) = 'string';
            UPDATE model_portfolio_state SET short_book = (short_book #>> '{}')::jsonb WHERE jsonb_typeof(short_book) = 'string';
            UPDATE model_portfolio_state SET pending = (pending #>> '{}')::jsonb WHERE jsonb_typeof(pending) = 'string';
            UPDATE surveillance_devices SET tags = (tags #>> '{}')::jsonb WHERE jsonb_typeof(tags) = 'string';
            UPDATE flock_portals SET shared_with = (shared_with #>> '{}')::jsonb WHERE jsonb_typeof(shared_with) = 'string';
            UPDATE civic_findings SET evidence = (evidence #>> '{}')::jsonb WHERE jsonb_typeof(evidence) = 'string';
        """,
        "transactional": True
    },
    {
        "version": "0049_flock_audits_and_departures",
        "sql": """
            -- Per-agency summaries of released Flock search logs (EyesOnFlock):
            -- counts by reason category and matched term, never reason text.
            CREATE TABLE IF NOT EXISTS flock_audit_stats (
                slug                   TEXT PRIMARY KEY,
                days                   INTEGER NOT NULL,
                searches               INTEGER NOT NULL,
                first_search           TIMESTAMPTZ,
                last_search            TIMESTAMPTZ,
                immigration_hits       INTEGER NOT NULL DEFAULT 0,
                immigration_terms      JSONB NOT NULL DEFAULT '{}',
                first_amendment_hits   INTEGER NOT NULL DEFAULT 0,
                first_amendment_terms  JSONB NOT NULL DEFAULT '{}',
                wide_searches          INTEGER NOT NULL DEFAULT 0,
                no_reason              INTEGER NOT NULL DEFAULT 0,
                updated_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            -- A portal missing from a full pass is marked, not deleted: a
            -- likely contract cancellation (or a gap in the aggregator).
            ALTER TABLE flock_portals ADD COLUMN IF NOT EXISTS first_seen TIMESTAMPTZ NOT NULL DEFAULT NOW();
            ALTER TABLE flock_portals ADD COLUMN IF NOT EXISTS removed_at TIMESTAMPTZ;
        """,
        "transactional": True
    },
    {
        "version": "0050_drone_waivers_and_federal_money",
        "sql": """
            -- FAA drone-as-first-responder waivers (EFF's FOIA release, a public
            -- Google Sheet) and federal awards for surveillance (USAspending):
            -- contracts to named vendors, grants whose descriptions name a technology.
            CREATE TABLE IF NOT EXISTS drone_waivers (
                applicant    TEXT NOT NULL,
                city         TEXT,
                state        TEXT NOT NULL,
                category     TEXT,
                status       TEXT,
                received     DATE,
                completed    DATE,
                start_date   DATE,
                altitude     TEXT,
                lat          DOUBLE PRECISION,
                lon          DOUBLE PRECISION,
                updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (applicant, state)
            );
            CREATE TABLE IF NOT EXISTS federal_awards (
                award_id      TEXT PRIMARY KEY,
                kind          TEXT NOT NULL,          -- 'contract' or 'grant'
                matched       TEXT NOT NULL,          -- vendor name or technology keyword
                recipient     TEXT,
                amount        DOUBLE PRECISION,
                agency        TEXT,
                sub_agency    TEXT,
                start_date    DATE,
                description   TEXT,
                updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS federal_awards_matched ON federal_awards (kind, matched);
        """,
        "transactional": True
    },
    {
        "version": "0051_data_brokers",
        "sql": """
            -- California's data broker registry (CPPA): what each broker
            -- declares it collects and who it sold data to, with its opt-out page.
            CREATE TABLE IF NOT EXISTS data_brokers (
                name         TEXT PRIMARY KEY,
                dba          TEXT,
                website      TEXT,
                privacy_url  TEXT,
                email        TEXT,
                city         TEXT,
                state        TEXT,
                flags        JSONB NOT NULL DEFAULT '{}',
                registry     TEXT NOT NULL DEFAULT 'CA',
                updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
        """,
        "transactional": True
    },
    {
        "version": "0052_unwrap_double_encoded_jsonb_platform",
        "sql": """
            -- The pool's jsonb codec JSON-encodes parameters; writers that also
            -- called json.dumps stored the document as a JSON *string*, which
            -- SQL's ->> cannot read (the dossier and macro engines' ticker and
            -- sector lookups returned NULL for 264k archived filings and
            -- earnings reactions). Writers fixed 10 Oct 2026; rows unwrapped
            -- here, a year at a time on the compressed hypertable. Left as is:
            -- audit_ledger.details (the hash chain covers the exact string) and
            -- the *_jsonb_backup_20260902 tables (backups).
            -- Compressed chunks: one year of archive exceeds the default cap on
            -- rows a statement may decompress; lifted for this session only.
            SET timescaledb.max_tuples_decompressed_per_dml_transaction = 0;
            -- Only strings that parse as a JSON object or array are unwrapped;
            -- anything else (a genuinely textual payload) is left untouched.
            CREATE OR REPLACE FUNCTION sentinel_try_jsonb(t text) RETURNS jsonb LANGUAGE plpgsql IMMUTABLE AS $f$
            DECLARE j jsonb;
            BEGIN
                j := t::jsonb;
                IF jsonb_typeof(j) IN ('object', 'array') THEN RETURN j; END IF;
                RETURN NULL;
            EXCEPTION WHEN others THEN RETURN NULL;
            END $f$;
            UPDATE signal_event_archive SET financial_data = sentinel_try_jsonb(financial_data #>> '{}')
                WHERE occurred_at >= '2015-01-01' AND occurred_at < '2016-01-01' AND jsonb_typeof(financial_data) = 'string' AND sentinel_try_jsonb(financial_data #>> '{}') IS NOT NULL;
            UPDATE signal_event_archive SET financial_data = sentinel_try_jsonb(financial_data #>> '{}')
                WHERE occurred_at >= '2016-01-01' AND occurred_at < '2017-01-01' AND jsonb_typeof(financial_data) = 'string' AND sentinel_try_jsonb(financial_data #>> '{}') IS NOT NULL;
            UPDATE signal_event_archive SET financial_data = sentinel_try_jsonb(financial_data #>> '{}')
                WHERE occurred_at >= '2017-01-01' AND occurred_at < '2018-01-01' AND jsonb_typeof(financial_data) = 'string' AND sentinel_try_jsonb(financial_data #>> '{}') IS NOT NULL;
            UPDATE signal_event_archive SET financial_data = sentinel_try_jsonb(financial_data #>> '{}')
                WHERE occurred_at >= '2018-01-01' AND occurred_at < '2019-01-01' AND jsonb_typeof(financial_data) = 'string' AND sentinel_try_jsonb(financial_data #>> '{}') IS NOT NULL;
            UPDATE signal_event_archive SET financial_data = sentinel_try_jsonb(financial_data #>> '{}')
                WHERE occurred_at >= '2019-01-01' AND occurred_at < '2020-01-01' AND jsonb_typeof(financial_data) = 'string' AND sentinel_try_jsonb(financial_data #>> '{}') IS NOT NULL;
            UPDATE signal_event_archive SET financial_data = sentinel_try_jsonb(financial_data #>> '{}')
                WHERE occurred_at >= '2020-01-01' AND occurred_at < '2021-01-01' AND jsonb_typeof(financial_data) = 'string' AND sentinel_try_jsonb(financial_data #>> '{}') IS NOT NULL;
            UPDATE signal_event_archive SET financial_data = sentinel_try_jsonb(financial_data #>> '{}')
                WHERE occurred_at >= '2021-01-01' AND occurred_at < '2022-01-01' AND jsonb_typeof(financial_data) = 'string' AND sentinel_try_jsonb(financial_data #>> '{}') IS NOT NULL;
            UPDATE signal_event_archive SET financial_data = sentinel_try_jsonb(financial_data #>> '{}')
                WHERE occurred_at >= '2022-01-01' AND occurred_at < '2023-01-01' AND jsonb_typeof(financial_data) = 'string' AND sentinel_try_jsonb(financial_data #>> '{}') IS NOT NULL;
            UPDATE signal_event_archive SET financial_data = sentinel_try_jsonb(financial_data #>> '{}')
                WHERE occurred_at >= '2023-01-01' AND occurred_at < '2024-01-01' AND jsonb_typeof(financial_data) = 'string' AND sentinel_try_jsonb(financial_data #>> '{}') IS NOT NULL;
            UPDATE signal_event_archive SET financial_data = sentinel_try_jsonb(financial_data #>> '{}')
                WHERE occurred_at >= '2024-01-01' AND occurred_at < '2025-01-01' AND jsonb_typeof(financial_data) = 'string' AND sentinel_try_jsonb(financial_data #>> '{}') IS NOT NULL;
            UPDATE signal_event_archive SET financial_data = sentinel_try_jsonb(financial_data #>> '{}')
                WHERE occurred_at >= '2025-01-01' AND occurred_at < '2026-01-01' AND jsonb_typeof(financial_data) = 'string' AND sentinel_try_jsonb(financial_data #>> '{}') IS NOT NULL;
            UPDATE signal_event_archive SET financial_data = sentinel_try_jsonb(financial_data #>> '{}')
                WHERE occurred_at >= '2026-01-01' AND occurred_at < '2027-01-01' AND jsonb_typeof(financial_data) = 'string' AND sentinel_try_jsonb(financial_data #>> '{}') IS NOT NULL;
            UPDATE events SET financial_data = sentinel_try_jsonb(financial_data #>> '{}')
                WHERE type = 'earnings_reaction' AND occurred_at >= '2026-09-01'
                  AND jsonb_typeof(financial_data) = 'string' AND sentinel_try_jsonb(financial_data #>> '{}') IS NOT NULL;
            UPDATE failed_events SET raw_payload = sentinel_try_jsonb(raw_payload #>> '{}') WHERE jsonb_typeof(raw_payload) = 'string' AND sentinel_try_jsonb(raw_payload #>> '{}') IS NOT NULL;
            UPDATE recommendation_log SET option_idea = sentinel_try_jsonb(option_idea #>> '{}') WHERE jsonb_typeof(option_idea) = 'string' AND sentinel_try_jsonb(option_idea #>> '{}') IS NOT NULL;
            UPDATE factor_model_runs SET report = sentinel_try_jsonb(report #>> '{}') WHERE jsonb_typeof(report) = 'string' AND sentinel_try_jsonb(report #>> '{}') IS NOT NULL;
            DROP FUNCTION IF EXISTS sentinel_try_jsonb(text);
        """,
        "transactional": False,
        "timeout": 1800
    },
    {
        "version": "0053_courts",
        "sql": """
            -- Surveillance in the federal courts (shared/utils/courts.py,
            -- CourtListener): the cases, the judges' disclosures, and disclosed
            -- holdings in surveillance vendors.
            CREATE TABLE IF NOT EXISTS court_cases (
                docket_id        BIGINT PRIMARY KEY,
                case_name        TEXT NOT NULL,
                court_id         TEXT,
                date_filed       DATE,
                date_terminated  DATE,
                judge            TEXT,
                judge_id         BIGINT,
                suit_nature      TEXT,
                docket_number    TEXT,
                url              TEXT NOT NULL,
                topics           TEXT[] NOT NULL DEFAULT '{}',
                first_seen       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS court_cases_judge ON court_cases (judge_id);
            CREATE TABLE IF NOT EXISTS judge_disclosures (
                disclosure_id  BIGINT PRIMARY KEY,
                person_id      BIGINT NOT NULL,
                year           INTEGER
            );
            CREATE INDEX IF NOT EXISTS judge_disclosures_person ON judge_disclosures (person_id);
            CREATE TABLE IF NOT EXISTS judge_checked (
                person_id   BIGINT PRIMARY KEY,
                checked_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE TABLE IF NOT EXISTS vendor_holdings (
                investment_id     BIGINT PRIMARY KEY,
                disclosure_id     BIGINT NOT NULL,
                vendor            TEXT NOT NULL,
                description       TEXT,
                gross_value_code  TEXT,
                updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS vendor_holdings_disclosure ON vendor_holdings (disclosure_id);
        """,
        "transactional": True
    },
    {
        "version": "0054_lobbying",
        "sql": """
            -- Federal lobbying by surveillance vendors (shared/utils/lobbying.py, lda.gov).
            CREATE TABLE IF NOT EXISTS lobbying_filings (
                filing_uuid   TEXT PRIMARY KEY,
                vendor        TEXT NOT NULL,
                client_name   TEXT,
                registrant    TEXT,
                year          INTEGER,
                period        TEXT,
                filing_type   TEXT,
                amount        DOUBLE PRECISION,
                in_house      BOOLEAN NOT NULL DEFAULT FALSE,
                issues        TEXT[] NOT NULL DEFAULT '{}',
                entities      TEXT[] NOT NULL DEFAULT '{}',
                description   TEXT,
                url           TEXT,
                posted        DATE,
                updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS lobbying_vendor_year ON lobbying_filings (vendor, year);
        """,
        "transactional": True
    },
    {
        "version": "0055_tradfi_bars_source",
        "sql": """
            -- Where a bar came from, apart from which session it belongs to.
            -- Vendor rows were written with session = 'vendor_backfill', so a
            -- backfilled 06:59 bar could not say it was pre-market, and a
            -- reader could not tell an IEX bar from a consolidated one.
            ALTER TABLE tradfi_bars ADD COLUMN IF NOT EXISTS source TEXT;
        """,
        "transactional": False,
        "timeout": 600
    },
    {
        "version": "0056_factor_scores_and_ic",
        "sql": """
            -- Each night's factor scores, kept, and their grade once the horizon
            -- has passed (shared/utils/ic_monitor.py): the live IC beside the
            -- IC the walk-forward promised.
            CREATE TABLE IF NOT EXISTS factor_scores_daily (
                as_of       DATE NOT NULL,
                horizon     TEXT NOT NULL,
                ticker      TEXT NOT NULL,
                percentile  DOUBLE PRECISION NOT NULL,
                PRIMARY KEY (as_of, horizon, ticker)
            );
            CREATE TABLE IF NOT EXISTS factor_ic (
                as_of       DATE NOT NULL,
                horizon     TEXT NOT NULL,
                ic          DOUBLE PRECISION,
                n           INTEGER NOT NULL,
                end_day     DATE,
                graded_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (as_of, horizon)
            );
        """,
        "transactional": True
    },
    {
        "version": "0057_form144_and_eia",
        "sql": """
            -- Insiders' notices of proposed sales (shared/utils/form144.py).
            CREATE TABLE IF NOT EXISTS form144_notices (
                accession         TEXT PRIMARY KEY,
                issuer_cik        TEXT,
                ticker            TEXT,
                issuer_name       TEXT,
                seller            TEXT,
                relationship      TEXT,
                security          TEXT,
                shares            DOUBLE PRECISION,
                market_value      DOUBLE PRECISION,
                pct_outstanding   DOUBLE PRECISION,
                approx_sale_date  DATE,
                acquired_how      TEXT,
                notice_date       DATE,
                created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS form144_ticker ON form144_notices (ticker, notice_date DESC);
            -- EIA's weekly petroleum stocks (shared/utils/eia.py): one row per
            -- series per week, in thousand barrels.
            CREATE TABLE IF NOT EXISTS eia_weekly (
                series       TEXT NOT NULL,
                week_ending  DATE NOT NULL,
                value        DOUBLE PRECISION NOT NULL,
                PRIMARY KEY (series, week_ending)
            );
        """,
        "transactional": True
    },
    {
        "version": "0058_macro_first_release",
        "sql": """
            -- Macro series as first published (FRED output_type=4): point in
            -- time, before the revisions today's history carries.
            CREATE TABLE IF NOT EXISTS macro_first_release (
                series_id       TEXT NOT NULL,
                period          DATE NOT NULL,
                value           DOUBLE PRECISION NOT NULL,
                realtime_start  DATE,
                PRIMARY KEY (series_id, period)
            );
        """,
        "transactional": True
    },
    {
        "version": "0059_vendor_shares",
        "sql": """
            -- Shares outstanding from Finnhub for ranked stocks the SEC frames
            -- leave out (services/collector-filings/vendor_shares.py).
            CREATE TABLE IF NOT EXISTS vendor_shares (
                ticker   TEXT NOT NULL,
                as_of    DATE NOT NULL,
                shares   DOUBLE PRECISION NOT NULL,
                source   TEXT NOT NULL,
                PRIMARY KEY (ticker, as_of)
            );
        """,
        "transactional": True
    },
    {
        "version": "0060_overlay_sizing",
        "sql": """
            -- The model portfolio's overlay size and SPY core weight, decided
            -- each night (volatility target, equity-regime gauge, beta hedge),
            -- and what each marked session used.
            ALTER TABLE model_portfolio_state ADD COLUMN IF NOT EXISTS sizing JSONB;
            ALTER TABLE model_portfolio_nav ADD COLUMN IF NOT EXISTS gross DOUBLE PRECISION;
            ALTER TABLE model_portfolio_nav ADD COLUMN IF NOT EXISTS core DOUBLE PRECISION;
        """,
        "transactional": True
    },
    {
        "version": "0061_insider_transactions",
        "sql": """
            -- Insider open-market trades from the SEC's quarterly Form 3/4/5
            -- data sets, each classified routine or opportunistic
            -- (shared/utils/insider_history.py).
            CREATE TABLE IF NOT EXISTS insider_transactions (
                accession      TEXT NOT NULL,
                line           TEXT NOT NULL,
                owner_cik      TEXT NOT NULL,
                filed          DATE NOT NULL,
                traded         DATE NOT NULL,
                issuer_cik     TEXT,
                ticker         TEXT NOT NULL,
                owner_name     TEXT,
                relationship   TEXT,
                title          TEXT,
                code           TEXT NOT NULL,
                shares         DOUBLE PRECISION,
                price          DOUBLE PRECISION,
                planned        BOOLEAN NOT NULL DEFAULT FALSE,
                insider_class  TEXT,
                PRIMARY KEY (accession, line, owner_cik)
            );
            CREATE INDEX IF NOT EXISTS insider_transactions_owner ON insider_transactions (owner_cik, traded);
            CREATE INDEX IF NOT EXISTS insider_transactions_ticker ON insider_transactions (ticker, filed);
        """,
        "transactional": True
    },
    {
        "version": "0062_stock_news",
        "sql": """
            -- Company news from Alpaca's feed (Benzinga), tagged with its
            -- stocks, and FinBERT's tone for each headline
            -- (shared/utils/stock_news.py).
            CREATE TABLE IF NOT EXISTS stock_news (
                id          BIGINT PRIMARY KEY,
                created_at  TIMESTAMPTZ NOT NULL,
                symbols     TEXT[] NOT NULL DEFAULT '{}',
                headline    TEXT NOT NULL,
                summary     TEXT,
                source      TEXT,
                url         TEXT,
                positive    REAL,
                negative    REAL,
                neutral     REAL,
                scored_at   TIMESTAMPTZ
            );
            CREATE INDEX IF NOT EXISTS stock_news_created ON stock_news (created_at DESC);
            CREATE INDEX IF NOT EXISTS stock_news_symbols ON stock_news USING GIN (symbols);
            CREATE INDEX IF NOT EXISTS stock_news_unscored ON stock_news (created_at DESC) WHERE scored_at IS NULL;
        """,
        "transactional": True
    },
    {
        "version": "0063_option_idea_grades",
        "sql": """
            -- Each logged option idea's result at expiry: profit or loss per
            -- contract from the stock's close, and on the capital at risk.
            ALTER TABLE recommendation_log ADD COLUMN IF NOT EXISTS option_pnl DOUBLE PRECISION;
            ALTER TABLE recommendation_log ADD COLUMN IF NOT EXISTS option_return_on_risk DOUBLE PRECISION;
            ALTER TABLE recommendation_log ADD COLUMN IF NOT EXISTS option_graded_at TIMESTAMPTZ;
        """,
        "transactional": True
    },
    {
        "version": "0064_option_iv_history",
        "sql": """
            -- Option-implied measures rebuilt from daily option bars
            -- (shared/utils/option_iv.py), apart from the live option_daily
            -- so a study never mixes the two definitions.
            CREATE TABLE IF NOT EXISTS option_iv_history (
                ticker            TEXT NOT NULL,
                day               DATE NOT NULL,
                atm_iv            DOUBLE PRECISION,
                iv_skew           DOUBLE PRECISION,
                skew_expiry_days  INTEGER,
                cp_iv_spread      DOUBLE PRECISION,
                cp_pairs          INTEGER,
                call_volume       DOUBLE PRECISION,
                put_volume        DOUBLE PRECISION,
                put_call_ratio    DOUBLE PRECISION,
                contracts         INTEGER,
                spot              DOUBLE PRECISION,
                updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (ticker, day)
            );
            CREATE INDEX IF NOT EXISTS option_iv_history_day ON option_iv_history (day);
        """,
        "transactional": True
    },
    {
        "version": "0065_news_embed",
        "sql": """
            -- Each stock's company-news embeddings summed per news day
            -- (shared/utils/news_embed.py): 768 float16 values packed in v.
            -- The monthly refit reads it; the live scorer adds to it.
            CREATE TABLE IF NOT EXISTS news_embed_daily (
                day     DATE NOT NULL,
                ticker  TEXT NOT NULL,
                n       INTEGER NOT NULL,
                v       BYTEA NOT NULL,
                PRIMARY KEY (day, ticker)
            );
            -- The walk-forward's out-of-sample score for each stock and
            -- session, from a model trained only on earlier months.
            CREATE TABLE IF NOT EXISTS news_embed_oos (
                day       DATE NOT NULL,
                ticker    TEXT NOT NULL,
                score     DOUBLE PRECISION NOT NULL,
                fitted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (day, ticker)
            );
        """,
        "transactional": True
    },
    {
        "version": "0066_issuer_kind",
        "sql": """
            -- What kind of issuer stands behind a ticker, from its EDGAR
            -- submissions: a domestic operating company, a foreign private
            -- issuer (annual report on 20-F or 40-F: traded here as ADRs or
            -- foreign ordinary shares), or a partnership (L.P. units).
            ALTER TABLE company_profile ADD COLUMN IF NOT EXISTS issuer_kind TEXT;
            ALTER TABLE company_profile ADD COLUMN IF NOT EXISTS state_of_incorporation TEXT;
        """,
        "transactional": True
    },
    {
        "version": "0067_user_preferences",
        "sql": """
            -- Each signed-in person's own settings: the stocks they follow, their
            -- town, and what home leads with. Keyed by the gateway-verified
            -- identity (the session's email), one row per person.
            CREATE TABLE IF NOT EXISTS user_preferences (
                owner       TEXT PRIMARY KEY,
                prefs       JSONB NOT NULL DEFAULT '{}'::jsonb,
                updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
        """,
        "transactional": True
    },
    {
        "version": "0068_auto_trade_orders",
        "sql": """
            -- Every order the auto-trader (services/agents/auto_trader.py) sent to
            -- the paper account to mirror the model portfolio, with the venue's
            -- answer. Also the record of which names it manages: it never trades
            -- a position it did not open.
            CREATE TABLE IF NOT EXISTS auto_trade_orders (
                id            BIGSERIAL PRIMARY KEY,
                day           DATE NOT NULL,
                portfolio     TEXT NOT NULL,
                symbol        TEXT NOT NULL,
                side          TEXT NOT NULL,
                qty           DOUBLE PRECISION NOT NULL,
                reason        TEXT NOT NULL,
                order_id      TEXT,
                status        TEXT NOT NULL,
                error         TEXT,
                submitted_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS auto_trade_orders_day ON auto_trade_orders (portfolio, day);
        """,
        "transactional": True
    },
    {
        "version": "0069_tick_trades_quotes",
        "sql": """
            -- Every trade and top-of-book change for the names the portfolio
            -- holds or is about to trade (shared/utils/live_focus.py), from the
            -- free IEX stream: one venue's prints, a few percent of the tape,
            -- but tick by tick. Compressed after a day, kept 90 days -- enough
            -- to study order flow around the book's own trades.
            CREATE TABLE IF NOT EXISTS tick_trades (
                ticker      TEXT NOT NULL,
                time        TIMESTAMPTZ NOT NULL,
                price       DOUBLE PRECISION NOT NULL,
                size        DOUBLE PRECISION NOT NULL,
                trade_id    BIGINT,
                exchange    TEXT,
                conditions  TEXT[],
                source      TEXT NOT NULL
            );
            SELECT create_hypertable('tick_trades', 'time', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
            CREATE INDEX IF NOT EXISTS tick_trades_ticker_time ON tick_trades (ticker, time DESC);
            ALTER TABLE tick_trades SET (
                timescaledb.compress,
                timescaledb.compress_segmentby = 'ticker',
                timescaledb.compress_orderby = 'time DESC'
            );
            SELECT add_compression_policy('tick_trades', INTERVAL '1 day', if_not_exists => TRUE);
            SELECT add_retention_policy('tick_trades', INTERVAL '90 days', if_not_exists => TRUE);

            CREATE TABLE IF NOT EXISTS tick_quotes (
                ticker      TEXT NOT NULL,
                time        TIMESTAMPTZ NOT NULL,
                bid         DOUBLE PRECISION,
                bid_size    DOUBLE PRECISION,
                ask         DOUBLE PRECISION,
                ask_size    DOUBLE PRECISION,
                source      TEXT NOT NULL
            );
            SELECT create_hypertable('tick_quotes', 'time', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
            CREATE INDEX IF NOT EXISTS tick_quotes_ticker_time ON tick_quotes (ticker, time DESC);
            ALTER TABLE tick_quotes SET (
                timescaledb.compress,
                timescaledb.compress_segmentby = 'ticker',
                timescaledb.compress_orderby = 'time DESC'
            );
            SELECT add_compression_policy('tick_quotes', INTERVAL '1 day', if_not_exists => TRUE);
            SELECT add_retention_policy('tick_quotes', INTERVAL '90 days', if_not_exists => TRUE);
        """,
        "transactional": False
    },
    {
        "version": "0070_option_ticks",
        "sql": """
            -- Quotes and trades on the options of the live focus, from the free
            -- plan's indicative option stream (200 contracts; not OPRA, so
            -- prices are indicative, not executable). Compressed after a day,
            -- kept 90 days.
            CREATE TABLE IF NOT EXISTS option_ticks (
                contract    TEXT NOT NULL,
                underlying  TEXT NOT NULL,
                time        TIMESTAMPTZ NOT NULL,
                kind        TEXT NOT NULL,
                bid         DOUBLE PRECISION,
                bid_size    DOUBLE PRECISION,
                ask         DOUBLE PRECISION,
                ask_size    DOUBLE PRECISION,
                price       DOUBLE PRECISION,
                size        DOUBLE PRECISION,
                source      TEXT NOT NULL
            );
            SELECT create_hypertable('option_ticks', 'time', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
            CREATE INDEX IF NOT EXISTS option_ticks_underlying_time ON option_ticks (underlying, time DESC);
            ALTER TABLE option_ticks SET (
                timescaledb.compress,
                timescaledb.compress_segmentby = 'underlying',
                timescaledb.compress_orderby = 'time DESC'
            );
            SELECT add_compression_policy('option_ticks', INTERVAL '1 day', if_not_exists => TRUE);
            SELECT add_retention_policy('option_ticks', INTERVAL '90 days', if_not_exists => TRUE);
        """,
        "transactional": False
    },
    {
        "version": "0071_option_chain_daily",
        "sql": """
            -- Each evening's option chain per stock, summarised
            -- (shared/utils/option_chain.py) from Cboe's free delayed chains:
            -- volume and open interest by side, Cboe's 30-day IV, ATM IV and
            -- 25-delta skew. Open interest day over day shows positions being
            -- opened, which Alpaca's option bars cannot.
            CREATE TABLE IF NOT EXISTS option_chain_daily (
                ticker       TEXT NOT NULL,
                day          DATE NOT NULL,
                call_volume  DOUBLE PRECISION,
                put_volume   DOUBLE PRECISION,
                call_oi      DOUBLE PRECISION,
                put_oi       DOUBLE PRECISION,
                pcr_volume   DOUBLE PRECISION,
                pcr_oi       DOUBLE PRECISION,
                iv30         DOUBLE PRECISION,
                atm_iv       DOUBLE PRECISION,
                skew_25d     DOUBLE PRECISION,
                expiry_days  INTEGER,
                contracts    INTEGER,
                spot         DOUBLE PRECISION,
                source       TEXT NOT NULL DEFAULT 'cboe_delayed',
                fetched_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (ticker, day)
            );
        """,
        "transactional": True
    },
    {
        "version": "0072_commodity_prices_and_stock_features",
        "sql": """
            -- Daily prices of what companies make and buy: futures, memory-chip
            -- spot prices, GPU rental rates (services/collector-tradfi/commodities.py).
            CREATE TABLE IF NOT EXISTS commodity_prices (
                series  TEXT NOT NULL,
                day     DATE NOT NULL,
                value   DOUBLE PRECISION NOT NULL,
                unit    TEXT,
                source  TEXT NOT NULL,
                PRIMARY KEY (series, day)
            );

            -- One table every domain writes per-stock, per-day values into:
            -- the integration contract between the platform's domains and the
            -- stock model. Point in time (a value is dated the day it became
            -- known); read by the model only through a pre-registered trial.
            CREATE TABLE IF NOT EXISTS stock_features_daily (
                ticker   TEXT NOT NULL,
                day      DATE NOT NULL,
                feature  TEXT NOT NULL,
                value    DOUBLE PRECISION,
                source   TEXT NOT NULL,
                PRIMARY KEY (ticker, day, feature)
            );
            CREATE INDEX IF NOT EXISTS stock_features_feature_day ON stock_features_daily (feature, day);
        """,
        "transactional": True
    },
    {
        "version": "0073_macro_indices_and_customer_links",
        "sql": """
            -- Published risk indices, daily or monthly (a monthly value is dated
            -- the first of its month): the Caldara-Iacoviello geopolitical risk
            -- index and its country series (services/collector-tradfi/commodities.py).
            CREATE TABLE IF NOT EXISTS macro_indices (
                series  TEXT NOT NULL,
                day     DATE NOT NULL,
                value   DOUBLE PRECISION NOT NULL,
                source  TEXT NOT NULL,
                PRIMARY KEY (series, day)
            );

            -- A supplier's major customers as its 10-K names them (Regulation
            -- S-K requires any customer over 10% of revenue). Dated by the
            -- filing, so reading it forward is point in time.
            CREATE TABLE IF NOT EXISTS customer_links (
                supplier         TEXT NOT NULL,
                customer_name    TEXT NOT NULL,
                customer_ticker  TEXT,
                pct              DOUBLE PRECISION,
                filed            DATE NOT NULL,
                accession        TEXT NOT NULL,
                method           TEXT NOT NULL,
                PRIMARY KEY (supplier, accession, customer_name)
            );
            CREATE INDEX IF NOT EXISTS customer_links_customer ON customer_links (customer_ticker);
        """,
        "transactional": True
    },
    {
        "version": "0074_stock_news_llm",
        "sql": """
            -- A language model's read of each single-stock headline: good (1),
            -- bad (-1) or unclear (0) for the price (services/agents/llm_news_job.py).
            -- Scored forward only, as headlines arrive, with the model and its
            -- training cutoff on every row: a model may remember what prices did
            -- before its cutoff, so only headlines after it can test the score.
            CREATE TABLE IF NOT EXISTS stock_news_llm (
                news_id     BIGINT NOT NULL,
                ticker      TEXT NOT NULL,
                created_at  TIMESTAMPTZ NOT NULL,
                score       SMALLINT NOT NULL,
                model       TEXT NOT NULL,
                cutoff      DATE,
                scored_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (news_id, model)
            );
            CREATE INDEX IF NOT EXISTS stock_news_llm_ticker_time ON stock_news_llm (ticker, created_at);
        """,
        "transactional": True
    },
    {
        "version": "0075_auto_trade_equity",
        "sql": """
            -- The traded book's equity and SPY's close once a session, for the
            -- auto-trader's halts: day loss, drawdown, and drift against SPY.
            CREATE TABLE IF NOT EXISTS auto_trade_equity (
                day        DATE NOT NULL,
                portfolio  TEXT NOT NULL,
                equity     DOUBLE PRECISION NOT NULL,
                spy_close  DOUBLE PRECISION,
                PRIMARY KEY (day, portfolio)
            );
        """,
        "transactional": True
    },
    {
        "version": "0076_session_aligned_rollups",
        "sql": """
            -- Daily, weekly and monthly bars of the regular session on the New
            -- York calendar, and 4-hour bars on New York hours. These bucketed
            -- by UTC day over every session: measured 29 Oct 2026 against SIP
            -- daily bars, the 1d view's close was off by more than 0.2% on 45%
            -- of stock-days, its open on 59% and its range outside SIP's on
            -- 38%; over the regular session from the same minutes, 8%, and the
            -- range 0.9%. 09:30-16:00 inclusive by clock, not by the session
            -- label: the 16:00 minute carries the closing auction and is
            -- labelled AFTER_HOURS. The month view bucketed 30 days, not
            -- calendar months. Nothing depends on these views.
            DROP MATERIALIZED VIEW IF EXISTS tradfi_bars_1d CASCADE;
            DROP MATERIALIZED VIEW IF EXISTS tradfi_bars_1w CASCADE;
            DROP MATERIALIZED VIEW IF EXISTS tradfi_bars_1mth CASCADE;
            DROP MATERIALIZED VIEW IF EXISTS tradfi_bars_4h CASCADE;

            CREATE MATERIALIZED VIEW tradfi_bars_1d WITH (timescaledb.continuous) AS
            SELECT ticker, time_bucket('1 day', time, 'America/New_York') AS bucket_time,
                   FIRST(open, time) AS open, MAX(high) AS high, MIN(low) AS low,
                   LAST(close, time) AS close, SUM(volume) AS volume
            FROM tradfi_bars WHERE (time AT TIME ZONE 'America/New_York')::time BETWEEN '09:30' AND '16:00'
            GROUP BY ticker, time_bucket('1 day', time, 'America/New_York') WITH NO DATA;
            ALTER MATERIALIZED VIEW tradfi_bars_1d SET (timescaledb.materialized_only = false);
            SELECT add_continuous_aggregate_policy('tradfi_bars_1d', start_offset => INTERVAL '30 days',
                end_offset => INTERVAL '1 day', schedule_interval => INTERVAL '1 day', if_not_exists => TRUE);

            CREATE MATERIALIZED VIEW tradfi_bars_1w WITH (timescaledb.continuous) AS
            SELECT ticker, time_bucket('1 week', time, 'America/New_York') AS bucket_time,
                   FIRST(open, time) AS open, MAX(high) AS high, MIN(low) AS low,
                   LAST(close, time) AS close, SUM(volume) AS volume
            FROM tradfi_bars WHERE (time AT TIME ZONE 'America/New_York')::time BETWEEN '09:30' AND '16:00'
            GROUP BY ticker, time_bucket('1 week', time, 'America/New_York') WITH NO DATA;
            SELECT add_continuous_aggregate_policy('tradfi_bars_1w', start_offset => INTERVAL '180 days',
                end_offset => INTERVAL '1 week', schedule_interval => INTERVAL '1 day', if_not_exists => TRUE);

            CREATE MATERIALIZED VIEW tradfi_bars_1mth WITH (timescaledb.continuous) AS
            SELECT ticker, time_bucket('1 month', time, 'America/New_York') AS bucket_time,
                   FIRST(open, time) AS open, MAX(high) AS high, MIN(low) AS low,
                   LAST(close, time) AS close, SUM(volume) AS volume
            FROM tradfi_bars WHERE (time AT TIME ZONE 'America/New_York')::time BETWEEN '09:30' AND '16:00'
            GROUP BY ticker, time_bucket('1 month', time, 'America/New_York') WITH NO DATA;
            SELECT add_continuous_aggregate_policy('tradfi_bars_1mth', start_offset => INTERVAL '365 days',
                end_offset => INTERVAL '1 month', schedule_interval => INTERVAL '1 day', if_not_exists => TRUE);

            CREATE MATERIALIZED VIEW tradfi_bars_4h WITH (timescaledb.continuous) AS
            SELECT ticker, time_bucket('4 hours', time, 'America/New_York') AS bucket_time,
                   FIRST(open, time) AS open, MAX(high) AS high, MIN(low) AS low,
                   LAST(close, time) AS close, SUM(volume) AS volume
            FROM tradfi_bars
            GROUP BY ticker, time_bucket('4 hours', time, 'America/New_York') WITH NO DATA;
            SELECT add_continuous_aggregate_policy('tradfi_bars_4h', start_offset => INTERVAL '30 days',
                end_offset => INTERVAL '4 hours', schedule_interval => INTERVAL '4 hours', if_not_exists => TRUE);

            CALL refresh_continuous_aggregate('tradfi_bars_1d', NULL, NOW() - INTERVAL '1 day');
            CALL refresh_continuous_aggregate('tradfi_bars_1w', NULL, NOW() - INTERVAL '1 week');
            CALL refresh_continuous_aggregate('tradfi_bars_1mth', NULL, NOW() - INTERVAL '1 month');
            CALL refresh_continuous_aggregate('tradfi_bars_4h', NULL, NOW() - INTERVAL '4 hours');
        """,
        "transactional": False
    },
    {
        "version": "0077_macro_bars_and_sympathy_peers",
        "sql": """
            -- Daily closes for macro instruments the stock bars never carry:
            -- Treasury par yields (US02Y, US10Y, US30Y, from Treasury.gov) and
            -- futures, the dollar and VIX (Yahoo's chart API). Exposure edges
            -- point at 11 futures and only CL=F and GC=F had any stored bars
            -- (9 sessions each); US10Y had none anywhere. A yield's close is
            -- the yield in percent, not a price.
            CREATE TABLE IF NOT EXISTS macro_daily_bars (
                symbol  TEXT NOT NULL,
                day     DATE NOT NULL,
                close   DOUBLE PRECISION NOT NULL,
                source  TEXT NOT NULL,
                PRIMARY KEY (symbol, day)
            );
            -- Measured sympathy peers (shared/utils/sympathy.py): stocks whose
            -- daily moves net of SPY tracked each other over 120 sessions.
            -- Rebuilt nightly; the stock correlation agent picks movers only
            -- from here, where the model used to name them.
            CREATE TABLE IF NOT EXISTS sympathy_peers (
                ticker  TEXT NOT NULL,
                peer    TEXT NOT NULL,
                corr    DOUBLE PRECISION NOT NULL,
                n       INTEGER NOT NULL,
                as_of   DATE NOT NULL,
                PRIMARY KEY (ticker, peer)
            );
        """,
        "transactional": True
    },
    {
        "version": "0078_macro_exposures",
        "sql": """
            -- Measured exposures of stocks to macro instruments
            -- (shared/utils/macro_exposure.py): the instrument's term in a
            -- daily regression with the market, |t| >= 3 over 252 sessions.
            -- The graph's exposure edges were sector priors at weight 1.0;
            -- the stock correlation agent reads these instead.
            CREATE TABLE IF NOT EXISTS macro_exposures (
                ticker        TEXT NOT NULL,
                macro         TEXT NOT NULL,
                beta          DOUBLE PRECISION NOT NULL,
                t             DOUBLE PRECISION NOT NULL,
                partial_corr  DOUBLE PRECISION NOT NULL,
                n             INTEGER NOT NULL,
                as_of         DATE NOT NULL,
                PRIMARY KEY (ticker, macro)
            );
        """,
        "transactional": True
    },
    {
        "version": "0079_headline_event_type",
        "sql": """
            -- The kind of event each scored headline reports, from a fixed list
            -- (shared/utils/llm_news.EVENT_TYPES), read in the same call as its
            -- good/bad score: return effects differ by event type (Li, Qiao &
            -- Zheng 2025). Null for headlines scored before 30 Oct 2026.
            ALTER TABLE stock_news_llm ADD COLUMN IF NOT EXISTS event_type TEXT;
        """,
        "transactional": True
    },
    {
        "version": "0080_text_peers",
        "sql": """
            -- Peers from 10-K business descriptions (shared/utils/text_peers.py),
            -- after Hoberg & Phillips' text-based industries; rebuilt nightly.
            CREATE TABLE IF NOT EXISTS text_peers (
                ticker  TEXT NOT NULL,
                peer    TEXT NOT NULL,
                sim     DOUBLE PRECISION NOT NULL,
                as_of   DATE NOT NULL,
                PRIMARY KEY (ticker, peer)
            );
        """,
        "transactional": True
    },
    {
        "version": "0081_oil_flow",
        "sql": """
            -- A durable ship registry: identity, class and draught lived only in
            -- Redis for ten days (3,252 ships of the 21,051 seen), so a flow index
            -- could not tell a tanker from a tug a fortnight later.
            CREATE TABLE IF NOT EXISTS vessel_registry (
                mmsi         TEXT PRIMARY KEY,
                name         TEXT,
                vessel_type  TEXT,
                imo          TEXT,
                draught      DOUBLE PRECISION,
                max_draught  DOUBLE PRECISION,
                updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            -- Daily oil-flow measures per site (shared/utils/oil_flow.py): radar
            -- target density, gate transits, tankers in port and their laden
            -- share, dark and ship-to-ship activity.
            CREATE TABLE IF NOT EXISTS oil_flow_daily (
                day     DATE NOT NULL,
                site    TEXT NOT NULL,
                metric  TEXT NOT NULL,
                value   DOUBLE PRECISION NOT NULL,
                n       INTEGER,
                source  TEXT NOT NULL,
                PRIMARY KEY (day, site, metric)
            );
        """,
        "transactional": True
    },
    {
        "version": "0082_vessel_registry_min_draught",
        "sql": """
            -- A laden call needs the ship's own range: a VLCC at 11 m is in
            -- ballast and an Aframax at 11 m is loaded, so one draught alone
            -- says nothing until both ends of the range have been seen.
            ALTER TABLE vessel_registry ADD COLUMN IF NOT EXISTS min_draught DOUBLE PRECISION;
        """,
        "transactional": True
    },
    {
        "version": "0083_notifications",
        "sql": """
            -- The inbox: one row per thing told to one person. `owner` is the
            -- identity user_preferences is keyed by; the unique key is what
            -- stops a retried or overlapping run telling them twice.
            CREATE TABLE IF NOT EXISTS notifications (
                id          BIGSERIAL PRIMARY KEY,
                owner       TEXT NOT NULL,
                kind        TEXT NOT NULL,
                ticker      TEXT,
                title       TEXT NOT NULL,
                body        TEXT NOT NULL DEFAULT '',
                url         TEXT NOT NULL DEFAULT '',
                dedupe_key  TEXT NOT NULL,
                created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                read_at     TIMESTAMPTZ,
                emailed_at  TIMESTAMPTZ,
                UNIQUE (owner, dedupe_key)
            );
            CREATE INDEX IF NOT EXISTS notifications_owner_time ON notifications (owner, created_at DESC);
        """,
        "transactional": True
    },
    {
        "version": "0084_company_news_score_is_not_tone",
        "sql": """
            -- These scores were abs(tone), so every row read 0.90 or more; see
            -- EVENT_ANOMALY_SCORE in shared/utils/stock_news.py. The tone stays
            -- in financial_data and sentiment.
            UPDATE events SET anomaly_score = 0.5
            WHERE source = 'alpaca_news' AND type = 'headline' AND anomaly_score <> 0.5;
        """,
        "transactional": True
    },
    {
        "version": "0085_fails_and_fund_holdings",
        "sql": """
            -- SEC bulk sets (shared/utils/sec_holdings.py). A fund files in one
            -- quarter's zip only, so a month spans quarters: readers sum them.
            CREATE TABLE IF NOT EXISTS fails_to_deliver (
                settle_day DATE NOT NULL,
                ticker     TEXT NOT NULL,
                cusip      TEXT NOT NULL,
                quantity   BIGINT NOT NULL,
                price      DOUBLE PRECISION,
                PRIMARY KEY (settle_day, ticker)
            );
            CREATE INDEX IF NOT EXISTS idx_fails_ticker ON fails_to_deliver (ticker, settle_day DESC);
            CREATE TABLE IF NOT EXISTS fund_holdings_monthly (
                quarter      TEXT NOT NULL,
                report_month DATE NOT NULL,
                ticker       TEXT NOT NULL,
                positions    INTEGER NOT NULL,
                shares       DOUBLE PRECISION NOT NULL,
                value_usd    DOUBLE PRECISION NOT NULL,
                first_public DATE NOT NULL,
                PRIMARY KEY (quarter, report_month, ticker)
            );
            CREATE INDEX IF NOT EXISTS idx_fund_holdings_ticker ON fund_holdings_monthly (ticker, report_month DESC);
            CREATE TABLE IF NOT EXISTS sec_bulk_files (
                name        TEXT PRIMARY KEY,
                kind        TEXT NOT NULL,
                attempts    INTEGER NOT NULL DEFAULT 0,
                rows_stored INTEGER,
                loaded_at   TIMESTAMPTZ,
                last_error  TEXT
            );
        """,
        "transactional": True
    },
    {
        "version": "0086_auto_trade_fills",
        "sql": """
            -- What each order actually did. ref_price is the live price at the
            -- decision, null on orders from before this. Paper fills ignore
            -- liquidity, so the gap to it is a floor on the real cost.
            ALTER TABLE auto_trade_orders
                ADD COLUMN IF NOT EXISTS ref_price DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS filled_qty DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS fill_price DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS fill_status TEXT,
                ADD COLUMN IF NOT EXISTS fill_checks INTEGER NOT NULL DEFAULT 0;
        """,
        "transactional": True
    },
    {
        "version": "0087_cusip_tickers",
        "sql": """
            -- Each CUSIP's latest symbol. Asking fails_to_deliver for this scans
            -- 13.9M rows and timed out, which stopped the N-PORT load.
            CREATE TABLE IF NOT EXISTS cusip_tickers (
                cusip    TEXT PRIMARY KEY,
                ticker   TEXT NOT NULL,
                last_day DATE NOT NULL
            );
            INSERT INTO cusip_tickers (cusip, ticker, last_day)
            SELECT DISTINCT ON (cusip) cusip, ticker, settle_day FROM fails_to_deliver
            ORDER BY cusip, settle_day DESC
            ON CONFLICT (cusip) DO NOTHING;
        """,
        "transactional": True
    },
    {
        "version": "0088_auto_trade_client_order_id",
        "sql": """
            -- Finds an order whose response was lost; status 'unknown' means just that.
            ALTER TABLE auto_trade_orders ADD COLUMN IF NOT EXISTS client_order_id TEXT;
        """,
        "transactional": True
    },
    {
        "version": "0089_price_alerts",
        "sql": """
            -- A viewer's price alerts (in-app and browser). Evaluated on read from stored minute bars since checked_at;
            -- seen_at is when the viewer acknowledged the notification.
            CREATE TABLE IF NOT EXISTS price_alerts (
                id               BIGSERIAL PRIMARY KEY,
                owner            TEXT NOT NULL,
                ticker           TEXT NOT NULL,
                direction        TEXT NOT NULL CHECK (direction IN ('above', 'below')),
                level            DOUBLE PRECISION NOT NULL CHECK (level > 0),
                note             TEXT,
                created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                checked_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                triggered_at     TIMESTAMPTZ,
                triggered_price  DOUBLE PRECISION,
                seen_at          TIMESTAMPTZ
            );
            CREATE INDEX IF NOT EXISTS price_alerts_owner ON price_alerts (owner, created_at DESC);
            CREATE INDEX IF NOT EXISTS price_alerts_active ON price_alerts (owner) WHERE triggered_at IS NULL;
        """,
        "transactional": True
    },
    {
        "version": "0090_autovacuum_and_unused_index",
        "sql": """
            -- Tables that are rewritten in bulk each day (daily-bar upserts, feature and rate refreshes) gather dead rows faster than the
            -- default 20% threshold clears them: daily_bars held 5M dead tuples against 20M live (13 Nov 2026). Vacuum and analyse at 2%.
            ALTER TABLE daily_bars SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
            ALTER TABLE stock_features_daily SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
            ALTER TABLE borrow_rates SET (autovacuum_vacuum_scale_factor = 0.05, autovacuum_analyze_scale_factor = 0.05);
            ALTER TABLE fundamentals SET (autovacuum_vacuum_scale_factor = 0.05, autovacuum_analyze_scale_factor = 0.05);
            -- 606 MB, never scanned (idx_scan 0); nothing in the code reads fails_to_deliver by ticker, only inserts into it.
            DROP INDEX IF EXISTS idx_fails_ticker;
        """,
        "transactional": True
    },
    {
        "version": "0091_pg_stat_statements",
        "sql": """
            -- Query timing (13 Nov 2026): the library is preloaded in docker-compose.yml; this creates the view in a fresh database.
            CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
        """,
        "transactional": True
    },
    {
        "version": "0092_cftc_cot_treasury_auctions",
        "sql": """
            -- Free datasets collected at release for measurement only (13 Nov 2026); nothing reads these into an alert. report_date is the
            -- positions' as-of Tuesday, published_at the release time (scheduled; published_basis says how it was set), fetched_at when we stored it.
            CREATE TABLE IF NOT EXISTS cftc_cot (
                report_date     DATE NOT NULL,
                contract_code   TEXT NOT NULL,
                market_name     TEXT,
                exchange_code   TEXT,
                commodity_name  TEXT,
                open_interest   BIGINT,
                prod_long       BIGINT, prod_short   BIGINT,
                swap_long       BIGINT, swap_short   BIGINT, swap_spread BIGINT,
                mm_long         BIGINT, mm_short     BIGINT, mm_spread   BIGINT,
                other_long      BIGINT, other_short  BIGINT,
                nonrept_long    BIGINT, nonrept_short BIGINT,
                chg_mm_long     BIGINT, chg_mm_short BIGINT,
                published_at    TIMESTAMPTZ NOT NULL,
                published_basis TEXT NOT NULL,
                fetched_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (contract_code, report_date)
            );
            CREATE INDEX IF NOT EXISTS cftc_cot_published ON cftc_cot (published_at DESC);
            CREATE TABLE IF NOT EXISTS treasury_auctions (
                cusip            TEXT NOT NULL,
                auction_date     DATE NOT NULL,
                security_type    TEXT NOT NULL,
                security_term    TEXT NOT NULL,
                issue_date       DATE,
                close_time       TEXT,
                bid_to_cover     DOUBLE PRECISION,
                high_yield       DOUBLE PRECISION,
                median_yield     DOUBLE PRECISION,
                offering_amount  DOUBLE PRECISION,
                indirect_awarded DOUBLE PRECISION, direct_awarded DOUBLE PRECISION, dealer_awarded DOUBLE PRECISION,
                indirect_share   DOUBLE PRECISION, direct_share   DOUBLE PRECISION, dealer_share   DOUBLE PRECISION,
                reopening        BOOLEAN,
                cash_management  BOOLEAN,
                published_at     TIMESTAMPTZ NOT NULL,
                published_basis  TEXT NOT NULL,
                fetched_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (cusip, auction_date)
            );
            CREATE INDEX IF NOT EXISTS treasury_auctions_day ON treasury_auctions (auction_date DESC);
        """,
        "transactional": True
    },
    {
        "version": "0093_reg_sho_threshold",
        "sql": """
            -- Reg SHO threshold list, one row per symbol per list date, as Nasdaq publishes it (13 Nov 2026). Measurement only.
            CREATE TABLE IF NOT EXISTS reg_sho_threshold (
                list_date       DATE NOT NULL,
                symbol          TEXT NOT NULL,
                security_name   TEXT,
                market_category TEXT,
                exchange        TEXT NOT NULL,
                published_at    TIMESTAMPTZ,
                fetched_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (list_date, symbol, exchange)
            );
            CREATE INDEX IF NOT EXISTS reg_sho_threshold_symbol ON reg_sho_threshold (symbol, list_date DESC);
        """,
        "transactional": True
    },
    {
        "version": "0094_agent_prediction_excess_return",
        "sql": """
            -- Market-neutral grading (registered 13 Nov 2026, report only): the stock's return over the call's window beside the
            -- return of SPY and of its sector ETF, and the excess of each. outcome_correct, direction and brier_score are untouched.
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS stock_return     DOUBLE PRECISION;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS spy_return       DOUBLE PRECISION;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS sector_etf       TEXT;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS sector_return    DOUBLE PRECISION;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS excess_spy       DOUBLE PRECISION;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS excess_sector    DOUBLE PRECISION;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS excess_graded_at TIMESTAMPTZ;
            -- Attempts that found no bars; a row is parked at the limit so one bad ticker cannot be retried forever.
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS excess_attempts  INT NOT NULL DEFAULT 0;
        """,
        "transactional": True
    },
    {
        "version": "0095_agent_prediction_excess_pending_index",
        "sql": """
            -- The backfill and the daily pass read only resolved rows still waiting for an excess return.
            CREATE INDEX IF NOT EXISTS agent_pred_excess_pending ON agent_predictions (occurred_at)
                WHERE resolved_at IS NOT NULL AND excess_graded_at IS NULL;
        """,
        "transactional": True
    },
    {
        "version": "0096_correlations_entity_index",
        "sql": """
            -- The evidence bundle, watchlist strip and digest read a stock's recent correlations by primary_entity_id: a 2 s parallel sequential scan
            -- for NVDA (review, 13 Nov 2026). This serves them from the index.
            CREATE INDEX IF NOT EXISTS correlations_entity_time ON correlations (primary_entity_id, detected_at DESC);
        """,
        "transactional": True
    },
    {
        "version": "0097_correlations_divergence_index",
        "sql": """
            -- The regime and feed queries read a stock's divergence alerts only; the (primary_entity_id, detected_at) index still reads every correlation of
            -- the stock and filters the tag afterwards (2,767 rows for NVDA, 3.3 s cold). A partial index holds just the divergence rows.
            CREATE INDEX IF NOT EXISTS correlations_divergence_entity_time ON correlations (primary_entity_id, detected_at DESC)
                WHERE 'divergence' = ANY(tags);
        """,
        "transactional": True
    },
    {
        "version": "0098_book_shadow_books",
        "sql": """
            -- The S5 (conviction-weighted) shadow of B1, recorded at each rebalance and never traded (services/agents/book_shadow.py; registered 13 Nov 2026).
            CREATE TABLE IF NOT EXISTS book_shadow_books (
                rebalanced_on  DATE NOT NULL,
                variant        TEXT NOT NULL,
                weights        JSONB NOT NULL,
                scores_as_of   DATE,
                recorded_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (rebalanced_on, variant)
            );
        """,
        "transactional": True
    },
    {
        "version": "0099_agent_prediction_excess_beta",
        "sql": """
            -- Beta-adjusted grading (report only): excess_spy credits high-beta shorts in a falling market. beta_126d is the stock's beta to SPY over the
            -- 126 sessions before the call (null under 60 returns); excess_beta = stock_return - beta_126d * spy_return. excess_spy stays for comparison.
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS beta_126d DOUBLE PRECISION;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS excess_beta DOUBLE PRECISION;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS excess_beta_attempts INT NOT NULL DEFAULT 0;
            CREATE INDEX IF NOT EXISTS agent_pred_beta_pending ON agent_predictions (occurred_at)
                WHERE excess_graded_at IS NOT NULL AND excess_beta IS NULL;
        """,
        "transactional": True
    },
    {
        "version": "0100_agent_prediction_unique",
        "sql": """
            -- Review F8 (18 Nov): the resolver persisted a prediction again on every re-resolution (6 rows for one prediction, outcomes t,t,t,t,f,t). The extra rows
            -- are copied to agent_predictions_dupes_19nov (nothing is lost), the earliest row of each prediction is kept, and a unique index with ON CONFLICT DO NOTHING in
            -- services/agents/prediction_scoring.py stops it recurring. The telemetry worker's rows (no agent name, the literal prediction_id wargame_sim) are outside it.
            CREATE TABLE IF NOT EXISTS agent_predictions_dupes_19nov AS SELECT * FROM agent_predictions WHERE false;
            INSERT INTO agent_predictions_dupes_19nov
                SELECT p.* FROM agent_predictions p
                WHERE p.agent_name IS NOT NULL AND p.agent_name <> '' AND p.prediction_id <> 'wargame_sim'
                  AND p.id <> (SELECT min(q.id) FROM agent_predictions q WHERE q.prediction_id = p.prediction_id AND q.agent_name = p.agent_name)
                  AND NOT EXISTS (SELECT 1 FROM agent_predictions_dupes_19nov d WHERE d.id = p.id);
            DELETE FROM agent_predictions p
                WHERE p.agent_name IS NOT NULL AND p.agent_name <> '' AND p.prediction_id <> 'wargame_sim'
                  AND p.id <> (SELECT min(q.id) FROM agent_predictions q WHERE q.prediction_id = p.prediction_id AND q.agent_name = p.agent_name);
            CREATE UNIQUE INDEX IF NOT EXISTS agent_pred_unique_prediction ON agent_predictions (prediction_id, agent_name)
                WHERE agent_name IS NOT NULL AND agent_name <> '' AND prediction_id <> 'wargame_sim';
        """,
        "transactional": True
    },
    {
        "version": "0101_scenario_initial_state",
        "sql": """
            -- P6 Phase 0 (21 Nov): the generator's probabilities and confidence as first written, kept once so they can be graded against confirmed or denied
            -- (hypotheses and confidence_overall are rewritten by the tracker). Null on scenarios created before this migration.
            ALTER TABLE scenarios ADD COLUMN IF NOT EXISTS initial_state JSONB;
        """,
        "transactional": True
    },
    {
        "version": "0102_book_shadow_ledger",
        "sql": """
            -- Record-only nightly measures of the stored B1 book (services/agents/shadow_ledger.py): the estimated daily borrow cost at 2% a year and
            -- the per-side veto counts. Never read by the trader.
            CREATE TABLE IF NOT EXISTS book_shadow_ledger (
                day          DATE NOT NULL,
                kind         TEXT NOT NULL,
                payload      JSONB NOT NULL,
                recorded_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (day, kind)
            );
        """,
        "transactional": True
    },
    {
        "version": "0103_option_chain_daily_surface",
        "sql": """
            -- Record-only vol-surface and dealer-flow measures beside the daily chain summary (shared/utils/option_chain.py, option_iv.py):
            -- net gamma exposure and the flip, 25-delta risk reversal (call IV minus put IV), butterfly, net charm and the variance risk
            -- premium. Stored so a registered test can judge them; nothing live reads them.
            ALTER TABLE option_chain_daily
                ADD COLUMN IF NOT EXISTS net_gex DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS gamma_flip DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS risk_reversal_25d DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS butterfly_25d DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS net_charm DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS vrp DOUBLE PRECISION;
        """,
        "transactional": True
    },
    {
        "version": "0104_agent_prediction_source",
        "sql": """
            -- What each call was made from: the event (a correlation's trigger), its type or rule, and the score the agent saw
            -- (services/agents/prediction_scoring.source_of). Without it most calls could not be traced to an event.
            ALTER TABLE agent_predictions
                ADD COLUMN IF NOT EXISTS source_event_id TEXT,
                ADD COLUMN IF NOT EXISTS source_type TEXT,
                ADD COLUMN IF NOT EXISTS source_score DOUBLE PRECISION;
        """,
        "transactional": True
    },
    {
        "version": "0105_retail_attention_daily",
        "sql": """
            -- Record-only retail attention (services/collector-social/retail_attention.py): ApeWisdom mention counts and
            -- Adanos sentiment figures. One row per day, name and source; the first row wins, so history
            -- stays as first seen. No consumer reads it until a test written in advance passes.
            CREATE TABLE IF NOT EXISTS retail_attention_daily (
                day          DATE NOT NULL,
                ticker       TEXT NOT NULL,
                source       TEXT NOT NULL,
                metrics      JSONB NOT NULL,
                collected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (day, ticker, source)
            );
            CREATE INDEX IF NOT EXISTS retail_attention_source_day ON retail_attention_daily (source, day);
        """,
        "transactional": True
    },
    {
        "version": "0106_inference_gate_log",
        "sql": """
            -- One row per candidate that reaches the agents' model gate, admitted or refused (shared/utils/gate_log.py, 27 Nov 2026). Logging only.
            CREATE TABLE IF NOT EXISTS inference_gate_log (
                id              BIGSERIAL PRIMARY KEY,
                at              TIMESTAMPTZ NOT NULL,
                agent           TEXT NOT NULL,
                ticker          TEXT,
                source_event_id TEXT,
                source_type     TEXT,
                score           DOUBLE PRECISION,
                admitted        BOOLEAN NOT NULL,
                route           TEXT NOT NULL,
                reason          TEXT NOT NULL,
                random_control  BOOLEAN NOT NULL DEFAULT FALSE
            );
            CREATE INDEX IF NOT EXISTS inference_gate_log_agent_at ON inference_gate_log (agent, at);
        """,
        "transactional": True
    },
    {
        "version": "0107_agent_prediction_contradiction_flags",
        "sql": """
            -- Record only (27 Nov 2026): which resolved or open calls contradict themselves or a sibling variant on the same ticker-day
            -- (shared/utils/call_contradictions.py). Nothing reads it and no consensus vote changes; NULL means not yet computed, an empty
            -- array means computed with no flag.
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS contradiction_flags TEXT[];
        """,
        "transactional": True
    },
    {
        "version": "0108_agent_prediction_grade_rule",
        "sql": """
            -- Which live rule judged a call (shared/utils/grade_rule.py, 27 Nov 2026). NULL: the old live-price rule, or not judged yet. No row is rewritten.
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS grade_rule TEXT;
        """,
        "transactional": True
    },
    {
        "version": "0109_universe_snapshot_daily",
        "sql": """
            -- One dated copy a day of the venue's asset list with industry codes (services/agents/universe_snapshot_job.py, 28 Nov 2026), so a later
            -- backtest can filter a past book with only what was known then. assets: {symbol: [kind, shortable, easy_to_borrow, exchange, sic]}.
            CREATE TABLE IF NOT EXISTS universe_snapshot_daily (
                day      DATE PRIMARY KEY,
                taken_at TIMESTAMPTZ NOT NULL,
                symbols  INTEGER NOT NULL,
                counts   JSONB NOT NULL,
                assets   JSONB NOT NULL
            );
        """,
        "transactional": True
    },
    {
        "version": "0110_option_surface_indicative",
        "sql": """
            -- End-of-day option summaries from Alpaca's free INDICATIVE feed (services/collector-tradfi/alpaca_surface.py, 27 Nov 2026).
            -- A table of its own: a different source from option_chain_daily (Cboe), which it must not overwrite or be read as. Greeks and
            -- volatility are computed here from quote midpoints. Volumes and open interest cover expiries to 45 days only.
            CREATE TABLE IF NOT EXISTS option_surface_indicative (
                ticker             TEXT NOT NULL,
                day                DATE NOT NULL,
                call_volume        DOUBLE PRECISION,
                put_volume         DOUBLE PRECISION,
                call_oi            DOUBLE PRECISION,
                put_oi             DOUBLE PRECISION,
                pcr_volume         DOUBLE PRECISION,
                pcr_oi             DOUBLE PRECISION,
                iv30               DOUBLE PRECISION,
                atm_iv             DOUBLE PRECISION,
                skew_25d           DOUBLE PRECISION,
                expiry_days        INTEGER,
                contracts          INTEGER,
                spot               DOUBLE PRECISION,
                net_gex            DOUBLE PRECISION,
                gamma_flip         DOUBLE PRECISION,
                risk_reversal_25d  DOUBLE PRECISION,
                butterfly_25d      DOUBLE PRECISION,
                net_charm          DOUBLE PRECISION,
                vrp                DOUBLE PRECISION,
                with_open_interest INTEGER,
                with_usable_quote  INTEGER,
                with_iv            INTEGER,
                source             TEXT NOT NULL DEFAULT 'alpaca_indicative',
                fetched_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (ticker, day)
            );
        """,
        "transactional": True
    },
    {
        "version": "0111_auto_trade_realized_shortfall",
        "sql": """
            -- Each filled order's one-way cost against its reference price, what the shortfall shadow predicted for it, and the next session's
            -- markout, signed so positive means the price then moved the order's way (AutoTrader.record_realized_shortfall, 28 Nov 2026).
            ALTER TABLE auto_trade_orders ADD COLUMN IF NOT EXISTS realized_bps DOUBLE PRECISION;
            ALTER TABLE auto_trade_orders ADD COLUMN IF NOT EXISTS predicted_cost_bps DOUBLE PRECISION;
            ALTER TABLE auto_trade_orders ADD COLUMN IF NOT EXISTS markout_1d_bps DOUBLE PRECISION;
        """,
        "transactional": True
    },
    {
        "version": "0112_auto_trade_lifecycle_and_net_equity",
        "sql": """
            -- Why an order reduced a position, its limit's distance from the reference, and the move in the hour after it
            -- (services/agents/auto_trader.py); and the paper equity record after what the paper account leaves out
            -- (shared/utils/net_of_reality.py). Record only.
            ALTER TABLE auto_trade_orders ADD COLUMN IF NOT EXISTS exit_reason TEXT;
            ALTER TABLE auto_trade_orders ADD COLUMN IF NOT EXISTS limit_offset_bps DOUBLE PRECISION;
            ALTER TABLE auto_trade_orders ADD COLUMN IF NOT EXISTS markout_1h_bps DOUBLE PRECISION;
            CREATE TABLE IF NOT EXISTS auto_trade_net_equity (
                day DATE NOT NULL,
                portfolio TEXT NOT NULL,
                equity DOUBLE PRECISION,
                net_equity DOUBLE PRECISION,
                borrow DOUBLE PRECISION,
                impact DOUBLE PRECISION,
                fees DOUBLE PRECISION,
                dividends DOUBLE PRECISION,
                cum_drag DOUBLE PRECISION,
                cum_dividends DOUBLE PRECISION,
                complete BOOLEAN NOT NULL DEFAULT FALSE,
                unmeasured TEXT[],
                shorts_without_fee INTEGER NOT NULL DEFAULT 0,
                orders_without_impact INTEGER NOT NULL DEFAULT 0,
                recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (day, portfolio)
            );
        """,
        "transactional": True
    },
    {
        "version": "0113_events_thirteen_f_data",
        "sql": """
            -- NormalizedEvent.thirteen_f_data had no column: every 13F event was stored without its holdings. Additive only.
            ALTER TABLE events ADD COLUMN IF NOT EXISTS thirteen_f_data JSONB;
        """,
        "transactional": True
    },
    {
        "version": "0114_drop_unread_events_indexes",
        "sql": """
            -- Never read since the database was created (pg_stat_user_indexes, 29 Nov 2026), and each was updated on every event written:
            -- no query searches events by map position; the security domain is retired; supply-chain rows are read by other columns.
            -- To restore one: CREATE INDEX events_geo_idx ON events USING GIST (coordinates);
            --   CREATE INDEX events_security_time_idx ON events (occurred_at DESC) WHERE security_data IS NOT NULL;
            --   CREATE INDEX events_supply_chain_idx ON events (occurred_at DESC) WHERE supply_chain_data IS NOT NULL;
            DROP INDEX IF EXISTS events_geo_idx;
            DROP INDEX IF EXISTS events_security_time_idx;
            DROP INDEX IF EXISTS events_supply_chain_idx;
        """,
        "transactional": True
    },
    {
        "version": "0115_phase3_features",
        "sql": """
            -- Form 13F holdings per stock and quarter, counting only filings made by the deadline (shared/utils/sec_holdings.py). Additive.
            CREATE TABLE IF NOT EXISTS inst_holdings_13f (
                period      DATE NOT NULL,
                ticker      TEXT NOT NULL,
                holders     INTEGER NOT NULL,
                shares      DOUBLE PRECISION NOT NULL,
                filers      INTEGER NOT NULL,
                public_day  DATE NOT NULL,
                PRIMARY KEY (period, ticker)
            );
            -- Competitors and technologies read from 10-Ks by fixed text rules (shared/utils/schema_peers.py), dated by filing day.
            CREATE TABLE IF NOT EXISTS filing_schema (
                ticker     TEXT NOT NULL,
                field      TEXT NOT NULL,
                value      TEXT NOT NULL,
                filed      DATE NOT NULL,
                accession  TEXT NOT NULL,
                PRIMARY KEY (ticker, accession, field, value)
            );
        """,
        "transactional": True
    },
    {
        "version": "0116_etf_reports_and_peer_method",
        "sql": """
            -- Watched ETFs' own quarterly N-PORT reports (shared/utils/etf_flows.py), and which reader found each 10-K peer field. Additive.
            CREATE TABLE IF NOT EXISTS etf_reports (
                etf          TEXT NOT NULL,
                accession    TEXT NOT NULL,
                report_date  DATE NOT NULL,
                filed        DATE NOT NULL,
                net_assets   DOUBLE PRECISION NOT NULL,
                PRIMARY KEY (etf, accession)
            );
            CREATE TABLE IF NOT EXISTS etf_holdings (
                etf        TEXT NOT NULL,
                accession  TEXT NOT NULL,
                ticker     TEXT NOT NULL,
                weight     DOUBLE PRECISION NOT NULL,
                PRIMARY KEY (etf, accession, ticker)
            );
            ALTER TABLE filing_schema ADD COLUMN IF NOT EXISTS method TEXT NOT NULL DEFAULT 'rules';
        """,
        "transactional": True
    },
    {
        "version": "0117_option_surface_and_directed_peers",
        "sql": """
            -- Out-of-the-money call IV, open-interest-weighted Greeks, 30-60 day IV slope and net vanna (shared/utils/option_chain.py); the
            -- daily-bar fallback's call IV; and which way information runs between sympathy peers. Additive.
            ALTER TABLE option_chain_daily ADD COLUMN IF NOT EXISTS otm_call_iv DOUBLE PRECISION, ADD COLUMN IF NOT EXISTS otm_call_contracts INTEGER,
                ADD COLUMN IF NOT EXISTS oi_delta DOUBLE PRECISION, ADD COLUMN IF NOT EXISTS oi_gamma DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS iv_term_30_60 DOUBLE PRECISION, ADD COLUMN IF NOT EXISTS net_vanna DOUBLE PRECISION;
            ALTER TABLE option_surface_indicative ADD COLUMN IF NOT EXISTS otm_call_iv DOUBLE PRECISION, ADD COLUMN IF NOT EXISTS otm_call_contracts INTEGER,
                ADD COLUMN IF NOT EXISTS oi_delta DOUBLE PRECISION, ADD COLUMN IF NOT EXISTS oi_gamma DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS iv_term_30_60 DOUBLE PRECISION, ADD COLUMN IF NOT EXISTS net_vanna DOUBLE PRECISION;
            ALTER TABLE option_iv_history ADD COLUMN IF NOT EXISTS otm_call_iv DOUBLE PRECISION;
            ALTER TABLE sympathy_peers ADD COLUMN IF NOT EXISTS te_peer_to_ticker DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS te_ticker_to_peer DOUBLE PRECISION, ADD COLUMN IF NOT EXISTS lead_lag_days INTEGER;
        """,
        "transactional": True
    },
    {
        "version": "0118_scenario_research_pack",
        "sql": """
            -- What the stored data says about a scenario's stocks and events, calculated when it was written (shared/utils/research_pack.py).
            -- Additive; older scenarios stay without one, because a pack made later would be read from later data.
            ALTER TABLE scenarios ADD COLUMN IF NOT EXISTS research JSONB;
        """,
        "transactional": True
    },
    {
        "version": "0119_scenario_claims_and_pack_shadow",
        "sql": """
            -- A scenario's signals as claims stored data can settle (shared/utils/scenario_claims.py). Record only.
            CREATE TABLE IF NOT EXISTS scenario_claims (
                scenario_id UUID NOT NULL, n INTEGER NOT NULL, hypothesis INTEGER NOT NULL, polarity TEXT NOT NULL, ticker TEXT, text TEXT NOT NULL,
                kind TEXT, form TEXT, threshold DOUBLE PRECISION, bound TEXT, threshold_from TEXT, negated BOOLEAN NOT NULL DEFAULT FALSE,
                sessions INTEGER NOT NULL, compiled_by TEXT, unmeasurable TEXT, version INTEGER NOT NULL, base_day DATE NOT NULL,
                status TEXT NOT NULL, observed DOUBLE PRECISION, decided_on DATE, checked_at TIMESTAMPTZ, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (scenario_id, n));
            CREATE INDEX IF NOT EXISTS scenario_claims_open ON scenario_claims (base_day) WHERE status = 'open';
            -- A second draft written with the research pack, shown to nobody, to measure whether the writer should be given it
            -- (reports/Pack-fed writer and claims pre-registration - 30 Nov.md).
            CREATE TABLE IF NOT EXISTS scenario_pack_shadow (
                scenario_id UUID PRIMARY KEY, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), model TEXT NOT NULL, prompt_version INTEGER NOT NULL,
                output JSONB NOT NULL, written_numbers INTEGER, written_unsupported INTEGER, shadow_numbers INTEGER, shadow_unsupported INTEGER,
                written_signals INTEGER, written_checkable INTEGER, shadow_signals INTEGER, shadow_checkable INTEGER,
                written_unfounded_causes INTEGER, shadow_unfounded_causes INTEGER, written_within_noise INTEGER, written_price_claims INTEGER,
                shadow_within_noise INTEGER, shadow_price_claims INTEGER);
        """,
        "transactional": True
    },
    {
        "version": "0120_event_source_details",
        "sql": """
            -- What an event would otherwise lose when stored: each source's own readings and the model parts with no column
            -- (shared/utils/source_details.py). Nullable with no default, so compressed chunks are not rewritten.
            ALTER TABLE events ADD COLUMN IF NOT EXISTS source_details JSONB;
        """,
        "transactional": True
    },
    {
        "version": "0121_alternative_data",
        "sql": """
            -- Free alternative data (services/collector-macro/alt_data.py; reports/Alternative data feasibility - 2 Dec.md). Stored for
            -- measurement and the dashboard: nothing here feeds the live model, an alert or the trader.
            -- IMF PortWatch rewrites its history, so every changed figure is a new row: obs_date is when it happened, first_seen_at when it
            -- became known here. backfill = true marks the initial history load, whose first_seen_at is not the original publication time.
            CREATE TABLE IF NOT EXISTS portwatch_daily (
                entity_id        TEXT NOT NULL,
                kind             TEXT NOT NULL,
                name             TEXT NOT NULL,
                obs_date         DATE NOT NULL,
                n_total          INTEGER,
                n_tanker         INTEGER,
                n_container      INTEGER,
                n_dry_bulk       INTEGER,
                n_general_cargo  INTEGER,
                n_roro           INTEGER,
                capacity         BIGINT,
                import_tons      BIGINT,
                import_container BIGINT,
                export_tons      BIGINT,
                backfill         BOOLEAN NOT NULL,
                first_seen_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (entity_id, obs_date, first_seen_at)
            );
            CREATE INDEX IF NOT EXISTS portwatch_daily_kind_date ON portwatch_daily (kind, obs_date);
            -- US Census advance retail sales (a survey estimate, not card data). One row per release and kind of business; the first read wins.
            CREATE TABLE IF NOT EXISTS census_retail_releases (
                release_period  DATE NOT NULL,
                naics           TEXT NOT NULL,
                label           TEXT NOT NULL,
                period          DATE NOT NULL,
                estimate        TEXT NOT NULL,
                sales           DOUBLE PRECISION NOT NULL,
                sales_year_ago  DOUBLE PRECISION NOT NULL,
                published_at    DATE NOT NULL,
                source_file     TEXT NOT NULL,
                first_seen_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (release_period, naics)
            );
            -- NY Fed Global Supply Chain Pressure Index, every monthly vintage the file carries.
            CREATE TABLE IF NOT EXISTS gscpi_vintages (
                vintage        DATE NOT NULL,
                month          DATE NOT NULL,
                value          DOUBLE PRECISION NOT NULL,
                first_seen_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (vintage, month)
            );
            CREATE TABLE IF NOT EXISTS altdata_fetch_log (
                id            BIGSERIAL PRIMARY KEY,
                feed          TEXT NOT NULL,
                attempted_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                ok            BOOLEAN NOT NULL,
                rows_new      INTEGER NOT NULL DEFAULT 0,
                newest_obs    DATE,
                detail        TEXT
            );
            CREATE INDEX IF NOT EXISTS altdata_fetch_log_feed ON altdata_fetch_log (feed, attempted_at DESC);
        """,
        "transactional": True
    },
    {
        "version": "0122_alternative_data_wider",
        "sql": """
            -- Wikipedia page views per company article (services/collector-macro/alt_wiki.py) and two feeds that stay idle until the owner
            -- puts a free key in .env (alt_keyed.py). Measurement only, like 0121.
            CREATE TABLE IF NOT EXISTS wiki_articles (
                ticker     TEXT PRIMARY KEY,
                article    TEXT NOT NULL,
                rank       INTEGER NOT NULL,
                missing    INTEGER NOT NULL DEFAULT 0,
                mapped_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE TABLE IF NOT EXISTS wiki_pageviews_daily (
                ticker         TEXT NOT NULL,
                day            DATE NOT NULL,
                views          INTEGER NOT NULL,
                first_seen_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (ticker, day)
            );
            CREATE TABLE IF NOT EXISTS census_port_imports (
                month          DATE NOT NULL,
                port           TEXT NOT NULL,
                port_name      TEXT NOT NULL,
                hs2            TEXT NOT NULL,
                value_usd      BIGINT,
                vessel_kg      BIGINT,
                first_seen_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (month, port, hs2)
            );
            CREATE TABLE IF NOT EXISTS firms_area_daily (
                area           TEXT NOT NULL,
                day            DATE NOT NULL,
                detections     INTEGER NOT NULL,
                frp_total      DOUBLE PRECISION NOT NULL,
                first_seen_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (area, day)
            );
        """,
        "transactional": True
    },
    {
        "version": "0123_alternative_data_series",
        "sql": """
            -- Four more free series (services/collector-macro/alt_series.py) and the original publishers' macro figures read beside FRED
            -- (alt_publishers.py). Changed values are new rows. Measurement and comparison only.
            CREATE TABLE IF NOT EXISTS alt_series (
                feed           TEXT NOT NULL,
                series         TEXT NOT NULL,
                obs_date       DATE NOT NULL,
                value          DOUBLE PRECISION NOT NULL,
                backfill       BOOLEAN NOT NULL,
                first_seen_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (feed, series, obs_date, first_seen_at)
            );
            CREATE TABLE IF NOT EXISTS macro_publisher_values (
                series         TEXT NOT NULL,
                publisher      TEXT NOT NULL,
                period         DATE NOT NULL,
                value          DOUBLE PRECISION NOT NULL,
                first_seen_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (series, publisher, period, first_seen_at)
            );
        """,
        "transactional": True
    },
    {
        "version": "0124_auto_trade_spy_at_equity",
        "sql": """
            -- SPY's latest trade read by the same run that read the account's value. spy_close is the last finished session's close, so
            -- the morning's account value was compared with the day before's benchmark. NULL for old rows and when no fresh trade was read.
            ALTER TABLE auto_trade_equity ADD COLUMN IF NOT EXISTS spy_at_equity DOUBLE PRECISION;
        """,
        "transactional": True
    },
    {
        "version": "0125_scenario_verdicts",
        "sql": """
            -- Each hypothesis judged from its typed confirm and rule-out claims (shared/utils/scenario_claims.py hypothesis_verdict).
            -- A new record-only series from claim version 2; no scenario's status or confidence reads it.
            CREATE TABLE IF NOT EXISTS scenario_verdicts (
                scenario_id    UUID NOT NULL,
                hypothesis     INTEGER NOT NULL,
                version        INTEGER NOT NULL,
                verdict        TEXT NOT NULL,
                confirm_met    INTEGER NOT NULL,
                confirm_total  INTEGER NOT NULL,
                deny_met       INTEGER NOT NULL,
                deny_total     INTEGER NOT NULL,
                judged_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (scenario_id, hypothesis)
            );
        """,
        "transactional": True
    },
    {
        "version": "0126_osint_phase5_civic_entity_graph",
        "sql": """
            -- Phase 5 OSINT overhaul: FollowTheMoney canonical entity & subsidiary registry,
            -- high-materiality corporate court dockets, Federal Register Public Inspection
            -- pre-publication rules, quarterly lobbying shocks, and revenue-normalized contracts.
            CREATE TABLE IF NOT EXISTS entity_canonical_registry (
                canonical_id      TEXT NOT NULL,
                name              TEXT NOT NULL,
                entity_type       TEXT NOT NULL,
                cik               TEXT,
                lei               TEXT,
                imo               TEXT,
                icao24            TEXT,
                uei               TEXT,
                duns              TEXT,
                ticker            TEXT,
                parent_ticker     TEXT,
                sanctioned        BOOLEAN NOT NULL DEFAULT FALSE,
                sanction_programs TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
                source            TEXT NOT NULL DEFAULT 'unknown',
                metadata          JSONB NOT NULL DEFAULT '{}'::jsonb,
                updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (canonical_id, entity_type)
            );
            CREATE INDEX IF NOT EXISTS idx_entity_registry_parent_ticker ON entity_canonical_registry (parent_ticker) WHERE parent_ticker IS NOT NULL;
            CREATE INDEX IF NOT EXISTS idx_entity_registry_lei ON entity_canonical_registry (lei) WHERE lei IS NOT NULL;

            CREATE TABLE IF NOT EXISTS entity_subsidiary_links (
                subsidiary_norm TEXT NOT NULL,
                subsidiary_name TEXT NOT NULL,
                parent_ticker   TEXT NOT NULL,
                parent_cik      TEXT,
                jurisdiction    TEXT,
                relationship    TEXT NOT NULL DEFAULT 'SUBSIDIARY_OF',
                child_lei       TEXT,
                parent_lei      TEXT,
                source          TEXT NOT NULL DEFAULT 'sec_exhibit_21',
                confidence      DOUBLE PRECISION NOT NULL DEFAULT 0.95,
                updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (subsidiary_norm, parent_ticker, relationship)
            );
            CREATE INDEX IF NOT EXISTS idx_subsidiary_parent_ticker ON entity_subsidiary_links (parent_ticker);

            CREATE TABLE IF NOT EXISTS corporate_court_dockets (
                docket_id          BIGINT PRIMARY KEY,
                case_name          TEXT NOT NULL,
                court_id           TEXT,
                date_filed         DATE,
                nos_code           TEXT,
                category           TEXT NOT NULL,
                is_enforcement     BOOLEAN NOT NULL DEFAULT FALSE,
                enforcement_agency TEXT,
                matched_entity     TEXT,
                parent_ticker      TEXT,
                materiality_score  DOUBLE PRECISION NOT NULL DEFAULT 0.0,
                url                TEXT,
                reason             TEXT,
                updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_corp_dockets_parent ON corporate_court_dockets (parent_ticker, date_filed DESC);

            CREATE TABLE IF NOT EXISTS federal_register_inspection (
                document_number   TEXT PRIMARY KEY,
                doc_type          TEXT NOT NULL,
                title             TEXT NOT NULL,
                agencies          TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
                agency_slugs      TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
                category          TEXT NOT NULL DEFAULT 'other',
                publication_date  DATE,
                filed_at          TIMESTAMPTZ,
                pdf_url           TEXT,
                html_url          TEXT,
                naics_codes       TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
                sic_codes         TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
                affected_tickers  TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
                materiality_score DOUBLE PRECISION NOT NULL DEFAULT 0.0,
                is_material       BOOLEAN NOT NULL DEFAULT FALSE,
                updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_fr_inspection_pub_date ON federal_register_inspection (publication_date DESC) WHERE is_material;

            CREATE TABLE IF NOT EXISTS lobbying_shocks (
                entity              TEXT NOT NULL,
                parent_ticker       TEXT,
                year                INTEGER NOT NULL,
                quarter             INTEGER NOT NULL,
                current_spend_usd   DOUBLE PRECISION NOT NULL,
                trailing_4q_avg_usd DOUBLE PRECISION NOT NULL,
                spike_ratio         DOUBLE PRECISION NOT NULL,
                is_spend_spike      BOOLEAN NOT NULL DEFAULT FALSE,
                new_issues          TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
                government_entities TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
                shock_score         DOUBLE PRECISION NOT NULL DEFAULT 0.0,
                updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (entity, year, quarter)
            );
            CREATE INDEX IF NOT EXISTS idx_lobbying_shocks_ticker ON lobbying_shocks (parent_ticker, year DESC, quarter DESC);

            CREATE TABLE IF NOT EXISTS material_federal_contracts (
                award_id           TEXT PRIMARY KEY,
                recipient_name     TEXT NOT NULL,
                parent_ticker      TEXT,
                awarding_agency    TEXT NOT NULL,
                sub_agency         TEXT,
                award_usd          DOUBLE PRECISION NOT NULL,
                annual_revenue_usd DOUBLE PRECISION,
                revenue_ratio      DOUBLE PRECISION,
                revenue_pct        DOUBLE PRECISION,
                tier               TEXT NOT NULL,
                shock_score        DOUBLE PRECISION NOT NULL DEFAULT 0.0,
                start_date         DATE,
                description        TEXT,
                source             TEXT NOT NULL DEFAULT 'usaspending',
                updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_mat_contracts_ticker ON material_federal_contracts (parent_ticker, start_date DESC);
        """,
        "transactional": True
    },
    {
        "version": "0127_pattern_followups",
        "sql": """
            -- One row per check an alert or a pattern finding is waiting for (services/pattern-runner). Size and "did it hold" only;
            -- nothing here reads into a tier, a confidence or a position.
            CREATE TABLE IF NOT EXISTS pattern_followups (
                correlation_id UUID NOT NULL,
                check_no       INTEGER NOT NULL,
                pattern_id     TEXT NOT NULL,
                family         TEXT NOT NULL,
                subject        TEXT NOT NULL,
                from_day       DATE NOT NULL,
                sessions       INTEGER NOT NULL,
                spec           JSONB NOT NULL DEFAULT '{}'::jsonb,
                attempts       INTEGER NOT NULL DEFAULT 0,
                attempted_on   DATE,
                parked         BOOLEAN NOT NULL DEFAULT FALSE,
                checked_at     TIMESTAMPTZ,
                held           BOOLEAN,
                result         JSONB,
                PRIMARY KEY (correlation_id, check_no)
            );
            CREATE INDEX IF NOT EXISTS idx_pattern_followups_waiting ON pattern_followups (from_day) WHERE checked_at IS NULL AND NOT parked;
            CREATE INDEX IF NOT EXISTS idx_pattern_followups_checked ON pattern_followups (pattern_id, from_day) WHERE checked_at IS NOT NULL;
        """,
        "transactional": True
    },
    {
        "version": "0128_regulatory_feeds",
        "sql": """
            -- Record-only (services/collector-civic/regulatory_feeds.py). candidate_ticker is a name match; credited_ticker is set
            -- only when the release text agrees (corroboration says how). Nothing reads either into a score or an alert.
            CREATE TABLE IF NOT EXISTS sec_enforcement_actions (
                doc_id          TEXT PRIMARY KEY,
                kind            TEXT NOT NULL,
                title           TEXT NOT NULL,
                link            TEXT NOT NULL,
                published       TIMESTAMPTZ NOT NULL,
                parties         TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
                candidate_ticker TEXT,
                credited_ticker TEXT,
                corroboration   TEXT,
                page_checked    BOOLEAN NOT NULL DEFAULT FALSE,
                first_seen      TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_sec_enforcement_credited ON sec_enforcement_actions (credited_ticker, published DESC) WHERE credited_ticker IS NOT NULL;
            CREATE INDEX IF NOT EXISTS idx_sec_enforcement_published ON sec_enforcement_actions (published DESC);

            CREATE TABLE IF NOT EXISTS easa_czibs (
                nid         TEXT PRIMARY KEY,
                czib_id     TEXT,
                revision    INTEGER NOT NULL DEFAULT 0,
                title       TEXT NOT NULL,
                link        TEXT,
                status      TEXT,
                country     TEXT,
                issued      DATE,
                valid_until DATE,
                published   TIMESTAMPTZ,
                zone_ids    TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
                source      TEXT NOT NULL,
                updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_easa_czibs_zone ON easa_czibs USING GIN (zone_ids);
        """,
        "transactional": True
    },
    {
        "version": "0129_sanction_tiers",
        "sql": """
            ALTER TABLE entity_canonical_registry
                ADD COLUMN IF NOT EXISTS sanction_tier TEXT NOT NULL DEFAULT 'none';
            ALTER TABLE entity_subsidiary_links
                ADD COLUMN IF NOT EXISTS ownership_pct DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS sanction_tier TEXT NOT NULL DEFAULT 'none';
            CREATE INDEX IF NOT EXISTS idx_subsidiary_sanction_tier
                ON entity_subsidiary_links (sanction_tier)
                WHERE sanction_tier <> 'none';
        """,
        "transactional": True
    },
    {
        # An alert on the same stock in the day before a call (not the call's source: correlation_id keeps that), and the
        # confidence the agent stated before it was capped at its record.
        "version": "0130_prediction_related_alert",
        "sql": """
            ALTER TABLE agent_predictions
                ADD COLUMN IF NOT EXISTS related_correlation_id VARCHAR(255),
                ADD COLUMN IF NOT EXISTS stated_confidence DOUBLE PRECISION;
        """,
        "transactional": True
    },
    {
        # The developments reader's expected price directions, graded 1 and 5 sessions on (shared/utils/development_calls.py).
        "version": "0131_development_calls",
        "sql": """
            CREATE TABLE IF NOT EXISTS development_calls (
                id BIGSERIAL PRIMARY KEY,
                development_key TEXT NOT NULL,
                kind TEXT NOT NULL,
                symbol TEXT NOT NULL,
                direction TEXT NOT NULL CHECK (direction IN ('up', 'down')),
                effect TEXT NOT NULL,
                called_at TIMESTAMP WITH TIME ZONE NOT NULL,
                evidence TEXT,
                move_1 DOUBLE PRECISION,
                move_5 DOUBLE PRECISION,
                UNIQUE (development_key, symbol, called_at)
            );
        """,
        "transactional": True
    },
    {
        # What was unusual about each subject each day, the board of subjects with several independent kinds, and the
        # investigator's cited findings (shared/utils/subject_readings.py).
        "version": "0132_subject_board",
        "sql": """
            CREATE TABLE IF NOT EXISTS subject_readings (
                day DATE NOT NULL,
                subject TEXT NOT NULL,
                kind TEXT NOT NULL,
                events INTEGER NOT NULL,
                strong INTEGER NOT NULL,
                top_score DOUBLE PRECISION,
                expected DOUBLE PRECISION,
                surprise DOUBLE PRECISION,
                history INTEGER NOT NULL,
                computed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
                PRIMARY KEY (day, subject, kind)
            );
            CREATE INDEX IF NOT EXISTS subject_readings_subject ON subject_readings (subject, day);
            CREATE TABLE IF NOT EXISTS subject_board (
                day DATE NOT NULL,
                subject TEXT NOT NULL,
                entered_at TIMESTAMP WITH TIME ZONE NOT NULL,
                groups TEXT[] NOT NULL,
                score DOUBLE PRECISION NOT NULL,
                detail JSONB NOT NULL,
                entry_day DATE,
                ratio_1 DOUBLE PRECISION,
                control_1 DOUBLE PRECISION,
                ratio_5 DOUBLE PRECISION,
                control_5 DOUBLE PRECISION,
                PRIMARY KEY (day, subject)
            );
            CREATE TABLE IF NOT EXISTS subject_investigations (
                id BIGSERIAL PRIMARY KEY,
                subject TEXT NOT NULL,
                asked_at TIMESTAMP WITH TIME ZONE NOT NULL,
                claims JSONB NOT NULL,
                direction TEXT NOT NULL CHECK (direction IN ('up', 'down', 'none')),
                records JSONB NOT NULL,
                model TEXT NOT NULL,
                move_5 DOUBLE PRECISION
            );
        """,
        "transactional": True
    },
    {
        # Calendar days from a board entry's first outcome session to the nearest earnings report, so entries near one are
        # reported apart from the test. The first rows were written as JSON strings inside jsonb; they become objects.
        "version": "0133_subject_board_earnings",
        "sql": """
            ALTER TABLE subject_board ADD COLUMN IF NOT EXISTS earnings_days INTEGER;
            UPDATE subject_board SET detail = (detail #>> '{}')::jsonb WHERE jsonb_typeof(detail) = 'string';
            UPDATE subject_investigations SET claims = (claims #>> '{}')::jsonb WHERE jsonb_typeof(claims) = 'string';
            UPDATE subject_investigations SET records = (records #>> '{}')::jsonb WHERE jsonb_typeof(records) = 'string';
        """,
        "transactional": True
    },
    {
        # The trader numbers view (16 Dec 2026, shared/utils/valuation.py, services/agents/numbers_job.py): one card per stock per
        # session (business figures, multiples, where they sit in the company's own past, price action, estimate revisions) and
        # its five-part scorecard against all stocks and its sector; plus each sector's medians. Read by the stock page and the
        # screener only; nothing trades on it.
        "version": "0134_stock_numbers",
        "sql": """
            CREATE TABLE IF NOT EXISTS stock_numbers_daily (
                day           DATE NOT NULL,
                ticker        TEXT NOT NULL,
                sector        TEXT,
                card          JSONB NOT NULL,
                score         JSONB,
                sector_score  JSONB,
                updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (day, ticker)
            );
            CREATE INDEX IF NOT EXISTS stock_numbers_daily_ticker ON stock_numbers_daily (ticker, day DESC);
            CREATE TABLE IF NOT EXISTS stock_numbers_sectors (
                day      DATE NOT NULL,
                sector   TEXT NOT NULL,
                members  INTEGER NOT NULL,
                medians  JSONB NOT NULL,
                PRIMARY KEY (day, sector)
            );
        """,
        "transactional": True
    },
    {
        # The wider subject board's entries (17 Dec 2026): only those the five one-figure kinds add to the main board, graded the
        # same way (services/agents/subject_board.py). Same columns as subject_board; raises no alert.
        "version": "0135_subject_board_wide",
        "sql": """
            CREATE TABLE IF NOT EXISTS subject_board_wide (LIKE subject_board INCLUDING ALL);
        """,
        "transactional": True
    },
    {
        # Every big mover offered to the analyst in each round, chosen or not, so the choice can be judged (18 Dec 2026,
        # services/agents/shock_selector.py). At most 12 rows a round and 12 rounds a day.
        "version": "0136_shock_selections",
        "sql": """
            CREATE TABLE IF NOT EXISTS shock_selections (
                session        DATE NOT NULL,
                round_no       SMALLINT NOT NULL,
                agent          TEXT NOT NULL,
                ticker         TEXT NOT NULL,
                round_at       TIMESTAMPTZ NOT NULL,
                slots_open     SMALLINT NOT NULL,
                first_seen     TIMESTAMPTZ,
                cause          TEXT,
                sector         TEXT,
                quality        DOUBLE PRECISION,
                balance_sheet  DOUBLE PRECISION,
                move_pct       DOUBLE PRECISION,
                move_atrs      DOUBLE PRECISION,
                price          DOUBLE PRECISION,
                peers_moving   SMALLINT,
                score          DOUBLE PRECISION,
                chosen         BOOLEAN NOT NULL,
                chosen_by      TEXT NOT NULL,
                score_would    BOOLEAN NOT NULL,
                reason         TEXT,
                new_only       BOOLEAN NOT NULL,
                PRIMARY KEY (session, round_no, agent, ticker)
            );
        """,
        "transactional": True
    },
    {
        # The second design stores every waiting stock, not only those offered (18 Dec 2026).
        "version": "0137_shock_selections_eligible",
        "sql": "ALTER TABLE shock_selections ADD COLUMN IF NOT EXISTS eligible BOOLEAN;",
        "transactional": True
    },
    {
        # Free public data expansion: Congress PTRs, OpenFEC PACs, DOJ FARA, CFPB complaints,
        # SEC DEF 14A / 8-K 5.07 executive pay, NHTSA/openFDA recalls, H-1B/WARN workforce,
        # FCC/PatentsView innovation, municipal surveillance contracts, EPA/OSHA violations,
        # and IRS Form 990 foundation links. (Time-series feeds reuse alt_series.)
        "version": "0138_public_data_expansion",
        "sql": """
            CREATE TABLE IF NOT EXISTS congress_trades (
                doc_id              TEXT PRIMARY KEY,
                member              TEXT NOT NULL,
                chamber             TEXT NOT NULL,
                party               TEXT,
                state               TEXT,
                ticker              TEXT,
                asset_description   TEXT,
                side                TEXT NOT NULL,
                amount_range        TEXT,
                traded_date         DATE NOT NULL,
                filed_date          DATE NOT NULL,
                committee_conflict  TEXT,
                source_url          TEXT,
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_congress_trades_ticker_date
                ON congress_trades (ticker, traded_date DESC) WHERE ticker IS NOT NULL;
            CREATE INDEX IF NOT EXISTS idx_congress_trades_filed_date
                ON congress_trades (filed_date DESC);

            CREATE TABLE IF NOT EXISTS fec_pac_contributions (
                sub_id              TEXT PRIMARY KEY,
                committee_id        TEXT NOT NULL,
                committee_name      TEXT NOT NULL,
                ticker              TEXT,
                recipient_name      TEXT NOT NULL,
                recipient_party     TEXT,
                recipient_office    TEXT,
                amount_usd          DOUBLE PRECISION NOT NULL,
                contribution_date   DATE NOT NULL,
                cycle               INTEGER NOT NULL,
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_fec_pac_ticker_date
                ON fec_pac_contributions (ticker, contribution_date DESC) WHERE ticker IS NOT NULL;
            CREATE INDEX IF NOT EXISTS idx_fec_pac_cycle
                ON fec_pac_contributions (cycle DESC, amount_usd DESC);

            CREATE TABLE IF NOT EXISTS fara_foreign_agents (
                reg_num             TEXT NOT NULL,
                registrant_name     TEXT NOT NULL,
                foreign_principal   TEXT NOT NULL,
                country             TEXT NOT NULL,
                reg_date            DATE,
                terminated_date     DATE,
                activity_summary    TEXT,
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (reg_num, foreign_principal)
            );
            CREATE INDEX IF NOT EXISTS idx_fara_country_reg
                ON fara_foreign_agents (country, reg_date DESC);

            CREATE TABLE IF NOT EXISTS cfpb_complaints_daily (
                day                 DATE NOT NULL,
                ticker              TEXT NOT NULL,
                company_name        TEXT NOT NULL,
                product             TEXT NOT NULL,
                complaint_count     INTEGER NOT NULL,
                timely_pct          DOUBLE PRECISION,
                velocity_z          DOUBLE PRECISION,
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (day, ticker, product)
            );
            CREATE INDEX IF NOT EXISTS idx_cfpb_ticker_day
                ON cfpb_complaints_daily (ticker, day DESC);

            CREATE TABLE IF NOT EXISTS executive_comp_proxy (
                ticker              TEXT NOT NULL,
                cik                 TEXT NOT NULL,
                fiscal_year         INTEGER NOT NULL,
                ceo_name            TEXT,
                ceo_comp_usd        DOUBLE PRECISION,
                median_worker_usd   DOUBLE PRECISION,
                pay_ratio           DOUBLE PRECISION,
                say_on_pay_for_pct  DOUBLE PRECISION,
                filed_date          DATE,
                accession           TEXT,
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (ticker, fiscal_year)
            );
            CREATE INDEX IF NOT EXISTS idx_exec_comp_ratio
                ON executive_comp_proxy (pay_ratio DESC NULLS LAST);

            CREATE TABLE IF NOT EXISTS product_safety_recalls (
                recall_id           TEXT PRIMARY KEY,
                source              TEXT NOT NULL,
                ticker              TEXT,
                company_name        TEXT NOT NULL,
                category            TEXT NOT NULL,
                hazard_summary      TEXT,
                affected_units      INTEGER,
                recall_date         DATE,
                severity            TEXT NOT NULL DEFAULT 'medium',
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_safety_recalls_ticker_date
                ON product_safety_recalls (ticker, recall_date DESC) WHERE ticker IS NOT NULL;
            CREATE INDEX IF NOT EXISTS idx_safety_recalls_date
                ON product_safety_recalls (recall_date DESC NULLS LAST);

            CREATE TABLE IF NOT EXISTS workforce_signals (
                record_id           TEXT PRIMARY KEY,
                source              TEXT NOT NULL,
                ticker              TEXT,
                company_name        TEXT NOT NULL,
                state               TEXT,
                city                TEXT,
                headcount           INTEGER,
                wage_median_usd     DOUBLE PRECISION,
                effective_date      DATE,
                kind                TEXT NOT NULL,
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_workforce_ticker_date
                ON workforce_signals (ticker, effective_date DESC) WHERE ticker IS NOT NULL;

            CREATE TABLE IF NOT EXISTS innovation_filings (
                filing_id           TEXT PRIMARY KEY,
                source              TEXT NOT NULL,
                ticker              TEXT,
                assignee            TEXT NOT NULL,
                title               TEXT NOT NULL,
                category            TEXT,
                filed_date          DATE,
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_innovation_ticker_date
                ON innovation_filings (ticker, filed_date DESC) WHERE ticker IS NOT NULL;

            CREATE TABLE IF NOT EXISTS municipal_surveillance_contracts (
                record_id           TEXT PRIMARY KEY,
                source              TEXT NOT NULL,
                city                TEXT,
                state               TEXT,
                agency              TEXT NOT NULL,
                vendor              TEXT NOT NULL,
                ticker              TEXT,
                amount_usd          DOUBLE PRECISION,
                award_date          DATE,
                description         TEXT,
                url                 TEXT,
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_muni_surv_ticker_date
                ON municipal_surveillance_contracts (ticker, award_date DESC) WHERE ticker IS NOT NULL;
            CREATE INDEX IF NOT EXISTS idx_muni_surv_award_date
                ON municipal_surveillance_contracts (award_date DESC NULLS LAST);

            CREATE TABLE IF NOT EXISTS environmental_safety_violations (
                case_id             TEXT PRIMARY KEY,
                source              TEXT NOT NULL,
                ticker              TEXT,
                company_name        TEXT NOT NULL,
                facility_name       TEXT,
                state               TEXT,
                lat                 DOUBLE PRECISION,
                lon                 DOUBLE PRECISION,
                penalty_usd         DOUBLE PRECISION,
                violation_date      DATE,
                summary             TEXT,
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_env_safety_ticker_date
                ON environmental_safety_violations (ticker, violation_date DESC) WHERE ticker IS NOT NULL;

            CREATE TABLE IF NOT EXISTS nonprofit_990_links (
                ein                 TEXT PRIMARY KEY,
                org_name            TEXT NOT NULL,
                ntee_code           TEXT,
                linked_ticker       TEXT,
                tax_year            INTEGER,
                revenue_usd         DOUBLE PRECISION,
                assets_usd          DOUBLE PRECISION,
                grants_usd          DOUBLE PRECISION,
                city                TEXT,
                state               TEXT,
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_nonprofit_990_ticker
                ON nonprofit_990_links (linked_ticker) WHERE linked_ticker IS NOT NULL;
        """,
        "transactional": True
    },
    {
        # Wave 4-6 free public data expansion: FDIC bank stress, SEC accounting red flags,
        # CISA KEV + HHS HIPAA breaches, ClinicalTrials.gov v2 catalysts, FAA/Airplanes.live
        # aviation sightings, NHC storms/submarine cables, Statuspage cloud outages,
        # USAspending federal grants/loans, CMS Open Payments/Medicare drug spend, and
        # BIS/OFAC sanctions + Congress.gov bills + NLRB union drives.
        # (Treasury TGA/DTS, NY Fed RRP/SRF/Dealers, NRC nuclear, Zillow/Redfin housing,
        # and NOAA space weather reuse alt_series.)
        "version": "0139_public_data_wave4_to_6",
        "sql": """
            CREATE TABLE IF NOT EXISTS fdic_bank_stress (
                cert                TEXT NOT NULL,
                report_date         DATE NOT NULL,
                ticker              TEXT,
                bank_name           TEXT NOT NULL,
                state               TEXT,
                assets_m            DOUBLE PRECISION,
                deposits_m          DOUBLE PRECISION,
                uninsured_dep_pct   DOUBLE PRECISION,
                cre_to_equity_pct   DOUBLE PRECISION,
                stress_flag         TEXT NOT NULL DEFAULT 'normal',
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (cert, report_date)
            );
            CREATE INDEX IF NOT EXISTS idx_fdic_stress_ticker_date
                ON fdic_bank_stress (ticker, report_date DESC) WHERE ticker IS NOT NULL;
            CREATE INDEX IF NOT EXISTS idx_fdic_stress_flag
                ON fdic_bank_stress (stress_flag, uninsured_dep_pct DESC NULLS LAST);

            CREATE TABLE IF NOT EXISTS sec_accounting_red_flags (
                accession           TEXT PRIMARY KEY,
                ticker              TEXT NOT NULL,
                cik                 TEXT NOT NULL,
                form                TEXT NOT NULL,
                flag_type           TEXT NOT NULL,
                severity            TEXT NOT NULL DEFAULT 'high',
                filed_date          DATE NOT NULL,
                summary             TEXT,
                source_url          TEXT,
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_sec_red_flags_ticker_date
                ON sec_accounting_red_flags (ticker, filed_date DESC);
            CREATE INDEX IF NOT EXISTS idx_sec_red_flags_date
                ON sec_accounting_red_flags (filed_date DESC);

            CREATE TABLE IF NOT EXISTS cyber_breach_events (
                event_id            TEXT PRIMARY KEY,
                source              TEXT NOT NULL,
                ticker              TEXT,
                entity_name         TEXT NOT NULL,
                event_date          DATE,
                due_date            DATE,
                individuals_affected INTEGER,
                severity            TEXT NOT NULL DEFAULT 'high',
                summary             TEXT,
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_cyber_breach_ticker_date
                ON cyber_breach_events (ticker, event_date DESC NULLS LAST) WHERE ticker IS NOT NULL;
            CREATE INDEX IF NOT EXISTS idx_cyber_breach_date
                ON cyber_breach_events (event_date DESC NULLS LAST);

            CREATE TABLE IF NOT EXISTS clinical_trial_catalysts (
                nct_id                  TEXT PRIMARY KEY,
                ticker                  TEXT,
                sponsor                 TEXT NOT NULL,
                title                   TEXT NOT NULL,
                phase                   TEXT,
                status                  TEXT,
                condition               TEXT,
                enrollment              INTEGER,
                primary_completion_date DATE,
                ingested_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_clinical_trials_ticker_date
                ON clinical_trial_catalysts (ticker, primary_completion_date ASC NULLS LAST) WHERE ticker IS NOT NULL;

            CREATE TABLE IF NOT EXISTS aviation_intel_sightings (
                sighting_id         TEXT PRIMARY KEY,
                kind                TEXT NOT NULL,
                icao_hex            TEXT NOT NULL,
                tail_number         TEXT,
                callsign            TEXT,
                aircraft_type       TEXT,
                ticker              TEXT,
                operator            TEXT,
                lat                 DOUBLE PRECISION,
                lon                 DOUBLE PRECISION,
                alt_ft              INTEGER,
                observed_date       DATE NOT NULL,
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_aviation_ticker_date
                ON aviation_intel_sightings (ticker, observed_date DESC) WHERE ticker IS NOT NULL;

            CREATE TABLE IF NOT EXISTS physical_hazard_events (
                hazard_id           TEXT PRIMARY KEY,
                source              TEXT NOT NULL,
                title               TEXT NOT NULL,
                region              TEXT,
                lat                 DOUBLE PRECISION,
                lon                 DOUBLE PRECISION,
                severity            TEXT NOT NULL DEFAULT 'medium',
                event_date          DATE NOT NULL,
                details             TEXT,
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_physical_hazards_date
                ON physical_hazard_events (event_date DESC, severity);

            CREATE TABLE IF NOT EXISTS cloud_infra_outages (
                outage_id           TEXT PRIMARY KEY,
                provider            TEXT NOT NULL,
                ticker              TEXT,
                indicator           TEXT NOT NULL,
                active_incidents    INTEGER NOT NULL DEFAULT 0,
                headline            TEXT,
                observed_date       DATE NOT NULL,
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_cloud_outages_date
                ON cloud_infra_outages (observed_date DESC, active_incidents DESC);

            CREATE TABLE IF NOT EXISTS federal_grants_loans (
                award_id            TEXT PRIMARY KEY,
                recipient           TEXT NOT NULL,
                ticker              TEXT,
                agency              TEXT NOT NULL,
                award_kind          TEXT NOT NULL,
                amount_usd          DOUBLE PRECISION,
                start_date          DATE,
                description         TEXT,
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_fed_grants_ticker_date
                ON federal_grants_loans (ticker, start_date DESC NULLS LAST) WHERE ticker IS NOT NULL;

            CREATE TABLE IF NOT EXISTS healthcare_money_flows (
                record_id           TEXT PRIMARY KEY,
                source              TEXT NOT NULL,
                ticker              TEXT,
                manufacturer        TEXT NOT NULL,
                drug_or_product     TEXT,
                program_year        INTEGER,
                amount_usd          DOUBLE PRECISION NOT NULL,
                beneficiaries       INTEGER,
                summary             TEXT,
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_healthcare_money_ticker_amt
                ON healthcare_money_flows (ticker, amount_usd DESC) WHERE ticker IS NOT NULL;

            CREATE TABLE IF NOT EXISTS trade_labor_policy_events (
                event_id            TEXT PRIMARY KEY,
                source              TEXT NOT NULL,
                ticker              TEXT,
                entity_or_subject   TEXT NOT NULL,
                category            TEXT,
                jurisdiction        TEXT,
                event_date          DATE,
                summary             TEXT,
                url                 TEXT,
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_trade_labor_ticker_date
                ON trade_labor_policy_events (ticker, event_date DESC NULLS LAST) WHERE ticker IS NOT NULL;
        """,
        "transactional": True
    },
    {
        # Wave 7 free public data expansion: SEC capital-structure events (Form D private raises,
        # S-1 IPO registrations, 424B shelf dilutions, SC 13E-3 / SC TO-T buyouts).
        # (TSA travel, STB rail, ERCOT LMP power, Steam players, and App Store ranks reuse alt_series;
        # DOJ antitrust/enforcement RSS reuses trade_labor_policy_events.)
        "version": "0140_public_data_wave7",
        "sql": """
            CREATE TABLE IF NOT EXISTS sec_capital_events (
                accession           TEXT PRIMARY KEY,
                ticker              TEXT NOT NULL,
                cik                 TEXT NOT NULL,
                form                TEXT NOT NULL,
                event_kind          TEXT NOT NULL,
                filed_date          DATE NOT NULL,
                summary             TEXT,
                source_url          TEXT,
                ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_sec_capital_ticker_date
                ON sec_capital_events (ticker, filed_date DESC);
            CREATE INDEX IF NOT EXISTS idx_sec_capital_kind_date
                ON sec_capital_events (event_kind, filed_date DESC);
        """,
        "transactional": True
    },
    {
        "version": "0141_13f_positions",
        "sql": """
            -- How concentrated each stock's 13F holders are, measured over every institution (shared/utils/sec_holdings.py). NULL: not read yet.
            ALTER TABLE inst_holdings_13f ADD COLUMN IF NOT EXISTS top5_share DOUBLE PRECISION;
            ALTER TABLE inst_holdings_13f ADD COLUMN IF NOT EXISTS hhi DOUBLE PRECISION;
            CREATE TABLE IF NOT EXISTS inst_filers_13f (
                cik   BIGINT PRIMARY KEY,
                name  TEXT NOT NULL
            );
            -- Each institution's shares in each stock, for the newest quarters only; the loader removes older ones.
            CREATE TABLE IF NOT EXISTS inst_positions_13f (
                period  DATE NOT NULL,
                ticker  TEXT NOT NULL,
                cik     BIGINT NOT NULL,
                shares  DOUBLE PRECISION NOT NULL,
                PRIMARY KEY (period, ticker, cik)
            );
        """,
        "transactional": True
    },
    {
        "version": "0142_option_daily_whole_chain",
        "sql": """
            -- True once a day's figures came from every contract; earlier rows cover the nearest 1,000 only and must not be compared with them.
            ALTER TABLE option_daily ADD COLUMN IF NOT EXISTS whole_chain BOOLEAN NOT NULL DEFAULT FALSE;
        """,
        "transactional": True
    },
    {
        # How often each correlation rule matches the events of its own day, and the same triggers against the evidence of a week or more
        # earlier (services/correlation/placebo_job.py, 24 Dec 2026). Read by scripts/rule_placebo_report.py; nothing acts on it.
        "version": "0144_rule_placebo_daily",
        "sql": """
            CREATE TABLE IF NOT EXISTS rule_placebo_daily (
                day             DATE NOT NULL,
                rule_id         TEXT NOT NULL,
                rule_name       TEXT NOT NULL,
                shift_days      INT NOT NULL,
                triggers        INT NOT NULL,
                matched         INT NOT NULL,
                matched_placebo INT NOT NULL,
                matched_both    INT NOT NULL,
                unread          INT NOT NULL,
                settings        TEXT NOT NULL,
                created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (day, rule_id)
            );
        """,
        "transactional": True
    },
    {
        "version": "0145_agent_prediction_after_call",
        "sql": """
            -- A call graded from the first close at or after it, held one session for each day of its horizon: over SPY, and over beta_126d times SPY
            -- (services/agents/excess_grading.py). excess_spy and excess_beta start a mid-session call at the previous close and are kept as they are.
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS after_call_entry     DATE;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS after_call_exit      DATE;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS after_call_spy       DOUBLE PRECISION;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS after_call_beta      DOUBLE PRECISION;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS after_call_graded_at TIMESTAMPTZ;
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS after_call_attempts  INT NOT NULL DEFAULT 0;
            CREATE INDEX IF NOT EXISTS idx_agent_predictions_after_call_pending ON agent_predictions (occurred_at)
                WHERE after_call_graded_at IS NULL;
            -- The model whose answer a call came from ("provider/model" when hosted). NULL: no model, a cached answer, or a call made before this.
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS answered_by TEXT;
        """,
        "transactional": True
    },
    {
        "version": "0147_eight_k_text_and_source_report",
        "sql": """
            -- Every listed company's 8-K, matched by company number, with what it says (services/collector-filings/eight_k_text.py). Nothing trades
            -- on it. live_ticker: what the live feed's name matching gave; NULL is a filing the live feed left out.
            CREATE TABLE IF NOT EXISTS eight_k_filings (
                accession          TEXT PRIMARY KEY,
                cik                TEXT NOT NULL,
                ticker             TEXT NOT NULL,
                company_name       TEXT NOT NULL,
                form               TEXT NOT NULL,
                items              TEXT[] NOT NULL DEFAULT '{}',
                filed_at           TIMESTAMPTZ,
                first_seen_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                live_ticker        TEXT,
                index_url          TEXT NOT NULL,
                text_status        TEXT NOT NULL DEFAULT 'pending',
                item_text          JSONB,
                release_text       TEXT,
                release_truncated  BOOLEAN,
                release_url        TEXT,
                document_url       TEXT,
                read_at            TIMESTAMPTZ,
                attempts           INTEGER NOT NULL DEFAULT 0,
                next_try_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                last_error         TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_eight_k_ticker_filed ON eight_k_filings (ticker, filed_at DESC);
            CREATE INDEX IF NOT EXISTS idx_eight_k_first_seen ON eight_k_filings (first_seen_at);
            CREATE INDEX IF NOT EXISTS idx_eight_k_pending ON eight_k_filings (next_try_at) WHERE text_status = 'pending';

            -- One row a day for each source, and one for each outside service called (services/agents/source_report_job.py).
            CREATE TABLE IF NOT EXISTS source_report_daily (
                day               DATE NOT NULL,
                source            TEXT NOT NULL,
                kind              TEXT NOT NULL,
                items             INTEGER NOT NULL,
                median_delay_sec  DOUBLE PRECISION,
                within_15m_share  DOUBLE PRECISION,
                own_time_share    DOUBLE PRECISION,
                newest_at         TIMESTAMPTZ,
                rows_read         INTEGER,
                rows_total        INTEGER,
                partly_read       BOOLEAN,
                created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (day, source)
            );
            CREATE TABLE IF NOT EXISTS api_calls_daily (
                day                 DATE NOT NULL,
                service             TEXT NOT NULL,
                host                TEXT NOT NULL,
                calls               INTEGER NOT NULL,
                refused             INTEGER NOT NULL,
                failed              INTEGER NOT NULL,
                PRIMARY KEY (day, service, host)
            );
        """,
        "transactional": True
    },
    {
        # In how many earlier weeks the rule behind an alert would also have matched its stock (services/correlation/rarity_job.py, 24 Dec 2026).
        # A record: no tier, confidence or gate reads it.
        "version": "0149_correlation_rarity",
        "sql": """
            CREATE TABLE IF NOT EXISTS correlation_rarity (
                correlation_id    UUID PRIMARY KEY,
                rule_id           TEXT NOT NULL,
                rule_name         TEXT NOT NULL,
                primary_entity_id TEXT,
                detected_at       TIMESTAMPTZ NOT NULL,
                replayed          BOOLEAN NOT NULL,
                weeks_matched     INT NOT NULL,
                weeks_checked     INT NOT NULL,
                settings          TEXT NOT NULL,
                created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_correlation_rarity_detected ON correlation_rarity (detected_at);
        """,
        "transactional": True
    },
    {
        "version": "0150_scenario_move_chance_and_trail",
        "sql": """
            -- How often the claim's stock makes that move by itself: share of the past year's windows, at its recent size of move and plain
            -- (shared/utils/move_chance.py). Not a rule's rarity. NULL version: not looked at yet; NULL share: too little history.
            ALTER TABLE scenario_claims ADD COLUMN IF NOT EXISTS move_chance         DOUBLE PRECISION;
            ALTER TABLE scenario_claims ADD COLUMN IF NOT EXISTS move_chance_plain   DOUBLE PRECISION;
            ALTER TABLE scenario_claims ADD COLUMN IF NOT EXISTS move_chance_windows INTEGER;
            ALTER TABLE scenario_claims ADD COLUMN IF NOT EXISTS move_chance_version INTEGER;
            -- Which stored event, measurement or headline each statement stands on (shared/utils/evidence_trail.py).
            CREATE TABLE IF NOT EXISTS scenario_trails (
                scenario_id UUID PRIMARY KEY,
                trail       JSONB NOT NULL,
                created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
        """,
        "transactional": True
    },
    {
        "version": "0151_agent_call_horizons",
        "sql": """
            -- One agent call followed for `held` sessions from the first close at or after it (services/agents/call_horizons_job.py): the stock's return less
            -- beta times SPY's, unsigned, and the stock's usual one-session move before it. excess_beta stays NULL while no close is found.
            CREATE TABLE IF NOT EXISTS agent_call_horizons (
                call_id     INT NOT NULL REFERENCES agent_predictions(id) ON DELETE CASCADE,
                held        INT NOT NULL,
                entry_day   DATE,
                exit_day    DATE,
                excess_beta DOUBLE PRECISION,
                usual_move  DOUBLE PRECISION,
                attempts    INT NOT NULL DEFAULT 0,
                graded_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (call_id, held)
            );
        """,
        "transactional": True
    },
    {
        "version": "0153_collection_checks",
        "sql": """
            -- Alpaca's stock tags against the live headlines, one row for each article and ranked stock it names, and one a day
            -- (services/agents/collection_checks_job.py). result: agrees, no_tag, other_tag or not_found.
            CREATE TABLE IF NOT EXISTS news_tag_check (
                news_id             BIGINT NOT NULL,
                ticker              TEXT NOT NULL,
                news_at             TIMESTAMPTZ NOT NULL,
                headline            TEXT NOT NULL,
                result              TEXT NOT NULL,
                live_event_id       TEXT,
                live_source         TEXT,
                live_headline       TEXT,
                live_tickers        TEXT[] NOT NULL DEFAULT '{}',
                live_minutes_later  DOUBLE PRECISION,
                PRIMARY KEY (news_id, ticker)
            );
            CREATE INDEX IF NOT EXISTS idx_news_tag_check_result ON news_tag_check (result, news_at DESC);
            CREATE TABLE IF NOT EXISTS news_tag_check_daily (
                day                   DATE PRIMARY KEY,
                compared              INTEGER NOT NULL,
                not_found             INTEGER NOT NULL,
                agrees                INTEGER NOT NULL,
                no_tag                INTEGER NOT NULL,
                other_tag             INTEGER NOT NULL,
                live_headlines        INTEGER NOT NULL,
                median_minutes_later  DOUBLE PRECISION
            );

            -- When each result came out, by the SEC's acceptance time of the 8-K that carries it. released_at NULL: no such filing was found.
            CREATE TABLE IF NOT EXISTS earnings_release_times (
                ticker               TEXT NOT NULL,
                report_date          DATE NOT NULL,
                seen_at              TIMESTAMPTZ NOT NULL,
                accession            TEXT,
                released_at          TIMESTAMPTZ,
                session              TEXT,
                vendor_session       TEXT,
                minutes_to_platform  DOUBLE PRECISION,
                PRIMARY KEY (ticker, report_date)
            );

            -- The bank's figures against its own earlier quarters, beside the fixed limits in stress_flag. NULL: too little history to judge.
            ALTER TABLE fdic_bank_stress ADD COLUMN IF NOT EXISTS change_flag TEXT;
            ALTER TABLE fdic_bank_stress ADD COLUMN IF NOT EXISTS change_reasons TEXT[];
        """,
        "transactional": True
    },
    {
        # Which code and rule text a nightly count or a rarity reading came from, and the ranking score recorded beside it. Record only:
        # nothing ranks, filters or sizes by it (shared/utils/alert_shadow_rank.py). NULL on rows written before this step.
        "version": "0155_correlation_shadow_rank",
        "sql": """
            ALTER TABLE rule_placebo_daily ADD COLUMN IF NOT EXISTS code_version   TEXT;
            ALTER TABLE correlation_rarity ADD COLUMN IF NOT EXISTS code_version   TEXT;
            ALTER TABLE correlation_rarity ADD COLUMN IF NOT EXISTS confidence     DOUBLE PRECISION;
            ALTER TABLE correlation_rarity ADD COLUMN IF NOT EXISTS shadow_score   DOUBLE PRECISION;
            ALTER TABLE correlation_rarity ADD COLUMN IF NOT EXISTS shadow_version INTEGER;
        """,
        "transactional": True
    },
    {
        "version": "0156_scenario_macro_claims",
        "sql": """
            -- Scenario signals about futures, yields, the dollar, VIX and coins, settled on daily closes (shared/utils/macro_claims.py). A shadow of its
            -- own: scenario_claims refuses these signals, and its registered counts do not include them. Record only.
            CREATE TABLE IF NOT EXISTS scenario_macro_claims (
                scenario_id UUID NOT NULL, n INTEGER NOT NULL, hypothesis INTEGER NOT NULL, polarity TEXT NOT NULL,
                named TEXT NOT NULL, symbol TEXT NOT NULL, text TEXT NOT NULL,
                kind TEXT, threshold DOUBLE PRECISION, bound TEXT, threshold_from TEXT, negated BOOLEAN NOT NULL DEFAULT FALSE,
                sessions INTEGER NOT NULL, unmeasurable TEXT, version INTEGER NOT NULL, base_day DATE NOT NULL,
                status TEXT NOT NULL, observed DOUBLE PRECISION, base_close DOUBLE PRECISION, decided_on DATE,
                move_chance DOUBLE PRECISION, move_chance_plain DOUBLE PRECISION, move_chance_windows INTEGER,
                checked_at TIMESTAMPTZ, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (scenario_id, n));
            CREATE INDEX IF NOT EXISTS scenario_macro_claims_open ON scenario_macro_claims (base_day) WHERE status = 'open';
            -- Daily closes of coins, for those claims only. Not in macro_daily_bars: every symbol there enters the stocks' exposure tests.
            CREATE TABLE IF NOT EXISTS claim_daily_closes (
                symbol TEXT NOT NULL, day DATE NOT NULL, close DOUBLE PRECISION NOT NULL, source TEXT NOT NULL,
                PRIMARY KEY (symbol, day));
            -- What stored headlines say about an expired signal no price can settle, read by a hosted model whose quoted words must be in the
            -- headline (shared/utils/headline_settle.py). Off unless SCENARIO_HEADLINE_SETTLE_DAILY_CAP is set. Record only.
            CREATE TABLE IF NOT EXISTS scenario_signal_readings (
                scenario_id UUID NOT NULL, n INTEGER NOT NULL, version INTEGER NOT NULL, reading TEXT NOT NULL, model TEXT,
                headline TEXT, quote TEXT, headlines_read INTEGER NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (scenario_id, n));
        """,
        "transactional": True
    },
    {
        "version": "0157_agent_evidence_and_checks",
        "sql": """
            -- The kinds of evidence a call cited (shared/utils/stock_evidence.cited_kinds). NULL where the agent has no evidence card.
            ALTER TABLE agent_predictions ADD COLUMN IF NOT EXISTS evidence_cited TEXT[];
            -- The stock agent's question asked a second time with a fuller card, or with the same card as the control (services/agents/fuller_answer.py).
            CREATE TABLE IF NOT EXISTS agent_fuller_answers (
                id               SERIAL PRIMARY KEY,
                made_at          TIMESTAMPTZ NOT NULL,
                ticker           TEXT NOT NULL,
                macro            TEXT NOT NULL,
                arm              TEXT NOT NULL,
                live_direction   TEXT NOT NULL,
                live_conviction  DOUBLE PRECISION,
                live_answered_by TEXT,
                direction        TEXT NOT NULL,
                conviction       DOUBLE PRECISION,
                answered_by      TEXT,
                cited            TEXT[] NOT NULL DEFAULT '{}',
                added            TEXT[] NOT NULL DEFAULT '{}',
                rationale        TEXT
            );
            -- The figure check for jobs that ask a model directly (services/agents/figure_log.py).
            CREATE TABLE IF NOT EXISTS model_job_checks (
                id                  SERIAL PRIMARY KEY,
                occurred_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                job                 TEXT NOT NULL,
                task_id             TEXT NOT NULL,
                answered_by         TEXT,
                figures_checked     INT NOT NULL,
                figures_unsupported TEXT[] NOT NULL DEFAULT '{}',
                figure_inputs       TEXT,
                answer              JSONB
            );
            CREATE INDEX IF NOT EXISTS idx_model_job_checks_time ON model_job_checks (occurred_at DESC);
        """,
        "transactional": True
    },
    {
        "version": "0158_stock_lean_log",
        "sql": """
            -- The stock page's positive or negative lean, stored once per session for the most traded stocks and graded on what followed
            -- (services/api_gateway/lean_log.py). `base_day` is the last session the lean had seen; the grade starts at `entry_day`, the first
            -- close after it was stored. The excess is the stock's return less SPY's, unsigned. Report only.
            CREATE TABLE IF NOT EXISTS stock_lean_log (
                base_day    DATE NOT NULL,
                ticker      TEXT NOT NULL,
                version     INT NOT NULL,
                score       DOUBLE PRECISION NOT NULL,
                direction   TEXT NOT NULL,
                drivers     JSONB NOT NULL DEFAULT '[]',
                recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                entry_day   DATE,
                excess_1    DOUBLE PRECISION,
                excess_5    DOUBLE PRECISION,
                excess_20   DOUBLE PRECISION,
                graded_held INT NOT NULL DEFAULT 0,
                PRIMARY KEY (base_day, ticker, version)
            );
            CREATE INDEX IF NOT EXISTS idx_stock_lean_ungraded ON stock_lean_log (recorded_at) WHERE graded_held < 20;
        """,
        "transactional": True
    },
    {
        "version": "0159_rule_trial_tracking",
        "sql": """
            -- Which code raised an alert and which correlation switches were on (shared/utils/code_version.py). NULL on older rows.
            ALTER TABLE correlations ADD COLUMN IF NOT EXISTS code_version  TEXT;
            ALTER TABLE correlations ADD COLUMN IF NOT EXISTS code_settings TEXT;

            -- One hand check of one alert from a rule on trial (scripts/trial_checks.py). Never overwritten. The alert's own fields are copied
            -- because correlations keeps 90 days.
            CREATE TABLE IF NOT EXISTS trial_checks (
                correlation_id    UUID PRIMARY KEY,
                rule_id           TEXT NOT NULL,
                detected_at       TIMESTAMPTZ NOT NULL,
                primary_entity_id TEXT,
                code_version      TEXT,
                code_settings     TEXT,
                verdict           TEXT NOT NULL CHECK (verdict IN ('right', 'wrong')),
                source_url        TEXT NOT NULL,
                note              TEXT NOT NULL,
                checked_by        TEXT NOT NULL,
                checked_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_trial_checks_rule ON trial_checks (rule_id, detected_at);

            -- A trial's result, read once for each count (services/agents/trial_job.py). Never updated.
            CREATE TABLE IF NOT EXISTS trial_results (
                rule_id     TEXT NOT NULL,
                counts_from TIMESTAMPTZ NOT NULL,
                status      TEXT NOT NULL CHECK (status IN ('passed', 'failed', 'too_rare')),
                why         TEXT NOT NULL DEFAULT '',
                detail      JSONB NOT NULL DEFAULT '{}',
                read_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (rule_id, counts_from)
            );
        """,
        "transactional": True
    },
    {
        "version": "0161_congress_asset_type",
        "sql": """
            -- The House form's code for what was traded: ST a share, EF a fund, OP an option (shared/utils/house_ptr.py). NULL on a row that did
            -- not come from a House report's PDF.
            ALTER TABLE congress_trades ADD COLUMN IF NOT EXISTS asset_type TEXT;
        """,
        "transactional": True
    },
    {
        "version": "0162_congress_filing_status",
        "sql": """
            -- The House form's status of a transaction, in lower case: new, or a correction of one reported before (shared/utils/house_ptr.py).
            -- NULL on a row stored before 25 Dec 2026 until its report is read again, and on a row that did not come from a House report's PDF.
            ALTER TABLE congress_trades ADD COLUMN IF NOT EXISTS filing_status TEXT;
        """,
        "transactional": True
    },
    {
        "version": "0163_ship_register",
        "sql": """
            -- Written by services/collector-ships. One row per ship we have ever placed; the key is the hull's IMO number when known, then its
            -- radio number (MMSI), then the public tracker's own number for it (shared/utils/ship_identity.py).
            CREATE TABLE IF NOT EXISTS ship_register (
                ship_key    TEXT PRIMARY KEY,
                imo         TEXT,
                mmsi        TEXT,
                tracker_id  TEXT,
                name        TEXT,
                vessel_type TEXT,
                flag        TEXT,
                length_m    REAL,
                width_m     REAL,
                dwt         REAL,
                destination TEXT,
                first_seen  TIMESTAMPTZ,
                last_seen   TIMESTAMPTZ,
                last_lat    DOUBLE PRECISION,
                last_lon    DOUBLE PRECISION,
                last_speed  REAL,
                last_course REAL,
                last_source TEXT,
                updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_ship_register_mmsi ON ship_register (mmsi);
            CREATE INDEX IF NOT EXISTS idx_ship_register_imo ON ship_register (imo);
            CREATE INDEX IF NOT EXISTS idx_ship_register_tracker ON ship_register (tracker_id);
            CREATE INDEX IF NOT EXISTS idx_ship_register_seen ON ship_register (last_seen DESC);

            -- Why a ship stands out. ended_at is set when the reason stops holding; the row stays as history.
            CREATE TABLE IF NOT EXISTS ship_marks (
                ship_key       TEXT NOT NULL,
                mark           TEXT NOT NULL,
                why            TEXT NOT NULL,
                source         TEXT NOT NULL,
                url            TEXT,
                first_marked   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                last_confirmed TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                ended_at       TIMESTAMPTZ,
                PRIMARY KEY (ship_key, mark, source)
            );

            -- Hulls seen by satellite, numbered per area (HZ-0142). One that has not moved keeps its label on the next pass.
            CREATE TABLE IF NOT EXISTS ship_contacts (
                label      TEXT PRIMARY KEY,
                area       TEXT NOT NULL,
                number     INTEGER NOT NULL,
                first_seen TIMESTAMPTZ NOT NULL,
                last_seen  TIMESTAMPTZ NOT NULL,
                lat        DOUBLE PRECISION NOT NULL,
                lon        DOUBLE PRECISION NOT NULL,
                length_m   REAL NOT NULL,
                width_m    REAL NOT NULL,
                sightings  INTEGER NOT NULL DEFAULT 1,
                fixed      BOOLEAN NOT NULL DEFAULT FALSE,
                ship_key   TEXT,
                verdict    TEXT NOT NULL DEFAULT 'unknown' CHECK (verdict IN ('one', 'shortlist', 'unknown')),
                candidates JSONB NOT NULL DEFAULT '[]',
                UNIQUE (area, number)
            );
            CREATE INDEX IF NOT EXISTS idx_ship_contacts_area ON ship_contacts (area, last_seen DESC);

            -- Every time and place a ship was seen, by which instrument.
            CREATE TABLE IF NOT EXISTS ship_sightings (
                id          BIGSERIAL PRIMARY KEY,
                source      TEXT NOT NULL CHECK (source IN ('photo', 'radar', 'tracker', 'ais')),
                area        TEXT NOT NULL,
                scene       TEXT,
                seen_at     TIMESTAMPTZ NOT NULL,
                lat         DOUBLE PRECISION NOT NULL,
                lon         DOUBLE PRECISION NOT NULL,
                length_m    REAL,
                width_m     REAL,
                axis_deg    REAL,
                heading_deg REAL,
                speed_kn    REAL,
                strength    REAL,
                fast_craft  BOOLEAN NOT NULL DEFAULT FALSE,
                ship_key    TEXT,
                label       TEXT,
                picture     BYTEA
            );
            CREATE INDEX IF NOT EXISTS idx_ship_sightings_scene ON ship_sightings (scene, area);
            CREATE INDEX IF NOT EXISTS idx_ship_sightings_label ON ship_sightings (label, seen_at DESC);
            CREATE INDEX IF NOT EXISTS idx_ship_sightings_area ON ship_sightings (area, seen_at DESC);
            CREATE UNIQUE INDEX IF NOT EXISTS uq_ship_sightings_report ON ship_sightings (ship_key, source, seen_at)
                WHERE source IN ('tracker', 'ais');

            -- One satellite pass over one area, and the hidden-ship count from it: large hulls against ships reporting a position there.
            -- A record only: nothing reads it to raise an alert.
            CREATE TABLE IF NOT EXISTS ship_passes (
                scene         TEXT NOT NULL,
                area          TEXT NOT NULL,
                source        TEXT NOT NULL CHECK (source IN ('photo', 'radar')),
                status        TEXT NOT NULL CHECK (status IN ('done', 'cloudy', 'empty', 'failed')),
                attempts      INTEGER NOT NULL DEFAULT 1,
                seen_at       TIMESTAMPTZ,
                searched      REAL,
                hulls         INTEGER,
                large_hulls   INTEGER,
                fixed_hulls   INTEGER,
                named         INTEGER,
                reporting     INTEGER,
                gap           INTEGER,
                note          TEXT,
                processed_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (scene, area)
            );
            CREATE INDEX IF NOT EXISTS idx_ship_passes_area ON ship_passes (area, seen_at DESC);

            -- Ships named in attack and seizure notices, as the public tracker lists them. Written by services/collector-macro/strait_reports.py,
            -- the one reader of that address; collector-ships takes its "attacked" mark from here.
            CREATE TABLE IF NOT EXISTS ship_notices (
                name       TEXT NOT NULL,
                said_on    TEXT NOT NULL,
                what       TEXT NOT NULL,
                mmsi       TEXT,
                area       TEXT,
                source     TEXT,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (name, said_on, what)
            );
        """,
        "transactional": True
    },
    {
        "version": "0165_place_pages",
        "sql": """
            -- Reports of attacks on ships from hormuz.data-tracking.net (services/collector-macro/strait_reports.py). Shown on the pages about
            -- sensitive places; no event, alert or model reads them.
            CREATE TABLE IF NOT EXISTS ship_incidents (
                incident_id TEXT PRIMARY KEY,
                kind TEXT NOT NULL,
                lat DOUBLE PRECISION NOT NULL,
                lon DOUBLE PRECISION NOT NULL,
                occurred_at TIMESTAMPTZ NOT NULL,
                vessel_type TEXT NOT NULL DEFAULT '',
                place TEXT NOT NULL DEFAULT '',
                fire BOOLEAN NOT NULL DEFAULT FALSE,
                sunk BOOLEAN NOT NULL DEFAULT FALSE,
                abandoned BOOLEAN NOT NULL DEFAULT FALSE,
                casualty BOOLEAN NOT NULL DEFAULT FALSE,
                report TEXT NOT NULL DEFAULT '',
                first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS ship_incidents_occurred_idx ON ship_incidents (occurred_at DESC);

            -- How many of a gas plant's steady hot spots were burning in each clear satellite pass (shared/utils/plant_heat.py). `picture` is a
            -- PNG of the plant, kept for the newest pass only.
            CREATE TABLE IF NOT EXISTS plant_heat (
                plant TEXT NOT NULL,
                day DATE NOT NULL,
                scene TEXT NOT NULL,
                lit INTEGER NOT NULL,
                steady INTEGER NOT NULL,
                seen_at TIMESTAMPTZ,
                picture BYTEA,
                first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (plant, day)
            );
        """,
        "transactional": True
    },
    {
        "version": "0168_ship_presence",
        "sql": """
            -- Which ships were heard in each watched area each day, and for how many hours (Global Fishing Watch, CC BY-NC 4.0, about four days
            -- late). Written by services/collector-ships. Shown on the ship pages; no alert or model reads it.
            CREATE TABLE IF NOT EXISTS ship_presence (
                area     TEXT NOT NULL,
                day      DATE NOT NULL,
                ship_key TEXT NOT NULL,
                hours    REAL NOT NULL,
                PRIMARY KEY (area, day, ship_key)
            );
            CREATE INDEX IF NOT EXISTS idx_ship_presence_ship ON ship_presence (ship_key, day DESC);

            -- The days that are read, so that a day with no ship is told from a day nobody has asked about.
            CREATE TABLE IF NOT EXISTS ship_presence_days (
                area    TEXT NOT NULL,
                day     DATE NOT NULL,
                ships   INTEGER NOT NULL,
                read_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (area, day)
            );
        """,
        "transactional": True
    },
    {
        "version": "0169_auto_trade_orders_dedupe_and_uniques",
        "sql": """
            -- Persist Alpaca X-Request-ID for every order call and enforce idempotency at the DB layer
            -- without deleting historical 'duplicate' audit rows (Option D1a).
            ALTER TABLE auto_trade_orders ADD COLUMN IF NOT EXISTS request_id TEXT;

            -- Mark pre-existing duplicate rows as 'duplicate' before creating partial unique indexes
            -- so existing databases never fail mid-migration. Keeps the strongest/newest row per key.
            WITH ranked_oid AS (
                SELECT id, ROW_NUMBER() OVER (
                    PARTITION BY order_id
                    ORDER BY COALESCE(filled_qty, 0) DESC, (status = 'submitted') DESC, id DESC
                ) AS rn
                FROM auto_trade_orders
                WHERE order_id IS NOT NULL AND status <> 'duplicate'
            )
            UPDATE auto_trade_orders
            SET status = 'duplicate'
            WHERE id IN (SELECT id FROM ranked_oid WHERE rn > 1);

            WITH ranked_cid AS (
                SELECT id, ROW_NUMBER() OVER (
                    PARTITION BY client_order_id
                    ORDER BY (status = 'submitted') DESC, (order_id IS NOT NULL) DESC, COALESCE(filled_qty, 0) DESC, id DESC
                ) AS rn
                FROM auto_trade_orders
                WHERE client_order_id IS NOT NULL AND status IN ('submitted', 'unknown')
            )
            UPDATE auto_trade_orders
            SET status = 'duplicate'
            WHERE id IN (SELECT id FROM ranked_cid WHERE rn > 1);

            CREATE UNIQUE INDEX IF NOT EXISTS auto_trade_orders_order_id_uidx
                ON auto_trade_orders (order_id)
                WHERE order_id IS NOT NULL AND status <> 'duplicate';
            CREATE UNIQUE INDEX IF NOT EXISTS auto_trade_orders_client_order_id_uidx
                ON auto_trade_orders (client_order_id)
                WHERE client_order_id IS NOT NULL AND status IN ('submitted', 'unknown');
        """,
        "transactional": True
    },
    {
        "version": "0170_events_created_at_index",
        "sql": """
            -- What arrived since the last look: the signal engine asks once a minute, over every week kept, because a late event can be
            -- dated in any of them. Nothing indexed the time of arrival, and that one question read 8.7 TB from 14 to 31 December 2026.
            -- ON ONLY: this step takes no time and holds up no insert. Chunks made from now on get the index; those already there get it
            -- from scripts/build_events_created_at_index.py, which builds each without stopping writes.
            CREATE INDEX IF NOT EXISTS events_created_at_idx ON ONLY events (created_at);
        """,
        "transactional": False
    },
    {
        "version": "0171_rule_trial_alerts",
        "sql": """
            -- The stock alerts of the rules a model wrote, one a stock and day: correlations keeps 90 days, and a rule is judged on its first
            -- 40 alert days (shared/utils/rule_trial.py). Written once a day by services/agents/rule_trial_job.py, never updated.
            CREATE TABLE IF NOT EXISTS rule_trial_alerts (
                rule_id TEXT NOT NULL,
                ticker  TEXT NOT NULL,
                day     DATE NOT NULL,
                at      TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (rule_id, ticker, day)
            );
        """,
        "transactional": True
    },
    {
        "version": "0172_alert_check",
        "sql": """
            -- What the daily check of alerts against their sources found (services/agents/alert_check_job.py). One row a flag, with the alert's
            -- words beside the source's, and one row a day, written last. Read by the Operations page only.
            CREATE TABLE IF NOT EXISTS alert_check_flags (
                correlation_id UUID        NOT NULL,
                position       INT         NOT NULL,
                day            DATE        NOT NULL,
                rule_name      TEXT,
                alert_tier     INT,
                detected_at    TIMESTAMPTZ NOT NULL,
                kind           TEXT        NOT NULL,
                code           TEXT        NOT NULL,
                says           TEXT        NOT NULL,
                source         TEXT        NOT NULL,
                event_id       UUID,
                PRIMARY KEY (correlation_id, position)
            );
            CREATE INDEX IF NOT EXISTS alert_check_flags_day ON alert_check_flags (day);
            CREATE TABLE IF NOT EXISTS alert_check_daily (
                day             DATE PRIMARY KEY,
                alerts_raised   INT   NOT NULL,
                alerts_read     INT   NOT NULL,
                alerts_settled  INT   NOT NULL,
                alerts_flagged  INT   NOT NULL,
                events_not_read INT   NOT NULL,
                kinds           JSONB NOT NULL,
                unread          JSONB NOT NULL,
                checked_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
        """,
        "transactional": True
    }
]

# Any fixed number: every process applying changes must ask for the same one.
MIGRATION_LOCK_KEY = 7_420_031_129


async def apply_migrations():
    db = await get_timescale()
    # A second runner waits here, then reads the list of applied changes after the first has recorded its own.
    async with db.advisory_lock(MIGRATION_LOCK_KEY):
        await _apply_pending(db)


# The database's own scheduled refresh of an aggregate can hold it for a moment. On a new database those jobs start together with this
# script, which then stopped at 0032 with nothing to start it again (24 Dec 2026).
LOCK_RETRIES = 6
LOCK_RETRY_SEC = 5.0


async def _run_outside_transaction(db, version: str, sql: str, timeout) -> None:
    """A step that cannot run in a transaction, tried again from its start when another session holds what it needs. These steps are
    written to be repeated: a stop half-way already runs them again."""
    for attempt in range(1, LOCK_RETRIES + 1):
        try:
            return await db.execute_without_transaction(sql, timeout=timeout)
        except asyncpg.exceptions.LockNotAvailableError as e:
            if attempt == LOCK_RETRIES:
                raise
            logger.warning("Migration %s waits for another session (%s), attempt %d of %d.", version, e, attempt, LOCK_RETRIES)
            await asyncio.sleep(LOCK_RETRY_SEC)


async def _apply_pending(db) -> None:

    # 1. Ensure the schema_migrations tracking table exists
    await db.execute("""
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version VARCHAR(255) PRIMARY KEY,
            applied_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
        );
    """)

    # 2. Fetch already applied migrations
    rows = await db.query("SELECT version FROM schema_migrations;")
    applied_versions = {row["version"] for row in rows}

    logger.info("Checking database migration status...")

    # 3. Apply pending migrations sequentially
    for migration in MIGRATIONS:
        version_name = migration["version"]
        sql_script = migration["sql"]
        is_transactional = migration.get("transactional", True)

        if version_name in applied_versions:
            logger.info(f"Migration {version_name} is already applied. Skipping.")
            continue

        logger.info(f"Applying pending migration: {version_name} (transactional={is_transactional})...")

        if not sql_script:
            # Mark migrations with no SQL script (like initial setup) as applied
            await db.execute(
                "INSERT INTO schema_migrations (version) VALUES ($1);", 
                version_name
            )
            logger.info(f"Registered baseline migration {version_name} successfully.")
            continue

        # Execute migration script in transaction or direct execution path
        try:
            if is_transactional and hasattr(db, "execute_migration_tx"):
                await db.execute_migration_tx(sql_script, version_name)
            else:
                if is_transactional:
                    await db.execute(sql_script)
                else:
                    await _run_outside_transaction(db, version_name, sql_script, migration.get("timeout"))

                await db.execute(
                    "INSERT INTO schema_migrations (version) VALUES ($1);",
                    version_name
                )
            logger.info(f"✅ Migration {version_name} applied successfully.")
        except Exception as e:
            logger.error(f"🚨 Migration failed for {version_name} | Error: {e}", exc_info=True)
            raise

if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    asyncio.run(apply_migrations())