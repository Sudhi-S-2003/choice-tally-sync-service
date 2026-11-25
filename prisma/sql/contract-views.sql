-- =============================================================================
-- tally-sync-service: cross-service READ CONTRACT (AGENT.md §3.5)
--
-- Other services may read choice_tally_db ONLY through the v_* views below,
-- connecting as the read-only role `choice_tally_reader`. Tables are private:
-- they can change freely as long as these views keep their columns and meaning.
--
-- Apply after `prisma migrate deploy` (idempotent):
--   psql "$TALLY_DATABASE_URL" -f prisma/sql/contract-views.sql
-- =============================================================================

-- Read-only role for sibling services (set a real password via your secrets manager)
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'choice_tally_reader') THEN
    -- No password: it cannot sign in until `npm run db:reader-password` sets one from the secrets manager
    CREATE ROLE choice_tally_reader LOGIN PASSWORD NULL;
  END IF;
END
$$;

-- Its own limits, whoever connects and by which path. Consumers reach PostgreSQL through PgBouncer in transaction
-- mode, which passes no startup setting, so a reader cannot set statement_timeout when it connects. A consumer that
-- needs longer sets its own limit inside a short transaction (set_config(..., true)); none can stay idle in one for long
-- Set only when they are not already in place: ALTER ROLE needs the ADMIN option on the role, which the owner gets
-- when it creates the role and CloudNativePG's role reconcile later revokes (operations/TROUBLESHOOTING.md, "permission
-- denied to alter role"). Once set they stay, so a later release needs no right to alter the role.
DO $$
BEGIN
  IF (SELECT rolconfig FROM pg_roles WHERE rolname = 'choice_tally_reader')
       @> ARRAY['statement_timeout=2s', 'idle_in_transaction_session_timeout=60s'] THEN
    RETURN;
  END IF;
  IF NOT pg_has_role(current_user, 'choice_tally_reader', 'MEMBER WITH ADMIN OPTION') THEN
    RAISE EXCEPTION 'choice_tally_reader needs its limits set, and % holds no ADMIN option on it', current_user
      USING HINT = format('As the superuser: GRANT choice_tally_reader TO %I WITH ADMIN OPTION, INHERIT FALSE, SET FALSE; then sync again.', current_user);
  END IF;
  ALTER ROLE choice_tally_reader SET statement_timeout = '2s';
  ALTER ROLE choice_tally_reader SET idle_in_transaction_session_timeout = '60s';
END
$$;

GRANT CONNECT ON DATABASE choice_tally_db TO choice_tally_reader;
GRANT USAGE ON SCHEMA public TO choice_tally_reader;
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM choice_tally_reader;

-- Activity feed for analytics-reporting-service (activity area TALLY, "Tally sync"), the same shape in every service.
-- Every person's step on the Tally console; the queue adds no lines by itself. detail is plain words: never a cost, never a
-- voucher body, never an unmasked bank name, so cost_value is always null. at is timestamptz(3) (P9). entry_id is the
-- audit row id alone (entry_key without its prefix), so a poll can keyset on (at, entry_id) over tally_audit_logs [createdAt, id].
CREATE OR REPLACE VIEW v_activity_tally AS
SELECT
  'tally-audit:' || a.id AS entry_key,
  a."companyId"  AS company_id,
  a."createdAt"  AS at,
  a.action       AS action,
  a."actorId"    AS actor_id,
  a."actorRole"  AS actor_role,
  NULL::text     AS order_id,
  a.detail       AS detail,
  NULL::numeric  AS cost_value,
  a.refs         AS refs,
  a.id           AS entry_id
FROM tally_audit_logs a;

GRANT SELECT ON v_activity_tally TO choice_tally_reader;

-- What Tally holds that the app does not yet (P4 section 7): entries made only in Tally, and edits made there, until someone has
-- settled them. kind PARTY, BANK, CASH: amount, debit positive, per ledger; kind ITEM: quantity, stock in positive, per stock
-- item. key is the name in Tally (a master's tally name; customer-receivables, procurement and inventory know their own).
-- counts: only what is in the real Tally of the company's present connection counts in a figure: rows of the simulated one, or
-- of a connection that is no longer the company's, never do. Owners sum WHERE counts.
-- kind_key and mode_key are the raw enums: a condition on them reaches the index (company, mode, kind, key); one on the text
-- columns never does.
CREATE OR REPLACE VIEW v_tally_pending_effects AS
SELECT
  e.id              AS effect_id,
  e."companyId"     AS company_id,
  e.mode::text      AS mode,
  e.kind::text      AS kind,
  e.key             AS key,
  e.amount          AS amount,
  e.quantity        AS quantity,
  e."voucherType"   AS voucher_type,
  e.date            AS date,
  e."differenceId"  AS difference_id,
  e."voucherLinkId" AS voucher_link_id,
  e."createdAt"     AS at,
  (e.mode = 'REAL' AND EXISTS (SELECT 1 FROM tally_connections c WHERE c."companyId" = e."companyId" AND c.status = 'ACTIVE' AND c.mode = 'REAL')) AS counts,
  e.kind            AS kind_key,
  e.mode            AS mode_key
FROM tally_pending_effects e;

GRANT SELECT ON v_tally_pending_effects TO choice_tally_reader;
