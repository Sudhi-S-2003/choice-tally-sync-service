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

-- 0.2.0 piece 13a (contract 1a, D2-49 amended): the Tally state of one document, for the owners that cancel or alter it only on Tally's
-- word (customer-receivables, procurement, compliance, logistics). An owner reads ONE document:
--   SELECT in_tally, waiting, cancel_sent FROM v_tally_document_states WHERE company_id = $1 AND ref = $2
-- No row: no job, NOT_SENT. in_tally: it may be in Tally (confirmed, sending, sent with its reply lost, or a cancel of it handed out);
-- waiting: queued, held or with a person, never sent; neither: withdrawn or resolved, never reached Tally. cancel_sent: a CANCEL of it is
-- sending, sent or confirmed, so the owner's request can no longer be withdrawn (F-c). ref is the ERP reference (0.2.0 step 3, D2-38),
-- `choice-erp:<company_id>:<KIND>:<docId>`, KIND tally-sync's job
-- kind. Only the voucher lane, and only the jobs of the mode of the company's active connection. The predicate on company_id and ref
-- reaches tally_jobs_companyId_mode_ref_seq_idx (index-plans-db checks it as this role).
-- 0.2.0 step 5-3 (appended columns, grant unchanged): tally_number, the number voucher.numbered announced for the document (the job's
-- tallyNumber, stored by the read-back of its CREATE; the latest, when it was sent again after a deletion in Tally), and voucher_date, that job's
-- voucher date (a date, YYYY-MM-DD); both null until Tally has numbered it. For the owners' copies of another service's number made
-- after its voucher.numbered went by (customer-receivables, inventory-godown): one document, or a page of them by
--   SELECT doc_id, tally_number, voucher_date FROM v_tally_document_states WHERE company_id = $1 AND ref = ANY($2::text[])
-- (at most 100 refs, the same index, one range per ref).
CREATE OR REPLACE VIEW v_tally_document_states AS
SELECT
  j."companyId"   AS company_id,
  j.ref           AS ref,
  j.kind::text    AS kind,
  j."docId"::text AS doc_id,
  bool_or(j."tallyMasterId" IS NOT NULL OR j.state IN ('SYNCED', 'VERIFIED', 'DRIFT', 'SENDING') OR j."outcomeUnknown" OR j."cancelSentAt" IS NOT NULL) AS in_tally,
  bool_or(j.state IN ('QUEUED', 'HELD', 'FAILED', 'DLQ')) AS waiting,
  bool_or(j.action = 'CANCEL' AND (j."cancelSentAt" IS NOT NULL OR j.state IN ('SENDING', 'SYNCED', 'VERIFIED', 'DRIFT'))) AS cancel_sent,
  (array_agg(j."tallyNumber" ORDER BY j."numberedAt" DESC, j.seq DESC) FILTER (WHERE j."tallyNumber" IS NOT NULL))[1] AS tally_number,
  (array_agg(j."docDate" ORDER BY j."numberedAt" DESC, j.seq DESC) FILTER (WHERE j."tallyNumber" IS NOT NULL))[1] AS voucher_date
FROM tally_jobs j
JOIN tally_connections c ON c."companyId" = j."companyId" AND c.status = 'ACTIVE' AND c.mode = j.mode
WHERE j.lane = 'VOUCHER'
GROUP BY j."companyId", j.ref, j.kind, j."docId";

GRANT SELECT ON v_tally_document_states TO choice_tally_reader;

-- 0.2.0 step 4-1 (TALLY-NUMBERS-AND-IDS section 5, D2-3): who numbers each series of a company in Tally, for compliance-einvoice-service
-- (TallyNumberingReaderService), which mints a number only where this says ERP. One row per company with a mapping and series key:
--   SELECT series_key, voucher_type, numbered_by, last_number, last_number_date FROM v_tally_numbering WHERE company_id = $1 [AND series_key = $2] ORDER BY series_key LIMIT 100
-- series_key: CW, CR, CLU (CTL) and FW, FR, FLU (FS), the sales series; CN, RCT, PAY, CMD, PCV, PB, CTR, ADJ, WO for both companies.
-- voucher_type: the Tally voucher type the company's mapping names for it (null when the mapping leaves it empty).
-- numbered_by: ERP when that type's default series (the one named Default, else the first) is Manual or None numbering, so Tally keeps
-- the number the ERP sends; TALLY when the type was read from Tally with any other numbering (Automatic and its kinds, or no series
-- read), so Tally gives its own number; UNKNOWN when the type is not among the types read from Tally yet (the safe side: the ERP mints
-- nothing). The same rule as the queue's (domain/reconcile.ts numberingOf), from the same tally_voucher_types rows.
-- last_number, last_number_date: the number and the voucher date of the latest voucher of that type read from the Tally of the company's
-- active connection (its mode and epoch; not deleted, with a number), latest by date, then by Tally's master id; null before the first.
-- last_number_date is a date (YYYY-MM-DD). Each look-up of a type reaches tally_voucher_links_type_latest (index-plans-db checks it as
-- this role).
CREATE OR REPLACE VIEW v_tally_numbering AS
SELECT
  m."companyId" AS company_id,
  s.series_key  AS series_key,
  t.voucher_type AS voucher_type,
  CASE
    WHEN vt."nameKey" IS NULL THEN 'UNKNOWN'
    WHEN lower(btrim(COALESCE(
      (SELECT e->>'method' FROM jsonb_array_elements(CASE WHEN jsonb_typeof(vt.series) = 'array' THEN vt.series ELSE '[]'::jsonb END) WITH ORDINALITY AS x(e, n)
        ORDER BY (lower(btrim(e->>'name')) = 'default') DESC, n LIMIT 1), ''))) IN ('manual', 'none') THEN 'ERP'
    ELSE 'TALLY'
  END AS numbered_by,
  l.number AS last_number,
  l.date   AS last_number_date
FROM tally_mappings m
JOIN (VALUES
  ('CW', 'salesInstitutional', 'CTL'), ('CR', 'salesRetail', 'CTL'), ('CLU', 'salesLulu', 'CTL'),
  ('FW', 'salesInstitutional', 'FS'), ('FR', 'salesRetail', 'FS'), ('FLU', 'salesLulu', 'FS'),
  ('CN', 'creditNote', NULL), ('RCT', 'receipt', NULL), ('PAY', 'payment', NULL), ('CMD', 'payment', NULL), ('PCV', 'payment', NULL),
  ('PB', 'purchase', NULL), ('CTR', 'contra', NULL), ('ADJ', 'stockJournal', NULL), ('WO', 'stockJournal', NULL)
) AS s(series_key, mapping_key, company) ON s.company IS NULL OR s.company = m."companyId"
CROSS JOIN LATERAL (SELECT NULLIF(btrim(m."voucherTypes"->>s.mapping_key), '') AS voucher_type) t
LEFT JOIN tally_voucher_types vt ON vt."companyId" = m."companyId" AND vt."nameKey" = lower(t.voucher_type)
LEFT JOIN LATERAL (
  SELECT k.number, k.date FROM tally_connections c
  JOIN tally_voucher_links k ON k."companyId" = c."companyId" AND k.mode = c.mode AND k.epoch = c.epoch
   AND lower(k."voucherType") = lower(t.voucher_type) AND NOT k.deleted AND k.number IS NOT NULL
  WHERE c."companyId" = m."companyId" AND c.status = 'ACTIVE'
  ORDER BY k.date DESC, k."masterId" DESC LIMIT 1
) l ON true;

GRANT SELECT ON v_tally_numbering TO choice_tally_reader;
