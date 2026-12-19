-- 2026-12-16 — let GACC section-1 (headline totals) releases be stored.
--
-- Section 1, "China's Total Export & Import Values", is parsed from
-- 2026-12-16 (dev_notes/2026-12-16-comparative-facts-and-published-figures.md).
-- Its dollar table is printed in "USD 100 Million"; the by-country and
-- commodity tables (sections 4, 5, 6) use "USD1 Million". The existing
-- releases_gacc_unit_consistent CHECK allows only the latter for USD, so a
-- section-1 USD release cannot be inserted until this runs.
--
-- The new constraint is section-aware rather than simply wider: the two
-- dollar scales differ by a factor of 100, so a section-1 release stored with
-- the by-country unit (or the reverse) is exactly the release-184 class of
-- error this constraint exists to stop. CNY is "CNY 100 Million" everywhere.
--
-- Contract:
--   * Changes one CHECK constraint. No row is updated or deleted.
--   * Idempotent: safe to run twice (DROP IF EXISTS, then ADD).
--   * NOT VALID then VALIDATE, so the validation pass confirms every existing
--     row satisfies the new rule. Every row that satisfied the old rule does:
--     before this migration no section-1 release exists, and the USD pair for
--     every other section is unchanged.
--
-- Apply BEFORE the first run of the new code that ingests section 1
-- (`scrape.py --gacc-replay-snapshots`, or the next live GACC walk):
--   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/2026-12-16-gacc-section1-unit-pair.sql
-- Until it is applied nothing is stored wrongly, and three places say so:
--   * a section-1 USD page met on a live walk is refused at insert, and its
--     run is recorded 'failed' with a message naming this file (it is
--     retried at each walk);
--   * the replay holds section-1 USD pages back and names this file in its
--     inventory, on a dry run too;
--   * `scrape.py --periodic-run` prints a WARNING line naming this file on
--     every run.
-- CNY pages are unaffected.

BEGIN;

ALTER TABLE releases
  DROP CONSTRAINT IF EXISTS releases_gacc_unit_consistent;

ALTER TABLE releases
  ADD CONSTRAINT releases_gacc_unit_consistent CHECK (
        source <> 'gacc'
     OR unit IS NULL
     OR (currency = 'CNY' AND unit = 'CNY 100 Million')
     OR (currency = 'USD' AND unit = 'USD1 Million'
         AND section_number IS DISTINCT FROM 1)
     OR (currency = 'USD' AND unit = 'USD 100 Million'
         AND section_number = 1)
  ) NOT VALID;

ALTER TABLE releases
  VALIDATE CONSTRAINT releases_gacc_unit_consistent;

COMMIT;
