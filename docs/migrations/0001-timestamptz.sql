-- notify: timestamp -> timestamptz, and the retry sweep's partial index.
--
-- Hand-written and reviewed, for a database created before the hardening
-- pass (every timestamp column `timestamp without time zone`). Do not let
-- drizzle-kit's generated ALTERs do this: they read every old value in the
-- session's TimeZone, but the old code wrote two kinds of values into the
-- same columns:
--
--   * `defaultNow()` / `now()` values: the database's local time, i.e. in
--     the TimeZone of the app's connections (usually the database default);
--   * values the app wrote from a JS Date: UTC.
--
-- On a database whose TimeZone is UTC both are the same and the conversion
-- changes no instant. Otherwise each column is converted by where its
-- values came from (the code before the hardening pass):
--
--   notifications.created_at          local  (insert default)
--   notifications.updated_at          local when it equals created_at (both
--                                     set by the same insert), else UTC
--                                     (every update wrote new Date())
--   notifications.expires_at          UTC    (app)
--   failed_notifications.created_at   UTC when within 1s of updated_at (no
--                                     earlier row: both new Date()), else
--                                     local (carried over from notifications)
--   failed_notifications.updated_at   UTC    (app)
--   failed_notifications.moved_at     local  (default)
--   failed_notifications.expires_at   UTC    (app)
--   failures.created_at               local  (default)
--   config.created_at / updated_at    local  (defaults; the app never writes)
--
-- How to run (psql, as a role that owns the tables):
--   1. As the app's own role, run `SHOW TimeZone;` — that is the zone its
--      now() values were written in. Put it in the SET below.
--   2. Stop every notify instance (API, consumer, sweep): the ALTERs rewrite
--      each table under an ACCESS EXCLUSIVE lock, and nothing may write
--      old-style values meanwhile. Time it on a copy first if the tables are
--      large; the lock lasts as long as the rewrite.
--   3. Run part 1 (one transaction), then part 2 (not in a transaction).
--   4. Deploy the new code. If you later regenerate drizzle migrations,
--      introspect first (`dbsync:main`), so no generated ALTER repeats this.

-- Part 1 ------------------------------------------------------------------
BEGIN;

-- The zone the old now() values are in (step 1).
SET LOCAL notify.local_zone = 'UTC';
-- Every literal below is read and shown in UTC.
SET LOCAL TimeZone = 'UTC';
-- Don't queue behind a long transaction holding a lock, blocking everyone.
SET LOCAL lock_timeout = '5s';

DO $$
BEGIN
	-- Refuse to run twice: a second run would shift the values again.
	IF EXISTS (
		SELECT 1 FROM information_schema.columns
		WHERE table_schema = current_schema()
			AND table_name = 'notifications'
			AND column_name = 'created_at'
			AND data_type = 'timestamp with time zone'
	) THEN
		RAISE EXCEPTION 'notifications.created_at is already timestamptz: this migration has run';
	END IF;
	-- And check the zone name now, not halfway through.
	PERFORM now() AT TIME ZONE current_setting('notify.local_zone');
END $$;

-- Within one ALTER TABLE every USING expression sees the old row, so
-- comparing created_at with updated_at below uses the old values.
ALTER TABLE notifications
	ALTER COLUMN created_at TYPE timestamptz
		USING created_at AT TIME ZONE current_setting('notify.local_zone'),
	ALTER COLUMN updated_at TYPE timestamptz
		USING CASE
			WHEN updated_at = created_at
				THEN updated_at AT TIME ZONE current_setting('notify.local_zone')
			ELSE updated_at AT TIME ZONE 'UTC'
		END,
	ALTER COLUMN expires_at TYPE timestamptz
		USING expires_at AT TIME ZONE 'UTC';

ALTER TABLE failed_notifications
	ALTER COLUMN created_at TYPE timestamptz
		USING CASE
			WHEN abs(extract(epoch FROM updated_at - created_at)) < 1
				THEN created_at AT TIME ZONE 'UTC'
			ELSE created_at AT TIME ZONE current_setting('notify.local_zone')
		END,
	ALTER COLUMN updated_at TYPE timestamptz
		USING updated_at AT TIME ZONE 'UTC',
	ALTER COLUMN moved_at TYPE timestamptz
		USING moved_at AT TIME ZONE current_setting('notify.local_zone'),
	ALTER COLUMN expires_at TYPE timestamptz
		USING expires_at AT TIME ZONE 'UTC';

ALTER TABLE failures
	ALTER COLUMN created_at TYPE timestamptz
		USING created_at AT TIME ZONE current_setting('notify.local_zone');

ALTER TABLE config
	ALTER COLUMN created_at TYPE timestamptz
		USING created_at AT TIME ZONE current_setting('notify.local_zone'),
	ALTER COLUMN updated_at TYPE timestamptz
		USING updated_at AT TIME ZONE current_setting('notify.local_zone');

COMMIT;

-- Part 2 (outside a transaction; doesn't block writes) --------------------
CREATE INDEX CONCURRENTLY IF NOT EXISTS notifications_pending_idx
	ON notifications USING btree (updated_at)
	WHERE status = 'pending';
