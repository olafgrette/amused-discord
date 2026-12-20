//! Durable delivery of projected Discord envelopes. The caller filters and projects
//! every field before enqueueing, and calls maintain periodically even while idle.

use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::ErrorKind;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::Path;
use std::sync::{Mutex, MutexGuard};

use anyhow::{Context, Result, anyhow, ensure};
use fs2::FileExt;
use rusqlite::{Connection, OpenFlags, OptionalExtension, Transaction, params};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::config::{Route, valid_id};

mod avatar;
mod outbound;
pub(crate) mod reactions;
pub(crate) mod scratchpad;
pub use outbound::{ExpectedFile, StagedUpload};
pub(crate) use outbound::{MAX_CONTEXT, PostDispatch};

const LIFETIME: i64 = 15 * 60;
const RETENTION: i64 = 7 * 24 * 60 * 60;
const BACKLOG: i64 = 128;
const DATABASE_BYTES: i64 = 256 * 1024 * 1024;
const DATABASE: &str = "journal.sqlite3";

pub struct Journal {
    db: Mutex<Connection>,
    unsettled: Mutex<Vec<outbound::Settlement>>,
    // Drop the SQLite connection before releasing the process lock.
    _lock: File,
}

pub struct Item {
    pub id: i64,
    pub body: Value,
    pub(crate) image_refused: bool,
    revision_hash: [u8; 32],
    body_bearing: bool,
}

impl Item {
    pub fn matches_revision(&self, revision: &str) -> bool {
        self.revision_hash == Sha256::digest(revision.as_bytes())[..]
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Delivery {
    Accepted,
    /// The transport confirmed that it did not send the envelope.
    Retry,
    /// The image was definitely unsent. Retry temporary failures within the queue budget.
    RetryImage,
    /// Muse confirmed that the image was not sent. Deliver its caption and descriptors.
    RetryAsText,
    Unknown,
    Discard,
}

// A private directory excludes writers outside the service UID. Refuse
// unexpected file types, hard links and permissions before opening SQLite files.
fn check_file(path: &Path) -> Result<()> {
    let meta = fs::symlink_metadata(path)?;
    ensure!(
        meta.is_file() && meta.nlink() == 1 && meta.mode() & 0o7777 == 0o600,
        "expected a private regular file at {} (0600)",
        path.display()
    );
    Ok(())
}

fn private_file(path: &Path) -> Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).mode(0o600);
    match options.create_new(true).open(path) {
        Ok(file) => Ok(file),
        Err(e) if e.kind() == ErrorKind::AlreadyExists => {
            check_file(path)?;
            Ok(options.create_new(false).open(path)?)
        }
        Err(e) => Err(e.into()),
    }
}

impl Journal {
    pub fn open(dir: &Path) -> Result<Self> {
        DirBuilder::new().recursive(true).mode(0o700).create(dir)?;
        let meta = fs::symlink_metadata(dir)?;
        ensure!(
            meta.is_dir() && meta.mode() & 0o7777 == 0o700,
            "expected a private state directory (0700)"
        );
        let lock = private_file(&dir.join("journal.lock"))?;
        lock.try_lock_exclusive()
            .context("could not lock journal")?;
        let path = dir.join(DATABASE);
        drop(private_file(&path)?);
        for suffix in ["-journal", "-wal", "-shm"] {
            let sidecar = dir.join(format!("{DATABASE}{suffix}"));
            match fs::symlink_metadata(&sidecar) {
                Ok(_) => check_file(&sidecar)?,
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        let db = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        db.execute_batch(
            "PRAGMA journal_mode = DELETE;
             PRAGMA synchronous = EXTRA;
             PRAGMA foreign_keys = ON;
             PRAGMA secure_delete = ON;
             PRAGMA auto_vacuum = FULL;
             PRAGMA temp_store = MEMORY;",
        )?;
        let page_size: i64 = db.pragma_query_value(None, "page_size", |r| r.get(0))?;
        let max_pages = DATABASE_BYTES / page_size;
        let applied: i64 =
            db.pragma_update_and_check(None, "max_page_count", max_pages, |r| r.get(0))?;
        ensure!(applied == max_pages, "journal exceeds its size limit");
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS envelopes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id TEXT NOT NULL,
                channel_id TEXT NOT NULL,
                session_id TEXT NOT NULL,
                message_id TEXT NOT NULL,
                event TEXT NOT NULL,
                revision_hash BLOB NOT NULL,
                basis_id INTEGER NOT NULL,
                author_id TEXT,
                queued_at INTEGER NOT NULL,
                expires_at INTEGER NOT NULL,
                state TEXT NOT NULL CHECK (state IN (
                    'pending', 'in_flight', 'accepted', 'unknown', 'discarded', 'overflow', 'expired', 'superseded'
                )),
                body TEXT,
                body_bearing INTEGER NOT NULL,
                superseded_by INTEGER,
                settled_at INTEGER,
                retry_at INTEGER NOT NULL,
                retry_delay INTEGER NOT NULL DEFAULT 1,
                CHECK ((state IN ('pending', 'in_flight')) = (body IS NOT NULL)),
                CHECK ((settled_at IS NULL) = (body IS NOT NULL)),
                UNIQUE (guild_id, channel_id, message_id, event, revision_hash, basis_id)
             );
             CREATE VIEW IF NOT EXISTS message_observations AS
                SELECT * FROM envelopes WHERE event NOT IN ('receipt','reactions');
             CREATE INDEX IF NOT EXISTS route_fifo
                ON envelopes(guild_id, channel_id, session_id, id) WHERE body IS NOT NULL;
             CREATE INDEX IF NOT EXISTS pending_expiry
                ON envelopes(expires_at) WHERE state = 'pending';
             CREATE INDEX IF NOT EXISTS settled_expiry
                ON envelopes(settled_at) WHERE settled_at IS NOT NULL;
             CREATE INDEX IF NOT EXISTS message_history
                ON envelopes(guild_id, channel_id, message_id, id);
             CREATE TABLE IF NOT EXISTS envelope_details (
                id INTEGER PRIMARY KEY REFERENCES envelopes(id) ON DELETE CASCADE,
                edited_at TEXT,
                parent_state TEXT CHECK (parent_state IN ('filtered', 'unavailable')),
                muse_message_id TEXT
             );
             CREATE TABLE IF NOT EXISTS refused_images (
                id INTEGER PRIMARY KEY REFERENCES envelopes(id) ON DELETE CASCADE
             );
             CREATE TABLE IF NOT EXISTS unseen_deletes (
                guild_id TEXT NOT NULL, channel_id TEXT NOT NULL, session_id TEXT NOT NULL,
                message_id TEXT NOT NULL, observed_at INTEGER NOT NULL,
                PRIMARY KEY (guild_id, channel_id, session_id, message_id)
             ) WITHOUT ROWID;
             CREATE INDEX IF NOT EXISTS unseen_expiry ON unseen_deletes(observed_at);
             CREATE TABLE IF NOT EXISTS avatar_changes (
                change_id TEXT PRIMARY KEY,
                bot_id TEXT NOT NULL,
                path_sha256 BLOB NOT NULL,
                image_sha256 BLOB NOT NULL,
                started_at INTEGER NOT NULL,
                outcome TEXT
             ) WITHOUT ROWID;
             CREATE INDEX IF NOT EXISTS avatar_expiry ON avatar_changes(started_at);
             CREATE TABLE IF NOT EXISTS gateway_checkpoint (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                last_live_ms TEXT NOT NULL CHECK (length(last_live_ms) = 20)
             );",
        )?;
        outbound::initialize(&db)?;
        let recovered = db.execute(
            "UPDATE envelopes SET state = 'unknown', body = NULL, settled_at = CAST(strftime('%s','now') AS INTEGER)
             WHERE state = 'in_flight'",
            [],
        )?;
        if recovered > 0 {
            eprintln!("Discord journal recovered {recovered} in-flight deliveries as unknown.");
        }
        Ok(Self {
            db: Mutex::new(db),
            unsettled: Mutex::new(Vec::new()),
            _lock: lock,
        })
    }

    #[cfg(test)]
    pub(crate) fn reopen_for_test(self, dir: &Path) -> Self {
        drop(self);
        // A concurrent test can fork an image worker while we hold the lock.
        // Its inherited descriptor closes at exec. Only wait for that lock.
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(250);
        loop {
            match Self::open(dir) {
                Ok(journal) => return journal,
                Err(e)
                    if e.downcast_ref::<std::io::Error>()
                        .is_some_and(|io| io.kind() == ErrorKind::WouldBlock)
                        && std::time::Instant::now() < deadline =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                Err(e) => panic!("failed to reopen test journal: {e:#}"),
            }
        }
    }

    fn db(&self) -> Result<MutexGuard<'_, Connection>> {
        let mut db = self
            .db
            .lock()
            .map_err(|_| anyhow!("journal mutex poisoned"))?;
        // A failed commit must not leave an in-flight rate slot occupied
        // forever. Retry only local outcomes before handing out the connection.
        // New reservations wait so only existing writers can add to this list.
        let mut pending = self
            .unsettled
            .lock()
            .map_err(|_| anyhow!("settlement mutex poisoned"))?;
        if !pending.is_empty() {
            let tx = db.transaction()?;
            for outcome in pending.iter() {
                outcome.apply(&tx)?;
            }
            tx.commit()?;
            pending.clear();
        }
        Ok(db)
    }

    // Purge first so a replay after the retention window and a stale head at
    // the lifetime boundary see the same state as scheduled maintenance.
    fn transaction<T>(
        &self,
        now: i64,
        op: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut db = self.db()?;
        let tx = db.transaction()?;
        tx.execute(
            "DELETE FROM envelopes WHERE settled_at <= ?1",
            [now.saturating_sub(RETENTION)],
        )?;
        tx.execute(
            "DELETE FROM unseen_deletes WHERE observed_at <= ?1",
            [now.saturating_sub(RETENTION)],
        )?;
        let expired = tx.execute(
            "UPDATE envelopes SET state = 'expired', body = NULL, settled_at = ?1
             WHERE state = 'pending' AND expires_at <= ?1",
            [now],
        )?;
        tx.execute(
            "DELETE FROM avatar_changes WHERE started_at <= ?1",
            [now.saturating_sub(RETENTION)],
        )?;
        outbound::prune(&tx, now)?;
        reactions::prune(&tx, now)?;
        scratchpad::prune(&tx, now)?;
        let result = op(&tx)?;
        tx.commit()?;
        if expired > 0 {
            eprintln!("Discord journal expired {expired} pending envelopes.");
        }
        Ok(result)
    }

    pub fn maintain(&self, now: i64) -> Result<()> {
        self.transaction(now, |_| Ok(()))
    }

    pub fn last_live_ms(&self) -> Result<u64> {
        let value: Option<String> = self
            .db()?
            .query_row(
                "SELECT last_live_ms FROM gateway_checkpoint WHERE id = 1",
                [],
                |r| r.get(0),
            )
            .optional()?;
        match value {
            Some(value) => value.parse().context("invalid Gateway checkpoint"),
            None => Ok(0),
        }
    }

    pub fn checkpoint_live_ms(&self, value: u64) -> Result<()> {
        if value > 0 {
            // Fixed-width decimal orders all u64 values, including those beyond
            // SQLite's signed integer range, and stays readable in the CLI.
            self.db()?.execute(
                "INSERT INTO gateway_checkpoint (id, last_live_ms) VALUES (1, ?1)
                 ON CONFLICT (id) DO UPDATE SET last_live_ms = excluded.last_live_ms
                 WHERE excluded.last_live_ms > gateway_checkpoint.last_live_ms",
                [format!("{value:020}")],
            )?;
        }
        Ok(())
    }

    pub fn enqueue(&self, route: &Route, revision: &str, body: &Value, now: i64) -> Result<()> {
        self.enqueue_observed(
            route,
            revision,
            body,
            body["edited_timestamp"].as_str(),
            now,
        )
    }

    pub fn enqueue_observed(
        &self,
        route: &Route,
        revision: &str,
        body: &Value,
        observed_edit: Option<&str>,
        now: i64,
    ) -> Result<()> {
        if body["event"] == "posted" {
            self.record_post(route, revision, body, None, now)?;
            return Ok(());
        }
        self.enqueue_if_current(route, None, revision, body, observed_edit, now)
    }

    pub fn replace_observed(
        &self,
        route: &Route,
        expected_id: i64,
        revision: &str,
        body: &Value,
        edited: Option<&str>,
        now: i64,
    ) -> Result<()> {
        self.enqueue_if_current(route, Some(expected_id), revision, body, edited, now)
    }

    fn enqueue_if_current(
        &self,
        route: &Route,
        expected_id: Option<i64>,
        revision: &str,
        body: &Value,
        observed_edit: Option<&str>,
        now: i64,
    ) -> Result<()> {
        let gap = self.transaction(now, |tx| {
            Self::enqueue_tx(tx, route, expected_id, revision, body, observed_edit, now)
        })?;
        log_gap(route, gap);
        Ok(())
    }

    fn enqueue_tx(
        tx: &Transaction<'_>,
        route: &Route,
        expected_id: Option<i64>,
        revision: &str,
        body: &Value,
        observed_edit: Option<&str>,
        now: i64,
    ) -> Result<Option<(&'static str, i64)>> {
        ensure!(
            body["guild_id"].as_str() == Some(&route.guild_id)
                && body["channel_id"].as_str() == Some(&route.channel_id),
            "envelope route mismatch"
        );
        let message = body["message_id"]
            .as_str()
            .filter(|id| valid_id(id))
            .context("invalid envelope message ID")?;
        let event = body["event"]
            .as_str()
            .filter(|e| matches!(*e, "create" | "posted" | "update" | "delete"))
            .context("invalid envelope event")?;
        let author = match &body["author_id"] {
            Value::Null => None,
            value => Some(
                value
                    .as_str()
                    .filter(|id| valid_id(id))
                    .context("invalid envelope author ID")?,
            ),
        };
        let session = route.session_id.to_string();
        let revision_hash = Sha256::digest(
            body["context_state"]
                .as_str()
                .unwrap_or(revision)
                .as_bytes(),
        );
        if let Some(id) = expected_id
            && current_pending_message(tx, route, id)?.as_deref() != Some(message)
        {
            return Ok(None);
        }
        if unseen_delete(tx, route, message)? {
            // A REST 404 silently stops an unsent item. The actual Gateway
            // deletion can still invalidate context the chat may already have.
            if event != "delete"
                || !tx.query_row(
                    "SELECT EXISTS (SELECT 1 FROM envelopes WHERE guild_id = ?1 AND channel_id = ?2
                     AND session_id = ?3 AND message_id = ?4 AND (
                        ((body_bearing OR event IN ('posted','receipt')) AND state IN ('in_flight','unknown','accepted'))
                        OR (event IN ('posted','receipt') AND state='pending')))",
                    params![route.guild_id, route.channel_id, session, message],
                    |r| r.get::<_, bool>(0),
                )?
            {
                return Ok(None);
            }
        }
        let creation = matches!(event, "create" | "posted");
        let parent_state = match body.get("context_state") {
            None => None,
            Some(v) if event == "update" && v == "filtered" => Some("filtered"),
            Some(v) if event == "update" && v == "unavailable" => Some("unavailable"),
            _ => anyhow::bail!("invalid context state"),
        };
        let body_bearing = creation || (event == "update" && parent_state.is_none());
        let edited_at = edit_timestamp(tx, observed_edit)?;
        ensure!(
            !body_bearing || observed_edit.is_none() || edited_at.is_some(),
            "invalid edit timestamp"
        );
        let clock = latest_edit(tx, route, message)?;
        // An unversioned fetch failure must still invalidate pending text.
        if (body_bearing || edited_at.is_some()) && edited_at < clock {
            return Ok(None);
        }
        // Discord can replay a create or an edit at the same timestamp. A
        // conflicting source is enough to withdraw its notes even if the
        // envelope itself cannot establish a new delivery order.
        let trigger_bot = trigger_message(body).then(|| body["author_is_bot"] == true);
        let note_source =
            body_bearing && trigger_bot == Some(false) && scratchpad::supported_reference(body);
        scratchpad::observe_source(
            tx,
            route,
            message,
            note_source.then_some(revision),
            author,
            edited_at.as_deref(),
            now,
        )?;
        let last = tx.query_row(
                "SELECT e.id, e.event, e.revision_hash, d.parent_state,
                    e.state='pending' AND e.session_id=?4 AND t.envelope_id IS NOT NULL
                    AND (t.is_bot IS NOT ?5 OR e.author_id IS NOT ?6)
                 FROM message_observations e LEFT JOIN envelope_details d ON d.id = e.id
                 LEFT JOIN reply_targets t ON t.envelope_id=e.id
                 WHERE e.guild_id = ?1 AND e.channel_id = ?2 AND e.message_id = ?3 ORDER BY e.id DESC LIMIT 1",
                params![route.guild_id, route.channel_id, message, session, trigger_bot, author],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, Vec<u8>>(2)?,
                    r.get::<_, Option<String>>(3)?, r.get::<_, bool>(4)?)),
            ).optional()?;
        // Author classification is outside the authored revision. A correction
        // can withdraw a pending trigger even when its text digest is unchanged.
        let demoted = event == "update" && last.as_ref().is_some_and(|row| row.4);
        if let Some((_, last_event, last_revision, last_visibility, _)) = &last
            && (creation
                || last_event == "delete"
                || (!demoted
                    && last_revision == &revision_hash[..]
                    && last_visibility.as_deref() == parent_state
                    && edited_at <= clock
                    && ((!body_bearing && last_event == event)
                        || (body_bearing && expected_id.is_some()))))
        {
            return Ok(None);
        }
        // A REST replacement is bound to the pending snapshot it checked.
        // It can confirm a return to an earlier untimed revision. An
        // unsolicited Gateway replay cannot establish that ordering.
        if body_bearing && !demoted && expected_id.is_none() && last.is_some() && edited_at == clock
        {
            let seen: bool = tx.query_row(
                    "SELECT EXISTS (SELECT 1 FROM envelopes seen WHERE
                        seen.guild_id = ?1 AND seen.channel_id = ?2 AND seen.message_id = ?3
                        AND seen.event IN ('create','posted','update','receipt') AND (seen.body_bearing OR seen.event IN ('posted','receipt'))
                        AND seen.revision_hash = ?4)",
                    params![route.guild_id, route.channel_id, message, &revision_hash[..]],
                    |r| r.get(0),
                )?;
            if seen {
                return Ok(None);
            }
        }
        // A previous destination cannot supply a replay to a remapped side chat.
        if expected_id.is_none()
            && last.is_some()
            && tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM envelopes WHERE guild_id = ?1 AND channel_id = ?2
                 AND message_id = ?3 AND revision_hash = ?4 AND (body_bearing = ?5 OR (?5 AND event IN ('posted','receipt')))
                 AND (event = ?6 OR ?5) AND session_id <> ?7)",
                params![
                    route.guild_id,
                    route.channel_id,
                    message,
                    &revision_hash[..],
                    body_bearing,
                    event,
                    session
                ],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Ok(None);
        }
        let (delivery_event, expires, retry_at, retry_delay) = if creation {
            (event, create_expiry(tx, body, now)?, now, 1)
        } else if let Some((expires, retry_at, retry_delay)) =
            pending_trigger_create(tx, route, body)?
        {
            ("create", expires, retry_at, retry_delay)
        } else {
            (event, now.saturating_add(LIFETIME), now, 1)
        };
        let mut outgoing = std::borrow::Cow::Borrowed(body);
        if delivery_event != event {
            outgoing.to_mut()["event"] = delivery_event.into();
        }
        if delivery_event == "update" && outgoing.get("is_agent_trigger").is_some() {
            outgoing
                .to_mut()
                .as_object_mut()
                .expect("validated envelope")
                .remove("is_agent_trigger");
        }
        if !body_bearing {
            // An invalidation carries identity and visibility only. In particular,
            // never persist withheld text, even if a caller supplies extra fields.
            outgoing
                .to_mut()
                .as_object_mut()
                .expect("validated envelope")
                .retain(|key, _| {
                    matches!(
                        key.as_str(),
                        "v" | "event"
                            | "guild_id"
                            | "channel_id"
                            | "message_id"
                            | "author_id"
                            | "is_owner_message"
                            | "context_state"
                    )
                });
        }
        let encoded = serde_json::to_string(&*outgoing)?;
        ensure!(encoded.len() <= 64 * 1024, "envelope exceeds size limit");
        let live = expires > now;
        // An invalidation after another observation has a new basis. A
        // strictly newer author edit can also restore an earlier projection.
        let basis = last.map_or(0, |(id, ..)| id);
        let inserted = tx.execute(
                "INSERT INTO envelopes
                    (guild_id, channel_id, session_id, message_id, event, revision_hash, author_id,
                     queued_at, expires_at, state, body, settled_at, retry_at, body_bearing, basis_id, retry_delay)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)
                 ON CONFLICT (guild_id, channel_id, message_id, event, revision_hash, basis_id) DO NOTHING",
                params![route.guild_id, route.channel_id, session, message, delivery_event, &revision_hash[..],
                    author, now, expires, if live { "pending" } else { "expired" },
                    live.then_some(encoded), (!live).then_some(now), retry_at, body_bearing, basis, retry_delay],
            )?;
        if inserted == 0 {
            return Ok(None);
        }
        let id = tx.last_insert_rowid();
        if edited_at.is_some() || parent_state.is_some() {
            tx.execute(
                "INSERT INTO envelope_details (id, edited_at, parent_state) VALUES (?1, ?2, ?3)",
                params![id, edited_at, parent_state],
            )?;
        }
        if delivery_event == "create"
            && let Some(is_bot) = trigger_bot
            && author.is_some()
        {
            if event == "create" && expected_id.is_none() {
                tx.execute(
                    "INSERT INTO reply_targets (envelope_id, created_at, is_bot) VALUES (?1, ?2, ?3)",
                    params![id, body["timestamp"].as_str(), is_bot],
                )?;
            } else {
                // A correction can inherit an existing admission only while the old
                // create is still unsent. A legacy queue row alone grants no authority.
                tx.execute("UPDATE reply_targets SET envelope_id = ?1 WHERE used = 0 AND is_bot=?7
                        AND envelope_id IN (SELECT id FROM envelopes WHERE guild_id = ?2 AND channel_id = ?3
                          AND session_id = ?4 AND message_id = ?5 AND author_id = ?6 AND state = 'pending'
                          AND event = 'create' AND id < ?1)",
                        params![id, route.guild_id, route.channel_id, session, message, author, is_bot])?;
            }
            if !note_source {
                tx.execute(
                    "UPDATE reply_targets SET note_revoked_id=envelope_id WHERE envelope_id=?1",
                    [id],
                )?;
            }
        }
        if !creation {
            outbound::apply_change(tx, route, body, edited_at.as_deref(), now)?;
            // Pending text becomes undeliverable in the same commit as its
            // replacement. An in-flight send still owns its acknowledgement,
            // but a later confirmed-unsent outcome must not revive its text.
            tx.execute(
                    "UPDATE envelopes SET
                        superseded_by = ?4,
                        state = CASE WHEN state = 'pending' THEN 'superseded' ELSE state END,
                        body = CASE WHEN state = 'pending' THEN NULL ELSE body END,
                        settled_at = CASE WHEN state = 'pending' THEN ?5 ELSE settled_at END
                     WHERE guild_id = ?1 AND channel_id = ?2 AND message_id = ?3 AND id < ?4
                        AND body IS NOT NULL AND (body_bearing OR (id = ?6 AND event <> 'posted')) AND superseded_by IS NULL",
                    params![route.guild_id, route.channel_id, message, id, now, expected_id],
                )?;
        }
        if !live {
            return Ok(Some(("expired", id)));
        }
        bound_backlog(tx, route, now)
    }

    pub fn peek(&self, route: &Route, now: i64) -> Result<Option<Item>> {
        self.transaction(now, |tx| {
            reactions::queue_due(tx, route, now)?;
            let Some(id) = ready_head(tx, route, now)? else {
                return Ok(None);
            };
            let (body, revision_hash, body_bearing, image_refused): (String, [u8; 32], bool, bool) = tx.query_row(
                "SELECT body, revision_hash, body_bearing, EXISTS (SELECT 1 FROM refused_images WHERE id=?1)
                 FROM envelopes WHERE id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )?;
            Ok(Some(Item {
                id,
                body: serde_json::from_str(&body)?,
                revision_hash,
                body_bearing,
                image_refused,
            }))
        })
    }

    #[cfg(test)]
    pub fn claim(&self, route: &Route, id: i64, now: i64) -> Result<bool> {
        self.claim_version(route, id, None, now)
    }

    /// The author revision remains useful for replay detection after content is
    /// withdrawn. The body-bearing flag changes in the same commit as redaction.
    pub fn claim_item(&self, route: &Route, item: &Item, now: i64) -> Result<bool> {
        self.claim_version(route, item.id, Some(item), now)
    }

    fn claim_version(&self, route: &Route, id: i64, item: Option<&Item>, now: i64) -> Result<bool> {
        self.transaction(now, |tx| {
            if ready_head(tx, route, now)? != Some(id) {
                return Ok(false);
            }
            let claimed = tx.execute(
                "UPDATE envelopes SET state='in_flight' WHERE id=?1
                 AND (?2 IS NULL OR (revision_hash=?2 AND body_bearing=?3
                     AND ?4=EXISTS (SELECT 1 FROM refused_images WHERE id=?1)))",
                params![
                    id,
                    item.map(|i| &i.revision_hash[..]),
                    item.map(|i| i.body_bearing),
                    item.map(|i| i.image_refused)
                ],
            )?;
            Ok(claimed == 1)
        })
    }

    pub fn settle(&self, id: i64, outcome: Delivery, now: i64) -> Result<()> {
        self.finish(id, outcome, None, now)
    }

    pub fn accept(&self, id: i64, muse_message_id: &str, now: i64) -> Result<()> {
        ensure!(!muse_message_id.is_empty(), "missing Muse message ID");
        self.finish(id, Delivery::Accepted, Some(muse_message_id), now)
    }

    fn finish(&self, id: i64, outcome: Delivery, receipt: Option<&str>, now: i64) -> Result<()> {
        let state = self.transaction(now, |tx| {
            let (current, expires, superseded, delay): (String, i64, bool, i64) = tx.query_row(
                "SELECT state, expires_at, superseded_by IS NOT NULL, retry_delay FROM envelopes WHERE id = ?1", [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            ).optional()?.context("unknown journal envelope")?;
            if let Some(receipt) = receipt {
                let changed = tx.execute(
                    "INSERT INTO envelope_details (id, muse_message_id) VALUES (?1, ?2)
                     ON CONFLICT (id) DO UPDATE SET muse_message_id = excluded.muse_message_id
                     WHERE muse_message_id IS NULL OR muse_message_id = excluded.muse_message_id",
                    params![id, receipt],
                )?;
                ensure!(changed == 1, "conflicting Muse acknowledgement");
            }
            let state = match outcome {
                Delivery::Accepted => "accepted",
                Delivery::Unknown => "unknown",
                Delivery::Discard => "discarded",
                Delivery::Retry | Delivery::RetryImage | Delivery::RetryAsText if superseded => "superseded",
                Delivery::Retry | Delivery::RetryImage | Delivery::RetryAsText if now >= expires => "expired",
                Delivery::Retry | Delivery::RetryImage | Delivery::RetryAsText => "pending",
            };
            // A pre-send discard can race queue expiry or overflow during preflight.
            if outcome == Delivery::Discard && matches!(current.as_str(), "expired" | "overflow" | "superseded") {
                return Ok(None);
            }
            if state != "pending" && current == state {
                return Ok(None);
            }
            ensure!(
                current == "in_flight" || (outcome == Delivery::Discard && current == "pending"),
                "invalid journal delivery transition"
            );
            // The persisted backoff gives an unsent image two retries, after
            // one and two seconds. Leave time for a current text-only delivery.
            let retry_as_text = outcome == Delivery::RetryAsText
                || (outcome == Delivery::RetryImage && (delay > 2 || now.saturating_add(delay) >= expires));
            if state == "pending" && retry_as_text {
                tx.execute("INSERT OR IGNORE INTO refused_images (id) VALUES (?1)", [id])?;
                tx.execute("UPDATE envelopes SET state='pending',retry_at=?2 WHERE id=?1", params![id, now])?;
            } else if state == "pending" {
                tx.execute(
                    "UPDATE envelopes SET state = 'pending', retry_at = ?2 + retry_delay,
                         retry_delay = min(60, 2 * retry_delay) WHERE id = ?1",
                    params![id, now],
                )?;
            } else {
                tx.execute(
                    "UPDATE envelopes SET state = ?2, settled_at = ?3, body = NULL WHERE id = ?1",
                    params![id, state, now],
                )?;
            }
            Ok(Some(state))
        })?;
        if let Some(state @ ("unknown" | "expired" | "discarded")) = state {
            eprintln!("Discord journal settled envelope {id} as {state}.");
        }
        Ok(())
    }

    pub fn author(&self, route: &Route, message_id: &str) -> Result<Option<String>> {
        self.lookup_author(route, message_id, false)
    }

    pub fn parent_state(&self, route: &Route, message_id: &str) -> Result<Option<String>> {
        let db = self.db()?;
        if unseen_delete(&db, route, message_id)? {
            return Ok(Some("deleted".into()));
        }
        Ok(db
            .query_row(
                "SELECT CASE WHEN e.event = 'delete' THEN 'deleted' ELSE d.parent_state END
             FROM message_observations e LEFT JOIN envelope_details d ON d.id = e.id
             WHERE e.guild_id = ?1 AND e.channel_id = ?2 AND e.session_id = ?3 AND e.message_id = ?4
             ORDER BY e.id DESC LIMIT 1",
                params![
                    route.guild_id,
                    route.channel_id,
                    route.session_id.to_string(),
                    message_id
                ],
                |r| r.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten())
    }

    pub fn note_unseen_delete(&self, route: &Route, message_id: &str, now: i64) -> Result<()> {
        ensure!(valid_id(message_id), "invalid deleted message ID");
        self.transaction(now, |tx| record_deletion(tx, route, message_id, now))
    }

    pub fn withhold_source(
        &self,
        route: &Route,
        id: i64,
        state: &str,
        observed_edit: Option<&str>,
        now: i64,
    ) -> Result<()> {
        ensure!(
            matches!(state, "deleted" | "filtered" | "unavailable"),
            "invalid source visibility"
        );
        self.transaction(now, |tx| {
            let Some(message) = current_pending_message(tx, route, id)? else {
                return Ok(());
            };
            let edited_at = edit_timestamp(tx, observed_edit)?;
            if edited_at.is_some() && edited_at < latest_edit(tx, route, &message)? {
                return Ok(());
            }
            if state == "deleted" {
                record_deletion(tx, route, &message, now)?;
            } else {
                scratchpad::observe_source(
                    tx,
                    route,
                    &message,
                    None,
                    None,
                    edited_at.as_deref(),
                    now,
                )?;
                outbound::withhold_post(tx, route, &message, state, edited_at.as_deref(), now)?;
                tx.execute(
                    "INSERT INTO envelope_details (id, parent_state, edited_at) VALUES (?1, ?2, ?3)
                    ON CONFLICT (id) DO UPDATE SET parent_state = excluded.parent_state,
                        edited_at = coalesce(excluded.edited_at, envelope_details.edited_at)",
                    params![id, state, edited_at],
                )?;
            }
            tx.execute(
                "UPDATE envelopes SET state='discarded',body=NULL,settled_at=?2 WHERE id=?1
                 AND (event <> 'posted' OR body_bearing)",
                params![id, now],
            )?;
            Ok(())
        })
    }

    pub(crate) fn admitted_author(
        &self,
        route: &Route,
        message_id: &str,
    ) -> Result<Option<String>> {
        self.lookup_author(route, message_id, true)
    }

    fn lookup_author(
        &self,
        route: &Route,
        message_id: &str,
        admitted_only: bool,
    ) -> Result<Option<String>> {
        Ok(self
            .db()?
            .query_row(
                "SELECT author_id FROM envelopes WHERE guild_id = ?1 AND channel_id = ?2
                AND session_id = ?3 AND message_id = ?4 AND author_id IS NOT NULL
                AND (NOT ?5 OR body_bearing OR event IN ('posted','receipt')) ORDER BY id LIMIT 1",
                params![
                    route.guild_id,
                    route.channel_id,
                    route.session_id.to_string(),
                    message_id,
                    admitted_only
                ],
                |r| r.get(0),
            )
            .optional()?)
    }
}

// Keep recent context on overflow, preserving the in-flight head.
fn bound_backlog(
    tx: &Transaction<'_>,
    route: &Route,
    now: i64,
) -> Result<Option<(&'static str, i64)>> {
    let oldest: Option<i64> = tx
        .query_row(
            "SELECT coalesce(min(CASE WHEN state='pending' AND event='reactions' THEN id END),
                             min(CASE WHEN state='pending' THEN id END)) FROM envelopes
         WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3 AND body IS NOT NULL
         HAVING count(*) > ?4",
            params![
                route.guild_id,
                route.channel_id,
                route.session_id.to_string(),
                BACKLOG
            ],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(id) = oldest {
        tx.execute(
            "UPDATE envelopes SET state='overflow',body=NULL,settled_at=?2 WHERE id=?1",
            params![id, now],
        )?;
    }
    Ok(oldest.map(|id| ("overflow", id)))
}

fn log_gap(route: &Route, gap: Option<(&str, i64)>) {
    if let Some((reason, id)) = gap {
        eprintln!(
            "Discord journal gap {reason} at envelope {id} in channel {}.",
            route.channel_id
        );
    }
}

// The REST call used a snapshot returned by peek. A Gateway edit, an
// invalidation, or another delivery can commit before the REST call returns.
fn current_pending_message(tx: &Transaction<'_>, route: &Route, id: i64) -> Result<Option<String>> {
    Ok(tx.query_row(
        "SELECT e.message_id FROM message_observations e WHERE e.id = ?1 AND e.guild_id = ?2
         AND e.channel_id = ?3 AND e.session_id = ?4 AND e.state = 'pending' AND (e.event <> 'posted' OR e.body_bearing)
         AND NOT EXISTS (SELECT 1 FROM message_observations n WHERE n.guild_id = e.guild_id
             AND n.channel_id = e.channel_id AND n.session_id = e.session_id AND n.message_id = e.message_id AND n.id > e.id)",
        params![id, route.guild_id, route.channel_id, route.session_id.to_string()], |r| r.get(0)
    ).optional()?)
}

fn latest_edit(tx: &Transaction<'_>, route: &Route, message: &str) -> Result<Option<String>> {
    Ok(tx.query_row(
        "SELECT max(edited_at) FROM (
            SELECT d.edited_at FROM envelopes e JOIN envelope_details d ON d.id = e.id
            WHERE e.guild_id=?1 AND e.channel_id=?2 AND e.message_id=?3 AND e.session_id=?4
            UNION ALL
            SELECT edited_at FROM outbound_entries
            WHERE guild_id=?1 AND channel_id=?2 AND message_id=?3 AND session_id=?4
         )",
        params![
            route.guild_id,
            route.channel_id,
            message,
            route.session_id.to_string()
        ],
        |r| r.get(0),
    )?)
}

fn record_deletion(tx: &Transaction<'_>, route: &Route, message: &str, now: i64) -> Result<()> {
    scratchpad::observe_source(tx, route, message, None, None, None, now)?;
    outbound::withhold_post(tx, route, message, "deleted", None, now)?;
    tx.execute(
        "INSERT INTO unseen_deletes (guild_id, channel_id, session_id, message_id, observed_at)
         VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT DO NOTHING",
        params![
            route.guild_id,
            route.channel_id,
            route.session_id.to_string(),
            message,
            now
        ],
    )?;
    Ok(())
}

fn unseen_delete(db: &Connection, route: &Route, message: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS (SELECT 1 FROM unseen_deletes WHERE guild_id = ?1 AND channel_id = ?2
        AND session_id = ?3 AND message_id = ?4)",
        params![
            route.guild_id,
            route.channel_id,
            route.session_id.to_string(),
            message
        ],
        |r| r.get(0),
    )?)
}

// SQLite rounds submilliseconds. Normalize whole seconds to UTC, then append
// the nine fractional digits for exact comparisons across offsets.
fn edit_timestamp(tx: &Transaction<'_>, observed: Option<&str>) -> Result<Option<String>> {
    let Some(raw) = observed else {
        return Ok(None);
    };
    // Discord patches can be incomplete. Only a valid offset datetime is
    // evidence of revision order. Never persist an unvalidated peer string.
    let Ok(mut time) = raw.parse::<toml::value::Datetime>() else {
        return Ok(None);
    };
    let Some(clock) = time.time.as_mut() else {
        return Ok(None);
    };
    if time.date.is_none() || time.offset.is_none() {
        return Ok(None);
    }
    let nanos = std::mem::take(&mut clock.nanosecond);
    let utc: Option<String> = tx.query_row(
        "SELECT strftime('%Y-%m-%dT%H:%M:%S', ?1)",
        [time.to_string()],
        |r| r.get(0),
    )?;
    Ok(utc.map(|utc| format!("{utc}.{nanos:09}")))
}

fn create_expiry(tx: &Transaction<'_>, body: &Value, now: i64) -> Result<i64> {
    let timestamp = body["timestamp"]
        .as_str()
        .context("missing creation time")?;
    // SQLite versions can round submilliseconds into the next second.
    // Apply the offset but discard the fraction for this wall-second API.
    let whole;
    let timestamp = if let Some((seconds, tail)) = timestamp.split_once('.') {
        whole = format!(
            "{seconds}{}",
            tail.trim_start_matches(|c: char| c.is_ascii_digit())
        );
        &whole
    } else {
        timestamp
    };
    let created: Option<i64> = tx.query_row(
        "SELECT CAST(strftime('%s', ?1) AS INTEGER)",
        [timestamp],
        |r| r.get(0),
    )?;
    Ok(now
        .min(created.context("invalid creation time")?)
        .saturating_add(LIFETIME))
}

fn trigger_message(body: &Value) -> bool {
    body["v"] == 1
        && (body["author_is_bot"] == false
            || (body["author_is_bot"] == true && body["is_agent_trigger"] == true))
        && matches!(body["type"].as_u64(), Some(0 | 19))
        && body["is_direct_address"].is_boolean()
        && body["is_owner_message"].is_boolean()
        && body["text"].is_string()
        && body.get("context_state").is_none()
}

// Preserve the first delivery even when an outbound attempt already used
// the citation. Only an unused admission may move to the new revision.
fn pending_trigger_create(
    tx: &Transaction<'_>,
    route: &Route,
    update: &Value,
) -> Result<Option<(i64, i64, i64)>> {
    if update["event"] != "update" || !trigger_message(update) {
        return Ok(None);
    }
    let prior: Option<(String, i64, i64, i64)> = tx
        .query_row(
            "SELECT body, expires_at, retry_at, retry_delay FROM envelopes
         WHERE guild_id = ?1 AND channel_id = ?2 AND message_id = ?3 AND event = 'create'
           AND session_id = ?4 AND author_id = ?5 AND state = 'pending'",
            params![
                route.guild_id,
                route.channel_id,
                update["message_id"].as_str(),
                route.session_id.to_string(),
                update["author_id"].as_str()
            ],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    let Some((body, expires, retry_at, retry_delay)) = prior else {
        return Ok(None);
    };
    let original: Value = serde_json::from_str(&body)?;
    Ok(
        (trigger_message(&original) && original["author_is_bot"] == update["author_is_bot"])
            .then_some((expires, retry_at, retry_delay)),
    )
}

// Test eligibility after selecting the oldest live row so a delayed retry or
// an in-flight send blocks every later envelope on exactly this route.
fn ready_head(tx: &Transaction<'_>, route: &Route, now: i64) -> Result<Option<i64>> {
    Ok(tx
        .query_row(
            "SELECT id FROM (
             SELECT id, state, retry_at FROM envelopes WHERE guild_id = ?1 AND channel_id = ?2
                AND session_id = ?3 AND body IS NOT NULL ORDER BY id LIMIT 1
         ) WHERE state = 'pending' AND retry_at <= ?4",
            params![
                route.guild_id,
                route.channel_id,
                route.session_id.to_string(),
                now
            ],
            |r| r.get(0),
        )
        .optional()?)
}

#[cfg(test)]
mod tests;
