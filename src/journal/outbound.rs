//! Durable reply admission, send reservations, and verified own-post receipts.
use super::*;
use serde_json::json;
use uuid::Uuid;

// Only a live enqueue may insert a reply_targets row.
// Previously settled envelopes lack enough information to establish admission.
pub(super) fn initialize(db: &Connection) -> Result<()> {
    let tx = db.unchecked_transaction()?;
    let version: i64 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
    ensure!(version <= 8, "unknown Discord journal schema");
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS reply_targets (
            envelope_id INTEGER PRIMARY KEY REFERENCES envelopes(id) ON DELETE CASCADE,
            created_at TEXT NOT NULL,
            used INTEGER NOT NULL DEFAULT 0
         );
         CREATE TABLE IF NOT EXISTS outbound_entries (
            position INTEGER PRIMARY KEY AUTOINCREMENT,
            guild_id TEXT NOT NULL,
            channel_id TEXT NOT NULL,
            session_id TEXT NOT NULL,
            parent TEXT,
            send_id TEXT UNIQUE,
            digest BLOB,
            post_started INTEGER NOT NULL DEFAULT 0,
            message_id TEXT,
            author_id TEXT,
            changed INTEGER NOT NULL DEFAULT 0,
            edited_at TEXT,
            receipt_position INTEGER UNIQUE REFERENCES outbound_entries(position) ON DELETE CASCADE,
            state TEXT NOT NULL,
            result TEXT NOT NULL,
            settled_at INTEGER,
            CHECK ((send_id IS NULL) = (message_id IS NOT NULL)),
            CHECK ((send_id IS NULL) = (author_id IS NOT NULL)),
            CHECK ((send_id IS NULL) = (digest IS NULL)),
            CHECK (state IN ('pending','posted','refused','unknown','deleted')),
            CHECK ((settled_at IS NULL) = (state IN ('pending','unknown')))
         );
         CREATE UNIQUE INDEX IF NOT EXISTS outbound_message
            ON outbound_entries(guild_id, channel_id, message_id) WHERE message_id IS NOT NULL;
         CREATE INDEX IF NOT EXISTS outbound_parent
            ON outbound_entries(guild_id, channel_id, session_id, parent, position);
         CREATE INDEX IF NOT EXISTS outbound_settled
            ON outbound_entries(settled_at) WHERE settled_at IS NOT NULL;
         UPDATE outbound_entries SET
            state = CASE post_started WHEN 1 THEN 'unknown' ELSE 'refused' END,
            result = CASE post_started WHEN 1 THEN '{\"state\":\"unknown\"}'
                ELSE '{\"state\":\"refused\",\"reason\":\"interrupted_before_post\"}' END,
            settled_at = CASE post_started WHEN 0 THEN CAST(strftime('%s','now') AS INTEGER) END
          WHERE state = 'pending';",
    )?;
    if version == 0 {
        migrate_posts(&tx)?;
    }
    if version < 2 {
        tx.execute_batch(
            "ALTER TABLE outbound_entries ADD COLUMN attachment_sha256 BLOB
             CHECK (attachment_sha256 IS NULL OR length(attachment_sha256)=32);",
        )?;
    }
    // Citations and the visible Discord parent are stored independently.
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS outbound_context (
            position INTEGER NOT NULL REFERENCES outbound_entries(position) ON DELETE CASCADE,
            message_id TEXT NOT NULL,
            PRIMARY KEY (position, message_id)
         ) WITHOUT ROWID;
         CREATE INDEX IF NOT EXISTS outbound_context_message
            ON outbound_context(message_id, position);",
    )?;
    if version < 5 {
        // Every earlier ordinary attempt cited exactly its reply parent.
        tx.execute(
            "INSERT OR IGNORE INTO outbound_context (position, message_id)
             SELECT position, parent FROM outbound_entries
             WHERE send_id IS NOT NULL AND parent IS NOT NULL",
            [],
        )?;
    }
    // Earlier image attempts kept only their digest. Never infer the rest.
    if !tx.column_exists(None, "outbound_entries", "attachment_meta")? {
        tx.execute_batch("ALTER TABLE outbound_entries ADD COLUMN attachment_meta TEXT;")?;
    }
    if !tx.column_exists(None, "reply_targets", "is_bot")? {
        tx.execute_batch(
            "ALTER TABLE reply_targets ADD COLUMN is_bot INTEGER NOT NULL DEFAULT 0;",
        )?;
    }
    if !tx.column_exists(None, "outbound_entries", "legacy_standalone_echo")? {
        // Before schema 7 every parentless, uncited attempt was proactive.
        // Preserve its receipt audience, including when the grant aged out.
        tx.execute_batch(
            "ALTER TABLE outbound_entries ADD COLUMN legacy_standalone_echo INTEGER;
             UPDATE outbound_entries SET legacy_standalone_echo=0
             WHERE send_id IS NOT NULL AND parent IS NULL AND NOT EXISTS (
                 SELECT 1 FROM outbound_context c WHERE c.position=outbound_entries.position);",
        )?;
        if tx.table_exists(None, "proactive_offers")? {
            tx.execute_batch(
                "UPDATE outbound_entries SET legacy_standalone_echo=1
                 WHERE legacy_standalone_echo=0 AND send_id IN (
                     SELECT id FROM proactive_offers WHERE state='spent');",
            )?;
        }
    }
    if !tx.column_exists(None, "outbound_entries", "dispatch_at_us")? {
        tx.execute_batch("ALTER TABLE outbound_entries ADD COLUMN dispatch_at_us INTEGER;")?;
    }
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS dispatch_expiry ON outbound_entries(dispatch_at_us)
             WHERE dispatch_at_us IS NOT NULL;
         CREATE INDEX IF NOT EXISTS channel_dispatch ON outbound_entries(guild_id,channel_id,dispatch_at_us)
             WHERE dispatch_at_us IS NOT NULL;"
    )?;
    // A crash can lose the exact instant that HTTP dispatch began. Hold
    // these uncertain slots for one full window from this recovery only.
    tx.execute(
        "UPDATE outbound_entries SET dispatch_at_us=?1 WHERE dispatch_at_us=?2",
        params![crate::now_micros(), IN_FLIGHT],
    )?;
    scratchpad::initialize(&tx)?;
    if version < 7 {
        tx.execute_batch(
            "DROP TABLE IF EXISTS proactive_schedules;
             DROP TABLE IF EXISTS proactive_activity;
             DROP TABLE IF EXISTS proactive_channel_charges;
             DROP TABLE IF EXISTS proactive_offers;",
        )?;
    }
    if version < 8 {
        reactions::initialize(&tx)?;
        tx.pragma_update(None, "user_version", 8)?;
    }
    tx.commit()?;
    Ok(())
}

// A legacy posted envelope establishes ownership in its original chat. Its
// text and parent are recoverable only while a projected body still exists.
fn migrate_posts(tx: &Transaction<'_>) -> Result<()> {
    let mut query = tx.prepare(
        "SELECT e.guild_id,e.channel_id,e.session_id,e.message_id,e.author_id,e.body,n.body,n.queued_at
         FROM envelopes e JOIN message_observations n ON n.id=(SELECT max(id) FROM message_observations
             WHERE guild_id=e.guild_id AND channel_id=e.channel_id AND message_id=e.message_id)
         WHERE e.event='posted' AND e.author_id IS NOT NULL AND n.session_id=e.session_id",
    )?;
    let mut rows = query.query([])?;
    while let Some(row) = rows.next()? {
        let route = Route {
            guild_id: row.get(0)?,
            channel_id: row.get(1)?,
            session_id: Uuid::try_parse(row.get_ref(2)?.as_str()?)?,
            intake_mode: Default::default(),
        };
        let message: String = row.get(3)?;
        let author: String = row.get(4)?;
        let raw = row.get::<_, Option<String>>(5)?.or(row.get(6)?);
        let original = match raw {
            Some(raw) => serde_json::from_str(&raw)?,
            None => json!({"context_state":"unavailable"}),
        };
        let Some((mut result, changed)) =
            observed_projection(tx, &route, &route, &message, &author, &original)?
        else {
            continue;
        };
        let parent = original["reply_to"].as_str();
        if original.get("reply_to").is_none() {
            result
                .as_object_mut()
                .expect("post result")
                .remove("reply_to");
        }
        tx.execute(
            "INSERT INTO outbound_entries (guild_id,channel_id,session_id,parent,message_id,author_id,state,result,settled_at,edited_at,changed)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
            params![route.guild_id,route.channel_id,route.session_id.to_string(),parent,message,author,
                result["state"].as_str(),result.to_string(),row.get::<_,i64>(7)?,latest_edit(tx,&route,&message)?,changed],
        )?;
    }
    Ok(())
}

/// One outgoing file, recorded with its digest at dispatch.
#[derive(Debug)]
pub struct StagedUpload {
    pub sha256: [u8; 32],
    pub file: ExpectedFile,
}

/// Metadata recorded at dispatch. A zero width and height together mean
/// dimensions were not measured for this file.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExpectedFile {
    pub filename: String,
    pub content_type: String,
    pub size: u64,
    pub width: u32,
    pub height: u32,
}

impl ExpectedFile {
    /// The proof REST and Gateway share that one raw Discord attachment is
    /// this upload. Discord can omit the MIME type and dimensions.
    pub fn proven_by(&self, file: &Value) -> bool {
        let legacy_image = matches!(self.content_type.as_str(), "image/png" | "image/jpeg");
        let unmeasured = (self.width, self.height) == (0, 0);
        let dimension_matches = |reported: &Value, expected: u32| match reported {
            Value::Null => true,
            _ if unmeasured => reported.as_u64().is_some_and(|n| n > 0),
            _ => *reported == expected,
        };
        file["id"].as_str().is_some_and(valid_id)
            && file["filename"] == *self.filename
            && file["size"].as_u64() == Some(self.size)
            && dimension_matches(&file["width"], self.width)
            && dimension_matches(&file["height"], self.height)
            && match &file["content_type"] {
                Value::Null => true,
                Value::String(mime) if legacy_image => mime == &self.content_type,
                Value::String(mime) => self.matches_media_type(mime),
                _ => false,
            }
    }

    fn matches_media_type(&self, reported: &str) -> bool {
        fn essence(mime: &str) -> &str {
            mime.split_once(';')
                .map_or(mime, |(base, _)| base)
                .trim_matches([' ', '\t'])
        }
        let reported = essence(reported);
        let expected = essence(&self.content_type);
        if reported.eq_ignore_ascii_case(expected) {
            return true;
        }
        // Allow specific container aliases and plain-text detection for
        // files sent with text or JSON labels. Never infer a match from a type prefix.
        let aliases: &[&str] = match expected {
            "audio/wav" => &["audio/x-wav", "audio/wave", "audio/vnd.wave"],
            "audio/mpeg" => &["audio/mp3"],
            "audio/ogg" => &["application/ogg", "video/ogg"],
            "video/mp4" => &["audio/mp4", "application/mp4", "video/x-m4v"],
            "audio/mp4" => &["audio/x-m4a", "application/mp4", "video/mp4"],
            "audio/flac" => &["audio/x-flac"],
            "video/x-matroska" => &["video/matroska"],
            "video/webm" => &["audio/webm"],
            "text/markdown" | "text/csv" | "application/json" => &["text/plain"],
            "application/zip" => &["application/x-zip-compressed"],
            _ => &[],
        };
        if aliases
            .iter()
            .any(|alias| reported.eq_ignore_ascii_case(alias))
        {
            return true;
        }
        // Only an untyped upload can acquire a more specific type at Discord.
        self.filename == "attachment.bin"
            && expected.eq_ignore_ascii_case("application/octet-stream")
            && reported.split_once('/').is_some_and(|(kind, subtype)| {
                valid_media_type_name(kind) && valid_media_type_name(subtype)
            })
    }
}

// RFC 6838 restricted-name, for concrete media types (no wildcards).
fn valid_media_type_name(name: &str) -> bool {
    name.len() <= 127
        && name.starts_with(|c: char| c.is_ascii_alphanumeric())
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"!#$&-^_.+".contains(&c))
}

// A missing list means no uploads. Anything else, including null, is malformed.
fn file_list(files: Option<&Value>) -> Option<&[Value]> {
    match files {
        None => Some(&[]),
        Some(Value::Array(files)) => Some(files),
        Some(_) => None,
    }
}

// A version 5 image attempt kept only its digest. That release always uploaded
// image.png or image.jpg, so a contradictory name or supplied MIME type fails.
fn legacy_upload(file: &Value) -> bool {
    let mime = match file["filename"].as_str() {
        Some("image.png") => "image/png",
        Some("image.jpg") => "image/jpeg",
        _ => return false,
    };
    file["id"].as_str().is_some_and(valid_id)
        && (file["content_type"].is_null() || file["content_type"] == mime)
}

const POST_WINDOW: i64 = 60;
const MICROS_PER_SECOND: i64 = 1_000_000;
// A reserved slot must survive a slow COMMIT and any pending HTTP response.
// Settlement replaces this marker with the actual request start time.
const IN_FLIGHT: i64 = i64::MAX;

fn micros(seconds: i64) -> i64 {
    seconds.saturating_mul(MICROS_PER_SECOND)
}

pub(super) fn prune(tx: &Transaction<'_>, now: i64) -> Result<()> {
    tx.execute(
        "DELETE FROM outbound_entries WHERE settled_at <= ?1",
        [now.saturating_sub(RETENTION)],
    )?;
    tx.execute(
        "UPDATE outbound_entries SET dispatch_at_us=NULL WHERE dispatch_at_us<=?1",
        [micros(now.saturating_sub(POST_WINDOW))],
    )?;
    Ok(())
}

pub(super) struct Target {
    pub(super) id: i64,
    expires_at: i64,
    revision: [u8; 32],
    pub(super) state: &'static str,
}

pub(super) fn target(
    tx: &Connection,
    route: &Route,
    message: &str,
    now: i64,
) -> Result<Option<Target>> {
    // The admission points at one exact create on one Muse destination. Any
    // later accepted observation of this Discord ID can invalidate that create.
    let row = tx
        .query_row(
            "SELECT e.id, e.revision_hash, e.expires_at,
            CASE WHEN ?6 AND e.state <> 'accepted' THEN 'unavailable'
                 WHEN n.session_id <> e.session_id THEN 'stale'
                 WHEN n.event = 'delete' OR EXISTS (SELECT 1 FROM unseen_deletes u
                    WHERE u.guild_id=e.guild_id AND u.channel_id=e.channel_id
                    AND u.session_id=e.session_id AND u.message_id=e.message_id) THEN 'deleted'
                 WHEN d.parent_state IS NOT NULL THEN d.parent_state
                 WHEN e.expires_at <= ?5 OR e.state IN ('expired','overflow') THEN 'expired'
                 WHEN e.id <> n.id OR e.state = 'superseded' THEN 'stale'
                 WHEN e.state = 'discarded' THEN 'unavailable'
                 ELSE 'active' END
         FROM envelopes e JOIN reply_targets t ON t.envelope_id=e.id
         JOIN message_observations n ON n.id=(SELECT max(id) FROM message_observations
            WHERE guild_id=e.guild_id AND channel_id=e.channel_id AND message_id=e.message_id)
         LEFT JOIN envelope_details d ON d.id=n.id
         WHERE e.guild_id=?1 AND e.channel_id=?2 AND e.session_id=?3 AND e.message_id=?4",
            params![
                route.guild_id,
                route.channel_id,
                route.session_id.to_string(),
                message,
                now,
                route.mentions_only()
            ],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get::<_, String>(3)?)),
        )
        .optional()?;
    Ok(row.map(|(id, revision, expires_at, state)| Target {
        id,
        expires_at,
        revision,
        state: match state.as_str() {
            "active" => "active",
            "stale" => "stale",
            "deleted" => "deleted",
            "filtered" => "filtered",
            "expired" => "expired",
            _ => "unavailable",
        },
    }))
}

impl Target {
    pub(super) fn matches(&self, revision: &str) -> bool {
        self.state == "active" && self.revision == Sha256::digest(revision.as_bytes())[..]
    }
}

pub(super) fn checked_id(send_id: &str) -> Result<()> {
    ensure!(
        Uuid::try_parse(send_id).is_ok_and(|v| v.to_string() == send_id),
        "invalid journal send ID"
    );
    Ok(())
}

#[derive(Debug)]
struct Post {
    position: i64,
    parent: Option<String>,
    author: String,
    result: Value,
    changed: bool,
}

fn post(db: &Connection, route: &Route, message: &str) -> Result<Option<Post>> {
    let row = db
        .query_row(
            "SELECT position, parent, author_id, result, changed FROM outbound_entries
         WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3 AND message_id=?4",
            params![
                route.guild_id,
                route.channel_id,
                route.session_id.to_string(),
                message
            ],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get::<_, String>(3)?,
                    r.get(4)?,
                ))
            },
        )
        .optional()?;
    row.map(|(position, parent, author, raw, changed)| {
        Ok(Post {
            position,
            parent,
            author,
            result: serde_json::from_str(&raw)?,
            changed,
        })
    })
    .transpose()
}

// A confirmed creation still answers the original send after its contents
// change or the post disappears. Never replay obsolete text.
fn send_receipt(mut result: Value) -> Value {
    if result["state"] == "deleted" {
        result["state"] = "posted".into();
        result["context_state"] = "deleted".into();
    }
    result
}

fn send_result(tx: &Transaction<'_>, route: &Route, send_id: &str) -> Result<Value> {
    let raw: String = tx.query_row(
        "SELECT coalesce(p.result,a.result) FROM outbound_entries a
         LEFT JOIN outbound_entries p ON p.position=a.receipt_position
         WHERE a.guild_id=?1 AND a.channel_id=?2 AND a.session_id=?3 AND a.send_id=?4",
        params![
            route.guild_id,
            route.channel_id,
            route.session_id.to_string(),
            send_id
        ],
        |r| r.get(0),
    )?;
    Ok(send_receipt(serde_json::from_str(&raw)?))
}

pub(crate) const MAX_CONTEXT: usize = 50;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum PostDispatch {
    Ready(Option<i64>),
    Changed,
    RateLimited,
}

// Callers normalize by numeric Discord ID. Valid IDs have no leading zeros,
// so strictly increasing numbers also make the list a set.
fn check_context(context: &[&str]) -> Result<()> {
    ensure!(context.len() <= MAX_CONTEXT, "invalid send context size");
    let mut previous = 0;
    for id in context {
        ensure!(valid_id(id), "invalid send context ID");
        let value: u64 = id.parse()?;
        ensure!(value > previous, "unnormalized send context");
        previous = value;
    }
    Ok(())
}

// Numeric order, because valid IDs have no leading zeros.
fn reserved_context(db: &Connection, position: i64) -> Result<Vec<String>> {
    let mut q = db.prepare(
        "SELECT message_id FROM outbound_context WHERE position=?1
         ORDER BY length(message_id), message_id",
    )?;
    Ok(q.query_map([position], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

// All attempts share one UUID namespace.
fn prior_send(
    tx: &Transaction<'_>,
    route: &Route,
    parent: Option<&str>,
    send_id: &str,
    digest: &[u8],
    context: &[&str],
) -> Result<Option<Value>> {
    let same = tx
        .query_row(
            "SELECT position, guild_id=?1 AND channel_id=?2 AND session_id=?3 AND parent IS ?4 AND digest=?6
         FROM outbound_entries WHERE send_id=?5",
            params![
                route.guild_id,
                route.channel_id,
                route.session_id.to_string(),
                parent,
                send_id,
                digest
            ],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, bool>(1)?)),
        )
        .optional()?;
    match same {
        None => Ok(None),
        Some((position, true)) if reserved_context(tx, position)? == context => {
            Ok(Some(send_result(tx, route, send_id)?))
        }
        Some(_) => Ok(Some(json!({"state":"refused","reason":"invalid"}))),
    }
}

// Only the filtered outcome and route identity can outlive the caller.
// Retrying this update cannot reissue a request or overwrite a receipt.
pub(super) struct Settlement {
    route: Route,
    send_id: String,
    state: &'static str,
    result: String,
    settled_at: Option<i64>,
    dispatched_us: i64,
}

impl Settlement {
    pub(super) fn apply(&self, tx: &Transaction<'_>) -> Result<()> {
        let route = &self.route;
        tx.execute(
                "UPDATE outbound_entries SET state=?5,result=?6,settled_at=?7,
                 dispatch_at_us=CASE WHEN ?5='refused' THEN NULL ELSE dispatch_at_us END
                 WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3 AND send_id=?4 AND state='pending'",
                params![route.guild_id, route.channel_id, route.session_id.to_string(), self.send_id, self.state,
                    self.result, self.settled_at],
            )?;
        // A REST or Gateway receipt may already have settled the post.
        // A refusal or a definite 429 has already released the slot.
        tx.execute(
            "UPDATE outbound_entries SET dispatch_at_us=?5
                 WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3 AND send_id=?4
                 AND dispatch_at_us=?6 AND state IN ('posted','unknown')",
            params![
                route.guild_id,
                route.channel_id,
                route.session_id.to_string(),
                self.send_id,
                self.dispatched_us,
                IN_FLIGHT
            ],
        )?;
        Ok(())
    }
}

impl Journal {
    pub(crate) fn target_is_bot(&self, route: &Route, message: &str) -> Result<Option<bool>> {
        Ok(self
            .db()?
            .query_row(
                "SELECT t.is_bot FROM reply_targets t JOIN envelopes e ON t.envelope_id=e.id
             WHERE e.guild_id=?1 AND e.channel_id=?2 AND e.session_id=?3 AND e.message_id=?4",
                params![
                    route.guild_id,
                    route.channel_id,
                    route.session_id.to_string(),
                    message
                ],
                |r| r.get(0),
            )
            .optional()?)
    }

    pub fn target_state(&self, route: &Route, parent: &str, now: i64) -> Result<&'static str> {
        self.transaction(now, |tx| {
            Ok(target(tx, route, parent, now)?.map_or("unavailable", |t| t.state))
        })
    }

    pub fn target_matches(
        &self,
        route: &Route,
        parent: &str,
        revision: &str,
        now: i64,
    ) -> Result<bool> {
        Ok(self.target_revision_state(route, parent, revision, now)? == "active")
    }

    pub fn target_revision_state(
        &self,
        route: &Route,
        message: &str,
        revision: &str,
        now: i64,
    ) -> Result<&'static str> {
        self.transaction(now, |tx| {
            Ok(match target(tx, route, message, now)? {
                Some(t) if t.state == "active" && !t.matches(revision) => "stale",
                Some(t) => t.state,
                None => "unavailable",
            })
        })
    }

    /// A direct reply cites exactly its parent.
    pub fn reserve_send(
        &self,
        route: &Route,
        parent: &str,
        send_id: &str,
        digest: &str,
        now: i64,
    ) -> Result<Option<Value>> {
        self.reserve_context_send(route, Some(parent), &[parent], send_id, digest, now)
    }

    /// Reserve a post with optional citations and an independent visible parent.
    pub fn reserve_context_send(
        &self,
        route: &Route,
        reply_to: Option<&str>,
        context: &[&str],
        send_id: &str,
        digest: &str,
        now: i64,
    ) -> Result<Option<Value>> {
        checked_id(send_id)?;
        check_context(context)?;
        ensure!(reply_to.is_none_or(valid_id), "invalid send parent");
        let digest = Sha256::digest(digest.as_bytes());
        self.transaction(now, |tx| {
            if let Some(prior) = prior_send(tx, route, reply_to, send_id, &digest, context)? {
                return Ok(Some(prior));
            }
            tx.execute(
                "INSERT INTO outbound_entries (guild_id,channel_id,session_id,parent,send_id,digest,state,result)
                 VALUES (?1,?2,?3,?4,?5,?6,'pending','{\"state\":\"pending\"}')",
                params![route.guild_id, route.channel_id, route.session_id.to_string(), reply_to, send_id, &digest[..]],
            )?;
            let position = tx.last_insert_rowid();
            let mut cite = tx.prepare("INSERT INTO outbound_context (position, message_id) VALUES (?1, ?2)")?;
            for id in context {
                cite.execute(params![position, id])?;
            }
            Ok(None)
        })
    }

    pub fn start_post(
        &self,
        route: &Route,
        parent: &str,
        send_id: &str,
        revision: &str,
        attachment_sha256: Option<&[u8; 32]>,
        now: i64,
    ) -> Result<bool> {
        Ok(matches!(
            self.start(
                route,
                Some(parent),
                send_id,
                &[(parent, revision.to_owned())],
                attachment_sha256,
                None,
                u32::MAX,
                || micros(now),
            )?,
            PostDispatch::Ready(_)
        ))
    }

    /// Mark the POST as started only if every cited source is still the
    /// admitted revision. `revisions` must name exactly the reserved context,
    /// normalized by numeric ID.
    pub fn start_context_post(
        &self,
        route: &Route,
        send_id: &str,
        revisions: &[(&str, String)],
        upload: Option<&StagedUpload>,
        now: i64,
    ) -> Result<bool> {
        Ok(matches!(
            self.dispatch_post(route, send_id, revisions, upload, u32::MAX, || micros(now))?,
            PostDispatch::Ready(_)
        ))
    }

    pub(crate) fn dispatch_post(
        &self,
        route: &Route,
        send_id: &str,
        revisions: &[(&str, String)],
        upload: Option<&StagedUpload>,
        limit: u32,
        clock_us: impl Fn() -> i64,
    ) -> Result<PostDispatch> {
        self.start(
            route,
            None,
            send_id,
            revisions,
            upload.map(|u| &u.sha256),
            upload.map(|u| &u.file),
            limit,
            clock_us,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn start(
        &self,
        route: &Route,
        parent: Option<&str>,
        send_id: &str,
        revisions: &[(&str, String)],
        sha256: Option<&[u8; 32]>,
        file: Option<&ExpectedFile>,
        limit: u32,
        clock_us: impl Fn() -> i64,
    ) -> Result<PostDispatch> {
        let ids: Vec<&str> = revisions.iter().map(|(id, _)| *id).collect();
        check_context(&ids)?;
        let sha256 = sha256.map(|hash| hash.as_slice());
        let meta = file.map(serde_json::to_string).transpose()?;
        self.transaction(clock_us() / MICROS_PER_SECOND, |tx| {
            // Lock acquisition and pruning can span the end of a citation
            // lease or a rate window. Sample again inside the write transaction.
            let check_us = clock_us();
            let now = check_us / MICROS_PER_SECOND;
            let session = route.session_id.to_string();
            let Some((position, arrow)) = tx.query_row(
                "SELECT position,parent FROM outbound_entries WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3
                 AND send_id=?4 AND (?5 IS NULL OR parent=?5) AND state='pending' AND post_started=0
                 AND legacy_standalone_echo IS NULL",
                params![route.guild_id, route.channel_id, session, send_id, parent],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Option<String>>(1)?)),
            ).optional()? else {
                return Ok(PostDispatch::Changed);
            };
            ensure!(reserved_context(tx, position)? == ids, "send context mismatch");
            let mut targets = Vec::with_capacity(revisions.len());
            // A standalone arrow checks local eligibility, not channel
            // history. Recheck after staging or a 429, in the dispatch commit.
            if route.mentions_only() && let Some(id) = arrow.as_deref().filter(|id| !ids.contains(id)) {
                match target(tx, route, id, now)? {
                    Some(t) if t.state == "active" => targets.push(t),
                    _ => return Ok(PostDispatch::Changed),
                }
            }
            for (id, revision) in revisions {
                match target(tx, route, id, now)? {
                    Some(t) if t.matches(revision) => targets.push(t),
                    _ => return Ok(PostDispatch::Changed),
                }
            }
            let charges: u32 = tx.query_row(
                "SELECT count(*) FROM outbound_entries WHERE guild_id=?1 AND channel_id=?2
                 AND dispatch_at_us > ?3",
                params![route.guild_id, route.channel_id, check_us.saturating_sub(micros(POST_WINDOW))],
                |r| r.get(0),
            )?;
            if charges >= limit {
                // A crash between the cap check and caller settlement must
                // preserve the refusal on the next lookup or replay.
                tx.execute(
                    "UPDATE outbound_entries SET state='refused', result=?2, settled_at=?3
                     WHERE position=?1",
                    params![position, json!({"state":"refused","reason":"rate_limited"}).to_string(), now],
                )?;
                return Ok(PostDispatch::RateLimited);
            }
            // A rate-limited retry must dispatch exactly the same upload.
            let started = tx.execute(
                "UPDATE outbound_entries SET post_started=1,dispatch_at_us=?4,attachment_sha256=?2,attachment_meta=?3
                 WHERE position=?1 AND (attachment_sha256 IS NULL
                     OR (attachment_sha256 IS ?2 AND attachment_meta IS ?3))",
                params![position, sha256, meta, IN_FLIGHT],
            )? == 1;
            if !started {
                return Ok(PostDispatch::Changed);
            }
            let mut used = tx.prepare("UPDATE reply_targets SET used=1 WHERE envelope_id=?1")?;
            for t in &targets {
                used.execute([t.id])?;
            }
            Ok(PostDispatch::Ready(targets.iter().map(|t| t.expires_at).min()))
        })
    }

    // A definite rate limit ends this POST. Persist that fact before waiting
    // so a restart distinguishes backoff from a lost POST response.
    pub fn post_rejected(&self, route: &Route, send_id: &str, now: i64) -> Result<bool> {
        self.transaction(now, |tx| {
            let rejected = tx.execute(
                "UPDATE outbound_entries SET post_started=0,dispatch_at_us=NULL WHERE guild_id=?1 AND channel_id=?2
                 AND session_id=?3 AND send_id=?4 AND state='pending' AND post_started=1",
                params![
                    route.guild_id,
                    route.channel_id,
                    route.session_id.to_string(),
                    send_id
                ],
            )? == 1;
            Ok(rejected)
        })
    }

    pub fn finish_send(
        &self,
        route: &Route,
        send_id: &str,
        outcome: &Value,
        now: i64,
    ) -> Result<Value> {
        self.finish_attempt(route, send_id, outcome, now, micros(now))
    }

    pub(crate) fn finish_attempt(
        &self,
        route: &Route,
        send_id: &str,
        outcome: &Value,
        now: i64,
        dispatched_us: i64,
    ) -> Result<Value> {
        let state = match outcome["state"].as_str() {
            Some("refused") => "refused",
            Some("unknown") => "unknown",
            _ => anyhow::bail!("invalid send outcome"),
        };
        let mut result = json!({"state":state});
        if state == "refused" {
            let reason = outcome["reason"]
                .as_str()
                .filter(|s| {
                    matches!(
                        *s,
                        "invalid"
                            | "invalid_file"
                            | "too_large"
                            | "stale"
                            | "filtered"
                            | "forbidden"
                            | "expired"
                            | "unavailable"
                            | "deleted"
                            | "history_gap"
                            | "interrupted_before_post"
                            | "rate_limited"
                    )
                })
                .context("invalid send refusal")?;
            result["reason"] = reason.into();
            if let Some(ids) = outcome.get("message_ids") {
                ensure!(
                    ids.as_array().is_some_and(
                        |a| a.len() <= 51 && a.iter().all(|v| v.as_str().is_some_and(valid_id))
                    ),
                    "invalid stale message IDs"
                );
                result["message_ids"] = ids.clone();
            }
        }
        let outcome = Settlement {
            route: route.clone(),
            send_id: send_id.to_owned(),
            state,
            result: result.to_string(),
            settled_at: (state == "refused").then_some(now),
            dispatched_us,
        };
        let saved = self.transaction(now, |tx| {
            outcome.apply(tx)?;
            send_result(tx, route, send_id)
        });
        if saved.is_err() {
            self.unsettled
                .lock()
                .map_err(|_| anyhow!("settlement mutex poisoned"))?
                .push(outcome);
        }
        saved
    }

    pub fn post_author(&self, route: &Route, message: &str) -> Result<Option<String>> {
        Ok(self.db()?.query_row(
            "SELECT author_id FROM outbound_entries WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3 AND message_id=?4",
            params![route.guild_id,route.channel_id,route.session_id.to_string(),message],
            |r|r.get(0),
        ).optional()?)
    }

    pub fn post_state(&self, route: &Route, message: &str) -> Result<Option<String>> {
        Ok(self.db()?.query_row(
            "SELECT state FROM outbound_entries WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3 AND message_id=?4",
            params![route.guild_id,route.channel_id,route.session_id.to_string(),message], |r|r.get(0),
        ).optional()?)
    }

    /// Of `messages`, the posts by `bot` on this route that confirm a
    /// send citing any of `sources`. Read-only.
    pub fn conversation_posts(
        &self,
        route: &Route,
        bot: &str,
        messages: &[&str],
        sources: &[&str],
    ) -> Result<Vec<String>> {
        if messages.is_empty() || sources.is_empty() {
            return Ok(Vec::new());
        }
        let db = self.db()?;
        let mut q = db.prepare(
            "SELECT p.message_id FROM outbound_entries a
             JOIN outbound_entries p ON p.position=a.receipt_position
             WHERE a.guild_id=?1 AND a.channel_id=?2 AND a.session_id=?3
             AND a.send_id IS NOT NULL AND a.state='posted'
             AND p.guild_id=?1 AND p.channel_id=?2 AND p.session_id=?3 AND p.author_id=?4
             AND p.message_id IN (SELECT value FROM json_each(?5))
             AND EXISTS (SELECT 1 FROM outbound_context c WHERE c.position=a.position
                 AND c.message_id IN (SELECT value FROM json_each(?6)))",
        )?;
        let rows = q.query_map(
            params![
                route.guild_id,
                route.channel_id,
                route.session_id.to_string(),
                bot,
                serde_json::to_string(messages)?,
                serde_json::to_string(sources)?,
            ],
            |r| r.get(0),
        )?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn post_by_send_id(&self, route: &Route, send_id: &str) -> Result<Option<Value>> {
        checked_id(send_id)?;
        let db = self.db()?;
        let mut q = db.prepare(
            "SELECT coalesce(p.result,a.result) AS result,a.send_id,
             nullif(lower(hex(a.attachment_sha256)),'') AS attachment_sha256
             FROM outbound_entries a LEFT JOIN outbound_entries p ON p.position=a.receipt_position
             WHERE a.guild_id=?1 AND a.channel_id=?2 AND a.session_id=?3 AND a.send_id=?4",
        )?;
        let mut rows = q.query(params![
            route.guild_id,
            route.channel_id,
            route.session_id.to_string(),
            send_id
        ])?;
        rows.next()?.map(entry_value).transpose()
    }

    pub fn entries(
        &self,
        route: &Route,
        parent: &str,
        after: i64,
        limit: usize,
    ) -> Result<Vec<(i64, Value)>> {
        let db = self.db()?;
        // A matched attempt and receipt appear together at the receipt's stable
        // position. Unmatched attempts stay visible even after other replies.
        // Every cited source finds an attempt. A receipt without a matched
        // attempt is found only through its visible Discord parent.
        let mut q = db.prepare(
            "SELECT e.position,e.result,coalesce(e.send_id,a.send_id) AS send_id,
             nullif(lower(hex(coalesce(e.attachment_sha256,a.attachment_sha256))), '') AS attachment_sha256
             FROM outbound_entries e
             LEFT JOIN outbound_entries a ON a.receipt_position=e.position
             WHERE e.guild_id=?1 AND e.channel_id=?2 AND e.session_id=?3
             AND e.position>?5 AND e.receipt_position IS NULL
             AND (e.parent=?4 OR EXISTS (SELECT 1 FROM outbound_context c
                 WHERE c.message_id=?4 AND c.position IN (e.position, a.position)))
             ORDER BY e.position LIMIT ?6",
        )?;
        let mut rows = q.query(params![
            route.guild_id,
            route.channel_id,
            route.session_id.to_string(),
            parent,
            after,
            i64::try_from(limit)?
        ])?;
        let mut entries = Vec::new();
        while let Some(row) = rows.next()? {
            entries.push((row.get(0)?, entry_value(row)?));
        }
        Ok(entries)
    }
}

fn entry_value(row: &rusqlite::Row<'_>) -> Result<Value> {
    let mut value: Value = serde_json::from_str(row.get_ref("result")?.as_str()?)?;
    if let Some(id) = row.get::<_, Option<String>>("send_id")? {
        value["send_id"] = id.into()
    }
    if let Some(hash) = row.get::<_, Option<String>>("attachment_sha256")? {
        value["attachment_sha256"] = hash.into()
    }
    Ok(value)
}

fn projection(route: &Route, message: &str, parent: Option<&str>, body: &Value) -> Result<Value> {
    let mut value = json!({"state":"posted","channel_id":route.channel_id,"message_id":message,"reply_to":parent});
    if body["event"] == "delete" {
        value["state"] = "deleted".into();
    } else if let Some(state) = body.get("context_state") {
        ensure!(
            matches!(state.as_str(), Some("filtered" | "unavailable")),
            "invalid post visibility"
        );
        value["context_state"] = state.clone();
    } else {
        value["text"] = body["text"]
            .as_str()
            .context("missing verified post text")?
            .into();
        if let Some(attachments) = body["attachments"].as_array().filter(|v| !v.is_empty()) {
            value["attachments"] = Value::Array(attachments.clone());
        }
    }
    ensure!(
        serde_json::to_vec(&value)?.len() <= 64 * 1024,
        "post projection exceeds size limit"
    );
    Ok(value)
}

fn update_post(
    tx: &Transaction<'_>,
    old: &Post,
    result: &Value,
    edited_at: Option<&str>,
    now: i64,
) -> Result<()> {
    if old.result["state"] != "deleted" {
        tx.execute(
            "UPDATE outbound_entries SET state=?2,result=?3,settled_at=?4,parent=?5,
             changed=1,edited_at=coalesce(?6,edited_at) WHERE position=?1",
            params![
                old.position,
                result["state"].as_str(),
                result.to_string(),
                now,
                result["reply_to"].as_str(),
                edited_at,
            ],
        )?;
    }
    Ok(())
}

pub(super) fn apply_change(
    tx: &Transaction<'_>,
    route: &Route,
    body: &Value,
    edited_at: Option<&str>,
    now: i64,
) -> Result<()> {
    let message = body["message_id"].as_str().context("missing message ID")?;
    reactions::target_changed(
        tx,
        route,
        message,
        body["event"] == "delete" || body["context_state"] == "filtered",
        now,
    )?;
    if let Some(old) = post(tx, route, message)?
        && body["author_id"].as_str().is_none_or(|id| id == old.author)
    {
        let parent = if old.result.get("reply_to").is_some() {
            old.parent.as_deref()
        } else {
            body["reply_to"].as_str()
        };
        let mut value = projection(route, message, parent, body)?;
        if old.result.get("reply_to").is_none() && body.get("reply_to").is_none() {
            value
                .as_object_mut()
                .expect("post result")
                .remove("reply_to");
        }
        update_post(tx, &old, &value, edited_at, now)?;
        preserve_posted_identity(tx, route, message)?;
    }
    Ok(())
}

pub(super) fn withhold_post(
    tx: &Transaction<'_>,
    route: &Route,
    message: &str,
    visibility: &str,
    edited_at: Option<&str>,
    now: i64,
) -> Result<()> {
    let body = if visibility == "deleted" {
        json!({"message_id":message,"event":"delete"})
    } else {
        json!({"message_id":message,"context_state":visibility})
    };
    apply_change(tx, route, &body, edited_at, now)
}

// A delete, withheld update, or newer edit can arrive before the create
// receipt. Once the queue body is gone, its digest cannot reconstruct text.
fn observed_projection(
    tx: &Transaction<'_>,
    route: &Route,
    observed_route: &Route,
    message: &str,
    author: &str,
    body: &Value,
) -> Result<Option<(Value, bool)>> {
    let latest = tx
        .query_row(
            "SELECT e.session_id,e.author_id,e.event,d.parent_state,e.body,e.body_bearing FROM envelopes e
         LEFT JOIN envelope_details d ON d.id=e.id WHERE e.guild_id=?1 AND e.channel_id=?2
         AND e.message_id=?3 ORDER BY (e.event <> 'receipt') DESC,e.id DESC LIMIT 1",
            params![route.guild_id, route.channel_id, message],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, bool>(5)?,
                ))
            },
        )
        .optional()?;
    let parent = body["reply_to"].as_str();
    let deleted = unseen_delete(tx, route, message)?
        || (route != observed_route && unseen_delete(tx, observed_route, message)?);
    let observed = if let Some((session, known_author, event, hidden, raw, body_bearing)) = latest {
        // A verified nonce can identify the owner after a change was already
        // observed on the replacement route. The create cannot undo that change.
        if (session != route.session_id.to_string()
            && (session != observed_route.session_id.to_string()
                || !matches!(event.as_str(), "update" | "delete")))
            || known_author.as_deref().is_some_and(|id| id != author)
            || event == "create"
        {
            return Ok(None);
        }
        if event == "delete" || deleted {
            json!({"event":"delete"})
        } else if let Some(state) = hidden {
            json!({"context_state":state})
        } else if event == "receipt" || (event == "posted" && !body_bearing) {
            // An identity-only delivery can outlive the observation that withdrew
            // its content. It still binds the audience and cannot restore text.
            json!({"context_state":"unavailable"})
        } else if event == "posted" {
            return Ok(Some((projection(route, message, parent, body)?, false)));
        } else if let Some(raw) = raw {
            serde_json::from_str(&raw)?
        } else {
            json!({"context_state":"unavailable"})
        }
    } else if deleted {
        json!({"event":"delete"})
    } else {
        return Ok(Some((projection(route, message, parent, body)?, false)));
    };
    Ok(Some((projection(route, message, parent, &observed)?, true)))
}

// A confirmed create has two roles: it carries the original projection and
// acknowledges the Discord post to Muse. Withdraw the projection in place so
// an unsent acknowledgement keeps its FIFO position, deadline, and backoff.
// An in-flight sender owns its original bytes: only a confirmed-unsent retry
// may deliver this replacement. An ambiguous delivery never enqueues a copy.
fn preserve_posted_identity(tx: &Transaction<'_>, route: &Route, message: &str) -> Result<()> {
    let row = tx
        .query_row(
            "SELECT e.id,e.body,p.author_id,p.parent FROM envelopes e JOIN outbound_entries p
         ON p.guild_id=e.guild_id AND p.channel_id=e.channel_id AND p.session_id=e.session_id
         AND p.message_id=e.message_id AND p.author_id=e.author_id
         WHERE e.guild_id=?1 AND e.channel_id=?2 AND e.session_id=?3 AND e.message_id=?4
         AND e.event='posted' AND e.body_bearing AND e.body IS NOT NULL",
            params![
                route.guild_id,
                route.channel_id,
                route.session_id.to_string(),
                message
            ],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, Option<String>>(3)?,
                ))
            },
        )
        .optional()?;
    if let Some((id, raw, author, parent)) = row {
        let queued: Value = serde_json::from_str(&raw)?;
        let identity = posted_identity(route, message, &author, parent.as_deref(), &queued)?;
        tx.execute(
            "UPDATE envelopes SET body=?2,body_bearing=0 WHERE id=?1",
            params![id, identity.to_string()],
        )?;
    }
    Ok(())
}

fn posted_identity(
    route: &Route,
    message: &str,
    author: &str,
    parent: Option<&str>,
    body: &Value,
) -> Result<Value> {
    let owner = body["is_owner_message"]
        .as_bool()
        .context("invalid queued post owner flag")?;
    Ok(json!({
        "v":1,"event":"posted","guild_id":route.guild_id,"channel_id":route.channel_id,
        "message_id":message,"author_id":author,"author_is_bot":true,
        "is_owner_message":owner,"reply_to":parent
    }))
}

// The queue orders deliveries by observation time. This late confirmation
// acknowledges the create without becoming a newer observation of its content.
fn enqueue_late_receipt(
    tx: &Transaction<'_>,
    route: &Route,
    body: &Value,
    revision: &str,
    now: i64,
) -> Result<Option<(&'static str, i64)>> {
    let message = body["message_id"].as_str().context("missing post ID")?;
    let author = body["author_id"].as_str().context("missing post author")?;
    let identity = posted_identity(route, message, author, body["reply_to"].as_str(), body)?;
    let expires = create_expiry(tx, body, now)?;
    let live = expires > now;
    let revision_hash = Sha256::digest(revision.as_bytes());
    let inserted = tx.execute(
        "INSERT INTO envelopes (guild_id,channel_id,session_id,message_id,event,revision_hash,
             basis_id,author_id,queued_at,expires_at,state,body,settled_at,retry_at,body_bearing)
         SELECT ?1,?2,?3,?4,'receipt',?5,0,?6,?7,?8,?9,?10,?11,?7,0
         WHERE NOT EXISTS (SELECT 1 FROM envelopes WHERE guild_id=?1 AND channel_id=?2 AND message_id=?4
             AND event IN ('posted','receipt'))",
        params![route.guild_id,route.channel_id,route.session_id.to_string(),message,&revision_hash[..],
            author,now,expires,if live {"pending"} else {"expired"},live.then(||identity.to_string()),(!live).then_some(now)],
    )?;
    if inserted == 0 {
        return Ok(None);
    }
    if !live {
        return Ok(Some(("expired", tx.last_insert_rowid())));
    }
    bound_backlog(tx, route, now)
}

struct DispatchedAttempt {
    position: i64,
    route: Route,
    echo: bool,
}

// Resolve the Discord binding before assigning ownership or queuing any echo.
// An unresolved dispatch can outlive its Muse route. Confirm only a post
// with exactly the reserved uploads, even when its visible text was withheld.
fn dispatched_attempt(
    tx: &Transaction<'_>,
    route: &Route,
    parent: Option<&str>,
    send_id: &str,
    files: Option<&[Value]>,
) -> Result<Option<DispatchedAttempt>> {
    let Some(files) = files else {
        return Ok(None);
    };
    let row = tx.query_row(
        "SELECT a.position,a.session_id,
            coalesce(a.legacy_standalone_echo,1),
            a.attachment_sha256 IS NOT NULL, a.attachment_meta
         FROM outbound_entries a WHERE a.guild_id=?1 AND a.channel_id=?2 AND a.parent IS ?3 AND a.send_id=?4
         AND a.state IN ('pending','unknown') AND a.post_started=1 AND a.receipt_position IS NULL",
        params![route.guild_id, route.channel_id, parent, send_id],
        |r| Ok((r.get(0)?, r.get::<_, String>(1)?, r.get::<_, bool>(2)?, r.get::<_, bool>(3)?,
            r.get::<_, Option<String>>(4)?)),
    ).optional()?;
    let Some((position, session, enabled, staged, meta)) = row else {
        return Ok(None);
    };
    let proven = match (staged, meta, files) {
        (false, _, files) => files.is_empty(),
        (true, Some(meta), [file]) => serde_json::from_str::<ExpectedFile>(&meta)?.proven_by(file),
        (true, None, [file]) => legacy_upload(file),
        (true, _, _) => false,
    };
    if !proven {
        return Ok(None);
    }
    let session_id = Uuid::try_parse(&session)?;
    Ok(Some(DispatchedAttempt {
        position,
        route: Route {
            session_id,
            ..route.clone()
        },
        echo: enabled && session_id == route.session_id,
    }))
}

// Either transport can supply a nonce for a previously observed receipt.
fn link_attempt(tx: &Transaction<'_>, attempt: i64, position: i64, now: i64) -> Result<bool> {
    let linked = tx.execute(
        "UPDATE outbound_entries SET state='posted',result='{\"state\":\"posted\"}',receipt_position=?2,settled_at=?3
         WHERE position=?1 AND NOT EXISTS (SELECT 1 FROM outbound_entries WHERE receipt_position=?2)",
        params![attempt, position, now],
    )?;
    if linked == 1 {
        tx.execute(
            "UPDATE outbound_entries SET settled_at=max(settled_at,?2) WHERE position=?1",
            params![position, now],
        )?;
    }
    Ok(linked == 1)
}

// The first observation may have lacked a nonce. Move only an unlinked,
// independently verified receipt and retain any subsequent edit or deletion.
fn recover_passive_post(
    tx: &Transaction<'_>,
    owner: &Route,
    message: &str,
    author: &str,
    parent: Option<&str>,
) -> Result<()> {
    tx.execute(
        "UPDATE outbound_entries AS p SET session_id=?3
         WHERE guild_id=?1 AND channel_id=?2 AND session_id<>?3 AND message_id=?4
         AND author_id=?5 AND parent IS ?6
         AND NOT EXISTS(SELECT 1 FROM outbound_entries a WHERE a.receipt_position=p.position)",
        params![
            owner.guild_id,
            owner.channel_id,
            owner.session_id.to_string(),
            message,
            author,
            parent
        ],
    )?;
    Ok(())
}

impl Journal {
    /// `send_id` identifies a receipt verified against the authenticated bot
    /// and the raw Discord reference. A passive observation can omit it.
    /// The projected body is the only file evidence, and projection can drop
    /// files. A withheld receipt therefore never confirms an attempt here.
    /// Transports use `record_post_with_files`.
    pub fn record_post(
        &self,
        observed_route: &Route,
        revision: &str,
        body: &Value,
        send_id: Option<&str>,
        now: i64,
    ) -> Result<Value> {
        self.record_post_files(
            observed_route,
            revision,
            body,
            send_id,
            file_list(body.get("attachments")).filter(|_| body.get("context_state").is_none()),
            now,
        )
    }

    /// `raw_attachments` is the attachment list on the raw Discord message,
    /// before projection or filtering. Only it can prove an upload.
    pub fn record_post_with_files(
        &self,
        observed_route: &Route,
        revision: &str,
        body: &Value,
        send_id: Option<&str>,
        raw_attachments: Option<&Value>,
        now: i64,
    ) -> Result<Value> {
        let raw = file_list(raw_attachments);
        // A visible list that disagrees with the raw message is malformed.
        let files = match body.get("attachments") {
            None | Some(Value::Null) => raw,
            Some(Value::Array(files)) => raw.filter(|raw| raw.len() == files.len()),
            Some(_) => None,
        };
        self.record_post_files(observed_route, revision, body, send_id, files, now)
    }

    fn record_post_files(
        &self,
        observed_route: &Route,
        revision: &str,
        body: &Value,
        send_id: Option<&str>,
        files: Option<&[Value]>,
        now: i64,
    ) -> Result<Value> {
        ensure!(
            body["event"] == "posted"
                && body["guild_id"] == observed_route.guild_id
                && body["channel_id"] == observed_route.channel_id,
            "invalid verified post route or event"
        );
        let message = body["message_id"]
            .as_str()
            .filter(|id| valid_id(id))
            .context("invalid verified post ID")?;
        let author = body["author_id"]
            .as_str()
            .filter(|id| valid_id(id))
            .context("invalid verified post author")?;
        let parent = match &body["reply_to"] {
            Value::Null => None,
            value => Some(
                value
                    .as_str()
                    .filter(|id| valid_id(id))
                    .context("invalid verified post parent")?,
            ),
        };
        if let Some(id) = send_id {
            checked_id(id)?;
        }
        let hidden = body.get("context_state").is_some();
        if hidden {
            ensure!(
                body["context_state"] == "filtered",
                "invalid withheld create"
            );
        }
        // Filtered Gateway receipts contain only the verified identity. A
        // missing parent on a legacy envelope cannot establish a standalone.
        let send_id = send_id.filter(|_| {
            body.get("reply_to").is_some()
                && (body["type"] == if parent.is_some() { 19 } else { 0 }
                    || (hidden && body.get("type").is_none()))
                && body.get("reference_kind").is_none()
                && body.get("related_message_id").is_none()
        });
        let (result, gap) = self.transaction(now, |tx| {
            let attempt = match send_id {
                Some(id) => dispatched_attempt(tx, observed_route, parent, id, files)?,
                None => None,
            };
            let route = attempt.as_ref().map_or(observed_route, |a| &a.route);
            let echo = attempt.as_ref().is_none_or(|a| a.echo);
            let session = route.session_id.to_string();
            if attempt.is_some() {
                recover_passive_post(tx, route, message, author, parent)?;
            }
            let old = post(tx, route, message)?;
            let visible_create = old.as_ref().is_some_and(|p| {
                !p.changed && p.result["state"] == "posted" && p.result.get("context_state").is_none()
            });
            let mut gap = None;
            let (position, mut result) = if let Some(mut old) = old {
                if old.author != author || (old.result.get("reply_to").is_some() && old.parent.as_deref() != parent) {
                    return Ok((json!({"state":"unknown"}), None));
                }
                if old.result.get("reply_to").is_none() {
                    // A settled legacy envelope lost its parent and text. The verified
                    // create can recover the original text only with a matching revision.
                    old.result["reply_to"] = json!(parent);
                    if !old.changed && !hidden && old.result["context_state"] == "unavailable" {
                        let hash = Sha256::digest(revision.as_bytes());
                        let same_revision: bool = tx.query_row(
                            "SELECT EXISTS (SELECT 1 FROM envelopes e LEFT JOIN envelope_details d ON d.id=e.id
                             WHERE e.guild_id=?1 AND e.channel_id=?2 AND e.session_id=?3 AND e.message_id=?4
                             AND e.event='posted' AND e.revision_hash=?5 AND d.parent_state IS NULL)",
                            params![route.guild_id, route.channel_id, session, message, &hash[..]],
                            |r| r.get(0),
                        )?;
                        if same_revision {
                            old.result = projection(route, message, parent, body)?;
                        }
                    }
                    tx.execute(
                        "UPDATE outbound_entries SET parent=?2,result=?3 WHERE position=?1",
                        params![old.position, parent, old.result.to_string()],
                    )?;
                }
                if hidden && !old.changed && old.result["state"] != "deleted" {
                    let result = projection(route, message, parent, body)?;
                    update_post(tx, &old, &result, None, now)?;
                    preserve_posted_identity(tx, route, message)?;
                    (old.position, result)
                } else {
                    (old.position, old.result)
                }
            } else {
                let Some((result, changed)) = observed_projection(tx, route, observed_route, message, author, body)? else {
                    return Ok((json!({"state":"unknown"}), None));
                };
                // The unique channel receipt retains its original Muse audience
                // even when receipt metadata outlives a delivered echo.
                let mut clock = latest_edit(tx, route, message)?.max(edit_timestamp(tx, body["edited_timestamp"].as_str())?);
                if route != observed_route {
                    clock = clock.max(latest_edit(tx, observed_route, message)?);
                }
                let inserted = tx.execute(
                    "INSERT INTO outbound_entries (guild_id,channel_id,session_id,parent,message_id,author_id,state,result,settled_at,edited_at,changed)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11) ON CONFLICT DO NOTHING",
                    params![route.guild_id, route.channel_id, session, parent, message, author,
                        result["state"].as_str(), result.to_string(), now, clock, changed],
                )?;
                if inserted == 0 {
                    return Ok((json!({"state":"unknown"}), None));
                }
                let position = tx.last_insert_rowid();
                if hidden {
                    preserve_posted_identity(tx, route, message)?;
                } else if echo && changed && !route.mentions_only() {
                    gap = enqueue_late_receipt(tx, route, body, revision, now)?;
                } else if echo && !changed {
                    gap = Self::enqueue_tx(tx, route, None, revision, body, body["edited_timestamp"].as_str(), now)?;
                }
                (position, result)
            };
            if let Some(a) = &attempt && link_attempt(tx, a.position, position, now)? {
                // A passive create may have supplied different files. Use the
                // create that proved this send, without undoing a later change
                // or restoring withdrawn content. Keep one safe queued echo.
                if visible_create && !hidden {
                    let verified = projection(route, message, parent, body)?;
                    if verified != result && tx.execute(
                        "UPDATE outbound_entries SET result=?2 WHERE position=?1 AND edited_at IS NULL",
                        params![position, verified.to_string()],
                    )? == 1 {
                        result = verified;
                        preserve_posted_identity(tx, route, message)?;
                    }
                }
                // A nonce-free create or edit may already be queued. Withdraw
                // pending deliveries outside the confirmed audience.
                tx.execute(
                    "UPDATE envelopes SET state='discarded',body=NULL,settled_at=?5
                     WHERE guild_id=?1 AND channel_id=?2 AND message_id=?4 AND state='pending'
                     AND (session_id<>?3 OR (NOT ?6 AND event IN ('posted','receipt')))",
                    params![route.guild_id, route.channel_id, session, message, now, echo],
                )?;
            }
            let result = if route != observed_route {
                json!({"state":"unknown"})
            } else if hidden && result["state"] != "deleted" {
                projection(route, message, parent, body)?
            } else {
                send_receipt(result)
            };
            Ok((result, gap))
        })?;
        log_gap(observed_route, gap);
        Ok(result)
    }

    pub fn record_change(
        &self,
        route: &Route,
        revision: &str,
        body: &Value,
        now: i64,
    ) -> Result<()> {
        ensure!(
            matches!(body["event"].as_str(), Some("update" | "delete")),
            "invalid post change"
        );
        let message = body["message_id"]
            .as_str()
            .context("missing changed post ID")?;
        let gap = self.transaction(now, |tx| {
            let old = post(tx, route, message)?.context("unknown post on this route")?;
            ensure!(
                body["author_id"].as_str().is_none_or(|id| id == old.author),
                "changed post author mismatch"
            );
            if old.result["state"] == "deleted" {
                return Ok(None);
            }
            Self::enqueue_tx(
                tx,
                route,
                None,
                revision,
                body,
                body["edited_timestamp"].as_str(),
                now,
            )
        })?;
        log_gap(route, gap);
        Ok(())
    }
}

#[cfg(test)]
mod context_tests;
#[cfg(test)]
mod tests;
