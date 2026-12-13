//! Durable reply admission, send reservations, and verified own-post receipts.
use super::*;
use serde_json::json;
use uuid::Uuid;

// Additive migration. Only a live enqueue may insert a reply_targets row.
// Previously settled envelopes lack enough information to establish admission.
pub(super) fn initialize(db: &Connection) -> Result<()> {
    let tx = db.unchecked_transaction()?;
    let version: i64 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
    ensure!(version <= 2, "unknown Discord journal schema");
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
        tx.pragma_update(None, "user_version", 2)?;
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
        };
        let message: String = row.get(3)?;
        let author: String = row.get(4)?;
        let raw = row.get::<_, Option<String>>(5)?.or(row.get(6)?);
        let original = match raw {
            Some(raw) => serde_json::from_str(&raw)?,
            None => json!({"context_state":"unavailable"}),
        };
        let Some((mut result, changed)) =
            observed_projection(tx, &route, &message, &author, &original)?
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

pub(super) fn prune(tx: &Transaction<'_>, cutoff: i64) -> Result<()> {
    tx.execute(
        "DELETE FROM outbound_entries WHERE settled_at <= ?1",
        [cutoff],
    )?;
    Ok(())
}

struct Target {
    id: i64,
    revision: [u8; 32],
    state: &'static str,
}

fn target(tx: &Transaction<'_>, route: &Route, message: &str, now: i64) -> Result<Option<Target>> {
    // The admission points at one exact create on one Muse destination. Any
    // later accepted observation of this Discord ID can invalidate that create.
    let row = tx
        .query_row(
            "SELECT e.id, e.revision_hash,
            CASE WHEN n.session_id <> e.session_id THEN 'stale'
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
                now
            ],
            |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, String>(2)?)),
        )
        .optional()?;
    Ok(row.map(|(id, revision, state)| Target {
        id,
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
    fn matches(&self, revision: &str) -> bool {
        self.state == "active" && self.revision == Sha256::digest(revision.as_bytes())[..]
    }
}

fn checked_id(send_id: &str) -> Result<()> {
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

impl Journal {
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

    pub fn reserve_send(
        &self,
        route: &Route,
        parent: &str,
        send_id: &str,
        digest: &str,
        now: i64,
    ) -> Result<Option<Value>> {
        checked_id(send_id)?;
        ensure!(valid_id(parent), "invalid send parent");
        let digest = Sha256::digest(digest.as_bytes());
        self.transaction(now, |tx| {
            let session = route.session_id.to_string();
            if tx.execute(
                "INSERT INTO outbound_entries (guild_id,channel_id,session_id,parent,send_id,digest,state,result)
                 VALUES (?1,?2,?3,?4,?5,?6,'pending','{\"state\":\"pending\"}') ON CONFLICT(send_id) DO NOTHING",
                params![route.guild_id, route.channel_id, session, parent, send_id, &digest[..]],
            )? == 1 {
                return Ok(None);
            }
            let same: bool = tx.query_row(
                "SELECT guild_id=?1 AND channel_id=?2 AND session_id=?3 AND parent=?4 AND digest=?6
                 FROM outbound_entries WHERE send_id=?5",
                params![route.guild_id,route.channel_id,session,parent,send_id,&digest[..]], |r|r.get(0),
            )?;
            if !same {
                return Ok(Some(json!({"state":"refused","reason":"invalid"})));
            }
            Ok(Some(send_result(tx, route, send_id)?))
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
        self.transaction(now, |tx| {
            let Some(target) = target(tx, route, parent, now)?.filter(|t| t.matches(revision))
            else {
                return Ok(false);
            };
            let started = tx.execute(
                "UPDATE outbound_entries SET post_started=1,attachment_sha256=?6
                 WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3 AND parent=?4 AND send_id=?5
                 AND state='pending' AND post_started=0
                 AND (attachment_sha256 IS NULL OR attachment_sha256 IS ?6)",
                params![
                    route.guild_id,
                    route.channel_id,
                    route.session_id.to_string(),
                    parent,
                    send_id,
                    attachment_sha256.map(|hash| hash.as_slice()),
                ],
            )? == 1;
            if started {
                tx.execute(
                    "UPDATE reply_targets SET used=1 WHERE envelope_id=?1",
                    [target.id],
                )?;
            }
            Ok(started)
        })
    }

    // A definite rate limit ends this POST. Persist that fact before waiting
    // so a restart distinguishes backoff from a lost POST response.
    pub fn post_rejected(&self, route: &Route, send_id: &str, now: i64) -> Result<bool> {
        self.transaction(now, |tx| {
            Ok(tx.execute(
                "UPDATE outbound_entries SET post_started=0 WHERE guild_id=?1 AND channel_id=?2
                 AND session_id=?3 AND send_id=?4 AND state='pending' AND post_started=1",
                params![
                    route.guild_id,
                    route.channel_id,
                    route.session_id.to_string(),
                    send_id
                ],
            )? == 1)
        })
    }

    pub fn finish_send(
        &self,
        route: &Route,
        send_id: &str,
        outcome: &Value,
        now: i64,
    ) -> Result<Value> {
        let state = outcome["state"].as_str().context("missing send outcome")?;
        ensure!(
            matches!(state, "refused" | "unknown"),
            "invalid send outcome"
        );
        let mut result = json!({"state":state});
        if state == "refused" {
            let reason = outcome["reason"]
                .as_str()
                .filter(|s| {
                    matches!(
                        *s,
                        "invalid"
                            | "stale"
                            | "filtered"
                            | "forbidden"
                            | "expired"
                            | "unavailable"
                            | "deleted"
                            | "history_gap"
                            | "interrupted_before_post"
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
        self.transaction(now, |tx| {
            tx.execute(
                "UPDATE outbound_entries SET state=?5,result=?6,settled_at=?7
                 WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3 AND send_id=?4 AND state='pending'",
                params![route.guild_id, route.channel_id, route.session_id.to_string(), send_id, state,
                    result.to_string(), (state == "refused").then_some(now)],
            )?;
            send_result(tx, route, send_id)
        })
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
        let mut q = db.prepare(
            "SELECT e.position,e.result,coalesce(e.send_id,a.send_id),
             nullif(lower(hex(coalesce(e.attachment_sha256,a.attachment_sha256))), '')
             FROM outbound_entries e
             LEFT JOIN outbound_entries a ON a.receipt_position=e.position
             WHERE e.guild_id=?1 AND e.channel_id=?2 AND e.session_id=?3 AND e.parent=?4
             AND e.position>?5 AND e.receipt_position IS NULL ORDER BY e.position LIMIT ?6",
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
            let mut value: Value = serde_json::from_str(row.get_ref(1)?.as_str()?)?;
            if let Some(id) = row.get::<_, Option<String>>(2)? {
                value["send_id"] = id.into()
            }
            if let Some(hash) = row.get::<_, Option<String>>(3)? {
                value["attachment_sha256"] = hash.into()
            }
            entries.push((row.get(0)?, value));
        }
        Ok(entries)
    }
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
    let observed = if let Some((session, known_author, event, hidden, raw, body_bearing)) = latest {
        if session != route.session_id.to_string()
            || known_author.as_deref().is_some_and(|id| id != author)
            || event == "create"
        {
            return Ok(None);
        }
        if event == "delete" || unseen_delete(tx, route, message)? {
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
    } else if unseen_delete(tx, route, message)? {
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

// A nonce may arrive on the second observation. Correlation is independent
// of echo deduplication, and only a dispatched reservation can match.
fn link_attempt(
    tx: &Transaction<'_>,
    route: &Route,
    parent: &str,
    send_id: &str,
    position: i64,
    now: i64,
) -> Result<()> {
    let linked = tx.execute(
        "UPDATE outbound_entries SET state='posted',result='{\"state\":\"posted\"}',receipt_position=?6,settled_at=?7
         WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3 AND parent=?4 AND send_id=?5
         AND state IN ('pending','unknown') AND post_started=1 AND receipt_position IS NULL
         AND NOT EXISTS (SELECT 1 FROM outbound_entries WHERE receipt_position=?6)",
        params![route.guild_id, route.channel_id, route.session_id.to_string(), parent, send_id, position, now],
    )?;
    if linked == 1 {
        tx.execute(
            "UPDATE outbound_entries SET settled_at=max(settled_at,?2) WHERE position=?1",
            params![position, now],
        )?;
    }
    Ok(())
}

impl Journal {
    pub fn record_post(
        &self,
        route: &Route,
        revision: &str,
        body: &Value,
        send_id: Option<&str>,
        now: i64,
    ) -> Result<Value> {
        ensure!(
            body["event"] == "posted"
                && body["guild_id"] == route.guild_id
                && body["channel_id"] == route.channel_id,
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
        let (result, gap) = self.transaction(now, |tx| {
            let session = route.session_id.to_string();
            let old = post(tx, route, message)?;
            let mut gap = None;
            let (position, result) = if let Some(mut old) = old {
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
                let Some((result, changed)) = observed_projection(tx, route, message, author, body)? else {
                    return Ok((json!({"state":"unknown"}), None));
                };
                // The unique channel receipt retains its original Muse audience
                // even when receipt metadata outlives a delivered echo.
                let clock = latest_edit(tx, route, message)?.max(edit_timestamp(tx, body["edited_timestamp"].as_str())?);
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
                } else if changed {
                    gap = enqueue_late_receipt(tx, route, body, revision, now)?;
                } else {
                    gap = Self::enqueue_tx(tx, route, None, revision, body, body["edited_timestamp"].as_str(), now)?;
                }
                (position, result)
            };
            if let (Some(id), Some(parent)) = (send_id, parent) {
                link_attempt(tx, route, parent, id, position, now)?;
            }
            let result = if hidden && result["state"] != "deleted" {
                projection(route, message, parent, body)?
            } else {
                send_receipt(result)
            };
            Ok((result, gap))
        })?;
        log_gap(route, gap);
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
mod tests;
