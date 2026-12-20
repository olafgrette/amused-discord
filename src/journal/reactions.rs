//! A reaction has two states: present on Discord and announced to Muse.
//! Only differences need delivery. Removals have no member or author object,
//! so they can only retract a previously admitted addition.
use super::*;
use serde_json::json;

const WINDOW: i64 = 10;
const MAX_CHANGES: usize = 64;
const MAX_TARGETS: usize = 8;

pub(super) fn initialize(tx: &Transaction<'_>) -> Result<()> {
    tx.execute_batch(
        "DROP VIEW IF EXISTS message_observations;
         CREATE VIEW message_observations AS
            SELECT * FROM envelopes WHERE event NOT IN ('receipt','reactions');
         CREATE TABLE IF NOT EXISTS reaction_state (
            id INTEGER PRIMARY KEY,
            guild_id TEXT NOT NULL, channel_id TEXT NOT NULL, session_id TEXT NOT NULL,
            message_id TEXT NOT NULL, user_id TEXT NOT NULL, emoji_key TEXT NOT NULL,
            emoji TEXT NOT NULL, burst INTEGER NOT NULL,
            observed_at INTEGER NOT NULL, present INTEGER NOT NULL, announced INTEGER NOT NULL,
            batch INTEGER REFERENCES envelopes(id) ON DELETE SET NULL,
            edited_in_flight INTEGER NOT NULL DEFAULT 0,
            UNIQUE(guild_id,channel_id,session_id,message_id,user_id,emoji_key,burst)
         );
         CREATE INDEX IF NOT EXISTS reaction_batch ON reaction_state(batch) WHERE batch IS NOT NULL;
         CREATE INDEX IF NOT EXISTS reaction_due ON reaction_state(guild_id,channel_id,session_id,observed_at)
            WHERE batch IS NULL AND present<>announced;
         CREATE INDEX IF NOT EXISTS reaction_expiry ON reaction_state(observed_at);
         CREATE INDEX IF NOT EXISTS reaction_pending_expiry ON reaction_state(observed_at)
            WHERE batch IS NULL AND present<>announced;
         CREATE TRIGGER IF NOT EXISTS settle_reactions AFTER UPDATE OF state ON envelopes
         WHEN NEW.event='reactions' AND NEW.body IS NULL BEGIN
            DELETE FROM reaction_state WHERE batch=NEW.id AND edited_in_flight
                AND NEW.state NOT IN ('accepted','unknown');
            UPDATE reaction_state SET batch=NULL, edited_in_flight=0,
                announced=CASE WHEN NEW.state IN ('accepted','unknown') THEN NOT announced ELSE announced END
                WHERE batch=NEW.id;
         END;"
    )?;
    Ok(())
}

pub(super) fn prune(tx: &Transaction<'_>, now: i64) -> Result<()> {
    tx.execute(
        "DELETE FROM reaction_state WHERE batch IS NULL AND observed_at<=?1",
        [now.saturating_sub(RETENTION)],
    )?;
    tx.execute(
        "DELETE FROM reaction_state WHERE batch IS NULL AND present<>announced AND observed_at<=?1",
        [now.saturating_sub(LIFETIME)],
    )?;
    Ok(())
}

pub(crate) enum Change<'a> {
    Add {
        user: &'a str,
        emoji: Value,
        key: &'a str,
        burst: bool,
    },
    Remove {
        user: &'a str,
        key: &'a str,
        burst: bool,
    },
    Clear {
        key: Option<&'a str>,
    },
}

impl Journal {
    // Validate the full target before the envelope budget trims its text.
    // Never compare a reaction's observed time to the post's creation time.
    pub(crate) fn reaction_context(
        &self,
        route: &Route,
        raw: &Value,
        parent: Option<&str>,
        now: i64,
    ) -> Result<ReactionContext> {
        self.transaction(now, |tx| {
            let message = raw["id"].as_str().context("missing reaction target")?;
            let observed = edit_timestamp(tx, raw["edited_timestamp"].as_str())?;
            let latest = latest_edit(tx,route,message)?;
            if observed < latest {
                let precise = latest.as_deref().context("missing edit clock")?;
                let timestamp = Value::String(format!("{precise}Z"));
                if !crate::intake::truncated_to_millis(&timestamp, &raw["edited_timestamp"]) {
                    return Ok(ReactionContext::Unverified);
                }
                let revision = crate::intake::revision_at(raw, parent, Some(&route.guild_id), &timestamp);
                let hash = Sha256::digest(revision.as_bytes());
                let matches: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM message_observations e
                     JOIN envelope_details d ON d.id=e.id WHERE e.guild_id=?1 AND e.channel_id=?2
                     AND e.session_id=?3 AND e.message_id=?4 AND d.edited_at=?5 AND e.revision_hash=?6)",
                    params![route.guild_id,route.channel_id,route.session_id.to_string(),message,precise,&hash[..]],
                    |r|r.get(0))?;
                if !matches {
                    return Ok(ReactionContext::Unverified);
                }
            }
            let edited = tx.query_row("SELECT CAST(strftime('%s',substr(?1,1,19)) AS INTEGER)",
                [observed],|r|r.get(0))?;
            Ok(ReactionContext::Current { edited })
        })
    }

    pub(crate) fn reaction(
        &self,
        route: &Route,
        message: &str,
        change: Change<'_>,
        now: i64,
    ) -> Result<()> {
        self.transaction(now, |tx| {
            let session = route.session_id.to_string();
            match change {
                Change::Add { user, emoji, key, burst } => {
                    if unseen_delete(tx, route, message)? {
                        return Ok(());
                    }
                    tx.execute(
                        "INSERT INTO reaction_state
                         (guild_id,channel_id,session_id,message_id,user_id,emoji_key,burst,emoji,observed_at,present,announced)
                         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,1,0)
                         ON CONFLICT(guild_id,channel_id,session_id,message_id,user_id,emoji_key,burst)
                         DO UPDATE SET present=1,observed_at=excluded.observed_at,emoji=excluded.emoji,
                             edited_in_flight=0 WHERE present=0",
                        params![route.guild_id,route.channel_id,session,message,user,key,burst,emoji.to_string(),now])?;
                }
                Change::Remove { user, key, burst } => {
                    tx.execute(
                        "UPDATE reaction_state SET present=0, observed_at=?5 WHERE guild_id=?1 AND channel_id=?2
                         AND session_id=?3 AND message_id=?4 AND present=1 AND user_id=?6
                         AND emoji_key=?7 AND burst=?8",
                        params![route.guild_id,route.channel_id,session,message,now,user,key,burst])?;
                }
                Change::Clear { key } => {
                    tx.execute(
                        "UPDATE reaction_state SET present=0, observed_at=?5 WHERE guild_id=?1 AND channel_id=?2
                         AND session_id=?3 AND message_id=?4 AND present=1 AND (?6 IS NULL OR emoji_key=?6)",
                        params![route.guild_id,route.channel_id,session,message,now,key])?;
                }
            }
            // A change racing the REST preflight invalidates its claim. A change
            // after claim must wait for the outcome of that exact batch.
            invalidate_stale(tx, route, now)
        })
    }

    pub(crate) fn discard_reaction_target(
        &self,
        batch: i64,
        message: &str,
        change: Option<i64>,
        now: i64,
    ) -> Result<()> {
        self.transaction(now, |tx| {
            tx.execute(
                "DELETE FROM reaction_state WHERE batch=?1 AND message_id=?2 AND (?3 IS NULL OR id=?3)",
                params![batch, message, change],
            )?;
            tx.execute(
                "UPDATE envelopes SET state='superseded',body=NULL,settled_at=?2
                WHERE id=?1 AND event='reactions' AND state='pending'",
                params![batch, now],
            )?;
            Ok(())
        })
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum ReactionContext {
    Unverified,
    Current { edited: Option<i64> },
}

// An edit can change the question between GET and claim. Rebuild any such
// pending batch and never carry a pending answer onto the new revision.
pub(super) fn target_changed(
    tx: &Transaction<'_>,
    route: &Route,
    message: &str,
    withdrawn: bool,
    now: i64,
) -> Result<()> {
    let session = route.session_id.to_string();
    // Let an in-flight send settle normally, but prevent a confirmed-unsent
    // retry from binding its original answer to a replacement question.
    tx.execute(
        "UPDATE envelopes SET superseded_by=id,
            state=CASE WHEN state='pending' THEN 'superseded' ELSE state END,
            body=CASE WHEN state='pending' THEN NULL ELSE body END,
            settled_at=CASE WHEN state='pending' THEN ?5 ELSE settled_at END
         WHERE body IS NOT NULL
         AND id IN (SELECT batch FROM reaction_state WHERE guild_id=?1 AND channel_id=?2
            AND session_id=?3 AND message_id=?4 AND batch IS NOT NULL)",
        params![route.guild_id, route.channel_id, session, message, now],
    )?;
    tx.execute(
        "DELETE FROM reaction_state WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3
         AND message_id=?4 AND (?5 OR (announced=0 AND batch IS NULL))",
        params![
            route.guild_id,
            route.channel_id,
            session,
            message,
            withdrawn
        ],
    )?;
    // A send already in flight can still reach Muse. Preserve those keys
    // for future withdrawals unless transport confirms the send failed.
    tx.execute(
        "UPDATE reaction_state SET edited_in_flight=1 WHERE guild_id=?1 AND channel_id=?2
         AND session_id=?3 AND message_id=?4 AND batch IS NOT NULL AND announced=0",
        params![route.guild_id, route.channel_id, session, message],
    )?;
    Ok(())
}

fn invalidate_stale(tx: &Transaction<'_>, route: &Route, now: i64) -> Result<()> {
    tx.execute(
        "UPDATE envelopes SET state='superseded',body=NULL,settled_at=?4
         WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3 AND body IS NOT NULL
         AND event='reactions' AND state='pending'
         AND EXISTS (SELECT 1 FROM reaction_state r WHERE r.batch=envelopes.id AND r.present=r.announced)",
        params![route.guild_id,route.channel_id,route.session_id.to_string(),now])?;
    Ok(())
}

// Materialize only when due, so the batching delay never blocks ordinary
// messages. One durable FIFO item shares the usual claim/retry/unknown rules.
// The empty internal message key cannot collide with a Discord snowflake.
pub(super) fn queue_due(tx: &Transaction<'_>, route: &Route, now: i64) -> Result<()> {
    invalidate_stale(tx, route, now)?;
    let session = route.session_id.to_string();
    let mut stmt = tx.prepare_cached(
        "SELECT id,message_id,user_id,emoji,burst,observed_at,present FROM reaction_state
         WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3 AND batch IS NULL
         AND present<>announced ORDER BY observed_at,id LIMIT ?4",
    )?;
    let mut rows = stmt.query(params![
        route.guild_id,
        route.channel_id,
        session,
        MAX_CHANGES
    ])?;
    let mut ids = Vec::new();
    let mut targets = serde_json::Map::new();
    let mut first = now;
    while let Some(row) = rows.next()? {
        let observed: i64 = row.get(5)?;
        if ids.is_empty() {
            first = observed;
            if first > now.saturating_sub(WINDOW) {
                return Ok(());
            }
            // Backpressure must not evict an ordinary message. Large bursts
            // spill into later windows, with at most one batch per route.
            if tx.query_row(
                "SELECT count(*)>=?4 OR count(*) FILTER (WHERE event='reactions')>0 FROM envelopes
                 WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3 AND body IS NOT NULL",
                params![route.guild_id,route.channel_id,session,BACKLOG], |r|r.get::<_,bool>(0))?
                || tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM envelopes WHERE guild_id=?1 AND channel_id=?2
                     AND session_id=?3 AND message_id='' AND event='reactions' AND state IN ('accepted','unknown')
                     AND settled_at>?4)",
                    params![route.guild_id,route.channel_id,session,now.saturating_sub(WINDOW)],|r|r.get::<_,bool>(0))?
            {
                return Ok(());
            }
        }
        let message: String = row.get(1)?;
        if targets.len() == MAX_TARGETS && !targets.contains_key(&message) {
            break;
        }
        ids.push(row.get::<_, i64>(0)?);
        let changes = targets.entry(message).or_insert_with(|| json!([]));
        changes.as_array_mut().unwrap().push(json!({
            "row_id": row.get::<_,i64>(0)?,
            "action": if row.get::<_,bool>(6)? {"add"} else {"remove"},
            "user_id": row.get::<_,String>(2)?,
            "emoji": serde_json::from_str::<Value>(&row.get::<_,String>(3)?)?,
            "burst": row.get::<_,bool>(4)?,
            "observed_at_unix": observed,
        }));
    }
    if ids.is_empty() {
        return Ok(());
    }
    let body = json!({"v":1,"event":"reactions","guild_id":route.guild_id,
        "channel_id":route.channel_id,"targets":targets})
    .to_string();
    let digest = Sha256::digest(body.as_bytes());
    tx.execute(
        "INSERT INTO envelopes (guild_id,channel_id,session_id,message_id,event,revision_hash,
         basis_id,queued_at,expires_at,state,body,retry_at,body_bearing)
         VALUES (?1,?2,?3,'','reactions',?4,(SELECT coalesce(max(id),0)+1 FROM envelopes),?5,?6,'pending',?7,?5,0)",
        params![route.guild_id,route.channel_id,session,&digest[..],now,first+LIFETIME,body])?;
    let batch = tx.last_insert_rowid();
    for id in ids {
        tx.execute(
            "UPDATE reaction_state SET batch=?1 WHERE id=?2",
            params![batch, id],
        )?;
    }
    Ok(())
}
