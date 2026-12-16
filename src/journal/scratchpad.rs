//! Local scratchpads. Only a linked reply receipt and a live human admission
//! can authorize a change. Retired notes retain identity without retaining text.

use super::*;
use serde_json::json;

const PAD_LIMIT: i64 = 20;
const ROW_LIMIT: i64 = 6000;
const CANDIDATES: usize = 4;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Note {
    pub(crate) note_id: String,
    pub(crate) source_message_id: String,
    pub(crate) source_revision: String,
    pub(crate) source_author_id: String,
    pub(crate) bot_id: String,
    pub(crate) person_id: Option<String>,
    pub(crate) kind: String,
    pub(crate) text: String,
    pub(crate) pinned: bool,
    pub(crate) expires_at: Option<i64>,
}

pub(crate) enum Mutation {
    Add {
        kind: String,
        text: String,
        person_id: Option<String>,
    },
    Pin,
    Resolve,
}

pub(crate) fn valid_note_text(text: &str) -> bool {
    !text.trim().is_empty()
        && text.chars().count() <= 300
        && !text
            .chars()
            .any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}'))
}

/// A forward, crosspost or foreign reference can have the same authored digest
/// as ordinary text. A journal observation of one must withdraw that source.
pub(crate) fn supported_reference(body: &Value) -> bool {
    const CROSSPOST_OR_SNAPSHOT: u64 = 1 | 2 | (1 << 14);
    body.get("reference_kind").is_none()
        && body.get("related_message_id").is_none()
        && body.get("flags").is_none_or(|flags| {
            flags
                .as_u64()
                .is_some_and(|f| f & CROSSPOST_OR_SNAPSHOT == 0)
        })
        && match body["type"].as_u64() {
            Some(0) => body["reply_to"].is_null(),
            Some(19) => body["reply_to"].as_str().is_some_and(valid_id),
            _ => false,
        }
}

pub(super) fn initialize(tx: &Transaction<'_>) -> Result<()> {
    if !tx.column_exists(None, "reply_targets", "note_revoked_id")? {
        tx.execute_batch("ALTER TABLE reply_targets ADD COLUMN note_revoked_id INTEGER;")?;
    }
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS scratchpad_notes (
            seq INTEGER PRIMARY KEY,
            note_id TEXT NOT NULL UNIQUE,
            guild_id TEXT NOT NULL, channel_id TEXT NOT NULL, session_id TEXT NOT NULL,
            source_message_id TEXT NOT NULL, source_revision TEXT NOT NULL, source_author_id TEXT NOT NULL,
            source_edited_at TEXT,
            bot_id TEXT NOT NULL, person_id TEXT, kind TEXT NOT NULL, text TEXT,
            add_send_id TEXT NOT NULL, added_at INTEGER NOT NULL, expires_at INTEGER,
            pin_send_id TEXT, pin_reply_to TEXT, pinned_at INTEGER,
            resolve_send_id TEXT, resolve_reply_to TEXT, retired_at INTEGER,
            state TEXT NOT NULL CHECK(state IN ('active','withdrawn','expired','resolved')),
            CHECK(person_id IS NULL OR person_id=source_author_id),
            CHECK((text IS NOT NULL)=(state='active')),
            CHECK((retired_at IS NULL)=(state='active'))
         );
         CREATE INDEX IF NOT EXISTS scratchpad_source
            ON scratchpad_notes(guild_id,channel_id,source_message_id);
         CREATE INDEX IF NOT EXISTS scratchpad_pad
            ON scratchpad_notes(guild_id,channel_id,session_id,person_id) WHERE state='active';
         CREATE INDEX IF NOT EXISTS scratchpad_expiry
            ON scratchpad_notes(expires_at) WHERE state='active' AND expires_at IS NOT NULL;
         CREATE INDEX IF NOT EXISTS scratchpad_retired
            ON scratchpad_notes(retired_at) WHERE retired_at IS NOT NULL;",
    )?;
    Ok(())
}

pub(super) fn prune(tx: &Transaction<'_>, now: i64) -> Result<()> {
    tx.execute(
        "UPDATE scratchpad_notes SET text=NULL, state='expired', retired_at=expires_at
         WHERE state='active' AND expires_at<=?1",
        [now],
    )?;
    // Every authority that could replay a retired mutation expires within
    // LIFETIME. Keep its ID longer for audit, including after offline periods.
    tx.execute(
        "DELETE FROM scratchpad_notes WHERE retired_at<=?1",
        [now.saturating_sub(RETENTION)],
    )?;
    Ok(())
}

pub(super) fn observe_source(
    tx: &Transaction<'_>,
    route: &Route,
    message: &str,
    revision: Option<&str>,
    author: Option<&str>,
    edited_at: Option<&str>,
    now: i64,
) -> Result<()> {
    // Withdrawal follows the physical Discord source across route remaps.
    // Keep the revocation on this exact admission if a duplicate event cannot
    // replace its envelope. A newly admitted revision gets a different ID.
    let hash = revision.map(|r| Sha256::digest(r.as_bytes()));
    tx.execute(
        "UPDATE reply_targets SET note_revoked_id=envelope_id WHERE note_revoked_id IS NOT envelope_id
         AND envelope_id IN (SELECT e.id FROM envelopes e LEFT JOIN envelope_details d ON d.id=e.id
            WHERE e.guild_id=?1 AND e.channel_id=?2 AND e.message_id=?3 AND e.event='create'
                AND e.expires_at>?6 AND (e.revision_hash IS NOT ?4 OR e.author_id IS NOT ?5)
                AND (?7 IS NULL OR d.edited_at IS NULL OR d.edited_at<=?7))",
        params![route.guild_id, route.channel_id, message, hash.as_deref(), author, now, edited_at],
    )?;
    tx.execute(
        "UPDATE scratchpad_notes SET state='withdrawn', text=NULL, retired_at=?6
         WHERE guild_id=?1 AND channel_id=?2 AND source_message_id=?3 AND state='active'
            AND (source_revision IS NOT ?4 OR source_author_id IS NOT ?5)
            AND (?7 IS NULL OR source_edited_at IS NULL OR source_edited_at<=?7)",
        params![
            route.guild_id,
            route.channel_id,
            message,
            revision,
            author,
            now,
            edited_at
        ],
    )?;
    Ok(())
}

fn read_note(row: &rusqlite::Row<'_>) -> rusqlite::Result<Note> {
    let expires_at: Option<i64> = row.get("expires_at")?;
    Ok(Note {
        note_id: row.get("note_id")?,
        source_message_id: row.get("source_message_id")?,
        source_author_id: row.get("source_author_id")?,
        source_revision: row.get("source_revision")?,
        bot_id: row.get("bot_id")?,
        person_id: row.get("person_id")?,
        kind: row.get("kind")?,
        text: row.get("text")?,
        pinned: expires_at.is_none(),
        expires_at,
    })
}

fn active_note(tx: &Transaction<'_>, route: &Route, id: &str) -> Result<Option<Note>> {
    Ok(tx
        .query_row(
            "SELECT * FROM scratchpad_notes WHERE note_id=?1 AND guild_id=?2 AND channel_id=?3
         AND session_id=?4 AND state='active'",
            params![
                id,
                route.guild_id,
                route.channel_id,
                route.session_id.to_string()
            ],
            read_note,
        )
        .optional()?)
}

fn reply_author(
    tx: &Transaction<'_>,
    route: &Route,
    parent: &str,
    send: &str,
) -> Result<Option<String>> {
    // New uncited posts may use an explicit source. Cited posts remain bound
    // to their citations. A legacy standalone or unlinked receipt grants nothing.
    Ok(tx.query_row(
        "SELECT p.author_id FROM outbound_entries a JOIN outbound_entries p ON p.position=a.receipt_position
         WHERE a.send_id=?1 AND a.guild_id=?2 AND a.channel_id=?3 AND a.session_id=?4
            AND a.state='posted' AND a.post_started=1 AND p.message_id IS NOT NULL
            AND (p.guild_id,p.channel_id,p.session_id)=(a.guild_id,a.channel_id,a.session_id)
            AND p.parent IS a.parent AND a.legacy_standalone_echo IS NULL
            AND EXISTS (SELECT 1 FROM reply_targets t JOIN envelopes e ON e.id=t.envelope_id
                WHERE e.guild_id=?2 AND e.channel_id=?3 AND e.session_id=?4 AND e.message_id=?5 AND t.is_bot=0)
            AND (NOT EXISTS (SELECT 1 FROM outbound_context WHERE position=a.position)
                 OR EXISTS (SELECT 1 FROM outbound_context WHERE position=a.position AND message_id=?5))",
        params![send, route.guild_id, route.channel_id, route.session_id.to_string(), parent],
        |row| row.get(0),
    ).optional()?)
}

fn refused(reason: &str) -> Value {
    json!({"state":"refused", "reason":reason})
}

fn add_note(
    tx: &Transaction<'_>,
    route: &Route,
    note: &Note,
    send_id: &str,
    now: i64,
) -> Result<Value> {
    let session = route.session_id.to_string();
    let added = json!({"state":"added","note_id":note.note_id});
    let replay = tx
        .query_row(
            "SELECT guild_id=?2 AND channel_id=?3 AND session_id=?4 AND source_message_id=?5
            AND source_revision=?6 AND source_author_id=?7 AND bot_id=?8 AND person_id IS ?9
            AND kind=?10 AND text IS ?11 AND add_send_id=?12 AND state='active'
         FROM scratchpad_notes WHERE note_id=?1",
            params![
                note.note_id,
                route.guild_id,
                route.channel_id,
                session,
                note.source_message_id,
                note.source_revision,
                note.source_author_id,
                note.bot_id,
                note.person_id,
                note.kind,
                note.text,
                send_id
            ],
            |r| r.get::<_, bool>(0),
        )
        .optional()?;
    if let Some(same) = replay {
        return Ok(if same { added } else { refused("invalid") });
    }
    // Count tombstones in the global limit. Nothing can evict a replay guard
    // or a pinned note to make room for new input.
    let inserted = tx.execute(
        "INSERT INTO scratchpad_notes(note_id,guild_id,channel_id,session_id,source_message_id,
            source_revision,source_author_id,bot_id,person_id,kind,text,add_send_id,added_at,expires_at,state,source_edited_at)
         SELECT ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,'active',?17
         WHERE (SELECT count(*) FROM scratchpad_notes) < ?15
            AND (SELECT count(*) FROM scratchpad_notes WHERE guild_id=?2 AND channel_id=?3
                 AND session_id=?4 AND person_id IS ?9 AND state='active') < ?16",
        params![
            note.note_id, route.guild_id, route.channel_id, session, note.source_message_id,
            note.source_revision, note.source_author_id, note.bot_id, note.person_id,
            note.kind, note.text, send_id, now, note.expires_at, ROW_LIMIT, PAD_LIMIT,
            latest_edit(tx, route, &note.source_message_id)?
        ],
    )?;
    Ok(if inserted == 1 {
        added
    } else {
        refused("unavailable")
    })
}

impl Journal {
    pub(crate) fn note_reply_author(
        &self,
        route: &Route,
        reply_to: &str,
        send_id: &str,
        now: i64,
    ) -> Result<Option<String>> {
        self.transaction(now, |tx| reply_author(tx, route, reply_to, send_id))
    }

    pub(crate) fn note_for_pin(
        &self,
        route: &Route,
        note_id: &str,
        now: i64,
    ) -> Result<Option<Note>> {
        self.transaction(now, |tx| active_note(tx, route, note_id))
    }

    /// Intake can withhold a duplicate create without creating a delivery
    /// envelope. It still invalidates notes that cite this Discord message.
    pub(crate) fn withdraw_scratchpad_message(
        &self,
        route: &Route,
        message_id: &str,
        observed_edit: Option<&str>,
        now: i64,
    ) -> Result<()> {
        ensure!(valid_id(message_id), "invalid scratchpad source");
        self.transaction(now, |tx| {
            let edited_at = edit_timestamp(tx, observed_edit)?;
            if edited_at.is_some() && edited_at < latest_edit(tx, route, message_id)? {
                return Ok(());
            }
            observe_source(tx, route, message_id, None, None, edited_at.as_deref(), now)
        })
    }

    /// A fresh REST lookup disproved this specific revision. An in-flight
    /// lookup for an older revision cannot withdraw a subsequently admitted one.
    pub(crate) fn withdraw_note_source(&self, route: &Route, note: &Note, now: i64) -> Result<()> {
        self.transaction(now, |tx| {
            let session = route.session_id.to_string();
            let hash = Sha256::digest(note.source_revision.as_bytes());
            tx.execute(
                "UPDATE reply_targets SET note_revoked_id=envelope_id WHERE envelope_id IN (
                    SELECT id FROM envelopes WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3
                        AND message_id=?4 AND revision_hash=?5 AND author_id=?6 AND expires_at>?7)",
                params![
                    route.guild_id,
                    route.channel_id,
                    session,
                    note.source_message_id,
                    &hash[..],
                    note.source_author_id,
                    now
                ],
            )?;
            tx.execute(
                "UPDATE scratchpad_notes SET state='withdrawn', text=NULL, retired_at=?7
                 WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3 AND source_message_id=?4
                    AND source_revision=?5 AND source_author_id=?6 AND state='active'",
                params![
                    route.guild_id,
                    route.channel_id,
                    session,
                    note.source_message_id,
                    note.source_revision,
                    note.source_author_id,
                    now
                ],
            )?;
            Ok(())
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn apply_note(
        &self,
        route: &Route,
        reply_to: &str,
        send_id: &str,
        note_id: &str,
        source_author: &str,
        source_revision: &str,
        change: Mutation,
        now: i64,
    ) -> Result<Value> {
        if outbound::checked_id(send_id).is_err()
            || outbound::checked_id(note_id).is_err()
            || !valid_id(reply_to)
            || !valid_id(source_author)
        {
            return Ok(refused("invalid"));
        }
        self.transaction(now, |tx| {
            let Some(bot) = reply_author(tx, route, reply_to, send_id)? else {
                return Ok(refused("unavailable"));
            };
            let Some(target) = outbound::target(tx, route, reply_to, now)? else {
                return Ok(refused("unavailable"));
            };
            if target.state != "active" {
                return Ok(refused(target.state));
            }
            let admitted: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM reply_targets t JOIN envelopes e ON e.id=t.envelope_id
                 WHERE e.id=?1 AND e.author_id=?2 AND t.is_bot=0 AND t.note_revoked_id IS NOT e.id)",
                params![target.id, source_author],
                |r| r.get(0),
            )?;
            if !admitted || !target.matches(source_revision) {
                return Ok(refused("stale"));
            }
            let (state, sql) = match change {
                Mutation::Add { kind, text, person_id } => {
                    if !matches!(kind.as_str(), "decision" | "open-question" | "note")
                        || !valid_note_text(&text)
                        || person_id.as_deref().is_some_and(|id| id != source_author)
                    {
                        return Ok(refused("invalid"));
                    }
                    let note = Note {
                        note_id: note_id.into(),
                        source_message_id: reply_to.into(),
                        source_revision: source_revision.into(),
                        source_author_id: source_author.into(),
                        bot_id: bot,
                        person_id,
                        kind,
                        text,
                        pinned: false,
                        expires_at: Some(now.saturating_add(RETENTION)),
                    };
                    return add_note(tx, route, &note, send_id, now);
                }
                Mutation::Pin => (
                    "pinned",
                    "UPDATE scratchpad_notes SET expires_at=NULL, pin_send_id=coalesce(pin_send_id,?1),
                        pin_reply_to=coalesce(pin_reply_to,?2), pinned_at=coalesce(pinned_at,?3)
                     WHERE note_id=?4 AND guild_id=?5 AND channel_id=?6 AND session_id=?7
                        AND bot_id=?8 AND state='active'",
                ),
                Mutation::Resolve => (
                    "resolved",
                    "UPDATE scratchpad_notes SET state='resolved', text=NULL, resolve_send_id=?1,
                        resolve_reply_to=?2, retired_at=coalesce(retired_at,?3)
                     WHERE note_id=?4 AND guild_id=?5 AND channel_id=?6 AND session_id=?7 AND bot_id=?8
                        AND (state='active' OR (state='resolved' AND resolve_send_id=?1 AND resolve_reply_to=?2))",
                ),
            };
            let updated = tx.execute(
                sql,
                params![send_id, reply_to, now, note_id, route.guild_id, route.channel_id,
                    route.session_id.to_string(), bot],
            )?;
            if updated == 0 {
                return Ok(refused("unavailable"));
            }
            Ok(json!({"state":state,"note_id":note_id}))
        })
    }

    pub(crate) fn note_candidates(
        &self,
        route: &Route,
        participants: &[&str],
        now: i64,
    ) -> Result<Vec<Note>> {
        self.transaction(now, |tx| {
            let mut stmt = tx.prepare(
                "SELECT * FROM scratchpad_notes WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3
                 AND state='active' AND (person_id IS NULL OR person_id IN (SELECT value FROM json_each(?4)))
                 ORDER BY (expires_at IS NULL) DESC, added_at DESC, seq DESC LIMIT ?5",
            )?;
            Ok(stmt.query_map(
                params![route.guild_id,route.channel_id,route.session_id.to_string(),serde_json::to_string(participants)?,CANDIDATES],
                read_note,
            )?.collect::<rusqlite::Result<_>>()?)
        })
    }

    pub(crate) fn confirm_notes(
        &self,
        route: &Route,
        candidates: &[Note],
        now: i64,
    ) -> Result<Vec<Note>> {
        self.transaction(now, |tx| {
            let mut confirmed = Vec::new();
            for candidate in candidates.iter().take(CANDIDATES) {
                if let Some(live) = active_note(tx, route, &candidate.note_id)?
                    && live == *candidate
                {
                    confirmed.push(live);
                }
            }
            Ok(confirmed)
        })
    }
}

#[cfg(test)]
mod tests;
