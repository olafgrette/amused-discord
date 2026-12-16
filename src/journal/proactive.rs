//! Durable, route-bound opportunities for standalone posts in quiet channels.

use super::*;
use serde_json::json;

const BUSY_RECHECK: i64 = 60;
pub(crate) const QUIET_SECONDS: i64 = 30 * 60;
const DISCORD_EPOCH_MS: u64 = 1_420_070_400_000;

pub(crate) fn snowflake_millis(id: &str) -> Option<u64> {
    if !valid_id(id) {
        return None;
    }
    Some(DISCORD_EPOCH_MS + (id.parse::<u64>().ok()? >> 22))
}

pub(crate) enum ProactiveDispatch {
    Ready { expires_at: i64 },
    Stale,
    Expired,
}

#[derive(Debug, PartialEq)]
pub enum ProactiveReservation {
    Claimed { latest: Option<String> },
    Outcome(Value),
}

pub(super) fn initialize(tx: &Transaction<'_>) -> Result<()> {
    let backfill = !tx.table_exists(None, "proactive_activity")?;
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS proactive_activity (
            guild_id TEXT NOT NULL, channel_id TEXT NOT NULL, session_id TEXT NOT NULL,
            future_id TEXT NOT NULL, quiet_until INTEGER NOT NULL,
            PRIMARY KEY (guild_id, channel_id, session_id, future_id)
         ) WITHOUT ROWID;
         CREATE INDEX IF NOT EXISTS proactive_quiet_until ON proactive_activity(quiet_until);
         CREATE TABLE IF NOT EXISTS proactive_schedules (
            guild_id TEXT NOT NULL, channel_id TEXT NOT NULL, session_id TEXT NOT NULL,
            next_at INTEGER NOT NULL,
            PRIMARY KEY (guild_id, channel_id, session_id)
         ) WITHOUT ROWID;
         CREATE TABLE IF NOT EXISTS proactive_offers (
            id TEXT PRIMARY KEY NOT NULL,
            guild_id TEXT NOT NULL, channel_id TEXT NOT NULL, session_id TEXT NOT NULL,
            latest TEXT, issued_at INTEGER NOT NULL, expires_at INTEGER NOT NULL,
            state TEXT NOT NULL DEFAULT 'offered' CHECK (state IN ('offered','spent','revoked')),
            last_dispatch INTEGER
         ) WITHOUT ROWID;
         CREATE INDEX IF NOT EXISTS proactive_route_offers
            ON proactive_offers(guild_id,channel_id,session_id,expires_at);
         CREATE INDEX IF NOT EXISTS proactive_channel_dispatch
            ON proactive_offers(guild_id,channel_id,last_dispatch) WHERE last_dispatch IS NOT NULL;
         CREATE TABLE IF NOT EXISTS proactive_channel_charges (
            guild_id TEXT NOT NULL, channel_id TEXT NOT NULL, last_dispatch INTEGER NOT NULL,
            PRIMARY KEY (guild_id, channel_id)
         ) WITHOUT ROWID;
         CREATE INDEX IF NOT EXISTS proactive_offer_age ON proactive_offers(expires_at);",
    )?;
    if backfill {
        // A deleted or delivered create can predate the activity table and
        // still be inside the quiet window at the first check after upgrade.
        let cutoff = crate::now_seconds() - QUIET_SECONDS - 1;
        let mut history = tx.prepare(
            "SELECT guild_id,channel_id,session_id,message_id,queued_at FROM envelopes
             WHERE event IN ('create','posted','receipt') AND queued_at>=?1
             UNION ALL SELECT guild_id,channel_id,session_id,message_id,settled_at
             FROM outbound_entries WHERE message_id IS NOT NULL AND settled_at>=?1",
        )?;
        let mut rows = history.query([cutoff])?;
        while let Some(row) = rows.next()? {
            let route = Route {
                guild_id: row.get(0)?,
                channel_id: row.get(1)?,
                session_id: uuid::Uuid::try_parse(row.get_ref(2)?.as_str()?)?,
            };
            observe_create(tx, &route, Some(row.get_ref(3)?.as_str()?), row.get(4)?)?;
        }
    }
    // Older journals may retain a dispatch charge alongside a definite refusal.
    // Reconcile surviving evidence before either record can age out.
    tx.execute(
        "UPDATE proactive_offers SET last_dispatch=NULL WHERE last_dispatch IS NOT NULL
         AND EXISTS (SELECT 1 FROM outbound_entries
                     WHERE send_id=proactive_offers.id AND parent IS NULL AND state='refused')",
        [],
    )?;
    Ok(())
}

pub(super) fn observe_create(
    tx: &Transaction<'_>,
    route: &Route,
    id: Option<&str>,
    now: i64,
) -> Result<()> {
    // Round up because the journal clock has second precision. Missing and
    // future IDs count from observation time. Keep a future ID's first sighting
    // so replay cannot move that deadline when its timestamp becomes plausible.
    let observed = now.saturating_add(1);
    let created = id
        .and_then(snowflake_millis)
        .map(|ms| ms.div_ceil(1000) as i64)
        .unwrap_or(observed);
    let quiet_until = created.min(observed).saturating_add(QUIET_SECONDS);
    if quiet_until > now {
        // Normal snowflakes share one row per route. Only clock anomalies
        // require individual identities during journal retention.
        let future_id = id.filter(|_| created > observed).unwrap_or("");
        tx.execute(
            "INSERT INTO proactive_activity(guild_id,channel_id,session_id,future_id,quiet_until)
             SELECT ?1,?2,?3,?4,?5 WHERE NOT EXISTS (SELECT 1 FROM proactive_activity
                 WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3 AND future_id=?6)
             ON CONFLICT(guild_id,channel_id,session_id,future_id)
             DO UPDATE SET quiet_until=excluded.quiet_until WHERE quiet_until<excluded.quiet_until",
            params![
                route.guild_id,
                route.channel_id,
                route.session_id.to_string(),
                future_id,
                quiet_until,
                id
            ],
        )?;
    }
    Ok(())
}

pub(super) fn release_dispatch(tx: &Transaction<'_>, send_id: &str) -> Result<()> {
    tx.execute(
        "UPDATE proactive_offers SET last_dispatch=NULL WHERE id=?1 AND last_dispatch IS NOT NULL",
        [send_id],
    )?;
    Ok(())
}

pub(super) fn prune(tx: &Transaction<'_>, now: i64) -> Result<()> {
    let cutoff = now.saturating_sub(RETENTION);
    // An in-flight operation still owns its provisional charge. Once settled,
    // only the channel's latest charge is needed, even if its cooldown grows.
    tx.execute(
        "INSERT INTO proactive_channel_charges(guild_id,channel_id,last_dispatch)
         SELECT guild_id,channel_id,last_dispatch FROM proactive_offers o
         WHERE expires_at<=?1 AND last_dispatch IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM outbound_entries WHERE send_id=o.id AND state='pending')
         ON CONFLICT(guild_id,channel_id) DO UPDATE SET last_dispatch=excluded.last_dispatch
         WHERE last_dispatch<excluded.last_dispatch",
        [cutoff],
    )?;
    tx.execute(
        "DELETE FROM proactive_offers WHERE expires_at<=?1 AND (last_dispatch IS NULL OR
         NOT EXISTS (SELECT 1 FROM outbound_entries WHERE send_id=proactive_offers.id AND state='pending'))",
        [cutoff],
    )?;
    tx.execute(
        "DELETE FROM proactive_activity WHERE quiet_until<=?1",
        [cutoff],
    )?;
    Ok(())
}

fn recent_create(tx: &Transaction<'_>, route: &Route, now: i64) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM proactive_activity WHERE guild_id=?1
         AND channel_id=?2 AND session_id=?3 AND quiet_until>?4)",
        params![
            route.guild_id,
            route.channel_id,
            route.session_id.to_string(),
            now
        ],
        |r| r.get(0),
    )?)
}

fn busy(tx: &Transaction<'_>, route: &Route) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM envelopes
         WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3 AND body IS NOT NULL)",
        params![
            route.guild_id,
            route.channel_id,
            route.session_id.to_string()
        ],
        |r| r.get(0),
    )?)
}

fn cooling_down(
    tx: &Transaction<'_>,
    route: &Route,
    except: Option<&str>,
    cooldown_seconds: i64,
    now: i64,
) -> Result<bool> {
    ensure!(cooldown_seconds >= 0, "negative proactive cooldown");
    if cooldown_seconds == 0 {
        return Ok(false);
    }
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM proactive_offers
         WHERE guild_id=?1 AND channel_id=?2 AND last_dispatch>?3 AND id IS NOT ?4
         UNION ALL SELECT 1 FROM proactive_channel_charges
         WHERE guild_id=?1 AND channel_id=?2 AND last_dispatch>?3)",
        params![
            route.guild_id,
            route.channel_id,
            now.saturating_sub(cooldown_seconds),
            except
        ],
        |r| r.get(0),
    )?)
}

impl Journal {
    pub(crate) fn observe_withheld_create(
        &self,
        route: &Route,
        id: Option<&str>,
        now: i64,
    ) -> Result<()> {
        self.transaction(now, |tx| observe_create(tx, route, id, now))
    }

    pub(crate) fn proactive_deadline(&self, route: &Route, initial: i64) -> Result<i64> {
        let mut db = self.db()?;
        let tx = db.transaction()?;
        let session = route.session_id.to_string();
        tx.execute(
            "INSERT INTO proactive_schedules(guild_id,channel_id,session_id,next_at)
             VALUES (?1,?2,?3,?4) ON CONFLICT DO NOTHING",
            params![route.guild_id, route.channel_id, session, initial],
        )?;
        let due = tx.query_row(
            "SELECT next_at FROM proactive_schedules WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3",
            params![route.guild_id, route.channel_id, session], |r| r.get(0),
        )?;
        tx.commit()?;
        Ok(due)
    }

    pub fn reconcile_proactive_routes(&self, enabled: &[&Route], now: i64) -> Result<()> {
        self.transaction(now, |tx| {
            // Schedules persist through arbitrary downtime for configured routes.
            // Removing an opt-in revokes the grant but retains the channel cooldown.
            tx.execute_batch("CREATE TEMP TABLE enabled_proactive_routes (
                guild_id TEXT NOT NULL, channel_id TEXT NOT NULL, session_id TEXT NOT NULL,
                PRIMARY KEY(guild_id,channel_id,session_id)
            ) WITHOUT ROWID;")?;
            {
                let mut add = tx.prepare("INSERT INTO temp.enabled_proactive_routes VALUES (?1,?2,?3)
                    ON CONFLICT DO NOTHING")?;
                for r in enabled {
                    add.execute(params![r.guild_id, r.channel_id, r.session_id.to_string()])?;
                }
            }
            tx.execute_batch(
                "DELETE FROM proactive_schedules AS s WHERE NOT EXISTS (
                    SELECT 1 FROM temp.enabled_proactive_routes e WHERE
                    (e.guild_id,e.channel_id,e.session_id)=(s.guild_id,s.channel_id,s.session_id));
                 UPDATE proactive_offers AS o SET state='revoked' WHERE state<>'revoked' AND NOT EXISTS (
                    SELECT 1 FROM temp.enabled_proactive_routes e WHERE
                    (e.guild_id,e.channel_id,e.session_id)=(o.guild_id,o.channel_id,o.session_id));
                 DROP TABLE temp.enabled_proactive_routes;",
            )?;
            Ok(())
        })
    }

    pub fn take_proactive_tick(
        &self,
        route: &Route,
        now: i64,
        next_at: i64,
    ) -> Result<(bool, i64)> {
        ensure!(next_at > now, "next proactive check must be in the future");
        self.transaction(now, |tx| {
            let session = route.session_id.to_string();
            let due: Option<i64> = tx.query_row(
                "SELECT next_at FROM proactive_schedules WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3",
                params![route.guild_id, route.channel_id, session], |r| r.get(0),
            ).optional()?;
            if let Some(due) = due && due > now {
                return Ok((false, due));
            }
            let busy = due.is_some() && busy(tx, route)?;
            let next = if busy { next_at.min(now.saturating_add(BUSY_RECHECK)) } else { next_at };
            tx.execute(
                "INSERT INTO proactive_schedules(guild_id,channel_id,session_id,next_at) VALUES (?1,?2,?3,?4)
                 ON CONFLICT(guild_id,channel_id,session_id) DO UPDATE SET next_at=excluded.next_at",
                params![route.guild_id, route.channel_id, session, next],
            )?;
            Ok((due.is_some() && !busy && !recent_create(tx, route, now)?, next))
        })
    }

    pub fn offer_proactive(
        &self,
        route: &Route,
        id: &str,
        latest: Option<&str>,
        cooldown_seconds: i64,
        now: i64,
    ) -> Result<bool> {
        outbound::checked_id(id)?;
        ensure!(latest.is_none_or(valid_id), "invalid latest message ID");
        let expires = now
            .checked_add(PROACTIVE_TTL)
            .context("invalid proactive expiry")?;
        self.transaction(now, |tx| {
            if busy(tx, route)? || recent_create(tx, route, now)? || cooling_down(tx, route, None, cooldown_seconds, now)? {
                return Ok(false);
            }
            Ok(tx.execute(
                "INSERT INTO proactive_offers(id,guild_id,channel_id,session_id,latest,issued_at,expires_at)
                 SELECT ?1,?2,?3,?4,?5,?6,?7
                 WHERE NOT EXISTS(SELECT 1 FROM outbound_entries WHERE send_id=?1)
                 AND NOT EXISTS(SELECT 1 FROM proactive_offers
                   WHERE guild_id=?2 AND channel_id=?3 AND session_id=?4 AND expires_at>?6 AND state<>'revoked')
                 ON CONFLICT(id) DO NOTHING",
                params![id, route.guild_id, route.channel_id, route.session_id.to_string(), latest, now, expires],
            )? == 1)
        })
    }

    pub fn reserve_proactive(
        &self,
        route: &Route,
        id: &str,
        text: &str,
        now: i64,
    ) -> Result<ProactiveReservation> {
        outbound::checked_id(id)?;
        let digest = Sha256::digest(text.as_bytes());
        self.transaction(now, |tx| {
            if let Some(prior) = outbound::prior_send(tx, route, None, id, &digest, &[])? {
                return Ok(ProactiveReservation::Outcome(prior));
            }
            let session = route.session_id.to_string();
            let offer = tx.query_row(
                "SELECT latest, issued_at<=?5 AND ?5<expires_at AND state='offered' FROM proactive_offers
                 WHERE id=?1 AND guild_id=?2 AND channel_id=?3 AND session_id=?4",
                params![id, route.guild_id, route.channel_id, session, now],
                |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, bool>(1)?)),
            ).optional()?;
            let Some((latest, live)) = offer else {
                return Ok(ProactiveReservation::Outcome(json!({"state":"refused","reason":"invalid"})));
            };
            if !live {
                return Ok(ProactiveReservation::Outcome(json!({"state":"refused","reason":"expired"})));
            }
            // The offer and settled attempt have different purge deadlines.
            // Keep the offer spent even if the attempt has already been pruned.
            tx.execute("UPDATE proactive_offers SET state='spent' WHERE id=?1", [id])?;
            tx.execute(
                "INSERT INTO outbound_entries(guild_id,channel_id,session_id,send_id,digest,state,result)
                 VALUES (?1,?2,?3,?4,?5,'pending','{\"state\":\"pending\"}')",
                params![route.guild_id, route.channel_id, session, id, &digest[..]],
            )?;
            Ok(ProactiveReservation::Claimed { latest })
        })
    }

    pub(crate) fn dispatch_proactive_post(
        &self,
        route: &Route,
        id: &str,
        cooldown_seconds: i64,
        clock: impl Fn() -> i64,
    ) -> Result<ProactiveDispatch> {
        self.transaction(clock(), |tx| {
            // The journal mutex, SQLite write lock, and pruning can all wait.
            let now = clock();
            if busy(tx, route)? || recent_create(tx, route, now)? {
                return Ok(ProactiveDispatch::Stale);
            }
            if cooling_down(tx, route, Some(id), cooldown_seconds, now)? {
                return Ok(ProactiveDispatch::Expired);
            }
            let started = tx.execute(
                "UPDATE outbound_entries SET post_started=1
                 WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3 AND send_id=?4
                 AND parent IS NULL AND state='pending' AND post_started=0
                 AND EXISTS(SELECT 1 FROM proactive_offers
                    WHERE guild_id=?1 AND channel_id=?2 AND session_id=?3 AND id=?4
                    AND state='spent' AND issued_at<=?5 AND expires_at>?5)",
                params![
                    route.guild_id,
                    route.channel_id,
                    route.session_id.to_string(),
                    id,
                    now
                ],
            )? == 1;
            if !started {
                return Ok(ProactiveDispatch::Expired);
            }
            let expires_at = tx.query_row(
                "UPDATE proactive_offers SET last_dispatch=?2 WHERE id=?1 RETURNING expires_at",
                params![id, now],
                |r| r.get(0),
            )?;
            Ok(ProactiveDispatch::Ready { expires_at })
        })
    }
}

#[cfg(test)]
mod tests;
