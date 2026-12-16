//! Account changes have no channel, message nonce or Gateway receipt.
use super::*;
use serde_json::json;

impl Journal {
    pub(crate) fn prior_avatar(
        &self,
        id: &str,
        path_hash: &[u8; 32],
        now: i64,
    ) -> Result<Option<(String, Value)>> {
        self.transaction(now, |tx| {
            let row = tx
                .query_row(
                    "SELECT bot_id, path_sha256 = ?2, outcome
                     FROM avatar_changes WHERE change_id = ?1",
                    params![id, path_hash],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, bool>(1)?,
                            r.get::<_, Option<String>>(2)?,
                        ))
                    },
                )
                .optional()?;
            let Some((bot, same_path, outcome)) = row else {
                return Ok(None);
            };
            let result = match (same_path, outcome) {
                (false, _) => json!({"state":"refused","reason":"invalid"}),
                (true, None) => json!({"state":"unknown","change_id":id}),
                (true, Some(stored)) => serde_json::from_str(&stored)?,
            };
            Ok(Some((bot, result)))
        })
    }

    // Commit before the first PATCH. A lost response, cancellation or crash leaves
    // a permanent unknown for this ID until retention expires.
    pub(crate) fn start_avatar(
        &self,
        id: &str,
        bot: &str,
        path_hash: &[u8; 32],
        image_hash: &[u8; 32],
        now: i64,
    ) -> Result<()> {
        self.db()?.execute(
            "INSERT INTO avatar_changes(change_id, bot_id, path_sha256, image_sha256, started_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![id, bot, path_hash, image_hash, now],
        )?;
        Ok(())
    }

    pub(crate) fn finish_avatar(&self, id: &str, outcome: &Value) -> Result<()> {
        let changed = self.db()?.execute(
            "UPDATE avatar_changes SET outcome = ?2 WHERE change_id = ?1 AND outcome IS NULL",
            params![id, outcome.to_string()],
        )?;
        ensure!(changed == 1, "missing avatar reservation");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn existing_journal_gains_crash_safe_avatar_replay_for_seven_days() {
        let root = tempfile::tempdir().unwrap();
        let state = root.path().join("state");
        // Recreate a schema 7 database from before profile changes.
        let empty = Journal::open(&state).unwrap();
        empty
            .db()
            .unwrap()
            .execute_batch("DROP TABLE avatar_changes;")
            .unwrap();
        let journal = empty.reopen_for_test(&state);
        let now = 100;
        let id = "6f74ea6f-6ec6-40d4-80a1-8d032df1a6c9";
        journal
            .start_avatar(id, "42", &[1; 32], &[2; 32], now)
            .unwrap();
        let journal = journal.reopen_for_test(&state);
        assert!(
            journal
                .start_avatar(id, "42", &[1; 32], &[3; 32], now + 1)
                .is_err()
        );
        assert_eq!(
            journal
                .prior_avatar(id, &[1; 32], now + RETENTION - 1)
                .unwrap(),
            Some(("42".to_owned(), json!({"state":"unknown","change_id":id})))
        );
        journal.maintain(now + RETENTION).unwrap();
        assert!(
            journal
                .prior_avatar(id, &[1; 32], now + RETENTION)
                .unwrap()
                .is_none()
        );
    }
}
