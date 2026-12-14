use std::collections::HashSet;

use serde_json::Value;

// Match the pinned SDK's bounds on identifiers. Keep only subjects that are
// busy. At capacity, existing subjects can still update and finish.
const MAX_SUBJECTS: usize = 256;
const MAX_ID_BYTES: usize = 512;

/// Latest status snapshots for one ready side-chat subscription.
#[derive(Default)]
pub(super) struct Activity {
    agents: HashSet<String>,
    running_tasks: HashSet<String>,
    tasks_with_children: HashSet<String>,
    last_seq: Option<u64>,
}

impl Activity {
    pub(super) fn busy(&self) -> bool {
        !self.agents.is_empty()
            || !self.running_tasks.is_empty()
            || !self.tasks_with_children.is_empty()
    }

    pub(super) fn update(&mut self, session: &str, event: &Value) {
        let payload = &event["payload"];
        if event["type"] != "event" || !in_session(session, event, payload) {
            return;
        }

        // Agent and task statuses share the live sequence domain. Transcripts
        // have a separate counter. Unnumbered snapshots arrive in stream order.
        let seq = match event.get("seq") {
            None => None,
            Some(value) => match value.as_u64() {
                Some(seq) if self.last_seq.is_none_or(|last| seq > last) => Some(seq),
                _ => return,
            },
        };

        match event["event"].as_str() {
            Some("agent.status") => {
                let Some(id) = subject_id(&payload["agent_id"]) else {
                    return;
                };
                let Some(active) = payload["activity_code"].as_str().and_then(agent_active) else {
                    return;
                };
                set_active(&mut self.agents, id, active);
            }
            Some("task.status") => {
                let Some(id) = subject_id(&payload["task_id"]) else {
                    return;
                };
                let running = match payload["status"].as_str() {
                    Some("running") => Some(true),
                    Some(code) if inactive(code) || code == "pending_init" => Some(false),
                    _ => None,
                };
                let children = payload["active_subagent_count"].as_u64().map(|n| n > 0);
                if running.is_none() && children.is_none() {
                    return;
                }
                // A terminal parent can still have active children. An omitted
                // field leaves its last observation intact for this task.
                if let Some(running) = running {
                    set_active(&mut self.running_tasks, id, running);
                }
                if let Some(children) = children {
                    set_active(&mut self.tasks_with_children, id, children);
                }
            }
            _ => return,
        }
        if seq.is_some() {
            self.last_seq = seq;
        }
    }
}

fn set_active(subjects: &mut HashSet<String>, id: &str, active: bool) {
    if !active {
        subjects.remove(id);
    } else if subjects.len() < MAX_SUBJECTS && !subjects.contains(id) {
        subjects.insert(id.to_owned());
    }
}

fn agent_active(code: &str) -> Option<bool> {
    // musegadget.muse_turn._ACTIVITY_CODES plus the gadget SDK's documented
    // making_something presence code.
    match code {
        "working" | "responding" | "thinking" | "researching" | "planning" | "listening"
        | "speaking" | "processing" | "generating" | "executing" | "making_something" => Some(true),
        // The root has stopped working. Its task's child count and each
        // child's own status track the delegated work through completion.
        "waiting_for_subagents" => Some(false),
        _ if inactive(code) => Some(false),
        _ => None,
    }
}

fn inactive(code: &str) -> bool {
    matches!(
        code,
        "idle"
            | "online"
            | "completed"
            | "failed"
            | "errored"
            | "cancelled"
            | "canceled"
            | "needs_approval"
            | "out_of_credits"
            | "blocked"
            | "awaiting_user"
    )
}

fn subject_id(value: &Value) -> Option<&str> {
    value
        .as_str()
        .filter(|id| id.len() <= MAX_ID_BYTES && !id.trim().is_empty())
}

fn in_session(session: &str, event: &Value, payload: &Value) -> bool {
    // The SDK also checks the subscription ID, session ID and main=false on
    // the broker envelope. Inner events can put their session ID at either level.
    let scopes = [event, payload];
    !session.is_empty()
        && scopes.iter().any(|scope| scope["session_id"] == session)
        && scopes.iter().all(|scope| {
            scope.get("session_id").is_none_or(|id| id == session)
                && scope.get("is_thread").is_none_or(|flag| flag == true)
        })
}

#[cfg(test)]
mod tests;
