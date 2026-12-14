use serde_json::{Value, json};

use super::{Activity, MAX_ID_BYTES, MAX_SUBJECTS};

const SESSION: &str = "mapped-side-chat";

fn event(name: &str, mut payload: Value) -> Value {
    payload["session_id"] = json!(SESSION);
    payload["is_thread"] = json!(true);
    json!({ "type": "event", "event": name, "payload": payload })
}

fn agent(id: &str, code: &str) -> Value {
    event(
        "agent.status",
        json!({ "agent_id": id, "activity_code": code }),
    )
}

fn task(id: &str, status: &str, children: Option<u64>) -> Value {
    let mut payload =
        json!({ "task_id": id, "status": status, "agent_id": "root", "root_agent_id": "root" });
    if let Some(count) = children {
        payload["active_subagent_count"] = json!(count);
    }
    event("task.status", payload)
}

fn numbered(mut event: Value, seq: u64) -> Value {
    event["seq"] = json!(seq);
    event
}

fn check(activity: &mut Activity, event: Value, busy: bool) {
    activity.update(SESSION, &event);
    assert_eq!(activity.busy(), busy, "{event}");
}

#[test]
fn root_snapshots_child_task_and_completion() {
    let child = |status| {
        let mut event = task("child-task", status, None);
        event["payload"]["agent_id"] = json!("child");
        event
    };
    let mut activity = Activity::default();
    check(&mut activity, agent("root", "online"), false);
    check(
        &mut activity,
        task("root-task", "completed", Some(0)),
        false,
    );
    check(&mut activity, task("root-task", "running", Some(0)), true);
    check(&mut activity, agent("root", "working"), true);
    check(&mut activity, child("pending_init"), true);
    check(&mut activity, task("root-task", "running", Some(1)), true);
    check(&mut activity, child("running"), true);
    check(&mut activity, agent("root", "waiting_for_subagents"), true);
    check(&mut activity, task("root-task", "completed", Some(1)), true);
    check(&mut activity, agent("root", "idle"), true);
    check(&mut activity, task("root-task", "completed", Some(0)), true);
    check(&mut activity, child("completed"), false);
}

#[test]
fn delegated_snapshot_needs_no_start_and_only_its_own_zero_clears_it() {
    let mut activity = Activity::default();
    check(&mut activity, task("parent", "completed", Some(2)), true);
    check(&mut activity, task("sibling", "completed", Some(0)), true);
    check(&mut activity, task("parent", "completed", None), true);
    check(&mut activity, task("parent", "completed", Some(0)), false);
    check(&mut activity, task("parent", "running", Some(2)), true);
    check(&mut activity, task("parent", "running", Some(0)), true);
    check(&mut activity, task("parent", "failed", None), false);

    for (count, busy) in [(json!(1), true), (json!("0"), true), (json!(0), false)] {
        let update = event(
            "task.status",
            json!({"task_id":"parent","active_subagent_count":count}),
        );
        check(&mut activity, update, busy);
    }
}

#[test]
fn agent_status_and_task_ids_are_independent() {
    let mut activity = Activity::default();
    check(&mut activity, agent("root", "working"), true);
    check(&mut activity, agent("child", "thinking"), true);
    check(&mut activity, agent("root", "online"), true);
    check(&mut activity, task("child", "completed", Some(0)), true);
    check(&mut activity, agent("child", "online"), false);

    check(&mut activity, task("a", "running", None), true);
    check(&mut activity, task("b", "running", None), true);
    check(&mut activity, task("unrelated", "completed", None), true);
    check(&mut activity, task("a", "failed", None), true);
    check(&mut activity, task("b", "canceled", None), false);
}

#[test]
fn known_activity_codes_and_terminal_variants() {
    let mut activity = Activity::default();
    for code in [
        "working",
        "responding",
        "thinking",
        "researching",
        "planning",
        "listening",
        "speaking",
        "processing",
        "generating",
        "executing",
        "making_something",
    ] {
        check(&mut activity, agent("root", code), true);
        check(&mut activity, agent("root", "online"), false);
    }
    for code in [
        "idle",
        "online",
        "completed",
        "failed",
        "errored",
        "cancelled",
        "canceled",
        "needs_approval",
        "out_of_credits",
        "blocked",
        "awaiting_user",
    ] {
        check(&mut activity, agent("root", "working"), true);
        check(&mut activity, agent("root", code), false);
        check(&mut activity, task("a", "running", None), true);
        check(&mut activity, task("a", code, Some(0)), false);
    }
    check(&mut activity, agent("root", "working"), true);
    check(&mut activity, agent("root", "waiting_for_subagents"), false);
}

#[test]
fn malformed_unrelated_and_decorative_fields_have_no_effect() {
    let mut activity = Activity::default();
    let oversized = "x".repeat(MAX_ID_BYTES + 1);
    for invalid in [
        json!({"method":"chat.event","params":{"event":agent("a", "working")}}),
        event("tasks.updated", json!({"task_id":"a","status":"running"})),
        event(
            "message.assistant",
            json!({"agent_id":"a","activity_code":"working"}),
        ),
        event("agent.status", json!({"activity_code":"working"})),
        event(
            "agent.status",
            json!({"agent_id":"a","status":"running","active_subagent_count":1}),
        ),
        event(
            "agent.status",
            json!({"agent_id":"a","activity_text":"Working","decoration":"working"}),
        ),
        event("agent.status", json!({"agent_id":"a","activity_code":true})),
        event(
            "task.status",
            json!({"agent_id":"a","root_agent_id":"r","status":"running","active_subagent_count":1}),
        ),
        event(
            "task.status",
            json!({"task_id":"a","activity_code":"working"}),
        ),
        agent("   ", "working"),
        agent(&oversized, "working"),
        agent("a", "brand_new_code"),
        task(&oversized, "running", Some(1)),
        task("a", "new_status", None),
    ] {
        check(&mut activity, invalid, false);
    }
    for invalid in [json!("1"), json!(true), json!(-1), json!(1.25), Value::Null] {
        check(
            &mut activity,
            event(
                "task.status",
                json!({"task_id":"a","active_subagent_count":invalid}),
            ),
            false,
        );
    }
    check(&mut activity, agent("a", "working"), true);
    check(&mut activity, agent("a", "unknown"), true);
    check(&mut activity, agent("a", "idle"), false);
}

#[test]
fn side_chat_identity_must_match_at_every_supplied_level() {
    let mut activity = Activity::default();
    for (key, value) in [
        ("session_id", json!("foreign")),
        ("session_id", Value::Null),
        ("is_thread", json!(false)),
        ("is_thread", json!("true")),
    ] {
        for level in ["event", "payload"] {
            let mut input = agent("root", "working");
            if level == "event" {
                input[key] = value.clone();
            } else {
                input["payload"][key] = value.clone();
            }
            check(&mut activity, input, false);
        }
    }
    let mut input = agent("root", "working");
    let payload = input["payload"].as_object_mut().unwrap();
    payload.remove("session_id");
    payload.remove("is_thread");
    check(&mut activity, input.clone(), false);
    input["session_id"] = json!(SESSION);
    check(&mut activity, input, true);
}

#[test]
fn sequence_rejects_duplicates_and_reordering_within_one_subscription() {
    let mut activity = Activity::default();
    check(&mut activity, numbered(agent("a", "working"), 10), true);
    check(&mut activity, numbered(agent("a", "idle"), 9), true);
    check(
        &mut activity,
        numbered(task("a", "running", None), 10),
        true,
    );
    check(&mut activity, numbered(agent("a", "idle"), 11), false);
    check(&mut activity, numbered(agent("a", "working"), 10), false);
    check(
        &mut activity,
        numbered(task("b", "running", None), 11),
        false,
    );
    let mut foreign = numbered(agent("a", "working"), 99);
    foreign["payload"]["session_id"] = json!("other");
    check(&mut activity, foreign, false);
    for seq in [json!("99"), json!(-1), json!(99.5), Value::Null] {
        let mut invalid = agent("a", "working");
        invalid["seq"] = seq;
        check(&mut activity, invalid, false);
    }
    check(&mut activity, numbered(agent("a", "executing"), 12), true);
    check(&mut activity, agent("a", "idle"), false);
}

#[test]
fn reconnect_starts_idle_and_accepts_fresh_snapshots() {
    let mut activity = Activity::default();
    check(&mut activity, numbered(agent("a", "working"), 1000), true);
    check(
        &mut activity,
        numbered(task("old", "running", Some(1)), 1001),
        true,
    );
    let mut reconnected = Activity::default();
    assert!(!reconnected.busy());
    check(&mut reconnected, numbered(agent("a", "online"), 1), false);
    check(
        &mut reconnected,
        numbered(task("new", "completed", Some(1)), 2),
        true,
    );
    check(
        &mut reconnected,
        numbered(task("new", "completed", Some(0)), 3),
        false,
    );
}

#[test]
fn capacity_limits_admission_and_releases_completed_subjects() {
    let mut activity = Activity::default();
    for n in 0..=MAX_SUBJECTS {
        let id = n.to_string();
        activity.update(SESSION, &agent(&id, "working"));
        activity.update(SESSION, &task(&id, "running", Some(1)));
    }
    for n in 0..MAX_SUBJECTS {
        let id = n.to_string();
        activity.update(SESSION, &task(&id, "completed", Some(0)));
        activity.update(SESSION, &agent(&id, "online"));
    }
    assert!(!activity.busy());
    check(&mut activity, task("fresh", "running", None), true);
}
