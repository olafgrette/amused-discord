pub mod config;
pub mod discord;
pub mod gateway;
pub mod intake;
pub mod journal;
pub mod message;
pub mod provider;

pub(crate) fn now_seconds() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock before Unix epoch")
        .as_secs() as i64
}
