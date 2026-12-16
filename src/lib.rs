pub mod config;
pub mod discord;
pub mod gateway;
pub mod intake;
pub mod journal;
mod media;
pub mod message;
pub mod provider;
mod uploads;
mod vm_source;

pub(crate) fn now_seconds() -> i64 {
    now_micros() / 1_000_000
}

pub(crate) fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock before Unix epoch")
        .as_micros()
        .try_into()
        .expect("clock beyond Unix microsecond range")
}
