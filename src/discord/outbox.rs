use super::{Failure, Result};
use crate::config::valid_vm_path;
use crate::media::{ImageError, PreparedImage};
use crate::vm_source::{InvalidImageSource, VmSource};
use serde::Deserialize;
use tokio::sync::Semaphore;
use tokio::time::Instant;

// Keep the permit from VM download through the last authenticated write.
pub(super) static IMAGE_STAGING: Semaphore = Semaphore::const_new(2);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Source<'a> {
    pub(super) vm_path: &'a str,
}

impl Source<'_> {
    pub(super) fn in_scope(&self, scope: &str, outbox: &str) -> bool {
        let prefix = format!("workspace/amused-discord/outbox/{scope}/{outbox}/");
        valid_vm_path(self.vm_path)
            && self
                .vm_path
                .strip_prefix(&prefix)
                .is_some_and(|name| !name.contains('/'))
    }

    pub(super) async fn prepare(
        &self,
        vm: &dyn VmSource,
        deadline: Instant,
    ) -> Result<PreparedImage> {
        let bytes = vm.read(self.vm_path, deadline).await.map_err(|error| {
            if error.is::<InvalidImageSource>() {
                Failure::Invalid
            } else {
                Failure::Unavailable
            }
        })?;
        crate::media::prepare(bytes, false)
            .await
            .map_err(|error| match error {
                ImageError::DownloadFailed => Failure::Unavailable,
                ImageError::Unsupported | ImageError::TooLarge => Failure::Invalid,
            })
    }
}
