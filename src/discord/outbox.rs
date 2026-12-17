use super::{Failure, Result};
use crate::config::valid_vm_path;
use crate::journal::StagedUpload;
use crate::media::{ImageError, MAX_SOURCE_BYTES, PreparedImage};
use crate::vm_source::{InvalidFileSource, VmSource};
use serde::Deserialize;
use tokio::io::AsyncReadExt;
use tokio::sync::Semaphore;
use tokio::time::Instant;

mod file;
pub(super) use file::Spool;

// Keep the permit from VM download through the last authenticated write.
pub(super) static FILE_STAGING: Semaphore = Semaphore::const_new(2);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Source<'a> {
    pub(super) vm_path: &'a str,
}

fn source_failure(error: anyhow::Error) -> Failure {
    if error.is::<InvalidFileSource>() {
        Failure::Invalid
    } else {
        Failure::Unavailable
    }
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

    // Only avatar changes need a bounded, cleaned still image.
    pub(super) async fn prepare(
        &self,
        vm: &dyn VmSource,
        deadline: Instant,
    ) -> Result<PreparedImage> {
        let bytes = vm
            .read(self.vm_path, deadline)
            .await
            .map_err(source_failure)?
            .drain(deadline, |reader| async move {
                let mut bytes = Vec::new();
                let n = reader
                    .take(MAX_SOURCE_BYTES as u64 + 1)
                    .read_to_end(&mut bytes)
                    .await?;
                anyhow::ensure!(n <= MAX_SOURCE_BYTES, InvalidFileSource);
                Ok((bytes, n as u64))
            })
            .await
            .map_err(source_failure)?;
        crate::media::prepare(bytes, false)
            .await
            .map_err(|error| match error {
                ImageError::DownloadFailed => Failure::Unavailable,
                ImageError::Unsupported | ImageError::TooLarge => Failure::Invalid,
            })
    }

    pub(super) async fn prepare_post(
        &self,
        vm: &dyn VmSource,
        deadline: Instant,
    ) -> Result<(Spool, StagedUpload)> {
        let name = self.vm_path.rsplit('/').next().unwrap();
        let ext = name
            .trim_end_matches(['.', ' '])
            .rsplit_once('.')
            .map_or("", |(_, ext)| ext)
            .trim()
            .to_ascii_lowercase();
        vm.read(self.vm_path, deadline)
            .await
            .map_err(source_failure)?
            .drain(deadline, |reader| file::stage(reader, &ext))
            .await
            .map_err(source_failure)
    }
}
