use std::fmt;

use amused_sdk::{BoxFuture, Client, TransferError, TransferOpenParams};
use anyhow::{Result, ensure};
use tokio::io::AsyncReadExt;
use tokio::time::{Instant, timeout_at};

use crate::config::valid_id;
use crate::media::MAX_SOURCE_BYTES;

#[derive(Debug)]
pub(crate) struct InvalidImageSource;

impl fmt::Display for InvalidImageSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid VM image source")
    }
}

impl std::error::Error for InvalidImageSource {}

fn source_error(error: TransferError) -> anyhow::Error {
    if let TransferError::Rejected(rpc) = &error
        && rpc.data.as_ref().and_then(|data| data["kind"].as_str()) == Some("invalid_target")
    {
        return InvalidImageSource.into();
    }
    error.into()
}

fn attachment_destination(path: &str) -> bool {
    let Some((ids, digest)) = path
        .strip_prefix("workspace/amused-discord/inbox/")
        .and_then(|suffix| suffix.rsplit_once('/'))
    else {
        return false;
    };
    ids.split('/').count() == 3
        && ids.split('/').all(valid_id)
        && digest.len() == 64
        && digest
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

#[derive(Debug)]
pub(crate) enum AttachmentUploadError {
    Refused,
    Unconfirmed,
}

impl From<TransferError> for AttachmentUploadError {
    fn from(error: TransferError) -> Self {
        match error {
            TransferError::NotDispatched(_) => Self::Refused,
            // AMuseD returns OPEN_ERROR before it hands the upload pipe to the client.
            TransferError::Rejected(rpc) if rpc.code == -32010 => Self::Refused,
            _ => Self::Unconfirmed,
        }
    }
}

pub(crate) trait VmSource: Sync {
    fn read<'a>(&'a self, path: &'a str, deadline: Instant) -> BoxFuture<'a, Result<Vec<u8>>>;

    fn write_attachment<'a>(
        &'a self,
        path: &'a str,
        bytes: &'a [u8],
        deadline: Instant,
    ) -> BoxFuture<'a, Result<(), AttachmentUploadError>>;
}

impl VmSource for Client {
    fn read<'a>(&'a self, path: &'a str, deadline: Instant) -> BoxFuture<'a, Result<Vec<u8>>> {
        Box::pin(async move {
            let params = TransferOpenParams::vm_download(path, None);
            let mut transfer = self
                .begin_transfer(params, deadline)
                .await
                .map_err(source_error)?;
            let reader = transfer
                .open()
                .await
                .map_err(source_error)?
                .into_pipe_reader()?;
            // The VM can finish its transfer while the pipe still holds bytes.
            // Require both EOF and a matching receipt before using the image.
            let drain = async {
                let mut bytes = Vec::new();
                reader
                    .take(MAX_SOURCE_BYTES as u64 + 1)
                    .read_to_end(&mut bytes)
                    .await?;
                ensure!(bytes.len() <= MAX_SOURCE_BYTES, InvalidImageSource);
                Ok::<_, anyhow::Error>(bytes)
            };
            timeout_at(deadline, async {
                let (bytes, receipt) = tokio::try_join!(drain, async {
                    transfer.ended().await.map_err(source_error)
                })?;
                ensure!(
                    receipt.bytes == bytes.len() as u64,
                    "VM image length mismatch"
                );
                Ok(bytes)
            })
            .await?
        })
    }

    fn write_attachment<'a>(
        &'a self,
        path: &'a str,
        mut bytes: &'a [u8],
        deadline: Instant,
    ) -> BoxFuture<'a, Result<(), AttachmentUploadError>> {
        Box::pin(async move {
            if !attachment_destination(path) || Instant::now() >= deadline {
                return Err(AttachmentUploadError::Refused);
            }
            let size = bytes.len() as u64;
            let params = TransferOpenParams::VmUploadOverwrite {
                vm_path: path.to_owned(),
                expected_bytes: Some(size),
            };
            let remaining = deadline.saturating_duration_since(Instant::now());
            let receipt = timeout_at(deadline, self.upload_from(params, &mut bytes, remaining))
                .await
                .map_err(|_| AttachmentUploadError::Unconfirmed)??;
            if Instant::now() >= deadline
                || receipt.bytes != size
                || receipt.result["vm_path"].as_str() != Some(path)
            {
                return Err(AttachmentUploadError::Unconfirmed);
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::attachment_destination;

    #[test]
    fn restrict_overwrite_to_attachment_destinations() {
        let inbox = "workspace/amused-discord/inbox";
        let digest = "0a".repeat(32);
        assert!(attachment_destination(&format!(
            "{inbox}/81/100/201/{digest}"
        )));
        for path in [
            format!("workspace/amused-discord/outbox/81/100/201/{digest}"),
            format!("{inbox}/81/100/../{digest}"),
            format!("{inbox}/81/00/201/{digest}"),
            format!("{inbox}/81/100/{digest}"),
            format!("{inbox}/81/100/201/{digest}/nested"),
            format!("{inbox}/81/100/201/notes.txt"),
            format!("{inbox}/81/100/201/{}", "g".repeat(64)),
        ] {
            assert!(!attachment_destination(&path));
        }
    }
}
