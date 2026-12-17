use std::fmt;

use amused_sdk::{BoxFuture, Client, TransferError, TransferOpenParams};
use anyhow::{Result, ensure};
use tokio::io::AsyncRead;
use tokio::time::{Instant, timeout_at};

use crate::config::valid_id;

#[derive(Debug)]
pub(crate) struct InvalidFileSource;

impl fmt::Display for InvalidFileSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid VM file source")
    }
}

impl std::error::Error for InvalidFileSource {}

fn source_error(error: TransferError) -> anyhow::Error {
    if let TransferError::Rejected(rpc) = &error
        && rpc.data.as_ref().and_then(|data| data["kind"].as_str()) == Some("invalid_target")
    {
        return InvalidFileSource.into();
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

type Reader = Box<dyn AsyncRead + Unpin + Send>;

pub(crate) struct Download {
    reader: Reader,
    receipt: BoxFuture<'static, Result<u64>>,
}

impl Download {
    #[cfg(test)]
    pub(crate) fn fixture(bytes: Vec<u8>) -> Self {
        let size = bytes.len() as u64;
        Self {
            reader: Box::new(std::io::Cursor::new(bytes)),
            receipt: Box::pin(async move { Ok(size) }),
        }
    }

    // The terminal receipt can precede pipe EOF. Both must agree on the size
    // before any caller can use the bytes, even when the source is empty.
    pub(crate) async fn drain<T, F: Future<Output = Result<(T, u64)>>>(
        self,
        deadline: Instant,
        consume: impl FnOnce(Reader) -> F,
    ) -> Result<T> {
        timeout_at(deadline, async {
            let ((value, bytes), receipt) = tokio::try_join!(consume(self.reader), self.receipt)?;
            ensure!(receipt == bytes, "VM file length mismatch");
            Ok(value)
        })
        .await?
    }
}

pub(crate) trait VmSource: Sync {
    fn read<'a>(&'a self, path: &'a str, deadline: Instant) -> BoxFuture<'a, Result<Download>>;

    fn write_attachment<'a>(
        &'a self,
        path: &'a str,
        bytes: &'a [u8],
        deadline: Instant,
    ) -> BoxFuture<'a, Result<(), AttachmentUploadError>>;
}

impl VmSource for Client {
    fn read<'a>(&'a self, path: &'a str, deadline: Instant) -> BoxFuture<'a, Result<Download>> {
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
            Ok(Download {
                reader: Box::new(reader),
                receipt: Box::pin(async move {
                    Ok(transfer.ended().await.map_err(source_error)?.bytes)
                }),
            })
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

    #[tokio::test]
    async fn vm_receipt_and_eof_must_agree_for_empty_and_nonempty_sources() {
        use tokio::io::AsyncReadExt;
        for (len, reported) in [(0, 1), (9, 10), (10, 9), (0, 0), (9, 9)] {
            let mut source = super::Download::fixture(vec![6; len]);
            source.receipt = Box::pin(async move { Ok(reported) });
            let result = source
                .drain(
                    tokio::time::Instant::now() + std::time::Duration::from_secs(1),
                    |mut reader| async move {
                        let mut buf = Vec::new();
                        let n = reader.read_to_end(&mut buf).await?;
                        Ok((buf, n as u64))
                    },
                )
                .await;
            assert_eq!(result.is_ok(), len as u64 == reported);
        }
    }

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
