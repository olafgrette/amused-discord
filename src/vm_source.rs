use std::fmt;

use amused_sdk::{BoxFuture, Client, TransferError, TransferOpenParams};
use anyhow::{Result, ensure};
use tokio::io::AsyncReadExt;
use tokio::time::{Instant, timeout_at};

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

pub(crate) trait VmSource: Sync {
    fn read<'a>(&'a self, path: &'a str, deadline: Instant) -> BoxFuture<'a, Result<Vec<u8>>>;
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
}
