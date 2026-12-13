use std::{fmt, process::Stdio, time::Duration};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{Child, Command},
    sync::{Semaphore, SemaphorePermit, oneshot},
    time::{Instant, timeout_at},
};

pub const MAX_SOURCE_BYTES: usize = 10 * 1024 * 1024;
pub const MAX_INLINE_BYTES: usize = 2 * 1024 * 1024;
const MAX_PIXELS: u64 = 16_000_000;
const WORKER: &str = include_str!("media/worker.py");
const DEADLINE: Duration = Duration::from_secs(15);
static WORKERS: Semaphore = Semaphore::const_new(2);

pub struct PreparedImage {
    pub bytes: Vec<u8>,
    pub mime: &'static str,
    pub width: u32,
    pub height: u32,
    pub preview: bool,
}

impl fmt::Debug for PreparedImage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedImage")
            .field("length", &self.bytes.len())
            .field("mime", &self.mime)
            .field("width", &self.width)
            .field("height", &self.height)
            .field("preview", &self.preview)
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ImageError {
    Unsupported,
    TooLarge,
    DownloadFailed,
}

impl ImageError {
    pub fn reason(&self) -> &'static str {
        match self {
            Self::Unsupported => "unsupported",
            Self::TooLarge => "too_large",
            Self::DownloadFailed => "download_failed",
        }
    }
}

impl fmt::Display for ImageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.reason())
    }
}

impl std::error::Error for ImageError {}

fn worker(limit: usize) -> Command {
    let mut cmd = Command::new("/usr/bin/python3");
    cmd.args(["-I", "-B", "-c", WORKER])
        .arg(MAX_SOURCE_BYTES.to_string())
        .arg(limit.to_string())
        .arg(MAX_PIXELS.to_string())
        .env_clear()
        .current_dir("/")
        .stderr(Stdio::null())
        .kill_on_drop(true);
    cmd
}

pub(crate) async fn check_runtime() -> anyhow::Result<()> {
    use anyhow::{Context, ensure};
    let mut child = worker(MAX_INLINE_BYTES)
        .arg("check")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .spawn()
        .context("start /usr/bin/python3 for the image runtime check")?;
    let status = tokio::time::timeout(DEADLINE, child.wait())
        .await
        .context("image runtime check timed out")??;
    ensure!(
        status.success(),
        "image runtime check failed ({status}). Check /usr/bin/python3, Pillow with PNG, JPEG and ImageCms, libturbojpeg.so.0 and libpng16.so.16"
    );
    Ok(())
}

/// Validate a still image and produce the bytes and dimensions that may be published.
pub async fn prepare(bytes: Vec<u8>, inline: bool) -> Result<PreparedImage, ImageError> {
    if bytes.len() > MAX_SOURCE_BYTES {
        return Err(ImageError::TooLarge);
    }
    if !bytes.starts_with(b"\x89PNG\r\n\x1a\n") && !bytes.starts_with(b"\xff\xd8") {
        return Err(ImageError::Unsupported);
    }
    let deadline = Instant::now() + DEADLINE;
    let permit = timeout_at(deadline, WORKERS.acquire())
        .await
        .map_err(|_| ImageError::DownloadFailed)?
        .map_err(|_| ImageError::DownloadFailed)?;
    let limit = if inline {
        MAX_INLINE_BYTES
    } else {
        MAX_SOURCE_BYTES
    };
    let child = worker(limit)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .map_err(|_| ImageError::DownloadFailed)?;
    supervise(child, permit, bytes, limit, deadline)
        .await
        .map_err(|_| ImageError::DownloadFailed)?
}

// Keep the slot until the OS reaps the child, even if the caller drops its future.
fn supervise(
    mut child: Child,
    permit: SemaphorePermit<'static>,
    bytes: Vec<u8>,
    limit: usize,
    deadline: Instant,
) -> oneshot::Receiver<Result<PreparedImage, ImageError>> {
    let (mut tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let result = tokio::select! {
            _ = tx.closed() => Err(ImageError::DownloadFailed),
            result = timeout_at(deadline, run(&mut child, bytes, limit)) =>
                result.unwrap_or(Err(ImageError::DownloadFailed)),
        };
        if result.is_err() {
            let _ = child.kill().await;
        }
        drop(permit);
        let _ = tx.send(result);
    });
    rx
}

async fn run(child: &mut Child, bytes: Vec<u8>, limit: usize) -> Result<PreparedImage, ImageError> {
    // The worker reads its complete input before it writes a fixed header and image.
    let mut stdin = child.stdin.take().ok_or(ImageError::DownloadFailed)?;
    stdin
        .write_all(&bytes)
        .await
        .map_err(|_| ImageError::DownloadFailed)?;
    drop(stdin);
    drop(bytes);
    let mut stdout = child.stdout.take().ok_or(ImageError::DownloadFailed)?;
    let mut header = [0; 14];
    if stdout.read_exact(&mut header).await.is_err() {
        let status = child.wait().await.map_err(|_| ImageError::DownloadFailed)?;
        return Err(match status.code() {
            Some(2) => ImageError::Unsupported,
            Some(3) => ImageError::TooLarge,
            _ => ImageError::DownloadFailed,
        });
    }
    let mime = match header[0] {
        1 => "image/png",
        2 => "image/jpeg",
        _ => return Err(ImageError::DownloadFailed),
    };
    let word = |pos| u32::from_be_bytes(header[pos..pos + 4].try_into().unwrap());
    let width = word(2);
    let height = word(6);
    let len = word(10) as usize;
    let pixels = u64::from(width) * u64::from(height);
    if !(1..=limit).contains(&len) || !(1..=MAX_PIXELS).contains(&pixels) || header[1] > 1 {
        return Err(ImageError::DownloadFailed);
    }
    let mut bytes = vec![0; len];
    stdout
        .read_exact(&mut bytes)
        .await
        .map_err(|_| ImageError::DownloadFailed)?;
    let mut extra = [0];
    if stdout
        .read(&mut extra)
        .await
        .map_err(|_| ImageError::DownloadFailed)?
        != 0
        || !child
            .wait()
            .await
            .map_err(|_| ImageError::DownloadFailed)?
            .success()
    {
        return Err(ImageError::DownloadFailed);
    }
    Ok(PreparedImage {
        bytes,
        mime,
        width,
        height,
        preview: header[1] == 1,
    })
}

#[cfg(test)]
mod tests;
