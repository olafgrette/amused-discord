use std::{fmt, process::Stdio, time::Duration};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{Child, Command},
    sync::{Semaphore, SemaphorePermit, oneshot},
    time::{Instant, timeout_at},
};

pub const MAX_SOURCE_BYTES: usize = 10 * 1024 * 1024;
const MAX_PIXELS: u64 = 16_000_000;
const WORKER: &str = include_str!("media/worker.py");
const DEADLINE: Duration = Duration::from_secs(15);
static WORKERS: Semaphore = Semaphore::const_new(2);

pub struct PreparedImage {
    pub bytes: Vec<u8>,
    pub mime: &'static str,
    width: u32,
    height: u32,
}

impl fmt::Debug for PreparedImage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedImage")
            .field("length", &self.bytes.len())
            .field("mime", &self.mime)
            .field("width", &self.width)
            .field("height", &self.height)
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ImageError {
    Unsupported,
    TooLarge,
    WorkerFailed,
}

fn worker() -> Command {
    let mut cmd = Command::new("/usr/bin/python3");
    cmd.args(["-I", "-B", "-c", WORKER])
        .arg(MAX_SOURCE_BYTES.to_string())
        .arg(MAX_PIXELS.to_string())
        .env_clear()
        .current_dir("/")
        .stderr(Stdio::null())
        .kill_on_drop(true);
    cmd
}

pub(crate) async fn check_runtime() -> anyhow::Result<()> {
    use anyhow::{Context, ensure};
    let mut child = worker()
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

/// Validate and clean a full-resolution PNG or JPEG for the bot avatar.
pub async fn prepare(bytes: Vec<u8>) -> Result<PreparedImage, ImageError> {
    if bytes.len() > MAX_SOURCE_BYTES {
        return Err(ImageError::TooLarge);
    }
    if !bytes.starts_with(b"\x89PNG\r\n\x1a\n") && !bytes.starts_with(b"\xff\xd8") {
        return Err(ImageError::Unsupported);
    }
    let deadline = Instant::now() + DEADLINE;
    let permit = timeout_at(deadline, WORKERS.acquire())
        .await
        .map_err(|_| ImageError::WorkerFailed)?
        .map_err(|_| ImageError::WorkerFailed)?;
    let child = worker()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .map_err(|_| ImageError::WorkerFailed)?;
    supervise(child, permit, bytes, deadline)
        .await
        .map_err(|_| ImageError::WorkerFailed)?
}

// Keep the slot until the OS reaps the child, even if the caller drops its future.
fn supervise(
    mut child: Child,
    permit: SemaphorePermit<'static>,
    bytes: Vec<u8>,
    deadline: Instant,
) -> oneshot::Receiver<Result<PreparedImage, ImageError>> {
    let (mut tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let result = tokio::select! {
            _ = tx.closed() => Err(ImageError::WorkerFailed),
            result = timeout_at(deadline, run(&mut child, bytes)) =>
                result.unwrap_or(Err(ImageError::WorkerFailed)),
        };
        if result.is_err() {
            let _ = child.kill().await;
        }
        drop(permit);
        let _ = tx.send(result);
    });
    rx
}

async fn run(child: &mut Child, bytes: Vec<u8>) -> Result<PreparedImage, ImageError> {
    // The worker reads its complete input before it writes a fixed header and image.
    let mut stdin = child.stdin.take().ok_or(ImageError::WorkerFailed)?;
    stdin
        .write_all(&bytes)
        .await
        .map_err(|_| ImageError::WorkerFailed)?;
    drop(stdin);
    drop(bytes);
    let mut stdout = child.stdout.take().ok_or(ImageError::WorkerFailed)?;
    let mut header = [0; 13];
    if stdout.read_exact(&mut header).await.is_err() {
        let status = child.wait().await.map_err(|_| ImageError::WorkerFailed)?;
        return Err(match status.code() {
            Some(2) => ImageError::Unsupported,
            Some(3) => ImageError::TooLarge,
            _ => ImageError::WorkerFailed,
        });
    }
    let mime = match header[0] {
        1 => "image/png",
        2 => "image/jpeg",
        _ => return Err(ImageError::WorkerFailed),
    };
    let word = |pos| u32::from_be_bytes(header[pos..pos + 4].try_into().unwrap());
    let width = word(1);
    let height = word(5);
    let len = word(9) as usize;
    let pixels = u64::from(width) * u64::from(height);
    if !(1..=MAX_SOURCE_BYTES).contains(&len) || !(1..=MAX_PIXELS).contains(&pixels) {
        return Err(ImageError::WorkerFailed);
    }
    let mut bytes = vec![0; len];
    stdout
        .read_exact(&mut bytes)
        .await
        .map_err(|_| ImageError::WorkerFailed)?;
    let mut extra = [0];
    if stdout
        .read(&mut extra)
        .await
        .map_err(|_| ImageError::WorkerFailed)?
        != 0
        || !child
            .wait()
            .await
            .map_err(|_| ImageError::WorkerFailed)?
            .success()
    {
        return Err(ImageError::WorkerFailed);
    }
    Ok(PreparedImage {
        bytes,
        mime,
        width,
        height,
    })
}

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) use tests::fixture;
