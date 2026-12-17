//! Stage once for the journal digest and any confirmed-unsent retry.
use crate::journal::{ExpectedFile, StagedUpload};
use sha2::{Digest, Sha256};
use std::{fs::File, io, os::unix::fs::FileExt, sync::Arc};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};

const CHUNK: usize = 64 * 1024;

pub(crate) struct Spool(Arc<File>);

impl Spool {
    // An early 429 can leave the old HTTP body alive. Each stream must have
    // its own offset even though both readers share the same anonymous file.
    pub(crate) fn body(&self, size: u64) -> reqwest::Body {
        let file = self.0.clone();
        let stream =
            futures_util::stream::try_unfold((file, 0u64), move |(file, offset)| async move {
                if offset == size {
                    return Ok::<_, io::Error>(None);
                }
                let count = (size - offset).min(CHUNK as u64) as usize;
                tokio::task::spawn_blocking(move || {
                    let mut bytes = vec![0; count];
                    file.read_exact_at(&mut bytes, offset)?;
                    Ok(Some((bytes, (file, offset + count as u64))))
                })
                .await?
            });
        reqwest::Body::wrap_stream(stream)
    }
}

pub(super) async fn stage(
    mut reader: impl AsyncRead + Unpin,
    ext: &str,
) -> anyhow::Result<((Spool, StagedUpload), u64)> {
    let private = tokio::task::spawn_blocking(tempfile::tempfile).await??;
    let mut file = tokio::fs::File::from_std(private);
    let mut digest = Sha256::new();
    let mut size = 0u64;
    let mut header = Vec::with_capacity(24);
    let mut buffer = vec![0; CHUNK];
    loop {
        let n = reader.read(&mut buffer).await?;
        if n == 0 {
            break;
        }
        let chunk = &buffer[..n];
        header.extend_from_slice(&chunk[..n.min(24 - header.len())]);
        digest.update(chunk);
        file.write_all(chunk).await?;
        size += n as u64;
    }
    file.flush().await?;
    let upload = StagedUpload {
        sha256: digest.finalize().into(),
        file: describe(ext, &header, size),
    };
    Ok(((Spool(Arc::new(file.into_std().await)), upload), size))
}

// These are multipart hints, never eligibility checks. Keep legacy names for
// still images, including VM files without a suffix. Never copy the basename.
fn describe(ext: &str, header: &[u8], size: u64) -> ExpectedFile {
    let mut width = 0;
    let mut height = 0;
    let ext = if header.starts_with(b"\x89PNG\r\n\x1a\n") {
        if header.len() >= 24 && &header[12..16] == b"IHDR" {
            width = u32::from_be_bytes(header[16..20].try_into().unwrap());
            height = u32::from_be_bytes(header[20..24].try_into().unwrap());
        }
        "png"
    } else if header.starts_with(b"\xff\xd8\xff") {
        "jpg"
    } else if header.len() >= 10 && matches!(&header[..6], b"GIF87a" | b"GIF89a") {
        width = u16::from_le_bytes([header[6], header[7]]) as u32;
        height = u16::from_le_bytes([header[8], header[9]]) as u32;
        "gif"
    } else {
        ext
    };
    let (filename, mime) = match ext {
        "png" | "apng" => ("image.png", "image/png"),
        "jpg" | "jpeg" | "jfif" => ("image.jpg", "image/jpeg"),
        "gif" => ("image.gif", "image/gif"),
        "webp" => ("image.webp", "image/webp"),
        "avif" => ("image.avif", "image/avif"),
        "heic" => ("image.heic", "image/heic"),
        "heif" => ("image.heif", "image/heif"),
        "svg" => ("image.svg", "image/svg+xml"),
        "mp4" => ("video.mp4", "video/mp4"),
        "mov" => ("video.mov", "video/quicktime"),
        "webm" => ("video.webm", "video/webm"),
        "mkv" => ("video.mkv", "video/x-matroska"),
        "m4v" => ("video.m4v", "video/mp4"),
        "txt" | "log" => ("attachment.txt", "text/plain"),
        "csv" => ("attachment.csv", "text/csv"),
        "md" => ("attachment.md", "text/markdown"),
        "json" => ("attachment.json", "application/json"),
        "pdf" => ("attachment.pdf", "application/pdf"),
        "zip" => ("attachment.zip", "application/zip"),
        "mp3" => ("audio.mp3", "audio/mpeg"),
        "m4a" => ("audio.m4a", "audio/mp4"),
        "flac" => ("audio.flac", "audio/flac"),
        "wav" => ("audio.wav", "audio/wav"),
        "ogg" => ("audio.ogg", "audio/ogg"),
        _ => ("attachment.bin", "application/octet-stream"),
    };
    ExpectedFile {
        filename: filename.into(),
        content_type: mime.into(),
        size,
        width,
        height,
    }
}
