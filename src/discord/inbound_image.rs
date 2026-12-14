use super::{Discord, cdn};
use crate::config::Route;
use crate::intake::ImageCandidate;
use crate::media::{PreparedImage, prepare};
use serde_json::{Value, json};

type ImageResult = Result<PreparedImage, &'static str>;

pub(super) enum Decision {
    Deliver(ImageResult),
    Recheck,
    Wait,
}

enum Download {
    Expired,
    Finished(ImageResult),
}

pub(super) struct Pending {
    attachment_id: String,
    size: usize,
    download: Download,
}

pub(super) fn metadata(id: &str, result: &ImageResult) -> Value {
    match result {
        Ok(image) => json!({
            "attachment_id":id, "state":if image.preview { "preview" } else { "inline" },
            "content_type":image.mime, "width":image.width, "height":image.height
        }),
        Err(reason) => json!({"attachment_id":id,"state":"unavailable","reason":reason}),
    }
}

/// The caller rechecks access, admission and the journaled author revision on every pass.
pub(super) async fn stage(
    discord: &Discord,
    route: &Route,
    candidate: &ImageCandidate<'_>,
    pending: &mut Option<Pending>,
) -> Decision {
    let size = match candidate.size {
        Ok(size) => size,
        Err(reason) => return Decision::Deliver(Err(reason)),
    };
    let previous = pending.take();
    let refreshed = previous.is_some();
    if let Some(previous) = previous {
        if previous.attachment_id != candidate.id || previous.size != size {
            return Decision::Wait;
        }
        if let Download::Finished(result) = previous.download {
            return Decision::Deliver(result);
        }
    }
    let mut remaining = usize::MAX;
    let download = match cdn::download(
        discord,
        &route.channel_id,
        candidate.attachment,
        size,
        &mut remaining,
        None,
    )
    .await
    {
        Ok(body) => Download::Finished(
            prepare(body.bytes, true)
                .await
                .map_err(|error| error.reason()),
        ),
        Err(cdn::FetchError::Expired) if !refreshed => Download::Expired,
        Err(_) => Download::Finished(Err("download_failed")),
    };
    *pending = Some(Pending {
        attachment_id: candidate.id.to_owned(),
        size,
        download,
    });
    Decision::Recheck
}

#[cfg(test)]
mod tests;
