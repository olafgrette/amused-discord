//! Media references share one inventory keyed by the outer message's upload IDs.

use super::{attachment, id, put};
use crate::config::Config;
use crate::uploads::{attachment_source, component_origin};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, hash_map::Entry};
use url::Url;

const MAX_URL_BYTES: usize = 8192;
const ATTACHMENT_IS_ANIMATED: u64 = 1 << 5;

struct Upload<'a> {
    raw: &'a Value,
    animated: bool,
}

pub(super) struct Uploads<'a> {
    channel: &'a str,
    by_id: HashMap<&'a str, Option<Upload<'a>>>,
    by_name: HashMap<&'a str, Option<&'a str>>,
}

impl<'a> Uploads<'a> {
    pub(super) fn project(
        raw: &'a Value,
        component_files: &'a [Value],
        channel: &'a str,
        config: &Config,
    ) -> (Self, Option<Value>) {
        let mut uploads = Self {
            channel,
            by_id: HashMap::new(),
            by_name: HashMap::new(),
        };
        let mut order = Vec::new();
        let outer = raw["attachments"].as_array();
        let files = outer
            .into_iter()
            .flatten()
            .map(|f| (f, false))
            .chain(component_files.iter().map(|f| (f, true)));
        for (file, component) in files {
            let Some(id) = id(&file["id"]) else { continue };
            let animated = file["flags"]
                .as_u64()
                .is_some_and(|f| f & ATTACHMENT_IS_ANIMATED != 0);
            match uploads.by_id.entry(id) {
                Entry::Vacant(entry) => {
                    order.push(id);
                    entry.insert(Some(Upload {
                        raw: file,
                        animated,
                    }));
                }
                Entry::Occupied(mut entry) if component => {
                    // A verified component can supply animation evidence for the outer file.
                    if let Some(upload) = entry.get_mut() {
                        upload.animated |= animated;
                    }
                    continue;
                }
                Entry::Occupied(mut entry) => {
                    // Fetch refuses every repeated outer ID, including identical rows.
                    entry.insert(None);
                }
            }
            // Keep rejected filenames in ambiguity checks against other IDs.
            if let Some(name) = file["filename"].as_str() {
                uploads
                    .by_name
                    .entry(name)
                    .and_modify(|unique| {
                        if *unique != Some(id) {
                            *unique = None;
                        }
                    })
                    .or_insert(Some(id));
            }
        }
        let rows: Vec<_> = order
            .into_iter()
            .filter_map(|id| attachment(uploads.file(id)?.raw, config))
            .collect();
        let projected = if outer.is_some() || !rows.is_empty() {
            Some(Value::Array(rows))
        } else {
            raw.get("attachments").filter(|v| v.is_null()).cloned()
        };
        (uploads, projected)
    }

    fn file(&self, id: &str) -> Option<&Upload<'a>> {
        self.by_id.get(id)?.as_ref()
    }

    fn cdn_file(&self, url: &str) -> Option<&Upload<'a>> {
        let origin = component_origin(url);
        let path = cdn_attachment_path(url)?;
        let (_, rest) = path.split_once('/')?;
        let (id, _) = rest.split_once('/')?;
        let file = self.file(id)?;
        let (_, name) = attachment_source(origin, self.channel, id, url)?;
        if file.raw["filename"].as_str() != Some(&name) {
            return None;
        }
        if let Some(upload_url) = file.raw.get("url") {
            let upload_url = upload_url.as_str().filter(|s| s.len() <= MAX_URL_BYTES)?;
            let (_, upload_name) = attachment_source(origin, self.channel, id, upload_url)?;
            if upload_name != name {
                return None;
            }
        }
        Some(file)
    }

    fn source(&self, media: &Value, role: Role) -> (&'static str, Option<&Upload<'a>>) {
        let url = media["url"].as_str().filter(|s| s.len() <= MAX_URL_BYTES);
        // Only Discord's unfurled component media carries an authoritative attachment_id.
        let claimed = media
            .get("attachment_id")
            .filter(|claim| role.is_component() && !claim.is_null());
        let file = if let Some(claimed) = claimed {
            let file = id(claimed).and_then(|id| self.file(id));
            match url {
                Some(url) if url.starts_with("attachment://") => file.filter(|f| {
                    attachment_name(url)
                        .is_some_and(|name| f.raw["filename"].as_str() == Some(name))
                }),
                Some(url) => file.filter(|f| {
                    self.cdn_file(url)
                        .is_some_and(|other| f.raw["id"] == other.raw["id"])
                }),
                None if media["url"].is_null() => file,
                None => None,
            }
        } else {
            url.and_then(|url| {
                if let Some(name) = attachment_name(url) {
                    self.file(self.by_name.get(name).copied().flatten()?)
                } else {
                    self.cdn_file(url)
                }
            })
        };
        if file.is_some() {
            ("upload", file)
        } else if claimed.is_none() && !matches!(role, Role::File) && url.is_some_and(external) {
            ("external", None)
        } else {
            ("unavailable", None)
        }
    }

    pub(super) fn media(&self, media: &Value, role: Role) -> Value {
        let (source, file) = self.source(media, role);
        let mut out = json!({"source": source});
        if let Some(file) = file {
            out["attachment_id"] = file.raw["id"].clone();
        }
        for key in ["width", "height"] {
            put(
                &mut out,
                key,
                media[key].as_u64().filter(|n| *n > 0).map(Value::from),
            );
        }
        put(
            &mut out,
            "presentation",
            role.presentation(media, file).map(Value::from),
        );
        out
    }
}

// Only provider-projected media with a verified attachment ID can share motion
// evidence. Work on the bounded component and embed trees before row truncation.
pub(super) fn share_animation(row: &mut Value) {
    let mut animated = HashSet::new();
    let mut images = Vec::new();
    for (key, value) in row.as_object_mut().expect("projection is an object") {
        if matches!(key.as_str(), "embeds" | "components") {
            collect_presentations(value, &mut animated, &mut images);
        }
    }
    for image in images {
        if image["attachment_id"]
            .as_str()
            .is_some_and(|id| animated.contains(id))
        {
            image["presentation"] = "animation".into();
        }
    }
}

fn collect_presentations<'a>(
    value: &'a mut Value,
    animated: &mut HashSet<&'a str>,
    images: &mut Vec<&'a mut Value>,
) {
    if value["source"] == "upload" {
        match value["presentation"].as_str() {
            Some("animation") => animated.extend(value["attachment_id"].as_str()),
            Some("image") | None => images.push(value),
            _ => {}
        }
        return;
    }
    match value {
        Value::Object(fields) => {
            for child in fields.values_mut() {
                collect_presentations(child, animated, images);
            }
        }
        Value::Array(items) => {
            for child in items {
                collect_presentations(child, animated, images);
            }
        }
        _ => {}
    }
}

fn attachment_name(url: &str) -> Option<&str> {
    let name = url.strip_prefix("attachment://")?;
    (!matches!(name, "" | "." | "..")
        && !name.contains(['/', '\\', '?', '#'])
        && !name.chars().any(char::is_control))
    .then_some(name)
}

fn cdn_attachment_path(url: &str) -> Option<&str> {
    url.strip_prefix(component_origin(url))?
        .strip_prefix("/attachments/")
}

fn external(url: &str) -> bool {
    if !(url.starts_with("https://") || url.starts_with("http://"))
        || cdn_attachment_path(url).is_some()
        || url.contains('\\')
        || url
            .bytes()
            .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
    {
        return false;
    }
    let Ok(url) = Url::parse(url) else {
        return false;
    };
    let Some(host) = url.host_str() else {
        return false;
    };
    let discord_upload = matches!(
        host.trim_end_matches('.'),
        "cdn.discordapp.com" | "media.discordapp.net"
    ) && (url.path().starts_with("/attachments/")
        || url.path().starts_with("/ephemeral-attachments/"));
    !discord_upload && url.username().is_empty() && url.password().is_none()
}

#[derive(Clone, Copy)]
pub(super) enum Role {
    Image,
    Poster,
    Animation,
    Video,
    Gallery,
    Thumbnail,
    File,
}

impl Role {
    fn is_component(self) -> bool {
        matches!(self, Self::Gallery | Self::Thumbnail | Self::File)
    }

    fn presentation(self, media: &Value, file: Option<&Upload>) -> Option<&'static str> {
        // Discord assigns different IS_ANIMATED bits to unfurled media and attachments/embeds.
        let animated_bit = if self.is_component() {
            1
        } else {
            ATTACHMENT_IS_ANIMATED
        };
        let animated = media["flags"]
            .as_u64()
            .is_some_and(|f| f & animated_bit != 0)
            || file.is_some_and(|f| f.animated);
        match self {
            Self::File => Some("file"),
            Self::Poster => Some("poster"),
            Self::Video => Some("video"),
            Self::Animation => Some("animation"),
            Self::Image | Self::Gallery | Self::Thumbnail if animated => Some("animation"),
            Self::Image | Self::Thumbnail => Some("image"),
            Self::Gallery => {
                let mime = media["content_type"]
                    .as_str()
                    .or_else(|| file?.raw["content_type"].as_str())?;
                let (kind, _) = mime.split_once('/')?;
                if kind.eq_ignore_ascii_case("image") {
                    Some("image")
                } else if kind.eq_ignore_ascii_case("video") {
                    Some("video")
                } else {
                    None
                }
            }
        }
    }
}
