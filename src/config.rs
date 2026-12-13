use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::ops::Range;
use std::path::Path;

use anyhow::{Context, Result, anyhow, ensure};
use serde::Deserialize;
use url::Url;
use uuid::Uuid;

pub const SKILL_FILE: &str = "amused-discord/SKILL.md";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Route {
    pub guild_id: String,
    pub channel_id: String,
    pub session_id: Uuid,
}

pub struct Config {
    pub routes: BTreeMap<String, Route>,
    pub owner_user_id: String,
    pub muse_skills_dir: String,
    bot_token: String,
    private_phrases: Vec<String>,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("route_count", &self.routes.len())
            .finish_non_exhaustive()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    bot_token: Option<String>,
    owner_user_id: String,
    muse_skills_dir: String,
    #[serde(default)]
    private_phrases: Vec<String>,
    guilds: BTreeMap<String, Guild>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Guild {
    channels: BTreeMap<String, String>,
}

pub fn valid_id(s: &str) -> bool {
    s.starts_with(|c: char| matches!(c, '1'..='9')) && s.parse::<u64>().is_ok()
}

pub(crate) fn valid_vm_path(path: &str) -> bool {
    path.len() <= 4096
        && !path.trim().is_empty()
        && !matches!(path.as_bytes(), [b'a'..=b'z' | b'A'..=b'Z', b':', ..])
        && !path.contains(['"', '\\'])
        && path.chars().all(|c| {
            c == ' '
                || !unicode_general_category::get_general_category(c)
                    .abbreviation()
                    .starts_with(['C', 'Z'])
        })
        && path.split('/').all(|c| !matches!(c, "" | "." | ".."))
}

impl Config {
    pub fn load(path: &Path, credential_dir: Option<&Path>) -> Result<Self> {
        let source = fs::read_to_string(path).context("could not read configuration")?;
        // TOML diagnostics contain source excerpts and can include both kinds of secrets.
        let raw: FileConfig =
            toml::from_str(&source).map_err(|error: toml::de::Error| match error.span() {
                Some(span) => anyhow!("invalid TOML configuration at byte {}", span.start),
                None => anyhow!("invalid TOML configuration or schema"),
            })?;
        ensure!(valid_id(&raw.owner_user_id), "invalid owner_user_id");
        let skills_dir = &raw.muse_skills_dir;
        ensure!(
            !skills_dir.trim().is_empty() && valid_vm_path(&format!("{skills_dir}/{SKILL_FILE}")),
            "muse_skills_dir must form a printable relative VM path within 4096 bytes"
        );
        ensure!(
            raw.private_phrases.iter().all(|phrase| !phrase.is_empty()),
            "private_phrases contains an empty phrase"
        );

        let mut routes = BTreeMap::new();
        let mut sessions = BTreeSet::new();
        ensure!(!raw.guilds.is_empty(), "guilds must contain a route");
        for (guild_id, guild) in raw.guilds {
            ensure!(valid_id(&guild_id), "invalid guild ID");
            ensure!(!guild.channels.is_empty(), "guild has no channels");
            for (channel_id, session) in guild.channels {
                ensure!(valid_id(&channel_id), "invalid channel ID");
                let session_id =
                    Uuid::parse_str(&session).map_err(|_| anyhow!("invalid side-chat UUID"))?;
                ensure!(!session_id.is_nil(), "nil side-chat UUID");
                ensure!(sessions.insert(session_id), "duplicate side-chat UUID");
                let route = Route {
                    guild_id: guild_id.clone(),
                    channel_id: channel_id.clone(),
                    session_id,
                };
                ensure!(
                    routes.insert(channel_id, route).is_none(),
                    "duplicate channel ID"
                );
            }
        }
        let bot_token = match raw.bot_token {
            Some(explicit) => explicit,
            None => {
                let path = credential_dir
                    .context("bot credential is missing")?
                    .join("discord-bot-token");
                let mut value =
                    fs::read_to_string(path).context("could not read bot credential")?;
                if value.ends_with('\n') {
                    value.pop();
                    if value.ends_with('\r') {
                        value.pop();
                    }
                }
                value
            }
        };
        ensure!(
            !bot_token.is_empty()
                && bot_token != "REPLACE_WITH_DISCORD_BOT_TOKEN"
                && bot_token.bytes().all(|b| b.is_ascii_graphic()),
            "invalid bot credential"
        );
        Ok(Self {
            routes,
            owner_user_id: raw.owner_user_id,
            muse_skills_dir: raw.muse_skills_dir,
            bot_token,
            private_phrases: raw.private_phrases,
        })
    }

    pub fn token(&self) -> &str {
        &self.bot_token
    }

    pub fn sensitive(&self, s: &str) -> bool {
        s.contains(self.token())
            || self.private_phrases.iter().any(|phrase| s.contains(phrase))
            || has_discord_token(s)
            || discord_links(s).any(|link| link.has_webhook_token())
    }

    pub fn inbound_text(&self, s: &str) -> Option<String> {
        if self.sensitive(s) {
            return None;
        }
        let mut admitted = String::with_capacity(s.len());
        let mut start = 0;
        for range in signed_queries(s) {
            admitted.push_str(&s[start..range.start]);
            start = range.end;
        }
        admitted.push_str(&s[start..]);
        if start != 0 && self.sensitive(&admitted) {
            return None;
        }
        Some(admitted)
    }

    pub fn outgoing_allowed(&self, s: &str) -> bool {
        !self.sensitive(s) && signed_queries(s).next().is_none()
    }
}

fn token_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')
}

fn has_discord_token(s: &str) -> bool {
    // Discord's legacy MFA format and its three base64url credential segments.
    for (dot, _) in s.match_indices('.') {
        let left = &s.as_bytes()[..dot];
        let right = &s.as_bytes()[dot + 1..];
        if left.ends_with(b"mfa")
            && right
                .get(..80)
                .is_some_and(|v| v.iter().copied().all(token_byte))
        {
            return true;
        }
        if left.len() >= 23 && left[left.len() - 23..].iter().copied().all(token_byte) {
            let middle = right
                .iter()
                .copied()
                .take(8)
                .take_while(|&b| token_byte(b))
                .count();
            if (6..=7).contains(&middle)
                && right.get(middle) == Some(&b'.')
                && right
                    .get(middle + 1..middle + 28)
                    .is_some_and(|v| v.iter().copied().all(token_byte))
            {
                return true;
            }
        }
    }
    false
}

struct DiscordLink<'a> {
    origin: Url,
    path: &'a str,
    path_start: usize,
    webhook: bool,
    markdown: bool,
}

fn link_delimiter(c: char) -> bool {
    c.is_whitespace() || matches!(c, '<' | '>' | '"' | '`' | '|')
}

// Match whole authorities. This also admits the bare hostnames Discord can
// autolink, while excluding hostnames embedded in an unrelated URL's path.
fn discord_links(text: &str) -> impl Iterator<Item = DiscordLink<'_>> {
    text.match_indices('/').filter_map(|(path_start, _)| {
        let before = &text[..path_start];
        let authority = before
            .rsplit(|c| link_delimiter(c) || matches!(c, '/' | '(' | ')' | '[' | ']' | '\'' | '*'))
            .next()?;
        if (!authority.contains('.') && !authority.contains('%'))
            || authority.contains(['?', '#', '\\'])
        {
            return None;
        }
        let prefix = &before[..before.len() - authority.len()];
        let (start, origin) = if let Some(scheme_prefix) = prefix.strip_suffix("://") {
            let scheme = ["https", "http"].into_iter().find(|scheme| {
                scheme_prefix.len() >= scheme.len()
                    && scheme_prefix.as_bytes()[scheme_prefix.len() - scheme.len()..]
                        .eq_ignore_ascii_case(scheme.as_bytes())
            })?;
            let start = scheme_prefix.len() - scheme.len();
            (start, Url::parse(&before[start..]).ok()?)
        } else {
            // A slash before a bare hostname must be a network-path reference.
            let before_link = prefix.strip_suffix("//").unwrap_or(prefix);
            if authority.contains('@')
                || before_link.ends_with('/')
                || (prefix.ends_with("//")
                    && !before_link.is_empty()
                    && !before_link
                        .ends_with(|c| link_delimiter(c) || matches!(c, '(' | '[' | '\'')))
            {
                return None;
            }
            (
                before_link.len(),
                Url::parse(&format!("https://{authority}")).ok()?,
            )
        };
        let host = origin.host_str()?.trim_end_matches('.');
        let webhook = webhook_host(host);
        if !matches!(host, "cdn.discordapp.com" | "media.discordapp.net") && !webhook {
            return None;
        }
        let path = text[path_start..].split(link_delimiter).next()?;
        Some(DiscordLink {
            origin,
            path,
            path_start,
            webhook,
            markdown: text[..start].ends_with("]("),
        })
    })
}

// Recognize an adjacent [label](URL) only when its first closing bracket
// immediately introduces the destination. Filenames can contain brackets.
fn starts_web_link(text: &str) -> bool {
    let Some((label, rest)) = text.strip_prefix('[').and_then(|s| s.split_once(']')) else {
        return false;
    };
    let Some((scheme, _)) = rest.strip_prefix('(').and_then(|s| s.split_once("//")) else {
        return false;
    };
    !label.contains('[')
        && (scheme.is_empty()
            || scheme.eq_ignore_ascii_case("https:")
            || scheme.eq_ignore_ascii_case("http:"))
}

fn webhook_host(host: &str) -> bool {
    let domain = ["canary.", "ptb.", "www."]
        .into_iter()
        .find_map(|prefix| host.strip_prefix(prefix))
        .unwrap_or(host);
    matches!(domain, "discord.com" | "discordapp.com")
}

impl DiscordLink<'_> {
    fn has_webhook_token(&self) -> bool {
        if !self.webhook {
            return false;
        }
        let Some(path) = self.path.strip_prefix("/api/") else {
            return false;
        };
        let mut segments = path.split('/');
        let mut resource = segments.next();
        if resource
            .and_then(|part| part.strip_prefix('v'))
            .is_some_and(|version| {
                !version.is_empty() && version.bytes().all(|b| b.is_ascii_digit())
            })
        {
            resource = segments.next();
        }
        resource == Some("webhooks")
            && segments.next().is_some_and(valid_id)
            && segments
                .next()
                .and_then(|part| part.bytes().next())
                .is_some_and(token_byte)
    }

    fn signed_query(&self) -> Option<Range<usize>> {
        if self.webhook || self.path.starts_with("//") {
            return None;
        }
        let mut candidate = self.path;
        let question = candidate.find('?')?;
        if self.markdown {
            // A pasted filename can contain even an unbalanced ')' before its
            // query. Only a subsequent link destination starts a different URL.
            let mut depth = 0;
            let mut escaped = false;
            let mut end = None;
            for (i, b) in candidate.bytes().enumerate() {
                if escaped {
                    escaped = false;
                    continue;
                }
                let lookahead_end = if i < question {
                    question
                } else {
                    candidate.len()
                };
                match b {
                    b'\\' => escaped = true,
                    b'(' if i > question => depth += 1,
                    b')' if depth > 0 => depth -= 1,
                    b')' if starts_web_link(&candidate[i + 1..lookahead_end]) => {
                        end = Some(i);
                        break;
                    }
                    b')' if i > question => {
                        end.get_or_insert(i);
                    }
                    // A query can itself contain a literal ')'. Keep scanning
                    // if another parameter follows it.
                    b'&' if i > question => end = None,
                    b'#' if i > question => break,
                    _ => {}
                }
            }
            if let Some(end) = end {
                if end <= question {
                    return None;
                }
                candidate = &candidate[..end];
            }
        }
        let url = self.origin.join(candidate).ok()?;
        if !(url.path().starts_with("/attachments/")
            || url.path().starts_with("/ephemeral-attachments/"))
            || !url
                .query_pairs()
                .any(|(key, _)| matches!(key.as_ref(), "ex" | "is" | "hm"))
        {
            return None;
        }
        let query = &candidate[question..];
        let removed = query
            .split('#')
            .next()?
            .trim_end_matches(['.', ',', '!', ':', ';', ')', ']', '}', '\'', '*']);
        let start = self.path_start + question;
        Some(start..start + removed.len())
    }
}

// Return byte ranges so unsigned links, filenames, fragments and surrounding
// Discord formatting keep their original spelling.
fn signed_queries(s: &str) -> impl Iterator<Item = Range<usize>> + '_ {
    let mut offset = 0;
    discord_links(s).filter_map(move |link| {
        if link.path_start < offset {
            return None;
        }
        let range = link.signed_query()?;
        offset = range.end;
        Some(range)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    const TOKEN: &str = "configured-test-credential";
    const BASE: &str = r#"owner_user_id = "8300"
private_phrases = ["private phrase"]
muse_skills_dir = "workspace/custom-skills"
[guilds."8000".channels]
"8100" = "502975d7-ae79-4320-b154-5af11414b775"
"8101" = "397b44dc-8994-4bb1-83c6-e090e25dea13"
"#;

    fn load(source: &str, credential: Option<&str>) -> Result<Config> {
        let dir = tempdir()?;
        let config = dir.path().join("config.toml");
        fs::write(&config, source)?;
        if let Some(value) = credential {
            fs::write(dir.path().join("discord-bot-token"), value)?;
        }
        Config::load(&config, Some(dir.path()))
    }

    #[test]
    fn config_sources_and_route_fields() {
        let explicit = format!("bot_token = \"{TOKEN}\"\n{BASE}");
        let config = load(&explicit, Some("fallback")).unwrap();
        assert_eq!(config.token(), TOKEN);
        assert_eq!(config.owner_user_id, "8300");
        assert_eq!(config.muse_skills_dir, "workspace/custom-skills");
        assert_eq!(config.routes.len(), 2);
        let route = &config.routes["8100"];
        assert_eq!(route.channel_id, "8100");
        assert_eq!(route.guild_id, "8000");
        assert_eq!(
            route.session_id.to_string(),
            "502975d7-ae79-4320-b154-5af11414b775"
        );
        assert_eq!(
            load(BASE, Some("fallback\r\n")).unwrap().token(),
            "fallback"
        );
        assert!(load(BASE, None).is_err());
        let dir = tempdir().unwrap();
        let path = dir.path().join("config.toml");
        fs::write(&path, BASE).unwrap();
        assert!(Config::load(&path, None).is_err());
        fs::write(
            &path,
            explicit.replace("private_phrases = [\"private phrase\"]", ""),
        )
        .unwrap();
        let no_phrases = Config::load(&path, None).unwrap();
        assert!(!no_phrases.sensitive("private phrase"));
        let debug = format!("{config:#?}");
        assert!(!debug.contains(TOKEN) && !debug.contains("private phrase"));
    }

    #[test]
    fn errors_redact_configuration_and_credentials() {
        for token in [
            "",
            "REPLACE_WITH_DISCORD_BOT_TOKEN",
            " value ",
            "invalid\\r\\nheader",
            "bad\\tthing",
            "nonascii-🦀",
        ] {
            let explicit = format!("bot_token = \"{token}\"\n{BASE}");
            assert!(load(&explicit, Some(TOKEN)).is_err());
        }
        for value in [
            "",
            "\n",
            "REPLACE_WITH_DISCORD_BOT_TOKEN\n",
            "bad\nheader",
            "bad\r",
            "bad\0value",
        ] {
            assert!(load(BASE, Some(value)).is_err());
        }
        for source in [
            format!("bot_token = \"{TOKEN}\n{BASE}"),
            format!("bot_token = [\"{TOKEN}\"]\n{BASE}"),
            format!("\"private phrase\" = true\n{BASE}"),
        ] {
            let diagnostic = format!("{:#?}", load(&source, Some(TOKEN)).unwrap_err());
            assert!(!diagnostic.contains(TOKEN) && !diagnostic.contains("private phrase"));
        }
    }

    #[test]
    fn strict_schema_ids_paths_and_uniqueness() {
        for id in [
            "0",
            "",
            "+8",
            "-7",
            "03",
            "2.0",
            " 2",
            "３",
            "18446744073709551616",
        ] {
            assert!(!valid_id(id));
            assert!(load(&BASE.replace("8300", id), Some(TOKEN)).is_err());
        }
        assert!(valid_id("1") && valid_id("18446744073709551615"));
        for path in [
            "",
            "   ",
            ".",
            "/tmp",
            "a/../b",
            "a/./b",
            "dir//nested",
            "C:/windows",
            "C:\\\\dir",
            "https://elsewhere",
            "dir/\u{200b}hidden",
            "dir/\\\"quoted",
            &"x".repeat(4096 - SKILL_FILE.len()),
        ] {
            assert!(load(&BASE.replace("workspace/custom-skills", path), Some(TOKEN)).is_err());
        }
        let longest_dir = "x".repeat(4096 - 1 - SKILL_FILE.len());
        assert!(
            load(
                &BASE.replace("workspace/custom-skills", &longest_dir),
                Some(TOKEN)
            )
            .is_ok()
        );
        for bad in [
            BASE.replace("8000", "bad"),
            BASE.replace("8100", "0"),
            BASE.replace("8300", "01"),
            BASE.replace("owner_user_id", "owner"),
            BASE.replace("private phrase", ""),
            BASE.replace("397b44dc", "zzzzzzzz"),
            BASE.replace(
                "397b44dc-8994-4bb1-83c6-e090e25dea13",
                "502975D7-AE79-4320-B154-5AF11414B775",
            ),
            format!(
                "{BASE}\n[guilds.'9000'.channels]\n'8100' = '7f670b92-9b3c-4c35-9698-c3c5d3ef6b11'"
            ),
            format!("{BASE}\n'8100' = '7f670b92-9b3c-4c35-9698-c3c5d3ef6b11'"),
            format!("{BASE}\n[guilds.'9000'.typo]"),
        ] {
            assert!(load(&bad, Some(TOKEN)).is_err());
        }
    }

    #[test]
    fn sensitive_substrings_in_both_directions() {
        let config = load(BASE, Some(TOKEN)).unwrap();
        let legacy = format!("mfa.{}", "a".repeat(84));
        let standard = format!("{}.Ab-c_1.{}", "B".repeat(25), "z".repeat(38));
        for secret in [TOKEN, "private phrase", &legacy, &standard] {
            let message = format!("用户 '{secret}' posted");
            assert!(config.sensitive(&message));
            assert_eq!(config.inbound_text(&message), None);
            assert!(!config.outgoing_allowed(&message));
        }
        let plain = "Private Phrase · builds.example.com · v1.2.3 · <@8000>\n```\ncode\n```";
        assert_eq!(config.inbound_text(plain).as_deref(), Some(plain));
        assert!(config.outgoing_allowed(plain));
    }

    #[test]
    fn webhook_credentials_suppress_both_directions() {
        let config = load(BASE, Some(TOKEN)).unwrap();
        for hook in [
            "https://discord.com/api/webhooks/8100/test-token_ab12",
            "HTTPS://DISCORDAPP.COM/api/v10/webhooks/8100/test-token_ab12?wait=true",
            "https://canary.discord.com/api/webhooks/8100/test-token_ab12/slack",
            "ptb.discord.com/api/webhooks/8100/test-token_ab12/github",
        ] {
            let text = format!("Use [hook]({hook}) for alerts.");
            assert!(config.sensitive(&text));
            assert_eq!(config.inbound_text(&text), None);
            assert!(!config.outgoing_allowed(&text));
        }
        for plain in [
            "https://discord.com/api/webhooks/8100",
            "[metadata](https://discord.com/api/webhooks/8100/)",
            "https://discord.com/api/webhooks/8100?wait=true",
            "https://discord.com/api/webhooks/example/token",
            "https://discord.com/channels/8100/8200",
            "https://discord.com.evil.test/api/webhooks/8100/test-token",
            "https://discord.com@elsewhere.test/api/webhooks/8100/test-token",
            "https://elsewhere.test/discord.com/api/webhooks/8100/test-token",
        ] {
            assert!(!config.sensitive(plain));
            assert_eq!(config.inbound_text(plain).as_deref(), Some(plain));
            assert!(config.outgoing_allowed(plain));
        }
    }

    #[test]
    fn retain_markdown_around_signed_destinations_and_autolinks() {
        let config = load(BASE, Some(TOKEN)).unwrap();
        for attachment in [
            r"https://cdn.discordapp.com/attachments/8/9/pic\).png",
            "https://cdn.discordapp.com/attachments/8/9/pic)).png",
            "https://cdn.discordapp.com/attachments/8/9/pic](draft.png",
            "https://cdn.discordapp.com/attachments/8/9/pic)[draft](v2).png",
            "https://cdn.discordapp.com/attachments/8/9/chart(final)[v2].png",
            "cdn.discordapp.com/attachments/8/9/pic.png",
            "MEDIA.DISCORDAPP.NET/ephemeral-attachments/8/9/pic).png",
        ] {
            for (prefix, suffix) in [
                ("[pic](", ")[docs](https://example.com/p?q=1)"),
                ("See ", "."),
                ("<", ">"),
            ] {
                let input = format!("{prefix}{attachment}?ex=12&is=34&hm=abc{suffix}");
                assert_eq!(
                    config.inbound_text(&input),
                    Some(format!("{prefix}{attachment}{suffix}"))
                );
                assert!(!config.outgoing_allowed(&input));
            }
            let optional_parameter = format!("[pic]({attachment}?size=x)&hm=abc)");
            assert_eq!(
                config.inbound_text(&optional_parameter),
                Some(format!("[pic]({attachment})"))
            );
            assert!(!config.outgoing_allowed(&optional_parameter));
        }
        for plain in [
            "cdn.discordapp.com.example.test/attachments/8/9/pic.png?hm=keep",
            "fakecdn.discordapp.com/attachments/8/9/pic.png?hm=keep",
            "notcdn.example/cdn.discordapp.com/attachments/8/9/pic.png?hm=keep",
            "cdn.discordapp.com/attachments/8/9/pic.png?width=100",
            "[a](cdn.discordapp.com/attachments/8/9/pic.png)[b](https://example.org/q?hm=keep)",
        ] {
            assert_eq!(config.inbound_text(plain).as_deref(), Some(plain));
            assert!(config.outgoing_allowed(plain));
        }
    }

    #[test]
    fn strip_signed_queries_in_free_text_and_refuse_outgoing() {
        let config = load(BASE, Some(TOKEN)).unwrap();
        let first = "https://cdn.discordapp.com/attachments/8/9/pic[1].png";
        let second = "HTTPS://MEDIA.DISCORDAPP.NET/ephemeral-attachments/8/9/pic(2).jpg";
        let text = format!(
            "[pic]({first}?ex=12&is=34&hm=ab)[next]({second}?width=100&hm=cd#zoom)\n🖼️ <{first}?hm=ef>."
        );
        let expected = format!("[pic]({first})[next]({second}#zoom)\n🖼️ <{first}>.");
        assert_eq!(config.inbound_text(&text), Some(expected));
        assert!(!config.outgoing_allowed(&text));
        let punctuated = "https://cdn.discordapp.com/attachments/8/9/scan)[1].png";
        assert_eq!(
            config.inbound_text(&format!("{punctuated}?size=(big)&hm=ab")),
            Some(punctuated.into())
        );
        for plain in [
            "https://cdn.discordapp.com.evil.test/attachments/8/9/pic?hm=ab",
            "https://cdn.discordapp.com@elsewhere.test/attachments/8/9/pic?hm=ab",
            "https://cdn.discordapp.com/icons/8/pic?hm=ab",
            "https://MEDIA.discordapp.net/attachments/8/9/pic?w=100&h=100",
            "https://cdn.discordapp.com/attachments/8/9/pic#anchor?hm=ab",
        ] {
            assert_eq!(config.inbound_text(plain).as_deref(), Some(plain));
            assert!(config.outgoing_allowed(plain));
        }
        assert_eq!(config.inbound_text(&format!("{first}?hm={TOKEN}")), None);
    }
}
