use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::num::NonZeroU32;
use std::ops::Range;
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use url::Url;
use uuid::Uuid;

mod private_links;
use private_links::private_targets;

/// Relative path for the default name. Use `Config::skill_path` for a running instance.
pub const SKILL_FILE: &str = "amused-discord/SKILL.md";
pub(crate) const DEFAULT_SKILL_NAME: &str = "amused-discord";
const PUBLIC_SUFFIX: &str = "-public-agents";
const SKILL_NAME_LIMIT: usize = 64;

// Reserve the entire longest prefix length for digests. A literal prefix
// can then never alias a shortened one, even if it looks like a hash.
pub(crate) fn public_skill_name(name: &str) -> String {
    let limit = SKILL_NAME_LIMIT - PUBLIC_SUFFIX.len();
    if name.len() < limit {
        format!("{name}{PUBLIC_SUFFIX}")
    } else {
        let digest = format!("{:x}", Sha256::digest(name.as_bytes()));
        format!("{}{PUBLIC_SUFFIX}", &digest[..limit])
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Route {
    pub guild_id: String,
    pub channel_id: String,
    pub session_id: Uuid,
    pub intake_mode: IntakeMode,
}

impl Route {
    pub(crate) fn mentions_only(&self) -> bool {
        self.intake_mode == IntakeMode::MentionsOrReplies
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum IntakeMode {
    #[default]
    Full,
    MentionsOrReplies,
}

struct ChannelPolicy {
    privacy_memory: String,
    bot_exchange_limit: u32,
}

pub struct Config {
    pub routes: BTreeMap<String, Route>,
    pub owner_user_id: String,
    pub muse_skills_dir: String,
    pub skill_name: String,
    post_rate_limits: BTreeMap<String, NonZeroU32>,
    agent_bot_ids: BTreeMap<String, BTreeSet<String>>,
    channel_policies: BTreeMap<String, ChannelPolicy>,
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
    skill_name: Option<String>,
    #[serde(default)]
    private_phrases: Vec<String>,
    guilds: BTreeMap<String, Guild>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Guild {
    channels: BTreeMap<String, String>,
    default_privacy_memory: Option<String>,
    default_bot_exchange_limit: Option<u32>,
    #[serde(default)]
    privacy_memory: BTreeMap<String, String>,
    #[serde(default)]
    bot_exchange_limit: BTreeMap<String, u32>,
    #[serde(default)]
    intake_mode: BTreeMap<String, String>,
    #[serde(default)]
    post_rate_limit_per_minute: BTreeMap<String, NonZeroU32>,
    #[serde(default)]
    agent_bot_ids: BTreeMap<String, Vec<String>>,
    // Old configurations can keep these keys after the scheduler is removed.
    #[serde(rename = "proactive_channels")]
    _proactive_channels: Option<serde::de::IgnoredAny>,
    #[serde(rename = "proactive_cooldown_minutes")]
    _proactive_cooldown_minutes: Option<serde::de::IgnoredAny>,
}

pub fn valid_id(s: &str) -> bool {
    s.starts_with(|c: char| matches!(c, '1'..='9')) && s.parse::<u64>().is_ok()
}

fn valid_skill_name(name: &str) -> bool {
    name.len() <= SKILL_NAME_LIMIT
        && name.split('-').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        })
}

fn skill_path(skills_dir: &str, skill_name: &str) -> String {
    format!("{skills_dir}/{skill_name}/SKILL.md")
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
        let skill_name = raw.skill_name.unwrap_or_else(|| DEFAULT_SKILL_NAME.into());
        ensure!(
            valid_skill_name(&skill_name),
            "skill_name must match [a-z0-9]+(-[a-z0-9]+)* and be at most 64 bytes"
        );
        ensure!(
            !skill_name.ends_with(PUBLIC_SUFFIX),
            "skill_name cannot end in the reserved suffix -public-agents"
        );
        let skills_dir = &raw.muse_skills_dir;
        ensure!(
            !skills_dir.trim().is_empty()
                && valid_vm_path(&skill_path(skills_dir, &skill_name))
                && valid_vm_path(&skill_path(skills_dir, &public_skill_name(&skill_name))),
            "both skill paths under muse_skills_dir must be printable relative VM paths within 4096 bytes"
        );
        ensure!(
            raw.private_phrases.iter().all(|phrase| !phrase.is_empty()),
            "private_phrases contains an empty phrase"
        );

        let mut routes = BTreeMap::new();
        let mut post_rate_limits = BTreeMap::new();
        let mut agent_bot_ids = BTreeMap::new();
        let mut channel_policies = BTreeMap::new();
        let mut sessions = BTreeSet::new();
        ensure!(!raw.guilds.is_empty(), "guilds must contain a route");
        for (guild_id, mut guild) in raw.guilds {
            ensure!(valid_id(&guild_id), "invalid guild ID");
            ensure!(!guild.channels.is_empty(), "guild has no channels");
            let default_privacy_memory = guild
                .default_privacy_memory
                .unwrap_or_else(|| "public-only".into());
            for mode in
                std::iter::once(&default_privacy_memory).chain(guild.privacy_memory.values())
            {
                ensure!(
                    matches!(mode.as_str(), "public-only" | "friends" | "nothing"),
                    "invalid privacy_memory mode"
                );
            }
            for (channel, limit) in guild.post_rate_limit_per_minute {
                ensure!(
                    guild.channels.contains_key(&channel),
                    "post rate limit has no channel route in this guild"
                );
                post_rate_limits.insert(channel, limit);
            }
            for (channel, authors) in guild.agent_bot_ids {
                ensure!(
                    guild.channels.contains_key(&channel),
                    "agent bot IDs have no channel route in this guild"
                );
                let mut ids = BTreeSet::new();
                for author in authors {
                    ensure!(valid_id(&author), "invalid agent bot ID");
                    ensure!(ids.insert(author), "duplicate agent bot ID in channel");
                }
                agent_bot_ids.insert(channel, ids);
            }
            for (channel_id, session) in guild.channels {
                ensure!(valid_id(&channel_id), "invalid channel ID");
                let session_id =
                    Uuid::parse_str(&session).map_err(|_| anyhow!("invalid side-chat UUID"))?;
                ensure!(!session_id.is_nil(), "nil side-chat UUID");
                ensure!(sessions.insert(session_id), "duplicate side-chat UUID");
                let policy = ChannelPolicy {
                    privacy_memory: guild
                        .privacy_memory
                        .remove(&channel_id)
                        .unwrap_or_else(|| default_privacy_memory.clone()),
                    bot_exchange_limit: guild
                        .bot_exchange_limit
                        .remove(&channel_id)
                        .or(guild.default_bot_exchange_limit)
                        .unwrap_or(6),
                };
                channel_policies.insert(channel_id.clone(), policy);
                let route = Route {
                    intake_mode: match guild.intake_mode.remove(&channel_id).as_deref() {
                        None | Some("full") => IntakeMode::Full,
                        Some("mentions-or-replies") => IntakeMode::MentionsOrReplies,
                        Some(_) => bail!("invalid intake_mode"),
                    },
                    guild_id: guild_id.clone(),
                    channel_id: channel_id.clone(),
                    session_id,
                };
                ensure!(
                    routes.insert(channel_id, route).is_none(),
                    "duplicate channel ID"
                );
            }
            ensure!(
                guild.privacy_memory.is_empty()
                    && guild.bot_exchange_limit.is_empty()
                    && guild.intake_mode.is_empty(),
                "channel policy has no channel route in this guild"
            );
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
            post_rate_limits,
            agent_bot_ids,
            channel_policies,
            owner_user_id: raw.owner_user_id,
            muse_skills_dir: raw.muse_skills_dir,
            skill_name,
            bot_token,
            private_phrases: raw.private_phrases,
        })
    }

    pub fn token(&self) -> &str {
        &self.bot_token
    }

    pub fn skill_path(&self) -> String {
        skill_path(&self.muse_skills_dir, &self.skill_name)
    }

    pub(crate) fn public_skill_path(&self) -> String {
        skill_path(&self.muse_skills_dir, &public_skill_name(&self.skill_name))
    }

    pub(crate) fn room_skill_name(&self, channel_id: &str) -> String {
        if self.channel_policies.get(channel_id).is_some_and(|policy| {
            policy.privacy_memory == "public-only" && policy.bot_exchange_limit == 0
        }) {
            public_skill_name(&self.skill_name)
        } else {
            self.skill_name.clone()
        }
    }

    pub fn post_rate_limit_per_minute(&self, channel_id: &str) -> u32 {
        self.post_rate_limits
            .get(channel_id)
            .map_or(30, |n| n.get())
    }

    /// Set the effective policy on an output object for a configured channel.
    pub(crate) fn stamp_policy(&self, channel_id: &str, body: &mut serde_json::Value) {
        let policy = &self.channel_policies[channel_id];
        body["privacy_memory"] = policy.privacy_memory.as_str().into();
        body["bot_exchange_limit"] = policy.bot_exchange_limit.into();
        match self.routes[channel_id].intake_mode {
            IntakeMode::Full => {
                body.as_object_mut()
                    .expect("policy target is an object")
                    .remove("intake_mode");
            }
            mode => body["intake_mode"] = serde_json::json!(mode),
        }
    }

    pub(crate) fn allows_agent_bot(&self, channel_id: &str, author_id: &str) -> bool {
        self.agent_bot_ids
            .get(channel_id)
            .is_some_and(|bots| bots.contains(author_id))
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
        let mut edits: Vec<_> = private_targets(s)
            .map(|range| (range, "[private link]"))
            .chain(signed_queries(s).map(|range| (range, "")))
            .collect();
        edits.sort_unstable_by_key(|(range, _)| range.start);
        for (range, replacement) in edits {
            if range.start >= start {
                admitted.push_str(&s[start..range.start]);
                admitted.push_str(replacement);
            }
            start = start.max(range.end);
        }
        admitted.push_str(&s[start..]);
        if start != 0 && self.sensitive(&admitted) {
            return None;
        }
        Some(admitted)
    }

    pub fn outgoing_allowed(&self, s: &str) -> bool {
        !self.sensitive(s)
            && private_targets(s).next().is_none()
            && signed_queries(s).next().is_none()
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

fn http_scheme_start(before_colon: &str) -> Option<usize> {
    ["https", "http"].into_iter().find_map(|scheme| {
        let start = before_colon.len().checked_sub(scheme.len())?;
        before_colon.as_bytes()[start..]
            .eq_ignore_ascii_case(scheme.as_bytes())
            .then_some(start)
    })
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
            let start = http_scheme_start(scheme_prefix)?;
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
fn after_link_label(text: &str) -> Option<&str> {
    let label = text.strip_prefix('[')?;
    label[label.find(['[', ']'])?..].strip_prefix("](")
}

fn starts_web_link(text: &str) -> bool {
    let Some((scheme, _)) = after_link_label(text).and_then(|s| s.split_once("//")) else {
        return false;
    };
    scheme.is_empty()
        || scheme.eq_ignore_ascii_case("https:")
        || scheme.eq_ignore_ascii_case("http:")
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

    fn configure_guild(settings: &str) -> Result<Config> {
        let source = BASE.replace(
            "[guilds.\"8000\".channels]",
            &format!("[guilds.\"8000\"]\n{settings}\n[guilds.\"8000\".channels]"),
        );
        load(
            &format!(
                "{source}\n[guilds.\"9000\".channels]\n\"9100\" = \"603975d7-ae79-4320-b154-5af11414b123\""
            ),
            Some(TOKEN),
        )
    }

    fn assert_policy(config: &Config, channel_id: &str, privacy: &str, limit: u32) {
        for mut body in [
            serde_json::json!({"content": "test"}),
            serde_json::json!({"content": "test", "privacy_memory": "stale", "bot_exchange_limit": -1}),
        ] {
            config.stamp_policy(channel_id, &mut body);
            assert_eq!(body["privacy_memory"], privacy);
            assert_eq!(body["bot_exchange_limit"], limit);
            assert_eq!(body["content"], "test");
        }
    }

    #[test]
    fn policy_defaults_are_independent_and_compatible_with_old_configs() {
        let old = load(BASE, Some(TOKEN)).unwrap();
        assert_policy(&old, "8100", "public-only", 6);
        assert!(!old.routes["8100"].mentions_only());
        let privacy = configure_guild("default_privacy_memory = 'friends'").unwrap();
        assert_policy(&privacy, "8100", "friends", 6);
        let limit = configure_guild("default_bot_exchange_limit = 0").unwrap();
        assert_policy(&limit, "8100", "public-only", 0);
    }

    #[test]
    fn intake_mode_is_per_route_and_only_stamped_for_mentions_or_replies() {
        let cfg =
            configure_guild("intake_mode = {'8100' = 'mentions-or-replies', '8101' = 'full'}")
                .unwrap();
        assert!(cfg.routes["8100"].mentions_only());
        for full in ["8101", "9100"] {
            assert!(!cfg.routes[full].mentions_only());
            let mut body = serde_json::json!({"content": "test", "intake_mode": "stale"});
            cfg.stamp_policy("8100", &mut body);
            assert_eq!(body["intake_mode"], "mentions-or-replies");
            cfg.stamp_policy(full, &mut body);
            assert_eq!(
                body,
                serde_json::json!({
                    "content": "test", "privacy_memory": "public-only", "bot_exchange_limit": 6
                })
            );
        }
    }

    #[test]
    fn policy_overrides_resolve_each_field_within_its_guild() {
        let cfg = configure_guild(
            "default_privacy_memory = 'friends'\n\
             default_bot_exchange_limit = 4294967295\n\
             privacy_memory = {'8100' = 'nothing'}\n\
             bot_exchange_limit = {'8101' = 0}",
        )
        .unwrap();
        assert_policy(&cfg, "8100", "nothing", u32::MAX);
        assert_policy(&cfg, "8101", "friends", 0);
        assert_policy(&cfg, "9100", "public-only", 6);

        let cfg = configure_guild(
            "privacy_memory = {'8100'='friends'}\nbot_exchange_limit = {'8100'=4294967295}",
        )
        .unwrap();
        assert_policy(&cfg, "8100", "friends", u32::MAX);
        assert_policy(&cfg, "8101", "public-only", 6);
    }

    #[test]
    fn room_skill_uses_effective_privacy_and_exchange_limit() {
        for (privacy, zero_limit_skill) in [
            ("public-only", "amused-discord-public-agents"),
            ("friends", "amused-discord"),
            ("nothing", "amused-discord"),
        ] {
            let config = configure_guild(&format!(
                "default_privacy_memory = '{privacy}'\n\
                 default_bot_exchange_limit = 0\n\
                 bot_exchange_limit = {{'8101' = 1}}"
            ))
            .unwrap();
            assert_eq!(config.room_skill_name("8100"), zero_limit_skill);
            assert_eq!(config.room_skill_name("8101"), "amused-discord");
            assert_eq!(config.room_skill_name("9100"), "amused-discord");
        }
    }

    #[test]
    fn default_and_custom_instances_select_their_own_room_skills() {
        let source = format!(
            "{BASE}\n[guilds.'8000']\n\
             default_privacy_memory = 'friends'\n\
             default_bot_exchange_limit = 0\n\
             privacy_memory = {{'8100' = 'public-only'}}"
        );
        let default = load(&source, Some(TOKEN)).unwrap();
        let custom = load(&format!("skill_name = 'second-bot'\n{source}"), Some(TOKEN)).unwrap();
        assert_eq!(
            default.room_skill_name("8100"),
            "amused-discord-public-agents"
        );
        assert_eq!(default.room_skill_name("8101"), "amused-discord");
        assert_eq!(custom.room_skill_name("8100"), "second-bot-public-agents");
        assert_eq!(custom.room_skill_name("8101"), "second-bot");
    }

    #[test]
    fn policy_rejects_invalid_modes_types_and_unrouted_channels() {
        for value in [
            "'everything'",
            "'Friends'",
            "'private phrase'",
            "2",
            "{friends={}}",
            "['friends']",
        ] {
            for setting in [
                format!("default_privacy_memory = {value}"),
                format!("privacy_memory = {{'8100' = {value}}}"),
            ] {
                let error = configure_guild(&setting).unwrap_err();
                assert!(!format!("{error:#?}").contains("private phrase"));
            }
        }
        for value in ["-1", "4294967296", "1.5", "'6'", "false", "[]"] {
            for setting in [
                format!("default_bot_exchange_limit = {value}"),
                format!("bot_exchange_limit = {{'8100' = {value}}}"),
            ] {
                assert!(configure_guild(&setting).is_err(), "{setting}");
            }
        }
        for (key, value) in [
            ("privacy_memory", "'friends'"),
            ("bot_exchange_limit", "6"),
            ("intake_mode", "'mentions-or-replies'"),
        ] {
            assert!(configure_guild(&format!("{key} = {value}")).is_err());
            for channel in ["private phrase", "8199", "9100"] {
                let setting = format!("{key} = {{'{channel}' = {value}}}");
                let error = configure_guild(&setting).unwrap_err();
                assert!(!format!("{error:#?}").contains(channel));
            }
        }
    }

    #[test]
    fn intake_mode_rejects_invalid_values_and_duplicate_overrides() {
        for value in [
            "'Full'",
            "'mentions_only'",
            "'private phrase'",
            "true",
            "{full = {}}",
            "['mentions-or-replies']",
        ] {
            let setting = format!("intake_mode = {{'8100' = {value}}}");
            let error = configure_guild(&setting).unwrap_err();
            assert!(!format!("{error:#?}").contains("private phrase"));
        }
        let duplicate = "intake_mode = {'8100' = 'full', '8100' = 'mentions-or-replies'}";
        assert!(configure_guild(duplicate).is_err());
    }

    #[test]
    fn example_config_loads_with_a_fixture_token() {
        let example =
            include_str!("../config.example.toml").replace("REPLACE_WITH_DISCORD_BOT_TOKEN", TOKEN);
        let cfg = load(&example, None).unwrap();
        assert_policy(&cfg, "8100", "public-only", 3);
        assert_policy(&cfg, "8101", "nothing", 6);
        assert_policy(&cfg, "8102", "friends", 6);
        assert!(cfg.routes["8102"].mentions_only());
    }

    #[test]
    fn post_limits_are_positive_u32_and_scoped_to_the_guild_channel() {
        let cfg =
            configure_guild("post_rate_limit_per_minute = {'8100'=1,'8101'=4294967295}").unwrap();
        assert_eq!(cfg.post_rate_limit_per_minute("8100"), 1);
        assert_eq!(cfg.post_rate_limit_per_minute("8101"), u32::MAX);
        assert_eq!(cfg.post_rate_limit_per_minute("9100"), 30);
        for entry in [
            "'8100'=0",
            "'8100'=-1",
            "'8100'=4294967296",
            "'8100'=0.5",
            "'8100'='1'",
            "'8199'=1",
            "'9100'=1",
        ] {
            assert!(
                configure_guild(&format!("post_rate_limit_per_minute = {{{entry}}}")).is_err(),
                "{entry}"
            );
        }
    }

    #[test]
    fn agent_bot_ids_are_unique_snowflakes_per_routed_channel() {
        let cfg =
            configure_guild("agent_bot_ids = {'8100'=['8300','8301'],'8101'=['8301']}").unwrap();
        assert!(cfg.allows_agent_bot("8100", "8300"));
        assert!(cfg.allows_agent_bot("8100", "8301"));
        assert!(cfg.allows_agent_bot("8101", "8301"));
        assert!(!cfg.allows_agent_bot("8101", "8300"));
        assert!(!cfg.allows_agent_bot("9100", "8301"));
        assert!(!cfg.allows_agent_bot("8100", "8399"));
        for entry in [
            "'8100'=['8300','8300']",
            "'8100'=['0']",
            "'8100'=['08300']",
            "'8100'=['18446744073709551616']",
            "'8100'=[8300]",
            "'8100'='8300'",
            "'8199'=['8300']",
            "'9100'=['8300']",
        ] {
            assert!(
                configure_guild(&format!("agent_bot_ids = {{{entry}}}")).is_err(),
                "{entry}"
            );
        }
    }

    #[test]
    fn legacy_proactive_settings_leave_default_posting_policy_in_effect() {
        let cfg = configure_guild(
            "proactive_channels = ['8100']\nproactive_cooldown_minutes = {'8100'=2}",
        )
        .unwrap();
        assert_eq!(cfg.post_rate_limit_per_minute("8100"), 30);
        assert_eq!(cfg.post_rate_limit_per_minute("8101"), 30);
        assert!(!cfg.allows_agent_bot("8100", "8300"));
    }

    #[test]
    fn config_sources_and_route_fields() {
        let explicit = format!("bot_token = \"{TOKEN}\"\n{BASE}");
        let config = load(&explicit, Some("fallback")).unwrap();
        assert_eq!(config.token(), TOKEN);
        assert_eq!(config.owner_user_id, "8300");
        assert_eq!(config.muse_skills_dir, "workspace/custom-skills");
        assert_eq!(config.skill_name, "amused-discord");
        assert_eq!(
            config.skill_path(),
            format!("workspace/custom-skills/{SKILL_FILE}")
        );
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
    fn custom_skill_names_select_the_skill_file() {
        for name in ["0", "channel-2-bot", &"a".repeat(64)] {
            let source = format!("skill_name = '{name}'\n{BASE}");
            let config = load(&source, Some(TOKEN)).unwrap();
            assert_eq!(config.skill_name, name);
            assert_eq!(
                config.skill_path(),
                format!("workspace/custom-skills/{name}/SKILL.md")
            );
        }
    }

    #[test]
    fn invalid_skill_names_are_rejected_without_echoing_configuration() {
        for name in [
            "",
            "-",
            "-bot",
            "bot-",
            "a--b",
            "../escape",
            "a/b",
            r"a\b",
            ".",
            "..",
            "A",
            "a_b",
            "a.b",
            "é",
            "１",
            " bot",
            "bot ",
            "a b",
            "a\tb",
            "a\nb",
            "a\0b",
            &"a".repeat(65),
        ] {
            let value = toml::Value::String(name.into());
            let source = format!("skill_name = {value}\n{BASE}");
            let error = load(&source, Some(TOKEN)).unwrap_err();
            assert_eq!(
                error.to_string(),
                "skill_name must match [a-z0-9]+(-[a-z0-9]+)* and be at most 64 bytes",
                "{name:?}"
            );
        }
        for value in ["17", "false", "[]", "{ key = 'private phrase' }"] {
            let source = format!("skill_name = {value}\n{BASE}");
            let error = load(&source, Some(TOKEN)).unwrap_err();
            assert!(error.to_string().starts_with("invalid TOML configuration"));
            assert!(!format!("{error:#}").contains("private phrase"));
        }
    }

    #[test]
    fn companion_names_are_bounded_and_separate_from_primary_names() {
        let primary = "amused-discord-testing";
        assert_eq!(
            public_skill_name(primary),
            "amused-discord-testing-public-agents"
        );
        let shared = "a".repeat(49);
        assert_eq!(
            public_skill_name(&shared),
            format!("{shared}-public-agents")
        );
        let mut seen = BTreeSet::new();
        for name in [
            primary,
            DEFAULT_SKILL_NAME,
            &shared,
            &format!("{shared}a"),
            &format!("{shared}b"),
            &"a".repeat(64),
        ] {
            let companion = public_skill_name(name);
            assert!(seen.insert(companion.clone()));
            assert!(valid_skill_name(&companion));
            let source = format!("skill_name = '{name}'\n{BASE}");
            let config = load(&source, Some(TOKEN)).unwrap();
            assert_eq!(
                config.public_skill_path(),
                format!("workspace/custom-skills/{companion}/SKILL.md")
            );
            let collision = format!("skill_name = '{companion}'\n{BASE}");
            let error = load(&collision, Some(TOKEN)).unwrap_err();
            assert_eq!(
                error.to_string(),
                "skill_name cannot end in the reserved suffix -public-agents"
            );
        }
    }

    #[test]
    fn skill_path_limit_includes_both_names() {
        for name in [DEFAULT_SKILL_NAME, "x", &"x".repeat(64)] {
            let suffix = format!("/{}/SKILL.md", public_skill_name(name));
            let prefix = "x".repeat(4095 - suffix.len());
            let source = format!("skill_name = '{name}'\n{BASE}");
            let at_limit = source.replace("workspace/custom-skills", &format!("{prefix}x"));
            let config = load(&at_limit, Some(TOKEN)).unwrap();
            assert!(config.skill_path().len() <= 4096);
            assert_eq!(config.public_skill_path().len(), 4096);
            let over_limit = source.replace("workspace/custom-skills", &format!("{prefix}é"));
            let error = load(&over_limit, Some(TOKEN)).unwrap_err();
            assert_eq!(
                error.to_string(),
                "both skill paths under muse_skills_dir must be printable relative VM paths within 4096 bytes"
            );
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
        ] {
            assert!(load(&BASE.replace("workspace/custom-skills", path), Some(TOKEN)).is_err());
        }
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
            "https://elsewhere.test/discord.com/api/webhooks/8100/test-token",
        ] {
            assert!(!config.sensitive(plain));
            assert_eq!(config.inbound_text(plain).as_deref(), Some(plain));
            assert!(config.outgoing_allowed(plain));
        }
        let userinfo = "https://discord.com@elsewhere.test/api/webhooks/8100/test-token";
        assert!(discord_links(userinfo).next().is_none());
        assert!(!config.sensitive(userinfo));
        assert_eq!(
            config.inbound_text(userinfo).as_deref(),
            Some("[private link]")
        );
        assert!(!config.outgoing_allowed(userinfo));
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
            "https://cdn.discordapp.com/icons/8/pic?hm=ab",
            "https://MEDIA.discordapp.net/attachments/8/9/pic?w=100&h=100",
            "https://cdn.discordapp.com/attachments/8/9/pic#anchor?hm=ab",
        ] {
            assert_eq!(config.inbound_text(plain).as_deref(), Some(plain));
            assert!(config.outgoing_allowed(plain));
        }
        assert_eq!(config.inbound_text(&format!("{first}?hm={TOKEN}")), None);
        let userinfo = "https://cdn.discordapp.com@elsewhere.test/attachments/8/9/pic?hm=ab";
        assert!(discord_links(userinfo).next().is_none());
        assert_eq!(signed_queries(userinfo).next(), None);
        assert_eq!(
            config.inbound_text(userinfo).as_deref(),
            Some("[private link]")
        );
        assert!(!config.outgoing_allowed(userinfo));
    }

    #[test]
    fn redact_whole_private_targets_and_reject_outbound_echoes() {
        let config = load(BASE, Some(TOKEN)).unwrap();
        let article =
            "https://news.example/private/auth/2026?utm_source=discord&topic=tokens#latest";
        for target in [
            "http://127.2.3.4/draft",
            "http://2130706433",
            "http://[::1]",
            "http://192.168.4.2:1234/draft",
            "http://172.31.0.3/draft",
            "http://169.254.169.254/info",
            "http://[fe80::2]/draft",
            "http://[fe80::2%25eth0]/draft",
            "http://[fd00::3]/draft",
            "http://[::ffff:10.0.0.1]/draft",
            "HTTP://LOCALHOST.:8080/x",
            "https://build/draft",
            "https://build.local/draft",
            "https://a.b.internal/draft",
            "https://wiki.home.arpa/draft",
            "https://only-user@public.example/path",
            "https://user:pass@public.example/path",
            "https://files.example/doc?X-Amz-Credential=example",
            "https://files.example/doc?x-goog-signature=example",
            "https://files.example/doc?sv=1&sig=example",
            "https://files.example/doc?Key-Pair-Id=example&Signature=example",
            "https://files.example/doc?%61pi_key=example",
            "https://files.example/doc?topic=public#access_token=example",
            "https://files.example/#/route?ID_TOKEN=example",
            "https://files.example/doc#?accessToken=example",
            "https://cdn.discordapp.com/attachments/8/9/pic?ex=1&token=example",
        ] {
            for (prefix, suffix) in [
                ("See ", format!(". Read {article}")),
                ("[draft](", format!(")[read more]({article})")),
                ("<", format!("><{article}>")),
            ] {
                let text = format!("{prefix}{target}{suffix}");
                assert_eq!(
                    config.inbound_text(&text),
                    Some(format!("{prefix}[private link]{suffix}"))
                );
                assert!(!config.outgoing_allowed(&text));
            }
        }
        let plain = format!(
            "[read]({article}) · <http://172.32.0.1> · https://local.example/?topic=token#signature"
        );
        assert_eq!(config.inbound_text(&plain).as_deref(), Some(plain.as_str()));
        assert!(config.outgoing_allowed(&plain));
        for target in [
            "[draft](https://files.example/doc(a|b)?token=value!)",
            r"[draft](https://files.example/doc\)?token=value.)",
            r"[draft](https://files.example/doc?access\_token=value)",
            "[draft](<https://files.example/doc(a|b)?token=value!>)",
        ] {
            let expected = if target.contains('<') {
                "[draft](<[private link]>)"
            } else {
                "[draft]([private link])"
            };
            assert_eq!(config.inbound_text(target).as_deref(), Some(expected));
            assert!(!config.outgoing_allowed(target));
        }
        assert_eq!(
            config.inbound_text(&format!("See https://localhost/{TOKEN}")),
            None
        );
        assert_eq!(
            config.inbound_text("private phrase https://localhost/draft"),
            None
        );
    }

    fn assert_private_link(config: &Config, target: &str) {
        let public = "https://news.example/article?utm_campaign=release#signature";
        for (text, expected) in [
            (
                format!("Read {target}. Also {public}"),
                format!("Read [private link]. Also {public}"),
            ),
            (
                format!("[draft]({target})[news]({public})"),
                format!("[draft]([private link])[news]({public})"),
            ),
            (
                format!("[news]({public})[draft]({target})"),
                format!("[news]({public})[draft]([private link])"),
            ),
            (
                format!("<{public}><{target}>"),
                format!("<{public}><[private link]>"),
            ),
            (
                format!("{public}[other source]({target})"),
                format!("{public}[other source]([private link])"),
            ),
        ] {
            assert_eq!(
                config.inbound_text(&text).as_deref(),
                Some(expected.as_str()),
                "{target}"
            );
            assert!(!config.outgoing_allowed(&text), "{target}");
        }
    }

    #[test]
    fn compound_credentials_are_private() {
        let config = load(BASE, Some(TOKEN)).unwrap();
        for fields in [
            "?secret_key=",
            "?secretkey=test",
            "?SECRET_KEY=test",
            "?Secret-Key=test",
            "?access_key=test",
            "?private_key=test",
            "?session_key=test",
            "?x-api-key=test",
            "?credentials=test",
            "?passwd=test",
            "?pwd=test",
            "?bearer=test",
            "?secret%5Fkey=test",
            "?secret_token=test",
            "?signing_key=test",
            "?encryption_key=test",
            "?master_password=test",
            "?app_secret=test",
            "?webhook_secret=test",
            "?csrf_token=test",
            "?user_password=test",
            "?database_password=test",
            "?consumer_secret=test",
            "?application_secret=test",
            "?auth_password=test",
            "?login_token=test",
            "?otp_token=test",
            "?totp_secret=test",
            "?csrf_key=test",
            "?oauth-csrf-token=test",
            "?x-app-secret=test",
            "?my-secret-token=test",
            "?my_app_secret=test",
            "?apple_secret=test",
            "?tenant%5Fuser%2Dpasswd=test",
            "#tenant%2Elogin%5Ftoken=test",
            "?primaryDatabasePassword=test",
            "?tenantCSRFToken=test",
            "?tenant_key_pair_id=test",
            "?tenant_loginToken=test",
            "?tenant_scope_secrettoken=test",
            "#Signing%2DKey=test",
            "#X%2DAPI%2DKey=test",
            "?aws_secret_access_key=test",
            "?service-api-key=test",
            "?oauthAccessToken=test",
            "?token",
            "?key=test",
            "?article=1;token=test",
            "#/route?topic=news;secret_key=test",
        ] {
            assert_private_link(&config, &format!("https://files.example/doc{fields}"));
        }
        for public in [
            "https://news.example/secret_key/bearer?sort_key=title&topic=access_token#signature",
            "https://news.example/article?code=204",
            "https://news.example/article#code=204",
            "https://news.example/article?state=current",
            "https://news.example/article#secret_key",
            "https://news.example/article?keyword=passwd&monkey=secret&public_key=keyboard",
            "https://news.example/article?page_token=next&token_count=10",
            "https://news.example/article?public_key=visible&sort_key=date&page_cursor=abc",
            "https://news.example/article?topic=credentials%3Dtest",
            "https://news.example/article?monkey=capuchin&publication=weekly&apple=fruit",
            "https://news.example/article?app_page_token=next&secret_count=3&token_count=10",
            "https://news.example/article?my_public_key=visible&my_sort_key=date&my_page_cursor=next",
            "https://news.example/article?notsecret=topic&mysecret_token=topic&secretary=title",
            "https://news.example/article?q=new%3Btoken%3Dtest",
            "https://news.example/article#topic=guide?secret_key=test",
        ] {
            assert_eq!(config.inbound_text(public).as_deref(), Some(public));
            assert!(config.outgoing_allowed(public));
        }
    }

    #[test]
    fn oauth_code_needs_a_companion_field() {
        let config = load(BASE, Some(TOKEN)).unwrap();
        for fields in [
            "?co%64e=test&state=test",
            "?iss=test&code=test",
            "#code=test&iss=test",
            "#/callback?state=test&code=test",
            "?state=test;code=test",
        ] {
            assert_private_link(&config, &format!("https://files.example/callback{fields}"));
        }
    }

    #[test]
    fn redirect_values_must_be_whole_explicit_urls() {
        let config = load(BASE, Some(TOKEN)).unwrap();
        for query in [
            "next=https://127.0.0.1/admin",
            "return_to=https://user:pass@internal.corp/app",
            "next=https%3A%2F%2F192.168.1.3%2Fadmin",
            "to=https%3A%2F%2Ftest%3Apass%40public.example%2Fdoc",
            "to=https%3A%2F%2Ffiles.example%2Fdoc%3Fsigning_key%3Dtest",
        ] {
            assert_private_link(&config, &format!("https://public.example/redirect?{query}"));
        }
        for query in [
            "to=https://news.example/article",
            "to=https%3A%2F%2Fnews.example%2Farticle%3Ftopic%3Dtoken",
            "note=see%20https://localhost/admin",
            "example=/guide/https://localhost/admin",
            "topic=credential%3Dtest",
        ] {
            let public = format!("https://public.example/redirect?{query}");
            assert_eq!(
                config.inbound_text(&public).as_deref(),
                Some(public.as_str())
            );
            assert!(config.outgoing_allowed(&public));
        }
    }

    #[test]
    fn private_links_keep_underscore_emphasis_and_literal_underscores() {
        let config = load(BASE, Some(TOKEN)).unwrap();
        for target in [
            "http://127.0.0.1",
            "http://192.168.1.1",
            "http://[::1]",
            "http://wiki.local",
            "http://build.internal",
            "http://dev_build.local/a_b_",
            "https://files.example/download?access_token=test_value_",
        ] {
            for mark in ["_", "__"] {
                let text = format!("See {mark}{target}{mark}. More here.");
                assert_eq!(
                    config.inbound_text(&text),
                    Some(format!("See {mark}[private link]{mark}. More here.")),
                    "{text}"
                );
                assert!(!config.outgoing_allowed(&text), "{text}");
            }
        }
        for text in [
            "Use _a_b_ or __snake_case__ in a sentence.",
            "https://wiki.local_/public_path?q=some_value_",
            "_https://dev_build.example/a_b?query_key=public_value__",
            "prefix_localhost/admin_suffix",
        ] {
            assert_eq!(config.inbound_text(text).as_deref(), Some(text));
            assert!(config.outgoing_allowed(text));
        }
        assert_eq!(
            config
                .inbound_text("http://dev_build.local/a_b_")
                .as_deref(),
            Some("[private link]")
        );
    }

    #[test]
    fn private_links_keep_whitespace_in_padded_markdown() {
        let config = load(BASE, Some(TOKEN)).unwrap();
        for (prefix, suffix) in [
            ("[draft]( ", " )"),
            ("[draft]( <", "> )"),
            ("[draft](\t", ")"),
        ] {
            let text = format!(
                r"{prefix}https://files.example/doc?access\_token=test!{suffix}[more](https://news.example/a_b)"
            );
            let expected =
                format!("{prefix}[private link]{suffix}[more](https://news.example/a_b)");
            assert_eq!(
                config.inbound_text(&text).as_deref(),
                Some(expected.as_str()),
                "{text}"
            );
            assert!(!config.outgoing_allowed(&text), "{text}");
        }
        let public = r"[article]( <https://news.example/snake_case?topic\_id=public_value> )";
        assert_eq!(config.inbound_text(public).as_deref(), Some(public));
        assert!(config.outgoing_allowed(public));
    }

    #[test]
    fn private_links_preserve_nested_emphasis_in_either_order() {
        let config = load(BASE, Some(TOKEN)).unwrap();
        for (open, target, close) in [
            ("__*", "http://127.0.0.1", "*__"),
            ("__**", "http://wiki.local", "**__"),
            ("__*", "https://127.0.0.1/admin", "*__"),
            ("**_", "https://wiki.local/path_", "_**"),
            ("_~~**", "http://127.0.0.1", "**~~_"),
        ] {
            let text = format!("See {open}{target}{close}.");
            assert_eq!(
                config.inbound_text(&text),
                Some(format!("See {open}[private link]{close}.")),
                "{text}"
            );
            assert!(!config.outgoing_allowed(&text), "{text}");
        }
        let public = "__**https://news.example/my_story_**__ and **_ordinary_words_**";
        assert_eq!(config.inbound_text(public).as_deref(), Some(public));
        assert!(config.outgoing_allowed(public));
    }

    #[test]
    fn slack_incoming_webhook_targets_are_private() {
        let config = load(BASE, Some(TOKEN)).unwrap();
        for host in ["hooks.slack.com", "hooks.slack-gov.com"] {
            assert_private_link(&config, &format!("https://{host}/services/T000/B000/test"));
        }
        for public in [
            "https://hooks.slack.com/services/T000/B000",
            "https://hooks.slack.com/articles/T000/B000/test",
            "https://hooks.slack.com/services/about/webhooks/guide",
            "https://community.slack.com/services/T000/B000/test",
            "https://hooks.slack.com.other.example/services/T000/B000/test",
            "https://news.example/hooks.slack.com/services/T000/B000/test",
        ] {
            assert_eq!(config.inbound_text(public).as_deref(), Some(public));
            assert!(config.outgoing_allowed(public));
        }
    }

    #[test]
    fn private_network_links_require_a_recognizable_authority() {
        let config = load(BASE, Some(TOKEN)).unwrap();
        for target in [
            "//127.0.0.1/admin",
            "//build/private",
            "//user@public.example/f",
            "127.0.0.1/admin",
            "10.0.0.1/health",
            "http://10.0.0.0/8",
            "//10.0.0.1/admin",
            "//wiki.internal",
            "localhost/admin",
            "localhost:3000/health",
            "wiki.internal/notes",
            "build.local:8080",
            "[::1]/admin",
            "ftp://127.0.0.1/a",
            "ftp://user:pass@files.example/a",
            "ws://127.0.0.1/a",
            "WSS://server.lan/a",
            "sftp://192.168.0.1/dir",
            "http://[fec0::1]/a",
            "http://[::ffff:0:127.0.0.1]/a",
        ] {
            assert_private_link(&config, target);
        }
        for public in [
            "Allow 10.0.0.0/8 and 192.168.0.0/16 in the firewall.",
            "I'd rate it 10.5/10",
            "p = 0.3/0.7",
            "Score 127.5/200",
            "x = a //2",
            "foo(); //TODO fix",
            "Read notes/drafts here or use /var/localhost/admin and ./127.0.0.1/file.",
            "The date is 2026/12/13 and the code is 200/OK.",
            "https://news.example/manual/127.0.0.1/admin?q=localhost/path",
            "https://news.example/manual/(localhost/admin)/ftp://127.0.0.1",
            "//news.example/archive/localhost/admin",
            "news.example/guide/(localhost/admin)",
            "ftp://public.example/path",
            "ws://8.8.8.8/ws",
            "http://[::ffff:0:8.8.8.8]/a",
            "https://localhost.news.example/path",
            "email@localhost/admin",
            "How to use localhost.",
            "yes:123",
        ] {
            assert_eq!(config.inbound_text(public).as_deref(), Some(public));
            assert!(config.outgoing_allowed(public));
        }
    }
}
