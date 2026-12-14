use std::net::Ipv4Addr;
use std::ops::Range;

use url::{Host, ParseError, Url, form_urlencoded};

use super::after_link_label;

pub(super) fn private_targets(text: &str) -> impl Iterator<Item = Range<usize>> + '_ {
    let mut consumed = 0;
    text.char_indices().filter_map(move |(start, first)| {
        if start < consumed || !(first.is_alphanumeric() || matches!(first, '/' | '[' | '%')) {
            return None;
        }
        let before = &text[..start];
        let boundary = before.trim_end_matches('_');
        // Do not start in the middle of a hostname, scheme, email or path.
        if boundary.ends_with(|c: char| {
            c.is_alphanumeric() || matches!(c, '.' | '-' | '+' | '_' | '@' | '/' | '\\' | '%')
        }) {
            return None;
        }
        let markdown = before
            .strip_suffix('<')
            .unwrap_or(before)
            .trim_end()
            .ends_with("](");
        let target = destination(before, &text[start..], markdown);
        let classify = |s: &str| classify_target(s, markdown || before.ends_with('<'));
        let private = if markdown
            && target.contains('\\')
            && classify(&unescape_markdown(target)) == Some(true)
        {
            true
        } else {
            classify(target)?
        };
        // A public URL can itself contain URL-shaped text in its path or query.
        consumed = start + target.len();
        private.then_some(start..consumed)
    })
}

fn classify_target(target: &str, wrapped: bool) -> Option<bool> {
    let (address, bare) = if let Some(address) = target.strip_prefix("//") {
        (address, false)
    } else if let Some(address) = scheme_address(target) {
        (address, false)
    } else {
        (target, true)
    };
    let authority = address.split(['/', '?', '#', '\\']).next()?;
    if authority.is_empty()
        || (bare
            && (authority.contains('@')
                || (!wrapped && authority.len() == address.len() && !authority.contains(':'))))
    {
        return None;
    }
    // Parse all authority forms with the same host/IP normalization. No base
    // URL, DNS lookup or request is needed.
    let url = parse_target(&format!("https://{address}"))?;
    if bare || target.starts_with("//") {
        match url.host()? {
            // Do not infer a host from an ordinary path, emoji name:ID or //TODO.
            Host::Domain(host)
                if !host.contains('.')
                    && host != "localhost"
                    && (bare || (address == authority && !authority.contains([':', '@']))) =>
            {
                return None;
            }
            Host::Ipv4(_) if url.username().is_empty() && url.password().is_none() => {
                let host = authority.split(':').next()?.trim_end_matches('.');
                // WHATWG also parses decimal fractions and integers as IPv4.
                if host.parse::<Ipv4Addr>().is_err() {
                    return None;
                }
                if bare
                    && host == authority
                    && address[authority.len()..]
                        .strip_prefix('/')
                        .and_then(|mask| mask.parse::<u8>().ok())
                        .is_some_and(|bits| bits <= 32)
                {
                    return None; // A literal IPv4 CIDR.
                }
            }
            _ => {}
        }
    }
    Some(private_url(&url) || url.query().is_some_and(private_redirect_value))
}

fn scheme_address(target: &str) -> Option<&str> {
    let (scheme, address) = target.split_once("://")?;
    (scheme.starts_with(|c: char| c.is_ascii_alphabetic())
        && scheme
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.')))
    .then_some(address)
}

// Inspect one decoded query value at a time. Only a whole absolute URL is
// a candidate. Do not recurse through arbitrary redirect chains or prose.
fn private_redirect_value(query: &str) -> bool {
    query
        .split(';')
        .flat_map(|part| form_urlencoded::parse(part.as_bytes()))
        .any(|(_, value)| {
            let Some(address) = scheme_address(&value) else {
                return false;
            };
            if address.is_empty()
                || address.starts_with(['/', '?', '#', '\\'])
                || value.contains(char::is_whitespace)
            {
                return false;
            }
            parse_target(&format!("https://{address}")).is_some_and(|url| private_url(&url))
        })
}

fn parse_target(target: &str) -> Option<Url> {
    match Url::parse(target) {
        // The URL parser rejects scoped IPv6 literals. Keep the scope in the
        // redacted span and parse the address without its interface identifier.
        Err(ParseError::InvalidIpv6Address) => {
            let (prefix, literal) = target.split_once('[')?;
            let (literal, rest) = literal.split_once(']')?;
            let (address, _) = literal.split_once('%')?;
            Url::parse(&format!("{prefix}[{address}]{rest}")).ok()
        }
        parsed => parsed.ok(),
    }
}

fn unescape_markdown(target: &str) -> String {
    let mut chars = target.chars().peekable();
    let mut result = String::with_capacity(target.len());
    while let Some(ch) = chars.next() {
        result.push(if ch == '\\' {
            chars.next_if(char::is_ascii_punctuation).unwrap_or(ch)
        } else {
            ch
        });
    }
    result
}

// Keep Markdown wrappers, adjacent links and prose punctuation outside the
// replacement. An angle autolink already has an unambiguous end.
fn destination<'a>(before: &str, rest: &'a str, markdown: bool) -> &'a str {
    let angled = before.ends_with('<');
    let until = rest.find(|c: char| {
        c.is_whitespace() || matches!(c, '<' | '>') || (!angled && matches!(c, '"' | '`'))
    });
    let word = &rest[..until.unwrap_or(rest.len())];
    if angled {
        return word;
    }
    let opening = &before[before.trim_end_matches(['_', '*', '~']).len()..];
    let wrapped = markdown || before.ends_with('(');
    let mut parens = 0;
    let mut brackets = 0;
    let mut escaped = false;
    let mut end = 0;
    for (i, ch) in word.char_indices() {
        if !escaped {
            match ch {
                '[' if !wrapped
                    && after_link_label(&rest[i..])
                        .and_then(|after| after.split_once(')'))
                        .is_some_and(|(target, _)| {
                            classify_target(target.trim().trim_matches(['<', '>']), true).is_some()
                        }) =>
                {
                    break;
                }
                '|' if !wrapped && word[i..].starts_with("||") => break,
                '(' => parens += 1,
                '[' => brackets += 1,
                ')' if parens > 0 => parens -= 1,
                ']' if brackets > 0 => brackets -= 1,
                ')' if wrapped => return &word[..i],
                ']' if before.ends_with('[') || word[i..].starts_with("](") => return &word[..i],
                '*' | '~' if opening.is_empty() => continue,
                '.' | ',' | '!' | ':' | ';' | ')' | ']' | '}' | '\'' | '”' | '’' => continue,
                _ => {}
            }
        }
        escaped = !escaped && ch == '\\';
        end = i + ch.len_utf8();
    }
    if markdown {
        return word;
    }
    let target = &word[..end];
    // Nested emphasis closes in reverse order. Preserve any underscores in
    // the URL itself, even when the path ends with one against the closer.
    if target.bytes().rev().take(opening.len()).eq(opening.bytes()) {
        &target[..end - opening.len()]
    } else {
        target.trim_end_matches(['*', '~'])
    }
}

fn local_ipv4(ip: Ipv4Addr) -> bool {
    ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || matches!(ip.octets(), [0, ..] | [100, 64..=127, ..])
}

fn private_url(url: &Url) -> bool {
    if !url.username().is_empty() || url.password().is_some() {
        return true;
    }
    let local = match url.host() {
        Some(Host::Ipv4(ip)) => local_ipv4(ip),
        Some(Host::Ipv6(ip)) => {
            ip.is_loopback()
                || ip.is_unspecified()
                || ip.is_unique_local()
                || ip.is_unicast_link_local()
                || (ip.segments()[0] & 0xffc0) == 0xfec0 // legacy site-local fec0::/10
                || ip.to_ipv4().is_some_and(local_ipv4)
                || (matches!(ip.segments(), [0, 0, 0, 0, 0xffff, 0, ..])
                    && local_ipv4(Ipv4Addr::from(ip.to_bits() as u32))) // IPv4-translated /96
        }
        Some(Host::Domain(host)) => {
            let host = host.trim_end_matches('.');
            !host.contains('.')
                || host == "home.arpa"
                || [
                    ".localhost",
                    ".local",
                    ".localdomain",
                    ".internal",
                    ".intranet",
                    ".lan",
                    ".home.arpa",
                    ".home",
                    ".corp",
                ]
                .iter()
                .any(|suffix| host.ends_with(suffix))
        }
        None => false,
    };
    local
        || slack_webhook(url)
        || url.query().is_some_and(|fields| auth_fields(fields, true))
        || url
            .fragment()
            .is_some_and(|fragment| match fragment.split_once('?') {
                Some((route, query)) if !route.contains(['=', '&', ';']) => {
                    auth_fields(query, true)
                }
                _ => auth_fields(fragment, false),
            })
}

fn slack_webhook(url: &Url) -> bool {
    if !matches!(
        url.host_str().map(|host| host.trim_end_matches('.')),
        Some("hooks.slack.com" | "hooks.slack-gov.com")
    ) {
        return false;
    }
    let Some(path) = url.path().strip_prefix("/services/") else {
        return false;
    };
    let mut parts = path.split('/');
    let is_id = |s: &str, prefix| {
        s.starts_with(prefix)
            && s.len() > 1
            && s.bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
    };
    parts.next().is_some_and(|s| is_id(s, 'T'))
        && parts.next().is_some_and(|s| is_id(s, 'B') || is_id(s, 'A'))
        && parts.next().is_some_and(|s| !s.is_empty())
}

fn auth_fields(fields: &str, query: bool) -> bool {
    let mut code = false;
    let mut companion = false;
    // Split before decoding. A delimiter encoded inside a value belongs to
    // that value. Plain fragment headings such as #signature have no fields.
    for pair in fields.split(['&', ';']) {
        let assigned = pair.contains('=');
        if !query && !assigned {
            continue;
        }
        let Some((name, _)) = form_urlencoded::parse(pair.as_bytes()).next() else {
            continue;
        };
        let compact = name.to_ascii_lowercase().replace(['-', '_'], "");
        match compact.as_str() {
            "code" => code |= assigned,
            "state" | "iss" => companion |= assigned,
            "key" if assigned => return true,
            _ if credential_name(&compact) || qualified_credential(&name) => return true,
            _ => {}
        }
    }
    code && companion
}

fn qualified_credential(name: &str) -> bool {
    // Normalize separators and camel-case/acronym boundaries without
    // collapsing word boundaries in opaque names.
    let bytes = name.as_bytes();
    let mut identifier = String::with_capacity(name.len());
    for (i, ch) in name.char_indices() {
        if matches!(ch, '-' | '_' | '.') {
            if !identifier.ends_with('_') {
                identifier.push('_');
            }
            continue;
        }
        if i > 0
            && ch.is_ascii_uppercase()
            && (bytes[i - 1].is_ascii_lowercase()
                || bytes[i - 1].is_ascii_digit()
                || (bytes[i - 1].is_ascii_uppercase()
                    && bytes.get(i + 1).is_some_and(u8::is_ascii_lowercase)))
        {
            identifier.push('_');
        }
        identifier.push(ch.to_ascii_lowercase());
    }
    let Some((_, last)) = identifier.rsplit_once('_') else {
        return false;
    };
    matches!(last, "password" | "passwd" | "secret")
        || known_compound(last)
        || COMPOUND_FIELDS.iter().any(|suffix| {
            identifier
                .strip_suffix(suffix)
                .is_some_and(|prefix| prefix.is_empty() || prefix.ends_with('_'))
        })
}

fn credential_name(name: &str) -> bool {
    // Match whole normalized names, including conventional provider-qualified
    // fields. Arbitrary substrings such as "key" occur in ordinary parameters.
    let field = |s: &str| {
        matches!(
            s,
            "token"
                | "auth"
                | "authorization"
                | "jwt"
                | "bearer"
                | "secret"
                | "credential"
                | "credentials"
                | "password"
                | "passwd"
                | "pwd"
                | "sig"
                | "signature"
        ) || known_compound(s)
    };
    field(name)
        || [
            "x", "xamz", "xgoog", "aws", "google", "oauth", "api", "client", "service", "app",
            "master", "webhook", "csrf",
        ]
        .iter()
        .any(|prefix| name.strip_prefix(prefix).is_some_and(field))
}

const COMPOUND_FIELDS: &[&str] = &[
    "access_token",
    "refresh_token",
    "id_token",
    "oauth_token",
    "authorization_code",
    "saml_response",
    "auth_token",
    "auth_key",
    "private_token",
    "bearer_token",
    "api_token",
    "api_key",
    "client_secret",
    "secret_key",
    "signing_key",
    "encryption_key",
    "secret_token",
    "access_key",
    "private_key",
    "session_key",
    "secret_access_key",
    "session_id",
    "session_token",
    "security_token",
    "key_pair_id",
    "access_key_id",
    "access_id",
    "csrf_token",
    "csrf_key",
    "login_token",
    "otp_token",
];

fn known_compound(compact: &str) -> bool {
    COMPOUND_FIELDS
        .iter()
        .any(|field| field.bytes().filter(|&b| b != b'_').eq(compact.bytes()))
}
