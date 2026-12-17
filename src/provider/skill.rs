use crate::config::{DEFAULT_SKILL_NAME, public_skill_name};
use anyhow::{Context, Result, ensure};

const SOURCE: &str = include_str!("../../skills/amused-discord/SKILL.md");

const PUBLIC_SOURCE: &str = include_str!("../../skills/amused-discord-public-agents/SKILL.md");

pub(super) struct Skill {
    pub header: String,
    pub markdown: String,
    pub public_markdown: String,
}

fn header(name: &str) -> String {
    format!("Discord event. Use the {name} skill.")
}

fn yaml_keyword(word: &str) -> bool {
    matches!(
        word.to_ascii_lowercase().as_str(),
        "true" | "false" | "null" | "yes" | "no" | "on" | "off" | "y" | "n"
    )
}

impl Skill {
    pub(super) fn new(name: &str) -> Result<Self> {
        Self::render(SOURCE, PUBLIC_SOURCE, name)
    }

    fn render(source: &str, public_source: &str, name: &str) -> Result<Self> {
        let default_public = public_skill_name(DEFAULT_SKILL_NAME);
        let public = public_skill_name(name);
        let main = render_file(source, DEFAULT_SKILL_NAME, name, &default_public, &public)?;
        let public_markdown = render_file(
            public_source,
            &default_public,
            &public,
            DEFAULT_SKILL_NAME,
            name,
        )?;
        let example = format!("`{}`", header(DEFAULT_SKILL_NAME));
        let header = header(name);
        let (frontmatter, body) = main
            .split_once("\n---\n")
            .context("missing main skill body")?;
        let body = replace_once(body, &example, &format!("`{header}`"))
            .context("expected one quoted event header in the bundled Discord skill")?;
        Ok(Self {
            header,
            markdown: format!("{frontmatter}\n---\n{body}"),
            public_markdown,
        })
    }
}

fn replace_once(source: &str, pattern: &str, replacement: &str) -> Option<String> {
    let (before, after) = source.split_once(pattern)?;
    (!after.contains(pattern)).then(|| format!("{before}{replacement}{after}"))
}

fn render_file(
    source: &str,
    template: &str,
    name: &str,
    sibling_template: &str,
    sibling: &str,
) -> Result<String> {
    // Accept only the template's two-field frontmatter. Never substitute
    // the provider name in the description, media paths or command names.
    let prefix = format!("---\nname: {template}\ndescription: ");
    let (description, body) = source
        .strip_prefix(&prefix)
        .and_then(|rest| rest.split_once("\n---\n"))
        .context("unexpected bundled Discord skill frontmatter")?;
    ensure!(
        description.starts_with(|c: char| c.is_ascii_alphabetic())
            && !description.chars().any(char::is_control)
            && !description.contains(['\u{2028}', '\u{2029}', '\u{fffe}', '\u{ffff}'])
            && !yaml_keyword(description.trim_end())
            && !description.trim_end().ends_with(':')
            && !description.contains(": ")
            && !description.contains(" #"),
        "expected a single plain description in the bundled Discord skill"
    );
    let body = replace_once(
        body,
        &format!("](../{sibling_template}/SKILL.md)"),
        &format!("](../{sibling}/SKILL.md)"),
    )
    .context("expected one link to the sibling Discord skill")?;

    // Valid slugs can still be implicit YAML booleans, nulls, numbers or dates.
    let yaml_name = if name.starts_with(|c: char| c.is_ascii_digit()) || yaml_keyword(name) {
        format!("'{name}'")
    } else {
        name.to_owned()
    };
    Ok(format!(
        "---\nname: {yaml_name}\ndescription: {description}\n---\n{body}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_is_byte_identical() {
        let skill = Skill::new(DEFAULT_SKILL_NAME).unwrap();
        assert_eq!(skill.header, "Discord event. Use the amused-discord skill.");
        assert_eq!(skill.markdown.as_bytes(), SOURCE.as_bytes());
        assert_eq!(skill.public_markdown.as_bytes(), PUBLIC_SOURCE.as_bytes());
    }

    #[test]
    fn only_the_names_links_and_quoted_header_change() {
        let skill = Skill::new("chat-2").unwrap();
        assert_eq!(skill.header, "Discord event. Use the chat-2 skill.");
        assert_eq!(
            skill.markdown,
            SOURCE
                .replacen("name: amused-discord\n", "name: chat-2\n", 1)
                .replacen("Use the amused-discord skill.", "Use the chat-2 skill.", 1)
                .replacen(
                    "../amused-discord-public-agents/",
                    "../chat-2-public-agents/",
                    1
                )
        );
        assert_eq!(
            skill.public_markdown,
            PUBLIC_SOURCE
                .replacen(
                    "name: amused-discord-public-agents\n",
                    "name: chat-2-public-agents\n",
                    1
                )
                .replacen("../amused-discord/", "../chat-2/", 1)
        );
    }

    #[test]
    fn yaml_scalars_remain_strings_without_changing_the_header() {
        for name in ["false", "null", "on", "123", "2026-01-02"] {
            let skill = Skill::new(name).unwrap();
            assert!(
                skill
                    .markdown
                    .starts_with(&format!("---\nname: '{name}'\n"))
            );
            assert_eq!(
                skill.header,
                format!("Discord event. Use the {name} skill.")
            );
        }
    }

    #[test]
    fn both_links_resolve_even_for_long_or_numeric_names() {
        for name in ["123", &"x".repeat(50), &"x".repeat(64)] {
            let skill = Skill::new(name).unwrap();
            let public = public_skill_name(name);
            assert!(skill.markdown.contains(&format!("](../{public}/SKILL.md)")));
            assert!(
                skill
                    .public_markdown
                    .contains(&format!("](../{name}/SKILL.md)"))
            );
            assert_eq!(
                skill
                    .public_markdown
                    .lines()
                    .nth(1)
                    .unwrap()
                    .trim_start_matches("name: ")
                    .trim_matches('\''),
                public
            );
        }
    }

    #[test]
    fn require_both_templates_and_exactly_one_link_each() {
        for malformed in [
            PUBLIC_SOURCE.replace("name: amused-discord-public-agents", "name: other"),
            PUBLIC_SOURCE.replace("description: ", "description: invalid: "),
            PUBLIC_SOURCE.replace("../amused-discord/", "../missing/"),
            format!("{PUBLIC_SOURCE}\n[extra](../amused-discord/SKILL.md)"),
        ] {
            assert!(Skill::render(SOURCE, &malformed, DEFAULT_SKILL_NAME).is_err());
        }
        let missing = SOURCE.replace("../amused-discord-public-agents/", "../missing/");
        assert!(Skill::render(&missing, PUBLIC_SOURCE, DEFAULT_SKILL_NAME).is_err());
    }

    #[test]
    fn description_must_be_one_plain_yaml_string() {
        let line = SOURCE.lines().nth(2).unwrap();
        for value in [
            "Instructions:",
            "key: value",
            "true",
            "NULL ",
            "no",
            "bad\0value",
            "bad\u{fffe}value",
            "bad\u{ffff}value",
            "bad\t# comment",
            "bad\u{2028}value",
            "one\nname: two",
        ] {
            let malformed = SOURCE.replacen(line, &format!("description: {value}"), 1);
            assert!(
                Skill::render(&malformed, PUBLIC_SOURCE, DEFAULT_SKILL_NAME).is_err(),
                "{value:?}"
            );
        }
    }

    #[test]
    fn reject_unexpected_template_shapes_even_for_the_default() {
        for malformed in [
            SOURCE.replacen("---\n", "", 1),
            SOURCE.replacen("name: amused-discord", "name: other", 1),
            SOURCE.replacen("description:", "name: duplicate\ndescription:", 1),
            SOURCE.replacen("description:", "description:\n", 1),
            SOURCE.replacen("\n---\n", "\n", 1),
            SOURCE.replacen("Discord event.", "Another event.", 1),
            SOURCE
                .replacen("Discord event.", "Another event.", 1)
                .replacen(
                    "description: ",
                    &format!("description: Use `{}`. ", header(DEFAULT_SKILL_NAME)),
                    1,
                ),
            format!("{SOURCE}\n`{}`", header(DEFAULT_SKILL_NAME)),
        ] {
            for name in [DEFAULT_SKILL_NAME, "chat-2"] {
                assert!(Skill::render(&malformed, PUBLIC_SOURCE, name).is_err());
            }
        }
    }
}
