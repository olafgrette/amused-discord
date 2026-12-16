use crate::config::DEFAULT_SKILL_NAME;
use anyhow::{Context, Result, ensure};

const SOURCE: &str = include_str!("../../skills/amused-discord/SKILL.md");

pub(super) struct Skill {
    pub header: String,
    pub markdown: String,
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
        Self::render(SOURCE, name)
    }

    fn render(source: &str, name: &str) -> Result<Self> {
        // Accept only the template's two-field frontmatter. Never substitute
        // the provider name in the description, media paths or command names.
        let prefix = format!("---\nname: {DEFAULT_SKILL_NAME}\ndescription: ");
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
        let example = format!("`{}`", header(DEFAULT_SKILL_NAME));
        let (before, after) = body
            .split_once(&example)
            .filter(|(_, after)| !after.contains(&example))
            .context("expected one quoted event header in the bundled Discord skill")?;

        // Valid slugs can still be implicit YAML booleans, nulls, numbers or dates.
        let yaml_name = if name.starts_with(|c: char| c.is_ascii_digit()) || yaml_keyword(name) {
            format!("'{name}'")
        } else {
            name.to_owned()
        };
        let header = header(name);
        let markdown = format!(
            "---\nname: {yaml_name}\ndescription: {description}\n---\n{before}`{header}`{after}"
        );
        Ok(Self { header, markdown })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_is_byte_identical() {
        let skill = Skill::new(DEFAULT_SKILL_NAME).unwrap();
        assert_eq!(skill.header, "Discord event. Use the amused-discord skill.");
        assert_eq!(skill.markdown.as_bytes(), SOURCE.as_bytes());
    }

    #[test]
    fn only_the_name_and_quoted_header_change() {
        let skill = Skill::new("chat-2").unwrap();
        assert_eq!(skill.header, "Discord event. Use the chat-2 skill.");
        assert_eq!(
            skill.markdown,
            SOURCE
                .replacen("name: amused-discord\n", "name: chat-2\n", 1)
                .replacen("Use the amused-discord skill.", "Use the chat-2 skill.", 1)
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
                Skill::render(&malformed, DEFAULT_SKILL_NAME).is_err(),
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
            format!("{SOURCE}\n`{}`", header(DEFAULT_SKILL_NAME)),
        ] {
            for name in [DEFAULT_SKILL_NAME, "chat-2"] {
                assert!(Skill::render(&malformed, name).is_err());
            }
        }
    }
}
