//! The strict boundary between agent prompts and everything else.
//!
//! Only an agent prompt may carry `{{...}}` placeholders, and only from a fixed
//! set. Hooks and shell runners read environment variables instead.

use thiserror::Error;

/// Placeholders an `opencode` prompt body may use.
pub const ALLOWED_PLACEHOLDERS: [&str; 8] = [
    "persona",
    "context.hydrated",
    "event.key",
    "event.title",
    "event.url",
    "event.source_branch",
    "event.target_branch",
    "event.reasons",
];

/// Does this text open a template expression?
pub fn opens_template(input: &str) -> bool {
    input.contains("{{")
}

/// Validate every `{{...}}` placeholder in an agent prompt body.
///
/// Rejects unclosed expressions and names outside [`ALLOWED_PLACEHOLDERS`].
pub fn check_placeholders(input: &str) -> Result<(), TemplateError> {
    let mut rest = input;
    while let Some(start) = rest.find("{{") {
        let after = &rest[start + 2..];
        let Some(end) = after.find("}}") else {
            return Err(TemplateError::Unclosed);
        };
        let name = after[..end].trim();
        if name.is_empty() {
            return Err(TemplateError::Empty);
        }
        if name.contains("{{") {
            return Err(TemplateError::Nested);
        }
        if !ALLOWED_PLACEHOLDERS.contains(&name) {
            return Err(TemplateError::Unknown {
                name: name.to_owned(),
            });
        }
        rest = &after[end + 2..];
    }
    Ok(())
}

/// Why an agent prompt body was rejected.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TemplateError {
    /// A `{{` had no matching `}}`.
    #[error("an unclosed `{{{{` placeholder remains in the prompt")]
    Unclosed,
    /// A `{{}}` had no name.
    #[error("an empty `{{{{}}}}` placeholder is not allowed")]
    Empty,
    /// A `{{` appeared inside another placeholder.
    #[error("placeholders must not be nested")]
    Nested,
    /// The name was not on the allowed list.
    #[error("unknown placeholder `{{{{{name}}}}}` in the prompt")]
    Unknown {
        /// The rejected placeholder name.
        name: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_known_placeholders() {
        let body = "# {{event.title}}\n\n{{context.hydrated}}\n\n{{persona}}";
        assert_eq!(check_placeholders(body), Ok(()));
    }

    #[test]
    fn accepts_a_body_without_placeholders() {
        assert_eq!(check_placeholders("plain prompt"), Ok(()));
    }

    #[test]
    fn rejects_unclosed_placeholders() {
        assert_eq!(
            check_placeholders("hello {{event.title"),
            Err(TemplateError::Unclosed)
        );
        assert_eq!(check_placeholders("{{"), Err(TemplateError::Unclosed));
    }

    #[test]
    fn rejects_empty_and_nested_placeholders() {
        assert_eq!(check_placeholders("{{}}"), Err(TemplateError::Empty));
        assert_eq!(check_placeholders("{{  }}"), Err(TemplateError::Empty));
        assert_eq!(
            check_placeholders("{{event.title {{persona}}"),
            Err(TemplateError::Nested)
        );
    }

    #[test]
    fn rejects_unknown_placeholders() {
        assert_eq!(
            check_placeholders("{{event.body}}"),
            Err(TemplateError::Unknown {
                name: "event.body".to_owned()
            })
        );
        assert_eq!(check_placeholders("{{ persona }}"), Ok(()));
    }

    #[test]
    fn detects_template_opens() {
        assert!(opens_template("{{x}}"));
        assert!(!opens_template("${X}"));
        assert!(!opens_template("plain"));
    }
}
