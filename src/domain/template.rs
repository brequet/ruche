//! The strict boundary between agent prompts and everything else.
//!
//! Only an agent prompt may carry `{{...}}` placeholders, and only from a fixed
//! set. Hooks and shell runners read environment variables instead.

use thiserror::Error;

/// A placeholder an `opencode` prompt body may use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Placeholder {
    Persona,
    Hydrated,
    Key,
    Title,
    Url,
    SourceBranch,
    TargetBranch,
    Reasons,
}

impl Placeholder {
    #[cfg(test)]
    const ALL: [Self; 8] = [
        Self::Persona,
        Self::Hydrated,
        Self::Key,
        Self::Title,
        Self::Url,
        Self::SourceBranch,
        Self::TargetBranch,
        Self::Reasons,
    ];

    fn parse(name: &str) -> Result<Self, TemplateError> {
        match name {
            "persona" => Ok(Self::Persona),
            "context.hydrated" => Ok(Self::Hydrated),
            "event.key" => Ok(Self::Key),
            "event.title" => Ok(Self::Title),
            "event.url" => Ok(Self::Url),
            "event.source_branch" => Ok(Self::SourceBranch),
            "event.target_branch" => Ok(Self::TargetBranch),
            "event.reasons" => Ok(Self::Reasons),
            _ => Err(TemplateError::Unknown {
                name: name.to_owned(),
            }),
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Persona => "persona",
            Self::Hydrated => "context.hydrated",
            Self::Key => "event.key",
            Self::Title => "event.title",
            Self::Url => "event.url",
            Self::SourceBranch => "event.source_branch",
            Self::TargetBranch => "event.target_branch",
            Self::Reasons => "event.reasons",
        }
    }
}

/// One literal or typed placeholder from a template.
enum Token<'a> {
    Literal(&'a str),
    Placeholder(Placeholder),
}

/// Stream literals and validated, typed placeholders to `on_token`.
fn tokenize<'a>(
    input: &'a str,
    mut on_token: impl FnMut(Token<'a>) -> Result<(), TemplateError>,
) -> Result<(), TemplateError> {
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
        on_token(Token::Literal(&rest[..start]))?;
        on_token(Token::Placeholder(Placeholder::parse(name)?))?;
        rest = &after[end + 2..];
    }
    on_token(Token::Literal(rest))
}

/// Does this text open a template expression?
pub fn opens_template(input: &str) -> bool {
    input.contains("{{")
}

/// Validate every `{{...}}` placeholder in an agent prompt body.
///
/// Rejects unclosed expressions and names outside the fixed placeholder set.
pub fn check_placeholders(input: &str) -> Result<(), TemplateError> {
    tokenize(input, |_| Ok(()))
}

/// Values available to an agent prompt template.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TemplateVars {
    /// The Playbook persona, inserted at `{{persona}}`.
    pub persona: String,
    /// Deterministic context injected at `{{context.hydrated}}`.
    pub hydrated: String,
    /// Scalar fields describing the triggering Candidate.
    pub candidate: CandidateVars,
}

/// Candidate fields exposed under the `{{event.*}}` placeholders.
///
/// The placeholder names are the stable external contract; the Rust type uses
/// the glossary's `Candidate` term.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CandidateVars {
    /// Human-facing key from the Source payload, falling back to the canonical
    /// ResourceKey, inserted at `{{event.key}}`.
    pub key: String,
    /// Human-readable title, inserted at `{{event.title}}`.
    pub title: Option<String>,
    /// Link to the resource, inserted at `{{event.url}}`.
    pub url: Option<String>,
    /// Source branch, inserted at `{{event.source_branch}}`.
    pub source_branch: Option<String>,
    /// Target branch, inserted at `{{event.target_branch}}`.
    pub target_branch: Option<String>,
    /// Why the Source surfaced the resource, inserted at `{{event.reasons}}`
    /// joined with `", "`.
    pub reasons: Vec<String>,
}

impl TemplateVars {
    /// Append the value for an already parsed placeholder.
    fn append_value(
        &self,
        placeholder: Placeholder,
        out: &mut String,
    ) -> Result<(), TemplateError> {
        let name = placeholder.name();
        match placeholder {
            Placeholder::Persona => out.push_str(&self.persona),
            Placeholder::Hydrated => out.push_str(&self.hydrated),
            Placeholder::Key => out.push_str(&self.candidate.key),
            Placeholder::Title => out.push_str(
                self.candidate
                    .title
                    .as_deref()
                    .ok_or_else(|| missing_value(name))?,
            ),
            Placeholder::Url => out.push_str(
                self.candidate
                    .url
                    .as_deref()
                    .ok_or_else(|| missing_value(name))?,
            ),
            Placeholder::SourceBranch => out.push_str(
                self.candidate
                    .source_branch
                    .as_deref()
                    .ok_or_else(|| missing_value(name))?,
            ),
            Placeholder::TargetBranch => out.push_str(
                self.candidate
                    .target_branch
                    .as_deref()
                    .ok_or_else(|| missing_value(name))?,
            ),
            Placeholder::Reasons => {
                for (index, reason) in self.candidate.reasons.iter().enumerate() {
                    if index > 0 {
                        out.push_str(", ");
                    }
                    out.push_str(reason);
                }
            }
        }
        Ok(())
    }
}

/// Render an agent prompt body, substituting every allowed placeholder.
///
/// Validation is as strict as [`check_placeholders`], and a placeholder whose
/// value is absent fails with [`TemplateError::MissingValue`]. Substitution is
/// single-pass: inserted values are never scanned for placeholders, so hydrated
/// context may legitimately contain `{{...}}`-looking text. Bytes outside
/// placeholders are preserved exactly.
pub fn render(body: &str, vars: &TemplateVars) -> Result<String, TemplateError> {
    let mut out = String::with_capacity(body.len());
    tokenize(body, |token| {
        match token {
            Token::Literal(literal) => out.push_str(literal),
            Token::Placeholder(placeholder) => vars.append_value(placeholder, &mut out)?,
        }
        Ok(())
    })?;
    Ok(out)
}

/// Build a missing-value error for a placeholder name.
fn missing_value(name: &str) -> TemplateError {
    TemplateError::MissingValue {
        name: name.to_owned(),
    }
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
    /// The placeholder is allowed but no value was supplied for it.
    #[error("no value for placeholder `{{{{{name}}}}}`")]
    MissingValue {
        /// The placeholder whose value was absent.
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

    fn vars() -> TemplateVars {
        TemplateVars {
            persona: "reviewer".to_owned(),
            hydrated: "history".to_owned(),
            candidate: CandidateVars {
                key: "jira:SAM-123".to_owned(),
                title: Some("Fix the bug".to_owned()),
                url: Some("https://example.test/SAM-123".to_owned()),
                source_branch: Some("feature/SAM-123".to_owned()),
                target_branch: Some("main".to_owned()),
                reasons: vec!["status is review".to_owned(), "assignee changed".to_owned()],
            },
        }
    }

    fn render_ok(body: &str, vars: &TemplateVars) -> String {
        render(body, vars).unwrap()
    }

    #[test]
    fn renders_every_allowed_placeholder() {
        let body = "{{persona}}|{{context.hydrated}}|{{event.key}}|{{event.title}}|\
                    {{event.url}}|{{event.source_branch}}|{{event.target_branch}}|\
                    {{event.reasons}}";
        let expected = "reviewer|history|jira:SAM-123|Fix the bug|\
                        https://example.test/SAM-123|feature/SAM-123|main|\
                        status is review, assignee changed";
        assert_eq!(render_ok(body, &vars()), expected);
    }

    #[test]
    fn renders_each_allowed_placeholder_alone() {
        let vars = vars();
        for placeholder in Placeholder::ALL {
            let name = placeholder.name();
            let body = ["{{", name, "}}"].concat();
            assert!(
                render(&body, &vars).is_ok(),
                "placeholder {name} must render"
            );
        }
    }

    #[test]
    fn renders_body_without_placeholders() {
        assert_eq!(render_ok("plain prompt", &vars()), "plain prompt");
        assert_eq!(
            render_ok("a stray }} stays, a stray { too", &vars()),
            "a stray }} stays, a stray { too"
        );
        assert_eq!(render_ok("", &vars()), "");
    }

    #[test]
    fn accepts_whitespace_inside_braces() {
        let body = "Hello {{ persona }} — {{  event.key\t}}!";
        assert_eq!(render_ok(body, &vars()), "Hello reviewer — jira:SAM-123!");
    }

    #[test]
    fn renders_repeated_placeholders() {
        assert_eq!(
            render_ok("{{persona}}-{{persona}}-{{persona}}", &vars()),
            "reviewer-reviewer-reviewer"
        );
    }

    #[test]
    fn renders_adjacent_placeholders() {
        assert_eq!(
            render_ok("{{persona}}{{event.key}}{{event.reasons}}", &vars()),
            "reviewerjira:SAM-123status is review, assignee changed"
        );
    }

    #[test]
    fn renders_reasons_in_given_order() {
        let mut vars = vars();
        vars.candidate.reasons = vec!["zebra".to_owned(), "alpha".to_owned(), "mike".to_owned()];
        assert_eq!(render_ok("{{event.reasons}}", &vars), "zebra, alpha, mike");
    }

    #[test]
    fn renders_empty_reasons_as_empty_string() {
        let mut vars = vars();
        vars.candidate.reasons.clear();
        assert_eq!(render_ok("[{{event.reasons}}]", &vars), "[]");
    }

    #[test]
    fn rejects_missing_candidate_title() {
        let mut vars = vars();
        vars.candidate.title = None;
        assert_eq!(
            render("{{event.title}}", &vars),
            Err(TemplateError::MissingValue {
                name: "event.title".to_owned()
            })
        );
    }

    #[test]
    fn rejects_missing_candidate_url() {
        let mut vars = vars();
        vars.candidate.url = None;
        assert_eq!(
            render("{{event.url}}", &vars),
            Err(TemplateError::MissingValue {
                name: "event.url".to_owned()
            })
        );
    }

    #[test]
    fn rejects_missing_candidate_source_branch() {
        let mut vars = vars();
        vars.candidate.source_branch = None;
        assert_eq!(
            render("{{event.source_branch}}", &vars),
            Err(TemplateError::MissingValue {
                name: "event.source_branch".to_owned()
            })
        );
    }

    #[test]
    fn rejects_missing_candidate_target_branch() {
        let mut vars = vars();
        vars.candidate.target_branch = None;
        assert_eq!(
            render("{{event.target_branch}}", &vars),
            Err(TemplateError::MissingValue {
                name: "event.target_branch".to_owned()
            })
        );
    }

    #[test]
    fn allows_absent_optional_values_when_unused() {
        let mut vars = vars();
        vars.candidate.title = None;
        vars.candidate.url = None;
        vars.candidate.source_branch = None;
        vars.candidate.target_branch = None;
        assert_eq!(render_ok("{{persona}}", &vars), "reviewer");
    }

    #[test]
    fn does_not_rescan_inserted_values() {
        let mut vars = vars();
        vars.hydrated = "literal {{event.title}} and {{persona}}".to_owned();
        vars.candidate.title = None;
        assert_eq!(
            render("{{context.hydrated}}", &vars),
            Ok("literal {{event.title}} and {{persona}}".to_owned())
        );
    }

    #[test]
    fn rejects_unknown_placeholders_when_rendering() {
        assert_eq!(
            render("{{event.body}}", &vars()),
            Err(TemplateError::Unknown {
                name: "event.body".to_owned()
            })
        );
    }

    #[test]
    fn rejects_empty_placeholders_when_rendering() {
        assert_eq!(render("{{}}", &vars()), Err(TemplateError::Empty));
        assert_eq!(render("{{  }}", &vars()), Err(TemplateError::Empty));
    }

    #[test]
    fn rejects_nested_placeholders_when_rendering() {
        assert_eq!(
            render("{{persona {{event.key}}", &vars()),
            Err(TemplateError::Nested)
        );
    }

    #[test]
    fn rejects_unclosed_placeholders_when_rendering() {
        assert_eq!(
            render("hello {{event.title", &vars()),
            Err(TemplateError::Unclosed)
        );
        assert_eq!(render("{{", &vars()), Err(TemplateError::Unclosed));
    }

    #[test]
    fn renders_non_ascii_values() {
        let mut vars = vars();
        vars.persona = "Réviseur·se 👩‍💻".to_owned();
        vars.candidate.title = Some("Corriger l'API — étape 2".to_owned());
        assert_eq!(
            render("Rôle : {{persona}}\nTitre : {{ event.title }}", &vars),
            Ok("Rôle : Réviseur·se 👩‍💻\nTitre : Corriger l'API — étape 2".to_owned())
        );
    }
}
