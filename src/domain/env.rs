//! Environment-variable references in configuration strings.
//!
//! Configuration may point at a secret by reference, never by value:
//! `$NAME`, `${NAME}` or `${NAME:-default}`. Resolution takes a lookup closure
//! so the domain never reads the process environment.

use std::fmt;

use thiserror::Error;

/// One `$NAME` or `${NAME:-default}` reference inside a string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvReference {
    name: String,
    default: Option<String>,
}

impl EnvReference {
    /// The variable name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The fallback, when the reference supplies one.
    pub fn default_value(&self) -> Option<&str> {
        self.default.as_deref()
    }
}

impl fmt::Display for EnvReference {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.default {
            Some(default) => write!(formatter, "${{{}:-{default}}}", self.name),
            None => write!(formatter, "${{{}}}", self.name),
        }
    }
}

/// A piece of a scanned string.
enum Piece<'a> {
    /// Text copied through unchanged.
    Literal(&'a str),
    /// A variable reference to substitute.
    Reference(EnvReference),
}

/// Validate the syntax of every environment reference in a string, without
/// requiring the variables to exist.
pub fn validate(input: &str) -> Result<(), EnvError> {
    scan(input).map(|_| ())
}

/// List the environment references in a string, in order.
pub fn references(input: &str) -> Result<Vec<EnvReference>, EnvError> {
    let mut found = Vec::new();
    for piece in scan(input)? {
        if let Piece::Reference(reference) = piece {
            found.push(reference);
        }
    }
    Ok(found)
}

/// Substitute every reference using `lookup`, or its `:-` fallback.
///
/// `$$` yields a literal `$`. A missing variable without a fallback is an
/// error.
pub fn resolve(input: &str, lookup: &impl Fn(&str) -> Option<String>) -> Result<String, EnvError> {
    let mut output = String::with_capacity(input.len());
    for piece in scan(input)? {
        match piece {
            Piece::Literal(text) => output.push_str(text),
            Piece::Reference(reference) => {
                let value = lookup(reference.name()).or(reference.default);
                match value {
                    Some(value) => output.push_str(&value),
                    None => {
                        return Err(EnvError::MissingVariable {
                            name: reference.name,
                        });
                    }
                }
            }
        }
    }
    Ok(output)
}

fn scan(input: &str) -> Result<Vec<Piece<'_>>, EnvError> {
    let bytes = input.as_bytes();
    let mut pieces = Vec::new();
    let mut literal_start = 0usize;
    let mut cursor = 0usize;

    while cursor < bytes.len() {
        if bytes[cursor] != b'$' {
            cursor += 1;
            continue;
        }

        match bytes.get(cursor + 1).copied() {
            Some(b'$') => {
                pieces.push(Piece::Literal(&input[literal_start..cursor]));
                pieces.push(Piece::Literal("$"));
                cursor += 2;
                literal_start = cursor;
            }
            Some(b'{') => {
                let search_start = cursor + 2;
                let Some(offset) = bytes[search_start..].iter().position(|byte| *byte == b'}')
                else {
                    return Err(EnvError::Unclosed);
                };
                let end = search_start + offset;
                let (name, default) = split_reference(&input[search_start..end]);
                if !is_valid_name(&name) {
                    return Err(EnvError::InvalidName {
                        name: name.to_owned(),
                    });
                }
                pieces.push(Piece::Literal(&input[literal_start..cursor]));
                pieces.push(Piece::Reference(EnvReference {
                    name: name.to_owned(),
                    default,
                }));
                cursor = end + 1;
                literal_start = cursor;
            }
            Some(first) if first == b'_' || first.is_ascii_alphabetic() => {
                let name_start = cursor + 1;
                let mut end = name_start;
                while end < bytes.len()
                    && (bytes[end] == b'_' || bytes[end].is_ascii_alphanumeric())
                {
                    end += 1;
                }
                pieces.push(Piece::Literal(&input[literal_start..cursor]));
                pieces.push(Piece::Reference(EnvReference {
                    name: input[name_start..end].to_owned(),
                    default: None,
                }));
                cursor = end;
                literal_start = end;
            }
            _ => cursor += 1,
        }
    }

    if literal_start < input.len() {
        pieces.push(Piece::Literal(&input[literal_start..]));
    }

    Ok(pieces)
}

fn split_reference(inner: &str) -> (String, Option<String>) {
    match inner.split_once(":-") {
        Some((name, default)) => (name.trim().to_owned(), Some(default.to_owned())),
        None => (inner.trim().to_owned(), None),
    }
}

pub(super) fn is_valid_name(name: &str) -> bool {
    let mut characters = name.chars();
    match characters.next() {
        Some(first) if first == '_' || first.is_ascii_alphabetic() => {
            characters.all(|character| character == '_' || character.is_ascii_alphanumeric())
        }
        _ => false,
    }
}

/// Why an environment reference was rejected.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum EnvError {
    /// A `${` had no closing `}`.
    #[error("unclosed environment reference")]
    Unclosed,
    /// The reference name was not a shell-style identifier.
    #[error("`{name}` is not a valid environment variable name")]
    InvalidName {
        /// The offending name.
        name: String,
    },
    /// The variable was absent and had no fallback.
    #[error("environment variable `{name}` is not set and has no fallback")]
    MissingVariable {
        /// The missing variable.
        name: String,
    },
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn lookup(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let table: BTreeMap<String, String> = pairs
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect();
        move |name: &str| table.get(name).cloned()
    }

    #[test]
    fn resolves_dollar_and_braced_references() {
        let env = lookup(&[("TOKEN", "s3cret"), ("URL", "https://gitlab.example")]);
        assert_eq!(resolve("$TOKEN", &env).unwrap(), "s3cret");
        assert_eq!(resolve("${TOKEN}", &env).unwrap(), "s3cret");
        assert_eq!(
            resolve("https://x/${URL}/api", &env).unwrap(),
            "https://x/https://gitlab.example/api"
        );
    }

    #[test]
    fn resolves_fallbacks() {
        let env = lookup(&[]);
        assert_eq!(
            resolve("${GITLAB_URL:-https://gitlab.com}", &env).unwrap(),
            "https://gitlab.com"
        );
        assert_eq!(resolve("${EMPTY:-}", &env).unwrap(), "");
        assert_eq!(resolve("${MISSING:-fallback}", &env).unwrap(), "fallback");
    }

    #[test]
    fn finds_references_in_order() {
        let found = references("a $ONE b ${TWO:-2} c").unwrap();
        assert_eq!(found.len(), 2);
        assert_eq!(found[0].name(), "ONE");
        assert_eq!(found[0].default_value(), None);
        assert_eq!(found[1].name(), "TWO");
        assert_eq!(found[1].default_value(), Some("2"));
        assert_eq!(found[1].to_string(), "${TWO:-2}");
    }

    #[test]
    fn escapes_a_literal_dollar() {
        let env = lookup(&[]);
        assert_eq!(resolve("cost: $$5", &env).unwrap(), "cost: $5");
        assert_eq!(
            resolve("lone $ at the end", &env).unwrap(),
            "lone $ at the end"
        );
    }

    #[test]
    fn reports_a_missing_variable() {
        let env = lookup(&[]);
        assert_eq!(
            resolve("$TOKEN", &env).unwrap_err(),
            EnvError::MissingVariable {
                name: "TOKEN".to_owned()
            }
        );
    }

    #[test]
    fn rejects_unclosed_braces_and_invalid_names() {
        assert!(matches!(validate("${TOKEN"), Err(EnvError::Unclosed)));
        assert!(matches!(
            validate("${1BAD}"),
            Err(EnvError::InvalidName { .. })
        ));
        assert!(matches!(validate("${}"), Err(EnvError::InvalidName { .. })));
    }

    #[test]
    fn accepts_plain_text() {
        assert_eq!(validate("plain-config-value"), Ok(()));
        assert_eq!(references("plain-config-value").unwrap(), Vec::new());
    }
}
