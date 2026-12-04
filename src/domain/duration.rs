//! Durations parsed once, at the edge of the domain.

use std::fmt;
use std::str::FromStr;

use schemars::JsonSchema;
use schemars::SchemaGenerator;
use schemars::schema::{InstanceType, Schema, SchemaObject};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// A duration in seconds, parsed from a short human form (`"60s"`, `"5m"`,
/// `"1h"`, `"24h"`).
///
/// The only representation that exists in memory is a whole number of seconds,
/// so an invalid duration cannot survive parsing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct DurationSpec {
    secs: u64,
}

impl DurationSpec {
    /// Build a duration directly from seconds.
    pub const fn from_secs(secs: u64) -> Self {
        Self { secs }
    }

    /// The duration as whole seconds.
    pub const fn as_secs(self) -> u64 {
        self.secs
    }
}

impl fmt::Display for DurationSpec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}s", self.secs)
    }
}

impl FromStr for DurationSpec {
    type Err = DurationParseError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let trimmed = input.trim();
        if trimmed.is_empty() {
            return Err(DurationParseError::Empty);
        }

        let digits_end = trimmed
            .find(|character: char| !character.is_ascii_digit())
            .unwrap_or(trimmed.len());
        let (digits, unit) = trimmed.split_at(digits_end);
        if digits.is_empty() {
            return Err(DurationParseError::MissingNumber {
                input: trimmed.to_owned(),
            });
        }

        let amount: u64 = digits.parse().map_err(|_| DurationParseError::Overflow {
            input: trimmed.to_owned(),
        })?;
        let multiplier: u64 = match unit {
            "s" => 1,
            "m" => 60,
            "h" => 60 * 60,
            "d" => 24 * 60 * 60,
            _ => {
                return Err(DurationParseError::UnknownUnit {
                    input: trimmed.to_owned(),
                });
            }
        };

        let secs = amount
            .checked_mul(multiplier)
            .ok_or_else(|| DurationParseError::Overflow {
                input: trimmed.to_owned(),
            })?;
        Ok(Self { secs })
    }
}

impl TryFrom<String> for DurationSpec {
    type Error = DurationParseError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl From<DurationSpec> for String {
    fn from(value: DurationSpec) -> Self {
        value.to_string()
    }
}

impl JsonSchema for DurationSpec {
    fn schema_name() -> String {
        "Duration".to_owned()
    }

    fn json_schema(_generator: &mut SchemaGenerator) -> Schema {
        SchemaObject {
            instance_type: Some(InstanceType::String.into()),
            ..SchemaObject::default()
        }
        .into()
    }
}

/// Why a duration string could not be parsed.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum DurationParseError {
    /// The input was empty.
    #[error("a duration must not be empty")]
    Empty,
    /// The input did not start with digits.
    #[error("duration `{input}` must start with a whole number of units")]
    MissingNumber {
        /// The offending input.
        input: String,
    },
    /// The unit was not one of `s`, `m`, `h`, `d`.
    #[error("duration `{input}` must end in `s`, `m`, `h` or `d`")]
    UnknownUnit {
        /// The offending input.
        input: String,
    },
    /// The duration did not fit in a `u64` of seconds.
    #[error("duration `{input}` is too large")]
    Overflow {
        /// The offending input.
        input: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_supported_units() {
        assert_eq!("60s".parse::<DurationSpec>().unwrap().as_secs(), 60);
        assert_eq!("5m".parse::<DurationSpec>().unwrap().as_secs(), 300);
        assert_eq!("1h".parse::<DurationSpec>().unwrap().as_secs(), 3_600);
        assert_eq!("24h".parse::<DurationSpec>().unwrap().as_secs(), 86_400);
        assert_eq!("1d".parse::<DurationSpec>().unwrap().as_secs(), 86_400);
        assert_eq!("0s".parse::<DurationSpec>().unwrap().as_secs(), 0);
    }

    #[test]
    fn trims_surrounding_whitespace() {
        assert_eq!(" 90s ".parse::<DurationSpec>().unwrap().as_secs(), 90);
    }

    #[test]
    fn rejects_invalid_durations() {
        assert_eq!("".parse::<DurationSpec>(), Err(DurationParseError::Empty));
        assert!(matches!(
            "abc".parse::<DurationSpec>(),
            Err(DurationParseError::MissingNumber { .. })
        ));
        assert!(matches!(
            "5x".parse::<DurationSpec>(),
            Err(DurationParseError::UnknownUnit { .. })
        ));
        assert!(matches!(
            "5".parse::<DurationSpec>(),
            Err(DurationParseError::UnknownUnit { .. })
        ));
        assert!(matches!(
            "99999999999999999999999h".parse::<DurationSpec>(),
            Err(DurationParseError::Overflow { .. })
        ));
    }

    #[test]
    fn round_trips_through_serde() {
        let parsed: DurationSpec = serde_yaml::from_str("5m").unwrap();
        assert_eq!(parsed.as_secs(), 300);
        let rendered = serde_yaml::to_string(&parsed).unwrap();
        assert_eq!(rendered.trim(), "300s");
    }
}
