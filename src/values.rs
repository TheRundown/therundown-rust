//! Values the API sends in more than one JSON type.

use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;

use serde::de::{self, Deserialize, Deserializer, Visitor};
use serde::ser::{Serialize, Serializer};

/// A value the API sends as a JSON number or as a JSON string.
///
/// A price is the main case: the `odds_format` parameter decides whether a price arrives as a
/// number, such as `-110` or `1.91`, or as a string, such as `"10/11"`.
///
/// ```
/// use therundown::NumberOrString;
///
/// let american: NumberOrString = serde_json::from_str("-110").unwrap();
/// assert_eq!(american.as_f64(), Some(-110.0));
/// assert_eq!(american.to_string(), "-110");
///
/// let fractional: NumberOrString = serde_json::from_str("\"10/11\"").unwrap();
/// assert_eq!(fractional.as_str(), Some("10/11"));
/// assert_eq!(fractional.as_f64(), None);
/// ```
#[derive(Debug, Clone, PartialEq)]
pub enum NumberOrString {
    /// A JSON number.
    Number(serde_json::Number),
    /// A JSON string.
    String(String),
}

impl NumberOrString {
    /// The value as a number. A string is read as a number when it holds one, such as
    /// `"135.0000"`. `None` for any other string, such as fractional odds.
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            NumberOrString::Number(n) => n.as_f64(),
            NumberOrString::String(s) => s.trim().parse().ok().filter(|f: &f64| f.is_finite()),
        }
    }

    /// The text of a string value. `None` for a number.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            NumberOrString::Number(_) => None,
            NumberOrString::String(s) => Some(s),
        }
    }

    /// Whether the API sent a JSON number.
    pub fn is_number(&self) -> bool {
        matches!(self, NumberOrString::Number(_))
    }
}

/// Writes the value as text: `-110`, `1.91` or `10/11`.
impl fmt::Display for NumberOrString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NumberOrString::Number(n) => n.fmt(f),
            NumberOrString::String(s) => f.write_str(s),
        }
    }
}

impl From<f64> for NumberOrString {
    /// A number that JSON cannot hold (infinity or NaN) becomes its text.
    fn from(value: f64) -> Self {
        match serde_json::Number::from_f64(value) {
            Some(n) => NumberOrString::Number(n),
            None => NumberOrString::String(value.to_string()),
        }
    }
}

impl From<i64> for NumberOrString {
    fn from(value: i64) -> Self {
        NumberOrString::Number(value.into())
    }
}

impl From<String> for NumberOrString {
    fn from(value: String) -> Self {
        NumberOrString::String(value)
    }
}

impl From<&str> for NumberOrString {
    fn from(value: &str) -> Self {
        NumberOrString::String(value.to_string())
    }
}

impl Serialize for NumberOrString {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            NumberOrString::Number(n) => n.serialize(serializer),
            NumberOrString::String(s) => serializer.serialize_str(s),
        }
    }
}

impl<'de> Deserialize<'de> for NumberOrString {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl Visitor<'_> for V {
            type Value = NumberOrString;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a number or a string")
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(NumberOrString::Number(v.into()))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(NumberOrString::Number(v.into()))
            }
            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
                Ok(NumberOrString::from(v))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(NumberOrString::String(v.to_string()))
            }
            fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
                Ok(NumberOrString::String(v))
            }
        }
        deserializer.deserialize_any(V)
    }
}

/// A value the API sends as a JSON integer or as a JSON string, such as a delta cursor.
///
/// ```
/// use therundown::IntOrString;
///
/// let cursor: IntOrString = serde_json::from_str("8611029633").unwrap();
/// assert_eq!(cursor.as_i64(), Some(8611029633));
/// assert_eq!(cursor.to_string(), "8611029633");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum IntOrString {
    /// A JSON integer.
    Int(i64),
    /// A JSON string.
    String(String),
}

impl IntOrString {
    /// The value as an integer. A string is read as an integer when it holds one. `None` for
    /// any other string.
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            IntOrString::Int(n) => Some(*n),
            IntOrString::String(s) => s.trim().parse().ok(),
        }
    }

    /// The text of a string value. `None` for an integer.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            IntOrString::Int(_) => None,
            IntOrString::String(s) => Some(s),
        }
    }
}

/// Writes the value as text, ready to pass back as a cursor.
impl fmt::Display for IntOrString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IntOrString::Int(n) => n.fmt(f),
            IntOrString::String(s) => f.write_str(s),
        }
    }
}

impl From<i64> for IntOrString {
    fn from(value: i64) -> Self {
        IntOrString::Int(value)
    }
}

impl From<String> for IntOrString {
    fn from(value: String) -> Self {
        IntOrString::String(value)
    }
}

impl From<&str> for IntOrString {
    fn from(value: &str) -> Self {
        IntOrString::String(value.to_string())
    }
}

impl Serialize for IntOrString {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            IntOrString::Int(n) => serializer.serialize_i64(*n),
            IntOrString::String(s) => serializer.serialize_str(s),
        }
    }
}

impl<'de> Deserialize<'de> for IntOrString {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl Visitor<'_> for V {
            type Value = IntOrString;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an integer or a string")
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(IntOrString::Int(v))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
                // A value too large for an i64 keeps its digits as text.
                Ok(i64::try_from(v)
                    .map(IntOrString::Int)
                    .unwrap_or_else(|_| IntOrString::String(v.to_string())))
            }
            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
                if v.fract() == 0.0 && v.abs() < 9.0e15 {
                    Ok(IntOrString::Int(v as i64))
                } else {
                    Ok(IntOrString::String(v.to_string()))
                }
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(IntOrString::String(v.to_string()))
            }
            fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
                Ok(IntOrString::String(v))
            }
        }
        deserializer.deserialize_any(V)
    }
}

/// Reads a list that the API may leave out or send as `null`: both give an empty list.
pub(crate) fn list<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Ok(Option::<Vec<T>>::deserialize(deserializer)?.unwrap_or_default())
}

/// Reads a map that the API may leave out or send as `null`: both give an empty map.
pub(crate) fn map<'de, D, K, V>(deserializer: D) -> Result<HashMap<K, V>, D::Error>
where
    D: Deserializer<'de>,
    K: Deserialize<'de> + Eq + Hash,
    V: Deserialize<'de>,
{
    Ok(Option::<HashMap<K, V>>::deserialize(deserializer)?.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn number_or_string_round_trip() {
        for text in [
            "-110",
            "1.91",
            "0",
            "135.5",
            "\"10/11\"",
            "\"135.0000\"",
            "\"\"",
            "18446744073709551615",
        ] {
            let value: NumberOrString = serde_json::from_str(text).unwrap();
            assert_eq!(serde_json::to_string(&value).unwrap(), text, "{text}");
        }
        let n: NumberOrString = serde_json::from_str("-110").unwrap();
        assert!(n.is_number());
        assert_eq!(
            (n.as_f64(), n.as_str(), n.to_string().as_str()),
            (Some(-110.0), None, "-110")
        );
        let s: NumberOrString = serde_json::from_str("\"135.0000\"").unwrap();
        assert!(!s.is_number());
        assert_eq!(
            (s.as_f64(), s.as_str(), s.to_string().as_str()),
            (Some(135.0), Some("135.0000"), "135.0000")
        );
        let odds: NumberOrString = serde_json::from_str("\"10/11\"").unwrap();
        assert_eq!(odds.as_f64(), None);
        assert_eq!(NumberOrString::from(1.5).to_string(), "1.5");
        assert_eq!(NumberOrString::from(-110i64).to_string(), "-110");
        assert_eq!(
            NumberOrString::from("EVEN"),
            NumberOrString::String("EVEN".into())
        );
        assert!(serde_json::from_str::<NumberOrString>("true").is_err());
        assert!(serde_json::from_str::<NumberOrString>("[1]").is_err());
        assert_eq!(
            serde_json::from_str::<Option<NumberOrString>>("null").unwrap(),
            None
        );
    }

    #[test]
    fn int_or_string_round_trip() {
        for text in ["8611029633", "-5", "0", "\"abc\"", "\"2026\""] {
            let value: IntOrString = serde_json::from_str(text).unwrap();
            assert_eq!(serde_json::to_string(&value).unwrap(), text, "{text}");
        }
        assert_eq!(
            serde_json::from_str::<IntOrString>("2026").unwrap().as_i64(),
            Some(2026)
        );
        assert_eq!(
            serde_json::from_str::<IntOrString>("\"2026\"").unwrap().as_i64(),
            Some(2026)
        );
        assert_eq!(
            serde_json::from_str::<IntOrString>("\"abc\"").unwrap().as_i64(),
            None
        );
        assert_eq!(
            serde_json::from_str::<IntOrString>("12.0").unwrap(),
            IntOrString::Int(12)
        );
        assert_eq!(
            serde_json::from_str::<IntOrString>("18446744073709551615")
                .unwrap()
                .to_string(),
            "18446744073709551615"
        );
        assert_eq!(IntOrString::from(7).to_string(), "7");
        assert!(serde_json::from_str::<IntOrString>("false").is_err());
    }

    #[derive(Debug, Default, serde::Deserialize)]
    #[serde(default)]
    struct Holder {
        #[serde(deserialize_with = "list")]
        items: Vec<i64>,
        #[serde(deserialize_with = "map")]
        names: HashMap<String, String>,
    }

    #[test]
    fn lists_and_maps_accept_null_and_absence() {
        for text in ["{}", r#"{"items":null,"names":null}"#] {
            let holder: Holder = serde_json::from_str(text).unwrap();
            assert!(holder.items.is_empty() && holder.names.is_empty(), "{text}");
        }
        let holder: Holder = serde_json::from_str(r#"{"items":[1,2],"names":{"a":"b"}}"#).unwrap();
        assert_eq!(holder.items, vec![1, 2]);
        assert_eq!(holder.names.get("a").map(String::as_str), Some("b"));
    }
}
