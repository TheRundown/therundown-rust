//! Query strings and path segments.

use std::fmt::Write as _;

/// Query parameters in the order they are added. Unset values add nothing.
#[derive(Debug, Clone, Default)]
pub(crate) struct Query {
    pairs: Vec<(String, String)>,
}

impl Query {
    pub(crate) fn add(&mut self, name: &str, value: impl Into<String>) {
        self.pairs.push((name.to_string(), value.into()));
    }

    /// Puts a parameter in place of an earlier one of the same name. An empty value only takes
    /// the earlier one out.
    pub(crate) fn set(&mut self, name: &str, value: impl Into<String>) {
        self.pairs.retain(|(known, _)| known != name);
        self.text(name, Some(&value.into()));
    }

    /// Adds a text parameter. `None` and an empty string add nothing.
    pub(crate) fn text(&mut self, name: &str, value: Option<&str>) {
        if let Some(value) = value.filter(|v| !v.is_empty()) {
            self.add(name, value);
        }
    }

    /// Numeric parameters and booleans sent as `true` or `false`.
    pub(crate) fn scalar(&mut self, name: &str, value: Option<impl ToString>) {
        if let Some(value) = value {
            self.add(name, value.to_string());
        }
    }

    /// Adds a parameter sent as `1` or `0`.
    pub(crate) fn flag01(&mut self, name: &str, value: Option<bool>) {
        if let Some(value) = value {
            self.add(name, if value { "1" } else { "0" });
        }
    }

    /// Adds a switch the API reads only when it is true. False adds nothing.
    pub(crate) fn flag_true(&mut self, name: &str, value: bool) {
        if value {
            self.add(name, "true");
        }
    }

    /// Adds a list sent as one comma-separated value. An empty list adds nothing.
    pub(crate) fn ints(&mut self, name: &str, values: &[i64]) {
        if !values.is_empty() {
            self.add(name, csv(values));
        }
    }

    /// Adds a list sent as one comma-separated value. An empty list adds nothing.
    pub(crate) fn strs<T: AsRef<str>>(&mut self, name: &str, values: &[T]) {
        if !values.is_empty() {
            self.add(name, csv(values.iter().map(AsRef::as_ref)));
        }
    }

    /// Adds a list as a repeated parameter: `include=teams&include=all_periods`.
    pub(crate) fn repeat<T: AsRef<str>>(&mut self, name: &str, values: &[T]) {
        for value in values {
            self.add(name, value.as_ref());
        }
    }

    pub(crate) fn extend(&mut self, pairs: &[(String, String)]) {
        self.pairs.extend(pairs.iter().cloned());
    }

    /// The query string, without a leading question mark.
    pub(crate) fn encode(&self) -> String {
        let mut out = String::new();
        for (i, (name, value)) in self.pairs.iter().enumerate() {
            if i > 0 {
                out.push('&');
            }
            escape_into(&mut out, name);
            out.push('=');
            escape_into(&mut out, value);
        }
        out
    }
}

/// A list as the API reads it: one comma-separated value.
pub(crate) fn csv<T: ToString>(values: impl IntoIterator<Item = T>) -> String {
    let values: Vec<_> = values.into_iter().map(|value| value.to_string()).collect();
    values.join(",")
}

/// Percent-encodes text for a query string or a path segment. Letters, digits and `-._~` stay
/// as they are, and every other byte becomes `%XX`.
pub(crate) fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    escape_into(&mut out, text);
    out
}

fn escape_into(out: &mut String, text: &str) {
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            // Writing to a String cannot fail.
            let _ = write!(out, "%{byte:02X}");
        }
    }
}
