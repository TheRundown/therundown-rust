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

    /// Adds a text parameter. `None` and an empty string add nothing.
    pub(crate) fn text(&mut self, name: &str, value: Option<&str>) {
        if let Some(value) = value.filter(|v| !v.is_empty()) {
            self.add(name, value);
        }
    }

    pub(crate) fn int(&mut self, name: &str, value: Option<i64>) {
        if let Some(value) = value {
            self.add(name, value.to_string());
        }
    }

    /// Adds a number parameter. No operation has one today. The generated code calls this as
    /// soon as the API adds one.
    #[allow(dead_code)]
    pub(crate) fn float(&mut self, name: &str, value: Option<f64>) {
        if let Some(value) = value {
            self.add(name, value.to_string());
        }
    }

    /// Adds a parameter sent as `true` or `false`.
    pub(crate) fn boolean(&mut self, name: &str, value: Option<bool>) {
        if let Some(value) = value {
            self.add(name, if value { "true" } else { "false" });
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
            self.add(
                name,
                values.iter().map(i64::to_string).collect::<Vec<_>>().join(","),
            );
        }
    }

    /// Adds a list sent as one comma-separated value. An empty list adds nothing.
    pub(crate) fn strs<T: AsRef<str>>(&mut self, name: &str, values: &[T]) {
        if !values.is_empty() {
            self.add(
                name,
                values.iter().map(AsRef::as_ref).collect::<Vec<_>>().join(","),
            );
        }
    }

    /// Adds a list of named values as one comma-separated value.
    pub(crate) fn csv<T: AsRef<str>>(&mut self, name: &str, values: &[T]) {
        self.strs(name, values);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scalars() {
        let mut q = Query::default();
        q.text("a", Some("x y"));
        q.text("empty", Some(""));
        q.text("none", None);
        q.int("i", Some(-25));
        q.int("i_none", None);
        q.float("f", Some(2.5));
        q.float("whole", Some(25.0));
        q.float("small", Some(0.000001));
        q.boolean("t", Some(true));
        q.boolean("f2", Some(false));
        q.boolean("b_none", None);
        q.flag01("one", Some(true));
        q.flag01("zero", Some(false));
        q.flag01("flag_none", None);
        q.flag_true("on", true);
        q.flag_true("off", false);
        assert_eq!(
            q.encode(),
            "a=x%20y&i=-25&f=2.5&whole=25&small=0.000001&t=true&f2=false&one=1&zero=0&on=true"
        );
    }

    #[test]
    fn lists_and_order() {
        let mut q = Query::default();
        q.ints("ids", &[19, 23]);
        q.ints("no_ids", &[]);
        q.strs(
            "status",
            &["STATUS_FINAL".to_string(), "STATUS_IN_PROGRESS".to_string()],
        );
        q.strs::<String>("no_status", &[]);
        q.csv("names", &["a", "b"]);
        q.repeat("include", &["teams", "all_periods"]);
        q.extend(&[("extra".to_string(), "1&2".to_string())]);
        assert_eq!(
            q.encode(),
            "ids=19%2C23&status=STATUS_FINAL%2CSTATUS_IN_PROGRESS&names=a%2Cb&include=teams&include=all_periods&extra=1%262"
        );
        assert_eq!(Query::default().encode(), "");
    }

    #[test]
    fn escaping() {
        assert_eq!(escape("AZaz09-._~"), "AZaz09-._~");
        assert_eq!(escape("a b+c/d=e&f?g#h"), "a%20b%2Bc%2Fd%3De%26f%3Fg%23h");
        assert_eq!(escape("caf\u{e9}"), "caf%C3%A9");
        assert_eq!(escape(""), "");
    }
}
