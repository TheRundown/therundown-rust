//! Comparing JSON documents, to prove that decoding into the models loses nothing.

use serde_json::Value;

/// Checks that every value of `want` is in `got`. A `null`, an empty list and an empty object
/// in `want` may be absent from `got`: the models leave those out when they encode, and that
/// loses nothing. Each difference adds a line to `problems`.
pub fn compare(path: &str, want: &Value, got: Option<&Value>, problems: &mut Vec<String>) {
    let empty = match want {
        Value::Null => true,
        Value::Array(items) => items.is_empty(),
        Value::Object(fields) => fields.is_empty(),
        _ => false,
    };
    let got = match got {
        Some(Value::Null) | None if empty => return,
        Some(got) => got,
        None => {
            problems.push(format!("{path}: lost ({})", short(want)));
            return;
        }
    };
    match (want, got) {
        (Value::Null, _) => {}
        (Value::Object(want), Value::Object(got)) => {
            for (key, value) in want {
                compare(&format!("{path}.{key}"), value, got.get(key), problems);
            }
        }
        (Value::Array(want), Value::Array(got)) => {
            if want.len() != got.len() {
                problems.push(format!(
                    "{path}: want a list of {}, got a list of {}",
                    want.len(),
                    got.len()
                ));
                return;
            }
            for (i, (w, g)) in want.iter().zip(got).enumerate() {
                compare(&format!("{path}[{i}]"), w, Some(g), problems);
            }
        }
        (Value::Number(w), Value::Number(g)) => {
            if w != g && w.as_f64() != g.as_f64() {
                problems.push(format!("{path}: want {w}, got {g}"));
            }
        }
        (w, g) => {
            if w != g {
                problems.push(format!("{path}: want {}, got {}", short(w), short(g)));
            }
        }
    }
}

/// The differences between a document and what a model made of it, at most twelve lines.
pub fn lost(want: &Value, got: &Value) -> Vec<String> {
    let mut problems = Vec::new();
    compare("$", want, Some(got), &mut problems);
    problems.sort();
    if problems.len() > 12 {
        problems.truncate(12);
        problems.push("...".to_string());
    }
    problems
}

fn short(value: &Value) -> String {
    let text = value.to_string();
    if text.len() > 80 {
        let cut = (0..=80).rev().find(|i| text.is_char_boundary(*i)).unwrap_or(0);
        format!("{}...", &text[..cut])
    } else {
        text
    }
}
