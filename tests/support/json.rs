//! Comparing JSON documents, to prove that decoding into the models loses nothing.

use serde_json::Value;

/// The values of `want` that are missing from `got` or differ in it, one line for each. A
/// `null`, an empty list and an empty object may be missing: the models leave those out when
/// they encode, and that loses nothing.
pub fn lost(want: &Value, got: &Value) -> Vec<String> {
    let mut problems = Vec::new();
    compare("$", want, got, &mut problems);
    problems
}

fn compare(path: &str, want: &Value, got: &Value, problems: &mut Vec<String>) {
    match (want, got) {
        (Value::Null, _) => {}
        (Value::Array(want), Value::Null) if want.is_empty() => {}
        (Value::Object(want), Value::Null) if want.is_empty() => {}
        (Value::Object(want), Value::Object(got)) => {
            for (name, value) in want {
                let got = got.get(name).unwrap_or(&Value::Null);
                compare(&format!("{path}.{name}"), value, got, problems);
            }
        }
        (Value::Array(want), Value::Array(got)) if want.len() == got.len() => {
            for (i, (want, got)) in want.iter().zip(got).enumerate() {
                compare(&format!("{path}[{i}]"), want, got, problems);
            }
        }
        (Value::Number(want), Value::Number(got)) if want.as_f64() == got.as_f64() => {}
        _ if want == got => {}
        _ => problems.push(format!("{path}: want {want}, got {got}")),
    }
}
