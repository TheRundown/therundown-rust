//! A decoded response and the details of the HTTP response it came from.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use http::HeaderMap;

/// The result of a call: the decoded data, and the details of the HTTP response.
///
/// ```no_run
/// # async fn run(client: therundown::Client) -> therundown::Result<()> {
/// let response = client.sports().list().send().await?;
/// println!("{} sports", response.data.sports.len());
/// println!("request id {:?}, plan {:?}", response.meta.request_id(), response.meta.tier());
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct Response<T> {
    /// The decoded response body.
    pub data: T,
    /// The status, the headers, the usage figures and the raw body.
    pub meta: ResponseMeta,
}

impl<T> Response<T> {
    /// Returns the decoded data and drops the rest.
    pub fn into_data(self) -> T {
        self.data
    }

    /// Turns the data into something else and keeps the response details.
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> Response<U> {
        Response {
            data: f(self.data),
            meta: self.meta,
        }
    }
}

/// The details of one HTTP response: the status, the headers, the raw body, and the usage
/// figures the API reports in headers.
///
/// A method returns `None` when the API did not send the header, because 0 is a real value for
/// most of them.
#[derive(Clone)]
pub struct ResponseMeta {
    pub(crate) status: u16,
    pub(crate) headers: HeaderMap,
    pub(crate) body: Bytes,
    pub(crate) retries: u32,
}

// The `Debug` form counts the headers and the body instead of printing them: they are long, and
// `main` prints an error in this form. `headers()` and `body()` return them.
impl std::fmt::Debug for ResponseMeta {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResponseMeta")
            .field("status", &self.status)
            .field("headers", &self.headers.len())
            .field("body", &format_args!("{} bytes", self.body.len()))
            .field("retries", &self.retries)
            .finish()
    }
}

impl ResponseMeta {
    /// The HTTP status code.
    pub fn status(&self) -> u16 {
        self.status
    }

    /// Every response header.
    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// The response body as the API sent it. Decode it yourself to read a field this version of
    /// the crate does not know.
    pub fn body(&self) -> &[u8] {
        &self.body
    }

    /// How many times the call was retried before this response arrived.
    pub fn retries(&self) -> u32 {
        self.retries
    }

    /// The value of a header as text, with surrounding space removed. `None` when the header is
    /// absent, empty or not text.
    pub fn header(&self, name: &str) -> Option<&str> {
        let value = self.headers.get(name)?.to_str().ok()?.trim();
        (!value.is_empty()).then_some(value)
    }

    fn integer(&self, name: &str) -> Option<i64> {
        let value = self.header(name)?;
        let digits = value.strip_prefix('-').unwrap_or(value);
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        value.parse().ok()
    }

    /// An id for this request, from `X-Request-Id` or else `CF-Ray`. Quote it to support.
    pub fn request_id(&self) -> Option<&str> {
        self.header("x-request-id").or_else(|| self.header("cf-ray"))
    }

    /// The key's plan (`X-Tier`).
    pub fn tier(&self) -> Option<&str> {
        self.header("x-tier")
    }

    /// The data points this response used (`X-Datapoints`).
    pub fn data_points(&self) -> Option<i64> {
        self.integer("x-datapoints")
    }

    /// The data points used in the current window (`X-Datapoints-Used`).
    pub fn data_points_used(&self) -> Option<i64> {
        self.integer("x-datapoints-used")
    }

    /// The data points left in the current window (`X-Datapoints-Remaining`).
    pub fn data_points_remaining(&self) -> Option<i64> {
        self.integer("x-datapoints-remaining")
    }

    /// The data points included in the current window (`X-Datapoints-Limit`).
    pub fn data_points_limit(&self) -> Option<i64> {
        self.integer("x-datapoints-limit")
    }

    /// The window: daily, weekly or monthly (`X-Datapoints-Period`).
    pub fn data_points_period(&self) -> Option<&str> {
        self.header("x-datapoints-period")
    }

    /// When the current window resets, as the API sends it (`X-Datapoints-Reset`).
    pub fn data_points_reset(&self) -> Option<&str> {
        self.header("x-datapoints-reset")
    }

    /// The requests per second allowed for the key (`X-Rate-Limit`).
    pub fn rate_limit(&self) -> Option<i64> {
        self.integer("x-rate-limit")
    }

    /// The delay applied to the data for this key, in seconds (`X-Data-Delay-Seconds`). A delay
    /// of 0 means real-time data.
    pub fn data_delay_seconds(&self) -> Option<i64> {
        self.integer("x-data-delay-seconds")
    }

    /// How long to wait before trying again (`Retry-After`). The header may be a number of
    /// seconds or an HTTP date.
    pub fn retry_after(&self) -> Option<Duration> {
        parse_retry_after(self.header("retry-after")?, SystemTime::now())
    }
}

/// Reads `Retry-After`: a number of seconds, or an HTTP date turned into the time from now
/// until then (never below 0).
pub(crate) fn parse_retry_after(value: &str, now: SystemTime) -> Option<Duration> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    let (whole, fraction) = value.split_once('.').unwrap_or((value, "0"));
    let is_digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if is_digits(whole) && is_digits(fraction) {
        let seconds: f64 = value.parse().ok()?;
        if seconds > 1e9 {
            return None;
        }
        return Some(Duration::from_secs_f64(seconds));
    }
    let when = parse_http_date(value)?;
    let now = now.duration_since(UNIX_EPOCH).ok()?.as_secs_f64();
    Some(Duration::from_secs_f64((when as f64 - now).max(0.0)))
}

/// Reads an HTTP date in any of its three forms and returns seconds since the Unix epoch:
/// `Sun, 06 Nov 1994 08:49:37 GMT`, `Sunday, 06-Nov-94 08:49:37 GMT`, `Sun Nov  6 08:49:37 1994`.
fn parse_http_date(value: &str) -> Option<i64> {
    const MONTHS: [&str; 12] = [
        "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
    ];
    let mut day = None;
    let mut month = None;
    let mut year = None;
    let mut time = None;
    for token in value.split([' ', ',', '-']).filter(|t| !t.is_empty()) {
        let lower = token.to_ascii_lowercase();
        if token.contains(':') {
            let mut parts = token.split(':').map(|p| p.parse::<i64>().ok());
            let (h, m, s) = (parts.next()??, parts.next()??, parts.next()??);
            if parts.next().is_some() || h > 23 || m > 59 || s > 60 {
                return None;
            }
            time = Some(h * 3600 + m * 60 + s);
        } else if let Some(index) = MONTHS.iter().position(|m| lower.len() == 3 && lower == *m) {
            month = Some(index as i64 + 1);
        } else if token.bytes().all(|b| b.is_ascii_digit()) {
            let number: i64 = token.parse().ok()?;
            match token.len() {
                4 => year = Some(number),
                // Before the month it is the day; after the month and the day it is a short year.
                1 | 2 if day.is_none() => day = Some(number),
                2 => year = Some(if number < 70 { 2000 + number } else { 1900 + number }),
                _ => return None,
            }
        }
    }
    let (day, month, year, time) = (day?, month?, year?, time?);
    if !(1..=31).contains(&day) {
        return None;
    }
    // Days from the civil date, after Howard Hinnant's algorithm.
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let year_of_era = y.rem_euclid(400);
    let day_of_year = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let days = era * 146_097 + day_of_era - 719_468;
    Some(days * 86_400 + time)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(seconds: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(seconds)
    }

    #[test]
    fn retry_after_seconds() {
        assert_eq!(parse_retry_after("2", at(0)), Some(Duration::from_secs(2)));
        assert_eq!(
            parse_retry_after(" 1.5 ", at(0)),
            Some(Duration::from_millis(1500))
        );
        assert_eq!(parse_retry_after("0", at(0)), Some(Duration::ZERO));
        assert_eq!(parse_retry_after("", at(0)), None);
        assert_eq!(parse_retry_after("-1", at(0)), None);
        assert_eq!(parse_retry_after("soon", at(0)), None);
        assert_eq!(parse_retry_after("1e3", at(0)), None);
        assert_eq!(parse_retry_after("99999999999", at(0)), None);
        assert_eq!(parse_retry_after("0.25", at(0)), Some(Duration::from_millis(250)));
        assert_eq!(
            parse_retry_after("1000000000", at(0)),
            Some(Duration::from_secs(1_000_000_000))
        );
        for value in ["   ", "1000000001", "-0.5", "5.", ".5", "+5", "5 6", "2026-12-06"] {
            assert_eq!(parse_retry_after(value, at(0)), None, "{value:?}");
        }
    }

    #[test]
    fn retry_after_dates() {
        // 784111777 is Sun, 06 Nov 1994 08:49:37 GMT.
        let now = at(784_111_777 - 30);
        for date in [
            "Sun, 06 Nov 1994 08:49:37 GMT",
            "Sunday, 06-Nov-94 08:49:37 GMT",
            "Sun Nov  6 08:49:37 1994",
        ] {
            assert_eq!(
                parse_retry_after(date, now),
                Some(Duration::from_secs(30)),
                "{date}"
            );
        }
        // A date now or in the past is a wait of zero.
        assert_eq!(
            parse_retry_after("Sun, 06 Nov 1994 08:49:37 GMT", at(784_111_777)),
            Some(Duration::ZERO)
        );
        assert_eq!(
            parse_retry_after("Sun, 06 Nov 1994 08:49:37 GMT", at(784_111_777 + 5)),
            Some(Duration::ZERO)
        );
        assert_eq!(parse_http_date("Thu, 01 Jan 1970 00:00:00 GMT"), Some(0));
        assert_eq!(
            parse_http_date("Sun, 06 Dec 2026 18:30:00 GMT"),
            Some(1_796_581_800)
        );
        assert_eq!(
            parse_http_date("Tue, 29 Feb 2000 12:00:00 GMT"),
            Some(951_825_600)
        );
        assert_eq!(parse_http_date("06 Nov 1994"), None);
        assert_eq!(parse_http_date("Sun, 06 Nov 1994 25:49:37 GMT"), None);
    }
}
