//! Use GitHub's primary read allowance without a separate request.
//! Only the response body can establish the result of a check.
use super::{JOB_LIMIT, MAX_WAIT, PAGE, POLL};
use anyhow::{Context, Result, ensure};
use std::time::Duration;

pub(super) const HEADER_LIMIT: usize = 64 * 1024;
// Up to five pages of jobs, the observer's final read, and the batch
// coordinator's recheck after any independent commands have finished.
const VERIFY: u64 = (JOB_LIMIT / PAGE) as u64 + 2;

#[derive(Debug, Default)]
pub(super) struct Allowance {
    remaining: Option<u64>,
    reset: Option<u64>,
}

impl Allowance {
    pub(super) fn response(raw: &[u8]) -> Result<(&[u8], Self)> {
        // gh api --include prints the response status and headers with a
        // blank line before the JSON. Never copy individual values to errors.
        let text = std::str::from_utf8(raw).context("expected a GitHub response")?;
        let (size, end) = ["\r\n\r\n", "\n\n"]
            .into_iter()
            .filter_map(|sep| text.find(sep).map(|n| (n, n + sep.len())))
            .min()
            .context("missing GitHub response headers")?;
        ensure!(end <= HEADER_LIMIT, "GitHub response headers are too large");
        let mut lines = text[..size].lines();
        let mut status = lines.next().unwrap_or_default().split_ascii_whitespace();
        ensure!(
            status.next().is_some_and(|s| s.starts_with("HTTP/")) && status.next() == Some("200"),
            "expected a successful GitHub response"
        );
        let mut result = Self::default();
        for line in lines {
            let (name, value) = line
                .split_once(':')
                .context("invalid GitHub response header")?;
            let item = if name.eq_ignore_ascii_case("x-ratelimit-remaining") {
                &mut result.remaining
            } else if name.eq_ignore_ascii_case("x-ratelimit-reset") {
                &mut result.reset
            } else {
                continue;
            };
            let digits = value.trim();
            ensure!(
                item.is_none() && digits.bytes().all(|b| b.is_ascii_digit()),
                "invalid GitHub read allowance"
            );
            *item = Some(digits.parse().context("invalid GitHub read allowance")?);
        }
        ensure!(
            result.remaining.is_some() == result.reset.is_some(),
            "incomplete GitHub read allowance"
        );
        Ok((&raw[end..], result))
    }

    /// Spread the spare reads over the interval to reset. Recompute after
    /// each pending reply, since other processes share the same allowance.
    pub(super) fn interval(&self, now: u64, before_status: u64) -> Option<Duration> {
        let (Some(left), Some(reset)) = (self.remaining, self.reset) else {
            return Some(POLL);
        };
        let spare = left.saturating_sub(VERIFY).saturating_sub(before_status);
        if spare == 0 {
            return None;
        }
        let seconds = reset.saturating_sub(now).div_ceil(spare);
        Some(Duration::from_secs(seconds).clamp(POLL, MAX_WAIT))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn headers_end_before_the_body_and_ignore_unrelated_fields() {
        for nl in ["\n", "\r\n"] {
            let body = "{\r\n\r\n  \"remaining\": 0\n\n}";
            let response = [
                "HTTP/2.0 200 OK",
                "X-Other: a:b",
                "X-Ratelimit-Remaining: 55",
                "x-rATeliMit-reset: 3600",
                "",
                body,
            ]
            .join(nl);
            let (bytes, quota) = Allowance::response(response.as_bytes()).unwrap();
            assert_eq!(bytes, body.as_bytes());
            assert_eq!(quota.interval(0, 3), Some(Duration::from_secs(80)));
        }
        let (_, missing) = Allowance::response(b"HTTP/1.1 200 OK\n\n{}").unwrap();
        assert_eq!(missing.interval(10, 0), Some(POLL));
    }

    #[test]
    fn reject_incomplete_or_ambiguous_counters_without_printing_values() {
        for input in [
            "X-RateLimit-Remaining: 80",
            "X-RateLimit-Reset: 80",
            "X-RateLimit-Remaining: 80\nx-ratelimit-remaining: 1\nX-RateLimit-Reset: 80",
            "X-RateLimit-Remaining: -1\nX-RateLimit-Reset: 80",
            "X-RateLimit-Remaining: 0\nX-RateLimit-Reset: 18446744073709551616",
            "X-RateLimit-Remaining: 0\nX-RateLimit-Reset: ",
        ] {
            let raw = format!("HTTP/1.1 200 OK\nX-Test: fixture-detail\n{input}\n\n{{}}");
            assert!(
                !format!("{:#}", Allowance::response(raw.as_bytes()).unwrap_err())
                    .contains("fixture-detail")
            );
        }
        for bad in [
            "invalid",
            "HTTP/2.0 403 Forbidden\n\n{}",
            "HTTP/2.0 200 OK\n{",
            "HTTP/2.0 200 OK\nbad\n\n{}",
        ] {
            assert!(Allowance::response(bad.as_bytes()).is_err());
        }
        let large = format!(
            "HTTP/2.0 200 OK\nX-Large: {}\n\n{{}}",
            "x".repeat(HEADER_LIMIT)
        );
        assert!(Allowance::response(large.as_bytes()).is_err());
    }

    #[test]
    fn keep_the_reserve_and_adapt_to_a_shared_window() {
        let quota = |n| Allowance {
            remaining: Some(n),
            reset: Some(3600),
        };
        for left in 0..=500 {
            for setup in [0, 3] {
                for now in [0, 1, 900, 3599, 3600, 3601] {
                    match quota(left).interval(now, setup) {
                        None => assert!(left <= VERIFY + setup),
                        Some(delay) => {
                            assert!(left > VERIFY + setup);
                            assert!((POLL..=MAX_WAIT).contains(&delay));
                            if delay < MAX_WAIT {
                                assert!(
                                    delay.as_secs() * (left - VERIFY - setup)
                                        >= 3600u64.saturating_sub(now)
                                );
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(quota(4000).interval(0, 0), Some(POLL));
        assert_eq!(quota(30).interval(0, 3), Some(Duration::from_secs(180)));
        assert_eq!(quota(15).interval(180, 0), Some(Duration::from_secs(428)));
        assert_eq!(quota(7).interval(200, 0), None);
        assert_eq!(quota(u64::MAX).interval(0, u64::MAX), None);
    }
}
