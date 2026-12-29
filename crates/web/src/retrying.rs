use crate::message::{Headers, Response};

const UNTRUSTED_SECONDS: f64 = 300.0;
const FIRST_SECONDS: f64 = 2.0;
pub const TOO_MANY_REQUESTS: i32 = 429;
const RETRYABLE: [i32; 4] = [500, 502, 503, TOO_MANY_REQUESTS];

pub struct Backoff(f64);

impl Default for Backoff {
    fn default() -> Self {
        Self(FIRST_SECONDS)
    }
}

impl Backoff {
    pub fn next(&mut self, limit: f64) -> f64 {
        let doubled = (self.0 * 2.0).min(limit);
        std::mem::replace(&mut self.0, doubled)
    }
}

pub fn requested_seconds(headers: &Headers) -> Option<f64> {
    headers.get("Retry-After").map(|told| {
        match std::str::from_utf8(told).unwrap_or("later").trim_start() {
            "" => 0.0,
            told => told.parse().unwrap_or(UNTRUSTED_SECONDS),
        }
    })
}

pub fn is_worth_retrying(response: &Response) -> bool {
    RETRYABLE.contains(&response.status)
}
