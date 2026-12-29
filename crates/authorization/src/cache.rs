use std::collections::{BTreeMap, HashMap, HashSet};

use crustacean_core::address::Address;
use crustacean_runtime::{
    event::{Detail, Event, Severity, Value},
    fault::Fault,
};

use crate::token::{Algorithm, Signed, Tenant, Token, Unreadable, listed};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Granted,
    Refused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Audited {
    Refusal,
    Usage,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Auditing {
    Disabled,
    Every(f64),
}

pub trait Verifier {
    fn algorithm(&self) -> Option<Algorithm>;
    fn verify(&self, input: &[u8], signature: &[u8]) -> Result<Verdict, Fault>;
}

pub trait Post {
    type Key: Verifier;

    fn peer(&self) -> Address;
    fn timer(&self) -> f64;
    fn key(&self, name: &[u8]) -> Option<Self::Key>;
    fn auditing(&self) -> Auditing;
    fn report(&self, event: Event);
    fn audit(&self, kind: Audited, details: &[Detail]);
}

struct Pass {
    tenants: Vec<i64>,
    id: Option<Vec<u8>>,
    expires: f64,
    turn: u64,
}

#[derive(PartialEq, Eq, Hash)]
struct Usage {
    peer: String,
    tenant: i64,
    id: Option<Vec<u8>>,
}

struct Refusal {
    reason: &'static str,
    explanation: Option<&'static str>,
}

impl From<&'static str> for Refusal {
    fn from(reason: &'static str) -> Self {
        Self {
            reason,
            explanation: None,
        }
    }
}

pub struct Cache {
    capacity: usize,
    turn: u64,
    passes: HashMap<Vec<u8>, Pass>,
    turns: BTreeMap<u64, Vec<u8>>,
    used: HashSet<Usage>,
    forgotten: f64,
}

fn detail(name: &'static std::ffi::CStr, value: impl Into<Value>) -> Detail {
    Detail {
        name: name.into(),
        value: value.into(),
    }
}

fn untimely(token: &Token, now: f64) -> Option<&'static str> {
    [
        (token.issued.is_none(), "NoIssuedAt"),
        (token.expires.is_none(), "NoExpirationTime"),
        (
            token.expires.is_some_and(|expires| expires as f64 <= now),
            "Expired",
        ),
        (token.starts.is_none(), "NoNotBefore"),
        (
            token.starts.is_some_and(|starts| starts as f64 > now),
            "TokenNotYetValid",
        ),
        (token.tenants.is_none(), "NoTenants"),
    ]
    .into_iter()
    .find_map(|(flawed, reason)| flawed.then_some(reason))
}

fn examine<P: Post>(post: &P, signed: &Signed<'_>, now: f64) -> Result<Result<(), Refusal>, Fault> {
    let token = &signed.token;
    let key = post.key(&token.key).ok_or("UnknownKey");
    let key = key.and_then(|key| untimely(token, now).map_or(Ok(key), Err));
    let mismatch = Refusal {
        reason: "ErrorWhileVerifyingToken",
        explanation: Some("Token algorithm does not match key's"),
    };
    match key {
        Err(reason) => Ok(Err(reason.into())),
        Ok(key) if key.algorithm() != Some(token.algorithm) => Ok(Err(mismatch)),
        Ok(key) => {
            let verdict = key.verify(signed.input, &token.encoded_signature())?;
            Ok(match verdict {
                Verdict::Granted => Ok(()),
                Verdict::Refused => Err("InvalidSignature".into()),
            })
        }
    }
}

impl Cache {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            turn: 0,
            passes: HashMap::new(),
            turns: BTreeMap::new(),
            used: HashSet::new(),
            forgotten: 0.0,
        }
    }

    fn touch(&mut self, text: &[u8]) -> Option<&Pass> {
        self.turn += 1;
        let pass = self.passes.get_mut(text)?;
        let earlier = std::mem::replace(&mut pass.turn, self.turn);
        let text = self.turns.remove(&earlier).unwrap_or_else(|| text.to_vec());
        self.turns.insert(self.turn, text);
        Some(pass)
    }

    fn keep(&mut self, text: &[u8], token: Token) {
        if self.passes.len() == self.capacity
            && let Some((_, oldest)) = self.turns.pop_first()
        {
            self.passes.remove(&oldest);
        }
        self.turn += 1;
        self.turns.insert(self.turn, text.to_vec());
        self.passes.insert(
            text.to_vec(),
            Pass {
                tenants: token.tenants.unwrap_or_default(),
                id: token.id,
                expires: token.expires.map_or(0.0, |expires| expires as f64),
                turn: self.turn,
            },
        );
    }

    fn admit(
        &mut self,
        post: &impl Post,
        text: &[u8],
        peer: &Address,
        now: f64,
    ) -> Result<Verdict, Fault> {
        match Token::read(text) {
            Err(Unreadable { flaw, input }) => {
                let event = Event::new(Severity::Warning, c"InvalidToken")
                    .unnamed()
                    .detail(c"From", peer.to_string())
                    .detail(c"Reason", "ParseError")
                    .detail(c"ErrorDetail", flaw.into_owned());
                post.report(match input {
                    Some(input) => event.detail(c"SignInput", input),
                    None => event.detail(c"Token", text),
                });
                Ok(Verdict::Refused)
            }
            Ok(signed) => match examine(post, &signed, now)? {
                Ok(()) => {
                    self.keep(text, signed.token);
                    Ok(Verdict::Granted)
                }
                Err(refusal) => {
                    let explanation = refusal.explanation;
                    let details = [
                        Some(detail(c"From", peer.to_string())),
                        Some(detail(c"Reason", refusal.reason)),
                        Some(detail(c"CurrentTime", now)),
                        Some(detail(c"Token", &signed.token.described()[..])),
                        explanation.map(|explanation| detail(c"ErrorDetail", explanation)),
                    ];
                    let details: Vec<Detail> = details.into_iter().flatten().collect();
                    post.audit(Audited::Refusal, &details);
                    Ok(Verdict::Refused)
                }
            },
        }
    }

    fn note_usage(&mut self, post: &impl Post, usage: Usage, now: f64) {
        if let Auditing::Every(seconds) = post.auditing() {
            if now > self.forgotten + seconds {
                self.used.clear();
                self.forgotten = now;
            }
            let details = [
                detail(c"Client", usage.peer.clone()),
                detail(c"TenantId", Tenant(usage.tenant).to_string()),
                detail(c"TokenId", usage.id.as_deref()),
            ];
            if self.used.insert(usage) {
                post.audit(Audited::Usage, &details);
            }
        }
    }

    pub fn validate(
        &mut self,
        post: &impl Post,
        tenant: i64,
        text: &[u8],
    ) -> Result<Verdict, Fault> {
        let peer = post.peer();
        let known = self.touch(text).is_some();
        let now = post.timer();
        let admitted = match known {
            true => Verdict::Granted,
            false => self.admit(post, text, &peer, now)?,
        };
        match (admitted, self.touch(text)) {
            (Verdict::Granted, Some(pass)) if pass.expires < now => {
                let details = [
                    detail(c"From", peer.to_string()),
                    detail(c"Reason", "ExpiredInCache"),
                ];
                post.audit(Audited::Refusal, &details);
                Ok(Verdict::Refused)
            }
            (Verdict::Granted, Some(pass)) if !pass.tenants.contains(&tenant) => {
                let details = [
                    detail(c"From", peer.to_string()),
                    detail(c"Reason", "TenantTokenMismatch"),
                    detail(c"RequestedTenant", Tenant(tenant).to_string()),
                    detail(c"TenantsInToken", listed(&pass.tenants, " ")),
                ];
                post.audit(Audited::Refusal, &details);
                Ok(Verdict::Refused)
            }
            (Verdict::Granted, Some(pass)) => {
                let usage = Usage {
                    peer: peer.to_string(),
                    tenant,
                    id: pass.id.clone(),
                };
                self.note_usage(post, usage, now);
                Ok(Verdict::Granted)
            }
            (Verdict::Refused, _) | (Verdict::Granted, None) => Ok(Verdict::Refused),
        }
    }
}
