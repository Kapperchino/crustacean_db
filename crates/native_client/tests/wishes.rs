use std::{cell::RefCell, collections::HashSet};

use crustacean_core::error::ErrorCode;
use crustacean_native_client::wishes::{
    Grant, Parameter, Question, Refusal, Right, Standing, Wish,
};

const LARGEST_SIZE: i64 = 10_000_000;

#[derive(Default)]
struct Facts {
    held: Vec<Question>,
    asked: RefCell<Vec<Question>>,
}

impl Facts {
    fn of(held: &[Question]) -> Self {
        Self {
            held: held.to_vec(),
            asked: RefCell::default(),
        }
    }
}

impl Standing for Facts {
    fn holds(&self, question: Question) -> bool {
        self.asked.borrow_mut().push(question);
        self.held.contains(&question)
    }
}

fn asked(option: i32, value: Option<&[u8]>, held: &[Question]) -> Result<Grant, Refusal> {
    Wish::from(option).granted(Parameter(value), &Facts::of(held), LARGEST_SIZE)
}

fn right(option: i32, value: Option<&[u8]>, held: &[Question]) -> Result<Right, Refusal> {
    asked(option, value, held).map(|grant| grant.right)
}

#[test]
fn flags_take_no_value() {
    for option in [
        10, 20, 23, 40, 50, 200, 201, 300, 301, 302, 303, 400, 404, 406, 505, 700, 702,
    ]
    .into_iter()
    .chain([710, 711, 712, 1000, 1101, 1102])
    {
        assert_eq!(right(option, Some(b"x"), &[]), Err(Refusal::BadValue));
    }
    assert_eq!(right(10, None, &[]), Ok(Right::RiskCausalWrites));
    assert_eq!(right(10, Some(b""), &[]), Ok(Right::RiskCausalWrites));
}

#[test]
fn unknown_and_unchecked_options_ignore_their_value() {
    assert_eq!(right(51, Some(b"x"), &[]), Ok(Right::Nothing));
    assert_eq!(right(304, Some(b"x"), &[]), Ok(Right::BypassStorageQuota));
    assert_eq!(right(509, Some(b"x"), &[]), Ok(Right::ReadNormally));
}

#[test]
fn numbers_keep_to_their_range() {
    let number = |option, number: i64| {
        asked(option, Some(&number.to_le_bytes()), &[]).map(|grant| grant.amount)
    };
    assert_eq!(number(503, 31), Err(Refusal::BadValue));
    assert_eq!(number(503, 32), Ok(32));
    assert_eq!(number(503, LARGEST_SIZE), Ok(LARGEST_SIZE));
    assert_eq!(number(503, LARGEST_SIZE + 1), Err(Refusal::BadValue));
    assert_eq!(number(502, -1), Err(Refusal::BadValue));
    assert_eq!(number(405, -1), Ok(-1));
    assert_eq!(number(405, 0), Err(Refusal::BadValue));
    assert_eq!(asked(503, Some(b"1234"), &[]), Err(Refusal::BadValue));
    assert_eq!(asked(503, None, &[]), Err(Refusal::BadValue));
}

#[test]
fn a_log_is_named_once() {
    use Question::{HasLog, HasLogOfOtherName, HasNamedLog};
    let name = |held: &[Question]| right(403, Some(b"name"), held);
    assert_eq!(name(&[]), Ok(Right::OpenLog));
    assert_eq!(name(&[HasLog]), Ok(Right::NameLog));
    assert_eq!(name(&[HasLog, HasNamedLog]), Ok(Right::KeepLog));
    assert_eq!(
        name(&[HasLog, HasNamedLog, HasLogOfOtherName]),
        Err(Refusal::LogNamedOtherwise)
    );
    assert_eq!(right(403, Some(&[b'n'; 101]), &[]), Err(Refusal::BadValue));
    assert_eq!(right(403, Some(b""), &[]), Err(Refusal::BadValue));
    assert_eq!(right(404, None, &[HasLog]), Err(Refusal::LogUnnamed));
    assert_eq!(
        right(404, None, &[HasLog, HasNamedLog]),
        Ok(Right::StartLog)
    );
}

#[test]
fn a_tenant_excludes_raw_and_provisional_access() {
    let tenant = [Question::HasTenant, Question::HasResolvedTenant];
    assert_eq!(right(303, None, &tenant), Err(Refusal::RawForTenant));
    assert_eq!(
        right(711, None, &tenant),
        Err(Refusal::ProvisionalForTenant)
    );
    assert_eq!(right(303, None, &tenant[1..]), Ok(Right::AccessRawKeys));
}

#[test]
fn only_provisional_access_resolves_the_tenant() {
    let resolving: HashSet<i32> = (0..2100)
        .filter(|option| {
            let facts = Facts::default();
            let _ = Wish::from(*option).granted(Parameter(None), &facts, LARGEST_SIZE);
            facts.asked.take().contains(&Question::HasResolvedTenant)
        })
        .collect();
    assert_eq!(resolving, HashSet::from([711]));
}

#[test]
fn state_decides_between_rights() {
    let failed = [Question::HasFailed];
    assert_eq!(right(1101, None, &[]), Ok(Right::UseVersionCache));
    assert_eq!(right(1101, None, &failed), Ok(Right::Nothing));
    assert_eq!(
        right(1101, None, &[Question::LacksSharedVersions]),
        Err(Refusal::NoSharedVersions)
    );
    assert_eq!(right(702, None, &[]), Ok(Right::ReadWhenLocked));
    assert_eq!(
        right(702, None, &[Question::IsLockAware]),
        Ok(Right::KeepLock)
    );
    assert_eq!(right(505, None, &[]), Ok(Right::GenerateIdentity));
    assert_eq!(
        right(505, None, &[Question::HasIdempotencyId]),
        Ok(Right::KeepIdentity)
    );
    assert_eq!(
        right(300, None, &[Question::HasReadVersion]),
        Err(Refusal::ReadVersionKnown)
    );
    assert_eq!(right(2000, None, &[]), Ok(Right::DropToken));
    assert_eq!(right(2000, Some(b""), &[]), Ok(Right::AdoptToken));
}

#[test]
fn ids_and_spans_have_a_fixed_size() {
    let sized = |option, len| right(option, Some(&vec![0; len]), &[]);
    assert_eq!(sized(504, 15), Err(Refusal::BadIdempotencyId));
    assert_eq!(sized(504, 16), Ok(Right::IdentifyCommit));
    assert_eq!(sized(504, 255), Ok(Right::IdentifyCommit));
    assert_eq!(sized(504, 256), Err(Refusal::BadIdempotencyId));
    assert_eq!(sized(900, 32), Err(Refusal::BadValue));
    assert_eq!(sized(900, 33), Ok(Right::AdoptSpanParent));
}

#[test]
fn refusals_have_the_codes_of_upstream() {
    let code = |refusal| ErrorCode::from(refusal).0;
    assert_eq!(code(Refusal::BadValue), 2006);
    assert_eq!(code(Refusal::RawForTenant), 2007);
    assert_eq!(code(Refusal::BadIdempotencyId), 2007);
    assert_eq!(code(Refusal::LogUnnamed), 2000);
    assert_eq!(code(Refusal::ReadVersionKnown), 2010);
}
