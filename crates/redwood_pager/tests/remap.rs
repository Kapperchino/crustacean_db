use crustacean_redwood_pager::{
    ids::{PageId, Version},
    record::{Fate, Remap},
    remap::{Leftover, Remapped, Verdict},
};

const ORIGINAL: PageId = PageId(10);
const RETAINED: Version = Version(5);

fn change(version: i64, fate: Fate) -> Remap {
    Remap {
        version: Version(version),
        original: ORIGINAL,
        fate,
    }
}

fn judge(popped: Remap, later: &[Remap]) -> Option<Verdict> {
    let mut remapped = Remapped::default();
    remapped.record(popped);
    later.iter().for_each(|remap| remapped.record(*remap));
    remapped.judge(&popped, RETAINED)
}

#[test]
fn the_oldest_remap_is_handled_as_upstream_documents() {
    let moved = change(3, Fate::Moved(PageId(20)));
    let restored = |leftover| Verdict::Restored {
        from: PageId(20),
        leftover,
    };
    let cases = [
        (
            change(4, Fate::Moved(PageId(21))),
            Verdict::Discarded(PageId(20)),
        ),
        (change(4, Fate::Freed), Verdict::Discarded(PageId(20))),
        (change(4, Fate::Detached), Verdict::Forgotten),
        (change(3, Fate::Freed), Verdict::Superseded),
        (
            change(6, Fate::Moved(PageId(21))),
            restored(Leftover::Freed),
        ),
        (change(6, Fate::Freed), restored(Leftover::Freed)),
        (change(6, Fate::Detached), restored(Leftover::Kept)),
    ];
    cases.into_iter().for_each(|(later, verdict)| {
        assert_eq!(judge(moved, &[later]), Some(verdict), "{later:?}")
    });
    assert_eq!(
        judge(moved, &[]),
        Some(restored(Leftover::FreedUnlessDetached))
    );
    assert_eq!(judge(change(3, Fate::Freed), &[]), Some(Verdict::Retired));
    assert_eq!(
        judge(change(3, Fate::Detached), &[]),
        Some(Verdict::Retired)
    );
}

#[test]
fn a_remap_that_contradicts_the_remapped_pages_is_refused() {
    let moved = change(3, Fate::Moved(PageId(20)));
    let elsewhere = Fate::Moved(PageId(21));
    let empty = Remapped::default();
    assert_eq!(empty.judge(&moved, RETAINED), None);
    let mut other = Remapped::default();
    other.record(change(4, elsewhere));
    assert_eq!(other.judge(&moved, RETAINED), None);
    assert_eq!(judge(moved, &[change(3, elsewhere)]), None);
    assert_eq!(judge(moved, &[change(3, Fate::Detached)]), None);
    [Fate::Freed, Fate::Detached].into_iter().for_each(|fate| {
        assert_eq!(judge(change(3, fate), &[change(3, elsewhere)]), None);
        assert_eq!(judge(change(3, fate), &[change(4, elsewhere)]), None);
    });
    assert_eq!(
        judge(change(3, Fate::Detached), &[change(3, Fate::Freed)]),
        None
    );
}

#[test]
fn a_freed_page_has_no_place() {
    let mut remapped = Remapped::default();
    remapped.record(change(3, Fate::Freed));
    assert_eq!(remapped.physical(ORIGINAL, Version(2)), Some(ORIGINAL));
    assert_eq!(remapped.physical(ORIGINAL, Version(3)), None);
}

#[test]
fn a_page_is_found_where_its_version_put_it() {
    let mut remapped = Remapped::default();
    remapped.record(change(3, Fate::Moved(PageId(20))));
    remapped.record(change(7, Fate::Moved(PageId(30))));
    let physical = |version| remapped.physical(ORIGINAL, Version(version));
    assert_eq!(
        [
            physical(2),
            physical(3),
            physical(6),
            physical(7),
            physical(9)
        ],
        [ORIGINAL, PageId(20), PageId(20), PageId(30), PageId(30)].map(Some)
    );
    assert_eq!(remapped.physical(PageId(11), Version(9)), Some(PageId(11)));
    let next = remapped.forget(&change(3, Fate::Moved(PageId(20))));
    assert_eq!(next, Some(Fate::Moved(PageId(30))));
    assert_eq!(remapped.physical(ORIGINAL, Version(6)), Some(ORIGINAL));
    let next = remapped.forget(&change(7, Fate::Moved(PageId(30))));
    assert_eq!(next, None);
    assert!(remapped.is_empty());
}
