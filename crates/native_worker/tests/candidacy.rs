use crustacean_native_worker::class::{Candidacy, Class};

#[test]
fn only_middling_candidates_wait_before_they_follow() {
    let found = |wanted: Candidacy| -> Vec<&str> {
        let classes = (0..=22).map(Class::coded);
        let chosen = classes.filter(|class| class.candidacy() == wanted);
        chosen.map(Class::name).collect()
    };
    let prompt = ["unset", "stateless", "cluster_controller"];
    let never = ["test", "coordinator", "storage_cache", "blob_worker"];
    let late = [
        "transaction",
        "resolution",
        "commit_proxy",
        "master",
        "router",
        "grv_proxy",
    ];
    let last = [
        "storage",
        "log",
        "fast_restore",
        "data_distributor",
        "ratekeeper",
        "backup",
        "blob_manager",
        "encrypt_key_proxy",
        "consistency_scan",
        "blob_migrator",
    ];
    assert_eq!(found(Candidacy::Prompt), prompt);
    assert_eq!(found(Candidacy::Never), never);
    assert_eq!(found(Candidacy::Late), late);
    assert_eq!(found(Candidacy::LastResort), last);
}
