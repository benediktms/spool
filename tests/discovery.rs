//! Spec 19.5 discovery tests (catalog level: no workers, no provider).

mod jobs_common;

use jobs_common::*;
use spool::config::SourceConfig;
use spool::discovery::{DiscoveryService, Mode, Report, Selection};
use spool::domain::HarnessKind;
use spool::storage::catalog;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

fn svc(env: &Env) -> DiscoveryService {
    DiscoveryService::new(
        env.index.clone(),
        env.sources.clone(),
        env.cfg.clone(),
        env.shared.clone(),
    )
}

fn flag() -> Arc<AtomicBool> {
    Arc::new(AtomicBool::new(false))
}

async fn auto(d: &DiscoveryService) -> Report {
    d.run_auto("omp", flag()).await.unwrap()
}

async fn source_row(env: &Env) -> catalog::SourceRow {
    catalog::source(&env.index, "omp").await.unwrap().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bootstrap_covers_seven_days_and_persists_cutoff() {
    let env = Env::new().await;
    env.omp("recent.jsonl", "recent", &["hello recent"], T0 - DAY);
    env.omp("edge.jsonl", "edge", &["hello edge"], T0 - 6 * DAY);
    env.omp("old.jsonl", "old", &["hello old"], T0 - 30 * DAY);
    let d = svc(&env);
    let rep = auto(&d).await;
    assert!(rep.complete, "{rep:?}");
    assert_eq!(rep.skipped_old, 1);
    let src = source_row(&env).await;
    assert_eq!(src.bootstrap_started_at, Some(T0));
    assert_eq!(src.bootstrap_cutoff, Some(T0 - 7 * DAY));
    assert_eq!(
        src.discovery_watermark,
        Some(T0),
        "complete scan advances the watermark"
    );
    assert_eq!(src.last_scan_ok, Some(true));
    for n in ["recent", "edge"] {
        let s = env.session_by_native(n).await.expect(n);
        assert_eq!(s.eligibility, "bootstrap");
        assert_eq!(s.index_state, "pending");
    }
    assert!(
        env.session_by_native("old").await.is_none(),
        "older unseen files are not cataloged or backfilled"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bootstrap_cutoff_is_persisted_not_recomputed() {
    let env = Env::new().await;
    env.omp("a.jsonl", "a", &["hello"], T0 - DAY);
    let d = svc(&env);
    auto(&d).await;
    env.clock.advance_ms(3 * DAY);
    auto(&d).await;
    let src = source_row(&env).await;
    assert_eq!(src.bootstrap_started_at, Some(T0));
    assert_eq!(src.bootstrap_cutoff, Some(T0 - 7 * DAY));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_started_earlier_but_recently_active_is_eligible_as_whole_conversation() {
    let env = Env::new().await;
    // The header says September 1st; the file was appended to yesterday.
    env.omp(
        "long.jsonl",
        "long",
        &["started a month ago", "and continued yesterday"],
        T0 - DAY,
    );
    let d = svc(&env);
    auto(&d).await;
    let s = env.session_by_native("long").await.unwrap();
    assert_eq!(s.eligibility, "bootstrap");
    assert_eq!(s.index_state, "pending");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unseen_older_files_are_never_backfilled_automatically() {
    let env = Env::new().await;
    let d = svc(&env);
    auto(&d).await;
    env.omp("ancient.jsonl", "ancient", &["old stuff"], T0 - 90 * DAY);
    for _ in 0..3 {
        env.clock.advance_ms(60_000);
        let rep = auto(&d).await;
        assert!(rep.complete);
        assert_eq!(rep.skipped_old, 1);
    }
    assert!(env.session_by_native("ancient").await.is_none());
    assert_eq!(env.count("SELECT count(*) FROM sessions").await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn old_explicit_backfill_is_whole_corpus_only_on_request() {
    let env = Env::new().await;
    env.omp("recent.jsonl", "recent", &["recent"], T0 - DAY);
    env.omp("mid.jsonl", "mid", &["mid"], T0 - 20 * DAY);
    env.omp("ancient.jsonl", "ancient", &["ancient"], T0 - 200 * DAY);
    let d = svc(&env);
    auto(&d).await;
    assert_eq!(env.count("SELECT count(*) FROM sessions").await, 1);

    // --since 30d reaches `mid` but not `ancient`
    let rep = d
        .run_explicit(
            "omp",
            Selection::Since(T0 - 30 * DAY),
            Mode::Enqueue("op_1".into()),
            None,
            100,
            flag(),
        )
        .await
        .unwrap();
    assert!(rep.finished);
    let mid = env.session_by_native("mid").await.unwrap();
    assert_eq!(
        (
            mid.eligibility.as_str(),
            mid.index_state.as_str(),
            mid.operation_id.as_deref()
        ),
        ("manual", "pending", Some("op_1"))
    );
    assert!(env.session_by_native("ancient").await.is_none());

    // an ordinary later discovery does not widen anything
    env.clock.advance_ms(60_000);
    auto(&d).await;
    assert!(env.session_by_native("ancient").await.is_none());

    // --all takes everything
    let rep = d
        .run_explicit(
            "omp",
            Selection::All,
            Mode::Enqueue("op_2".into()),
            None,
            100,
            flag(),
        )
        .await
        .unwrap();
    assert!(rep.finished);
    assert_eq!(
        env.session_by_native("ancient").await.unwrap().eligibility,
        "manual"
    );
    assert_eq!(rep.already_current, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explicit_enumeration_pages_with_a_durable_cursor_and_never_loads_everything() {
    let env = Env::new().await;
    for i in 0..10 {
        env.omp(
            &format!("s{i:02}.jsonl"),
            &format!("n{i:02}"),
            &["hello"],
            T0 - 60 * DAY,
        );
    }
    let mut d = svc(&env);
    d.page_size = 3; // page of 3 files; budget of 4 sessions per call
    let (mut after, mut calls, mut total) = (None::<PathBuf>, 0, 0);
    loop {
        let rep = d
            .run_explicit(
                "omp",
                Selection::All,
                Mode::Enqueue("op_p".into()),
                after.clone(),
                4,
                flag(),
            )
            .await
            .unwrap();
        calls += 1;
        total += rep.queued;
        assert!(rep.queued <= 4, "budget respected: {}", rep.queued);
        match rep.next_after {
            Some(p) => {
                // the cursor strictly advances
                assert!(
                    after
                        .as_ref()
                        .is_none_or(|a| a.to_string_lossy().as_ref() < p.as_str()),
                    "cursor must advance: {after:?} -> {p}"
                );
                after = Some(PathBuf::from(p));
            }
            None => {
                assert!(rep.finished);
                break;
            }
        }
        assert!(calls < 20);
    }
    assert_eq!(total, 10, "every session queued exactly once across pages");
    assert_eq!(
        env.count(
            "SELECT count(*) FROM sessions WHERE operation_id = 'op_p' AND index_state = 'pending'"
        )
        .await,
        10
    );
    assert!(calls >= 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn known_indexed_sessions_are_change_checked_regardless_of_age() {
    let env = Env::new().await;
    let p = env.omp("aging.jsonl", "aging", &["first"], T0 - DAY);
    let d = svc(&env);
    auto(&d).await;
    let s = env.session_by_native("aging").await.unwrap();
    // pretend it was indexed long ago
    sqlx::query(
        "UPDATE sessions SET index_state='indexed', active_snapshot_id='snap_x' WHERE id = ?",
    )
    .bind(&s.id)
    .execute(&env.index.writer)
    .await
    .unwrap();
    env.clock.advance_ms(60 * DAY);
    auto(&d).await;
    assert_eq!(
        env.state_of("aging").await,
        "indexed",
        "unchanged known session is left alone"
    );
    // an append, 60 days later, is still noticed even though the file is far older than the retention window
    std::fs::write(&p, spool_body("aging", &["first", "second"])).unwrap();
    set_mtime(&p, T0 + 59 * DAY);
    auto(&d).await;
    assert_eq!(env.state_of("aging").await, "pending");
    assert!(
        env.session_by_native("aging")
            .await
            .unwrap()
            .active_snapshot_id
            .is_some(),
        "published data stays until replaced"
    );
}

fn spool_body(id: &str, texts: &[&str]) -> String {
    omp_body(id, texts)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_after_more_than_seven_days_resumes_from_the_prior_watermark() {
    let env = Env::new().await;
    env.omp("pre.jsonl", "pre", &["before"], T0 - DAY);
    let d = svc(&env);
    auto(&d).await;
    assert_eq!(source_row(&env).await.discovery_watermark, Some(T0));
    // daemon is down for 10 days; activity happened on day 1 and day 9; a copied ancient file appears too
    env.omp(
        "day1.jsonl",
        "day1",
        &["activity during downtime"],
        T0 + DAY,
    );
    env.omp("day9.jsonl", "day9", &["late activity"], T0 + 9 * DAY);
    env.omp("copied.jsonl", "copied", &["ancient copy"], T0 - 300 * DAY);
    env.clock.set_ms(T0 + 10 * DAY);
    // a brand-new service instance = process restart
    let d2 = svc(&env);
    let rep = auto(&d2).await;
    assert!(rep.complete);
    assert!(
        env.session_by_native("day1").await.is_some(),
        "now-minus-7d would have lost day 1; the watermark must not"
    );
    assert!(env.session_by_native("day9").await.is_some());
    assert!(env.session_by_native("copied").await.is_none());
    assert_eq!(
        source_row(&env).await.discovery_watermark,
        Some(T0 + 10 * DAY)
    );
    assert_eq!(
        source_row(&env).await.bootstrap_started_at,
        Some(T0),
        "no new bootstrap"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn incomplete_scan_never_advances_the_watermark_or_tombstones() {
    let env = Env::new().await;
    let a = env.omp("a/one.jsonl", "one", &["hello one"], T0 - DAY);
    env.omp("b/two.jsonl", "two", &["hello two"], T0 - DAY);
    let d = svc(&env);
    assert!(auto(&d).await.complete);
    let wm = source_row(&env).await.discovery_watermark;
    assert_eq!(wm, Some(T0));

    // permission failure on one directory => partial scan
    let sub = a.parent().unwrap().to_path_buf();
    std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o000)).unwrap();
    env.clock.advance_ms(120_000);
    let rep = auto(&d).await;
    std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(!rep.complete, "{rep:?}");
    assert!(rep.errors > 0);
    let src = source_row(&env).await;
    assert_eq!(
        src.discovery_watermark, wm,
        "incomplete scan must not advance the watermark"
    );
    assert_eq!(src.last_scan_ok, Some(false));
    assert!(src.last_scan_error.is_some());
    assert_eq!(
        env.count("SELECT count(*) FROM sessions WHERE source_status != 'present'")
            .await,
        0,
        "nothing tombstoned"
    );
    // repeat to prove the second pass does not confirm a deletion either
    std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o000)).unwrap();
    env.clock.advance_ms(120_000);
    auto(&d).await;
    std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(env.count("SELECT count(*) FROM sessions WHERE source_status != 'present' OR missing_confirmed_at IS NOT NULL").await, 0);
    // recovery: a complete scan advances again
    env.clock.advance_ms(120_000);
    let rep = auto(&d).await;
    assert!(rep.complete);
    assert_eq!(
        source_row(&env).await.discovery_watermark,
        Some(T0 + 360_000)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unavailable_root_is_an_incomplete_scan_not_mass_deletion() {
    let env = Env::new().await;
    env.omp("a.jsonl", "a", &["x"], T0 - DAY);
    env.omp("b.jsonl", "b", &["y"], T0 - DAY);
    let d = svc(&env);
    auto(&d).await;
    let moved = env.root.join("omp-away");
    std::fs::rename(&env.dir, &moved).unwrap();
    env.clock.advance_ms(60_000);
    let rep = auto(&d).await;
    assert!(!rep.complete);
    env.clock.advance_ms(60_000);
    auto(&d).await;
    std::fs::rename(&moved, &env.dir).unwrap();
    assert_eq!(env.count("SELECT count(*) FROM sessions WHERE source_status = 'present' AND tombstoned_at IS NULL").await, 2);
    assert_eq!(source_row(&env).await.discovery_watermark, Some(T0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn paged_scan_with_error_in_an_early_page_stays_incomplete() {
    let env = Env::new().await;
    env.omp("a/x.jsonl", "ax", &["x"], T0 - DAY);
    env.omp("b/y.jsonl", "by", &["y"], T0 - DAY);
    env.omp("c/z.jsonl", "cz", &["z"], T0 - DAY);
    let mut d = svc(&env);
    d.page_size = 1;
    let sub = env.dir.join("a");
    std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o000)).unwrap();
    let rep = auto(&d).await;
    std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(
        !rep.complete,
        "the last page was clean but an earlier page had errors: {rep:?}"
    );
    assert_eq!(source_row(&env).await.discovery_watermark, None);
    assert_eq!(rep.scanned, 2, "later pages were still processed");
    // fixed, full paged scan completes
    assert!(auto(&d).await.complete);
    assert_eq!(env.count("SELECT count(*) FROM sessions").await, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn newly_enabled_source_gets_its_own_bootstrap() {
    let env = Env::with(|c| {
        c.sources[0].enabled = false;
    })
    .await;
    env.omp("a.jsonl", "a", &["hello"], T0 - 2 * DAY);
    let d = svc(&env);
    let rep = auto(&d).await;
    assert!(rep.error.is_some(), "disabled source is not scanned");
    assert_eq!(env.count("SELECT count(*) FROM sessions").await, 0);

    env.clock.set_ms(T0 + 30 * DAY);
    env.omp("b.jsonl", "b", &["hello"], T0 + 29 * DAY);
    env.omp("c.jsonl", "c", &["hello"], T0 + 10 * DAY); // older than 7 days at enable time
    let mut cfg = (*env.cfg).clone();
    cfg.sources[0].enabled = true;
    env.sources.reload(&cfg).unwrap();
    catalog::sync_sources(&env.index, &env.sources.entries())
        .await
        .unwrap();
    let rep = auto(&d).await;
    assert!(rep.complete);
    let src = source_row(&env).await;
    assert_eq!(src.bootstrap_started_at, Some(T0 + 30 * DAY));
    assert_eq!(src.bootstrap_cutoff, Some(T0 + 23 * DAY));
    assert!(env.session_by_native("b").await.is_some());
    assert!(env.session_by_native("c").await.is_none());
    assert!(env.session_by_native("a").await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rename_updates_the_path_instead_of_recreating_the_session() {
    let env = Env::new().await;
    let p = env.omp("before.jsonl", "ren", &["hello"], T0 - DAY);
    let d = svc(&env);
    auto(&d).await;
    let before = env.session_by_native("ren").await.unwrap();
    sqlx::query(
        "UPDATE sessions SET index_state='indexed', active_snapshot_id='snap_r' WHERE id = ?",
    )
    .bind(&before.id)
    .execute(&env.index.writer)
    .await
    .unwrap();
    let q = env.path("renamed/after.jsonl");
    std::fs::create_dir_all(q.parent().unwrap()).unwrap();
    std::fs::rename(&p, &q).unwrap();
    env.clock.advance_ms(60_000);
    let rep = auto(&d).await;
    assert_eq!(rep.moved, 1, "{rep:?}");
    assert_eq!(env.count("SELECT count(*) FROM sessions").await, 1);
    let after = env.session_by_native("ren").await.unwrap();
    assert_eq!(after.id, before.id, "same internal session id");
    assert_eq!(after.path.as_deref(), Some(q.to_str().unwrap()));
    assert_eq!(
        after.index_state, "indexed",
        "an unchanged moved file is not re-indexed"
    );
    assert_eq!(after.source_status, "present");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn confirmed_deletion_tombstones_then_removes_results_on_the_next_completed_scan() {
    let env = Env::new().await;
    let p = env.omp("gone.jsonl", "gone", &["hello gone"], T0 - DAY);
    env.omp("stays.jsonl", "stays", &["hello stays"], T0 - DAY);
    let d = svc(&env);
    auto(&d).await;
    let id = env.session_by_native("gone").await.unwrap().id;
    // give it published derived data
    sqlx::query("INSERT INTO snapshots(id, session_id, kind, state, source_revision, fingerprint, generation, prefix_end, created_at) VALUES ('snap_g', ?, 'indexed','published','1:1:1:1:1','fp',1,1,1)").bind(&id).execute(&env.index.writer).await.unwrap();
    sqlx::query("INSERT INTO chunks(logical_id, snapshot_id, session_id, run_key, ordinal, body, input_hash, rendered_tokens) VALUES ('c1','snap_g',?,'r',0,'hello gone',zeroblob(32),3)").bind(&id).execute(&env.index.writer).await.unwrap();
    sqlx::query(
        "UPDATE sessions SET index_state='indexed', active_snapshot_id='snap_g' WHERE id = ?",
    )
    .bind(&id)
    .execute(&env.index.writer)
    .await
    .unwrap();

    std::fs::remove_file(&p).unwrap();
    env.clock.advance_ms(60_000);
    let rep = auto(&d).await;
    assert_eq!(rep.newly_missing, 1);
    let s = catalog::session(&env.index, &id).await.unwrap().unwrap();
    assert_eq!(s.source_status, "missing");
    assert!(
        s.active_snapshot_id.is_some(),
        "results stay until the next completed reconciliation"
    );
    assert_eq!(env.count("SELECT count(*) FROM chunks").await, 1);
    assert_eq!(env.state_of("stays").await, "pending");

    // an incomplete scan in between confirms nothing
    let sub = env.dir.join("blocked");
    std::fs::create_dir_all(&sub).unwrap();
    std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o000)).unwrap();
    env.clock.advance_ms(60_000);
    let rep = auto(&d).await;
    std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(!rep.complete);
    assert_eq!(env.count("SELECT count(*) FROM chunks").await, 1);

    env.clock.advance_ms(60_000);
    let rep = auto(&d).await;
    assert_eq!(rep.purged, 1);
    let s = catalog::session(&env.index, &id).await.unwrap().unwrap();
    assert!(s.active_snapshot_id.is_none());
    assert_eq!(
        env.count("SELECT count(*) FROM chunks").await,
        0,
        "removed from search"
    );
    assert_eq!(env.count("SELECT count(*) FROM sessions WHERE tombstoned_at IS NOT NULL AND missing_confirmed_at IS NOT NULL").await, 1, "content-free tombstone row kept");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reappearing_file_revives_a_tombstoned_session() {
    let env = Env::new().await;
    let p = env.omp("flaky.jsonl", "flaky", &["hello"], T0 - DAY);
    let d = svc(&env);
    auto(&d).await;
    let bytes = std::fs::read(&p).unwrap();
    std::fs::remove_file(&p).unwrap();
    env.clock.advance_ms(60_000);
    auto(&d).await;
    assert_eq!(
        env.session_by_native("flaky").await.unwrap().source_status,
        "missing"
    );
    std::fs::write(&p, bytes).unwrap();
    set_mtime(&p, T0 - DAY);
    env.clock.advance_ms(60_000);
    auto(&d).await;
    let s = env.session_by_native("flaky").await.unwrap();
    assert_eq!(s.source_status, "present");
    assert_eq!(env.count("SELECT count(*) FROM sessions").await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copied_files_stay_separate_sessions_and_old_copies_are_not_backfilled() {
    let env = Env::new().await;
    let orig = env.omp("orig.jsonl", "dup", &["same text"], T0 - DAY);
    let d = svc(&env);
    auto(&d).await;
    let first = env.session_by_native("dup").await.unwrap();
    // a recent copy while the original still exists: a separate session, original untouched
    std::fs::copy(&orig, env.path("copy.jsonl")).unwrap();
    set_mtime(&env.path("copy.jsonl"), T0 + 30_000); // a real copy is fresh (cp without -p), after the watermark
    // an ancient copy is not eligible
    std::fs::copy(&orig, env.path("ancient-copy.jsonl")).unwrap();
    set_mtime(&env.path("ancient-copy.jsonl"), T0 - 100 * DAY);
    env.clock.advance_ms(60_000);
    auto(&d).await;
    assert_eq!(
        env.count("SELECT count(*) FROM sessions WHERE native_id = 'dup'")
            .await,
        2,
        "original + one copy"
    );
    let ids: Vec<String> =
        sqlx::query_scalar("SELECT id FROM sessions WHERE native_id = 'dup' ORDER BY id")
            .fetch_all(&env.index.reader)
            .await
            .unwrap();
    assert_ne!(ids[0], ids[1]);
    let again = catalog::session(&env.index, &first.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        again.path.as_deref(),
        Some(orig.to_str().unwrap()),
        "the copy did not steal the original's path"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exclusion_persists_across_rediscovery_restart_and_row_recreation() {
    let env = Env::new().await;
    let p = env.omp("x.jsonl", "excl", &["hello"], T0 - DAY);
    let d = svc(&env);
    auto(&d).await;
    let id = env.session_by_native("excl").await.unwrap().id;
    assert!(
        catalog::exclude_session(&env.index, &id, "test", T0)
            .await
            .unwrap()
    );
    assert_eq!(
        env.count("SELECT count(*) FROM exclusions WHERE kind='session'")
            .await,
        1
    );
    assert!(env.session_by_native("excl").await.unwrap().excluded);

    // the file changes and is rediscovered: still excluded, never pending
    std::fs::write(&p, omp_body("excl", &["hello", "more"])).unwrap();
    set_mtime(&p, T0 - DAY / 2);
    env.clock.advance_ms(60_000);
    let rep = auto(&d).await;
    let s = env.session_by_native("excl").await.unwrap();
    assert!(s.excluded);
    assert_eq!(
        rep.skipped_excluded, 1,
        "the changed excluded file is skipped, not queued"
    );
    assert!(s.task_id.is_none());

    // restart: fresh service, fresh registry
    let d2 = svc(&env);
    env.clock.advance_ms(60_000);
    auto(&d2).await;
    assert!(env.session_by_native("excl").await.unwrap().excluded);

    // the sessions row is lost entirely (e.g. rebuilt catalog): the stable id + exclusions table win
    sqlx::query("DELETE FROM sessions WHERE id = ?")
        .bind(&id)
        .execute(&env.index.writer)
        .await
        .unwrap();
    set_mtime(&p, T0 + 100_000);
    env.clock.advance_ms(60_000);
    auto(&d2).await;
    let s = env.session_by_native("excl").await.unwrap();
    assert_eq!(s.id, id, "session ids are stable");
    assert!(s.excluded, "exclusion survives recreation of the row");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explicit_requests_do_not_override_exclusions() {
    let env = Env::new().await;
    env.omp("x.jsonl", "excl2", &["hello"], T0 - 50 * DAY);
    let d = svc(&env);
    d.run_explicit(
        "omp",
        Selection::All,
        Mode::Enqueue("op".into()),
        None,
        10,
        flag(),
    )
    .await
    .unwrap();
    let id = env.session_by_native("excl2").await.unwrap().id;
    catalog::exclude_session(&env.index, &id, "test", T0)
        .await
        .unwrap();
    sqlx::query("UPDATE sessions SET index_state='failed' WHERE id=?")
        .bind(&id)
        .execute(&env.index.writer)
        .await
        .unwrap();
    let rep = d
        .run_explicit(
            "omp",
            Selection::All,
            Mode::Enqueue("op2".into()),
            None,
            10,
            flag(),
        )
        .await
        .unwrap();
    assert_eq!(rep.skipped_excluded, 1);
    assert_eq!(env.state_of("excl2").await, "failed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subagent_sessions_are_excluded_unless_the_source_includes_them() {
    let build = |include: bool| async move {
        let tmp_env = Env::with(move |c| {
            let dir = c.sources[0].roots[0].clone();
            c.sources = vec![SourceConfig {
                id: "omp".into(),
                kind: HarnessKind::Claude,
                enabled: true,
                roots: vec![dir],
                include_subagents: include,
            }];
        })
        .await;
        write_claude(
            &tmp_env.dir,
            "main.jsonl",
            "main-1",
            None,
            "main conversation",
            T0 - DAY,
        );
        write_claude(
            &tmp_env.dir,
            "sub.jsonl",
            "sub-1",
            Some("main-1"),
            "delegated work",
            T0 - DAY,
        );
        tmp_env
    };
    let env = build(false).await;
    let d = svc(&env);
    let rep = auto(&d).await;
    assert!(rep.complete);
    let sub = env
        .session_by_native("sub-1")
        .await
        .expect("kind is preserved in the catalog");
    assert_eq!(sub.session_kind, "subagent");
    assert_eq!(
        env.session_by_native("main-1").await.unwrap().session_kind,
        "interactive"
    );
    assert_eq!(rep.skipped_subagent, 1);

    let env = build(true).await;
    let d = svc(&env);
    let rep = auto(&d).await;
    assert_eq!(rep.skipped_subagent, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn identity_is_separated_across_sources() {
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let (d1, d2) = (root.join("one"), root.join("two"));
    std::fs::create_dir_all(&d1).unwrap();
    std::fs::create_dir_all(&d2).unwrap();
    write_omp(&d1, "s.jsonl", "shared-native-id", &["hello"], T0 - DAY);
    write_omp(&d2, "s.jsonl", "shared-native-id", &["hello"], T0 - DAY);
    let (d1c, d2c) = (
        d1.to_string_lossy().into_owned(),
        d2.to_string_lossy().into_owned(),
    );
    let env = Env::with(move |c| {
        c.sources = vec![
            SourceConfig {
                id: "omp".into(),
                kind: HarnessKind::Omp,
                enabled: true,
                roots: vec![d1c],
                include_subagents: false,
            },
            SourceConfig {
                id: "omp2".into(),
                kind: HarnessKind::Omp,
                enabled: true,
                roots: vec![d2c],
                include_subagents: false,
            },
        ];
    })
    .await;
    let d = svc(&env);
    d.run_auto("omp", flag()).await.unwrap();
    d.run_auto("omp2", flag()).await.unwrap();
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT id FROM sessions WHERE native_id = 'shared-native-id' ORDER BY source_id",
    )
    .fetch_all(&env.index.reader)
    .await
    .unwrap();
    assert_eq!(
        ids.len(),
        2,
        "same native id in different sources is two sessions"
    );
    assert_ne!(ids[0], ids[1]);
    drop(tmp);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recently_modified_files_are_debounced_and_hold_the_watermark_back() {
    let env = Env::new().await;
    env.omp("hot.jsonl", "hot", &["still writing"], T0 - 2_000); // 2 s ago, debounce is 5 s
    env.omp("calm.jsonl", "calm", &["done"], T0 - DAY);
    let d = svc(&env);
    let rep = auto(&d).await;
    assert_eq!(rep.debounced, 1);
    assert!(env.session_by_native("hot").await.is_none());
    assert!(env.session_by_native("calm").await.is_some());
    let wm = source_row(&env).await.discovery_watermark.unwrap();
    assert!(
        wm <= T0 - 2_000,
        "watermark {wm} must not pass the debounced file's mtime"
    );
    env.clock.advance_ms(60_000);
    let rep = auto(&d).await;
    assert_eq!(rep.debounced, 0);
    assert!(
        env.session_by_native("hot").await.is_some(),
        "picked up once it settled"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unchanged_rescan_changes_nothing() {
    let env = Env::new().await;
    env.omp("a.jsonl", "a", &["hello"], T0 - DAY);
    let d = svc(&env);
    auto(&d).await;
    let id = env.session_by_native("a").await.unwrap().id;
    sqlx::query("UPDATE sessions SET index_state='indexed', active_snapshot_id='s', index_attempts=0 WHERE id=?").bind(&id).execute(&env.index.writer).await.unwrap();
    for _ in 0..3 {
        env.clock.advance_ms(60_000);
        let rep = auto(&d).await;
        assert_eq!((rep.new_sessions, rep.changed, rep.moved), (0, 0, 0));
    }
    assert_eq!(env.state_of("a").await, "indexed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_discovery_of_one_source_is_coalesced() {
    let env = Env::new().await;
    for i in 0..30 {
        env.omp(
            &format!("f{i}.jsonl"),
            &format!("n{i}"),
            &["hello"],
            T0 - DAY,
        );
    }
    let d = Arc::new(svc(&env));
    let (a, b) = (d.clone(), d.clone());
    let (x, y) = tokio::join!(
        tokio::spawn(async move { a.run_auto("omp", flag()).await.unwrap() }),
        tokio::spawn(async move { b.run_auto("omp", flag()).await.unwrap() })
    );
    let (x, y) = (x.unwrap(), y.unwrap());
    assert!(
        x.coalesced != y.coalesced || (!x.coalesced && !y.coalesced),
        "at most one runs at a time: {x:?} {y:?}"
    );
    assert_eq!(env.count("SELECT count(*) FROM sessions").await, 30);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_corpora_are_scanned_in_pages() {
    let env = Env::new().await;
    for i in 0..1200 {
        env.omp(
            &format!("d{}/f{i:04}.jsonl", i % 7),
            &format!("n{i:04}"),
            &["hello"],
            T0 - DAY,
        );
    }
    let d = svc(&env); // default page = 500 files => three pages
    let rep = auto(&d).await;
    assert!(rep.complete, "{rep:?}");
    assert_eq!(rep.scanned, 1200);
    assert_eq!(env.count("SELECT count(*) FROM sessions").await, 1200);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_discovery_is_incomplete() {
    let env = Env::new().await;
    env.omp("a.jsonl", "a", &["hello"], T0 - DAY);
    let d = svc(&env);
    let c = Arc::new(AtomicBool::new(true));
    let rep = d.run_auto("omp", c).await.unwrap();
    assert!(!rep.complete);
    assert_eq!(source_row(&env).await.discovery_watermark, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn discovery_assigns_a_path_project_to_a_non_git_cwd() {
    let env = Env::new().await;
    env.omp("a.jsonl", "a", &["hello"], T0 - DAY);
    env.omp("b.jsonl", "b", &["hello"], T0 - DAY);
    auto(&svc(&env)).await;

    let rows: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT p.kind, p.key, p.name FROM sessions s JOIN projects p ON p.id = s.project_id",
    )
    .fetch_all(&env.index.reader)
    .await
    .unwrap();
    assert_eq!(rows.len(), 2);
    assert!(
        rows.iter()
            .all(|r| *r == ("path".into(), "/tmp/project".into(), "project".into()))
    );
    assert_eq!(env.count("SELECT count(*) FROM projects").await, 1);
    assert_eq!(
        env.count(
            "SELECT count(*) FROM project_paths WHERE path = '/tmp/project' AND dead_at IS NULL"
        )
        .await,
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_path_held_by_a_git_project_is_not_repointed() {
    use spool::projects::{ProjectKey, ProjectKind};
    let env = Env::new().await;
    env.omp("a.jsonl", "a", &["hello"], T0 - DAY);
    auto(&svc(&env)).await;
    let sid = env.session_by_native("a").await.unwrap().id;
    let key = |kind, key: &str| ProjectKey {
        kind,
        key: key.into(),
        name: "n".into(),
        remote: None,
    };
    let git = key(ProjectKind::GitDir, "/g/.git");
    let other = key(ProjectKind::GitRemote, "github.com/o/r");

    let mut conn = env.index.writer.acquire().await.unwrap();
    catalog::assign_project(&mut conn, &sid, "/tmp/project", &git, 1)
        .await
        .unwrap();
    catalog::assign_project(&mut conn, &sid, "/tmp/project", &other, 2)
        .await
        .unwrap();
    drop(conn);

    let held: String =
        sqlx::query_scalar("SELECT project_id FROM project_paths WHERE path = '/tmp/project'")
            .fetch_one(&env.index.reader)
            .await
            .unwrap();
    assert_eq!(held, git.id());
}

mod correlate {
    use super::*;
    use spool::jobs::handlers::correlate_projects;

    fn init_repo(dir: &std::path::Path) {
        let git = dir.join(".git");
        std::fs::create_dir_all(git.join("objects")).unwrap();
        std::fs::create_dir_all(git.join("refs")).unwrap();
        std::fs::write(git.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        std::fs::write(git.join("config"), "").unwrap();
    }

    async fn seed(env: &Env, natives: &[&str]) {
        for n in natives {
            env.omp(&format!("{n}.jsonl"), n, &["hello"], T0 - DAY);
        }
        auto(&svc(env)).await;
    }

    async fn set_cwd(env: &Env, native: &str, cwd: &str, project: Option<&str>) {
        sqlx::query("UPDATE sessions SET cwd = ?1, project_id = ?2 WHERE native_id = ?3")
            .bind(cwd)
            .bind(project)
            .bind(native)
            .execute(&env.index.writer)
            .await
            .unwrap();
    }

    async fn run(env: &Env, now: i64, limit: usize) -> serde_json::Value {
        correlate_projects(&env.index, &svc(env), now, limit, &AtomicBool::new(false))
            .await
            .unwrap()
    }

    async fn project_of(env: &Env, native: &str) -> Option<String> {
        sqlx::query_scalar("SELECT project_id FROM sessions WHERE native_id = ?")
            .bind(native)
            .fetch_one(&env.index.reader)
            .await
            .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn sessions_without_a_project_get_one_and_a_second_run_changes_nothing() {
        let env = Env::new().await;
        seed(&env, &["a", "b"]).await;
        let dir = env.tmp.path().join("plain");
        std::fs::create_dir_all(&dir).unwrap();
        let cwd = dir.to_str().unwrap();
        sqlx::query("UPDATE sessions SET project_id = NULL, cwd = ?")
            .bind(cwd)
            .execute(&env.index.writer)
            .await
            .unwrap();
        sqlx::query("DELETE FROM project_paths")
            .execute(&env.index.writer)
            .await
            .unwrap();

        let r = run(&env, 10, 500).await;
        assert_eq!(r["sessions_assigned"], 2);
        assert_eq!(
            env.count("SELECT count(*) FROM sessions WHERE project_id IS NULL")
                .await,
            0
        );
        let r = run(&env, 20, 500).await;
        assert_eq!(r["sessions_assigned"], 0);
        assert_eq!(r["sessions_merged"], 0);
        assert_eq!(r["paths_dead"], 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_path_project_merges_only_after_ingestion_attaches_a_git_project_to_its_cwd() {
        let env = Env::new().await;
        seed(&env, &["a", "b"]).await;
        let dir = env.tmp.path().join("repo");
        std::fs::create_dir_all(&dir).unwrap();
        let cwd = dir.to_str().unwrap();
        set_cwd(&env, "a", cwd, None).await;
        set_cwd(&env, "b", cwd, None).await;
        sqlx::query("DELETE FROM project_paths")
            .execute(&env.index.writer)
            .await
            .unwrap();
        run(&env, 10, 500).await;
        let old = project_of(&env, "a").await.unwrap();
        assert_eq!(project_of(&env, "b").await.as_ref(), Some(&old));

        init_repo(&dir);
        let r = run(&env, 20, 500).await;
        assert_eq!(r["sessions_merged"], 0, "the job does not re-resolve paths");
        assert_eq!(project_of(&env, "a").await.as_ref(), Some(&old));

        let key = spool::projects::resolve(cwd, None);
        let sid = env.session_by_native("b").await.unwrap().id;
        sqlx::query("UPDATE sessions SET project_id = NULL WHERE native_id = 'b'")
            .execute(&env.index.writer)
            .await
            .unwrap();
        let mut conn = env.index.writer.acquire().await.unwrap();
        catalog::assign_project(&mut conn, &sid, cwd, &key, 25)
            .await
            .unwrap();
        drop(conn);
        assert_eq!(project_of(&env, "b").await, Some(key.id()));
        assert_eq!(project_of(&env, "a").await.as_ref(), Some(&old));

        let r = run(&env, 30, 500).await;
        assert_eq!(r["sessions_merged"], 1);
        assert_eq!(r["path_projects_deleted"], 1);
        assert_eq!(project_of(&env, "a").await, Some(key.id()));
        assert_eq!(
            env.count(&format!("SELECT count(*) FROM projects WHERE id = '{old}'"))
                .await,
            0
        );

        let r = run(&env, 40, 500).await;
        assert_eq!(r["sessions_merged"], 0);
        assert_eq!(r["path_projects_deleted"], 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_removed_path_is_marked_dead_once_and_keeps_its_rows() {
        let env = Env::new().await;
        seed(&env, &["a"]).await;
        let dir = env.tmp.path().join("gone");
        std::fs::create_dir_all(&dir).unwrap();
        let cwd = dir.to_str().unwrap();
        set_cwd(&env, "a", cwd, None).await;
        run(&env, 10, 500).await;
        let project = project_of(&env, "a").await;
        std::fs::remove_dir_all(&dir).unwrap();

        let r = run(&env, 20, 500).await;
        assert_eq!(r["paths_dead"], 1);
        let dead: Option<i64> =
            sqlx::query_scalar("SELECT dead_at FROM project_paths WHERE path = ?")
                .bind(cwd)
                .fetch_one(&env.index.reader)
                .await
                .unwrap();
        assert_eq!(dead, Some(20));
        assert_eq!(project_of(&env, "a").await, project);

        let r = run(&env, 30, 500).await;
        assert_eq!(r["paths_dead"], 0);
        let dead: Option<i64> =
            sqlx::query_scalar("SELECT dead_at FROM project_paths WHERE path = ?")
                .bind(cwd)
                .fetch_one(&env.index.reader)
                .await
                .unwrap();
        assert_eq!(dead, Some(20));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn git_backed_sessions_are_never_reassigned() {
        let env = Env::new().await;
        seed(&env, &["a"]).await;
        let dir = env.tmp.path().join("repo");
        std::fs::create_dir_all(&dir).unwrap();
        init_repo(&dir);
        let cwd = dir.to_str().unwrap();
        let held = spool::projects::ProjectKey {
            kind: spool::projects::ProjectKind::GitRemote,
            key: "github.com/o/r".into(),
            name: "r".into(),
            remote: Some("github.com/o/r".into()),
        };
        let sid = env.session_by_native("a").await.unwrap().id;
        sqlx::query("UPDATE sessions SET cwd = ?, project_id = NULL")
            .bind(cwd)
            .execute(&env.index.writer)
            .await
            .unwrap();
        let mut conn = env.index.writer.acquire().await.unwrap();
        catalog::assign_project(&mut conn, &sid, cwd, &held, 1)
            .await
            .unwrap();
        drop(conn);

        let r = run(&env, 10, 500).await;
        assert_eq!(r["sessions_merged"], 0);
        assert_eq!(project_of(&env, "a").await, Some(held.id()));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn one_run_handles_at_most_the_limit_of_paths() {
        let env = Env::new().await;
        seed(&env, &["a", "b", "c"]).await;
        for n in ["a", "b", "c"] {
            let dir = env.tmp.path().join(n);
            std::fs::create_dir_all(&dir).unwrap();
            set_cwd(&env, n, dir.to_str().unwrap(), None).await;
        }
        let r = run(&env, 10, 2).await;
        assert_eq!(r["sessions_assigned"], 2);
        assert_eq!(
            env.count("SELECT count(*) FROM sessions WHERE project_id IS NULL")
                .await,
            1
        );
        run(&env, 20, 2).await;
        assert_eq!(
            env.count("SELECT count(*) FROM sessions WHERE project_id IS NULL")
                .await,
            0
        );
    }

    async fn claude_env() -> (Env, tempfile::TempDir) {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let env = Env::with(move |c| {
            c.sources.push(SourceConfig {
                id: "cl".into(),
                kind: HarnessKind::Claude,
                enabled: true,
                roots: vec![root.to_string_lossy().into_owned()],
                include_subagents: false,
            })
        })
        .await;
        (env, tmp)
    }

    fn write_claude(dir: &tempfile::TempDir, cwd: &str) -> std::path::PathBuf {
        let path = dir.path().join("proj").join("c1.jsonl");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(
            &path,
            format!(
                "{{\"type\":\"last-prompt\",\"sessionId\":\"c1\"}}\n\
{{\"type\":\"mode\",\"sessionId\":\"c1\"}}\n\
{{\"type\":\"user\",\"uuid\":\"u1\",\"sessionId\":\"c1\",\"cwd\":\"{cwd}\",\"message\":{{\"role\":\"user\",\"content\":\"hello\"}}}}\n"
            ),
        )
        .unwrap();
        set_mtime(&path, T0 - DAY);
        path
    }

    async fn claude_cwd(env: &Env) -> Option<String> {
        sqlx::query_scalar("SELECT cwd FROM sessions WHERE native_id = 'c1'")
            .fetch_one(&env.index.reader)
            .await
            .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn discovery_probe_takes_a_claude_cwd_from_a_later_line() {
        let (env, cl) = claude_env().await;
        let dir = cl.path().join("work");
        std::fs::create_dir_all(&dir).unwrap();
        write_claude(&cl, dir.to_str().unwrap());
        svc(&env).run_auto("cl", flag()).await.unwrap();
        assert_eq!(claude_cwd(&env).await.as_deref(), dir.to_str());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_indexed_claude_session_without_a_cwd_is_backfilled_and_linked_to_a_project() {
        let (env, cl) = claude_env().await;
        let dir = cl.path().join("work");
        std::fs::create_dir_all(&dir).unwrap();
        write_claude(&cl, dir.to_str().unwrap());
        svc(&env).run_auto("cl", flag()).await.unwrap();
        sqlx::query("UPDATE sessions SET cwd = NULL, project_id = NULL, index_state = 'indexed'")
            .execute(&env.index.writer)
            .await
            .unwrap();
        sqlx::query("DELETE FROM project_paths")
            .execute(&env.index.writer)
            .await
            .unwrap();

        let r = run(&env, 10, 500).await;
        assert_eq!(r["cwds_backfilled"], 1);
        assert_eq!(claude_cwd(&env).await.as_deref(), dir.to_str());
        assert_eq!(r["sessions_assigned"], 1);
        assert_eq!(
            env.count("SELECT count(*) FROM sessions WHERE project_id IS NULL")
                .await,
            0
        );
        let r = run(&env, 20, 500).await;
        assert_eq!(r["cwds_backfilled"], 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_claude_session_whose_file_is_missing_is_skipped() {
        let (env, cl) = claude_env().await;
        let path = write_claude(&cl, "/gone/worktree");
        svc(&env).run_auto("cl", flag()).await.unwrap();
        sqlx::query("UPDATE sessions SET cwd = NULL, project_id = NULL, index_state = 'indexed'")
            .execute(&env.index.writer)
            .await
            .unwrap();
        std::fs::remove_file(path).unwrap();

        let r = run(&env, 10, 500).await;
        assert_eq!(r["cwds_backfilled"], 0);
        assert_eq!(claude_cwd(&env).await, None);
    }

    async fn codex_env() -> (Env, tempfile::TempDir) {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let env = Env::with(move |c| {
            c.sources.push(SourceConfig {
                id: "cx".into(),
                kind: HarnessKind::Codex,
                enabled: true,
                roots: vec![root.to_string_lossy().into_owned()],
                include_subagents: false,
            })
        })
        .await;
        (env, tmp)
    }

    fn write_codex(dir: &tempfile::TempDir, repo: Option<&str>) -> std::path::PathBuf {
        let dir = dir.path();
        let git = repo
            .map(|r| format!(",\"git\":{{\"repository_url\":\"{r}\"}}"))
            .unwrap_or_default();
        let path = dir.join("rollout-x.jsonl");
        std::fs::write(
            &path,
            format!(
                "{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"cx1\",\"cwd\":\"/gone/worktree\"{git}}}}}\n\
{{\"type\":\"response_item\",\"payload\":{{\"type\":\"message\",\"id\":\"u\",\"role\":\"user\",\"content\":[{{\"type\":\"input_text\",\"text\":\"hello\"}}]}}}}\n"
            ),
        )
        .unwrap();
        set_mtime(&path, T0 - DAY);
        path
    }

    async fn discover_codex(env: &Env) {
        svc(env).run_auto("cx", flag()).await.unwrap();
    }

    async fn codex_project(env: &Env) -> (String, String) {
        sqlx::query_as(
            "SELECT p.kind, p.key FROM sessions s JOIN projects p ON p.id = s.project_id WHERE s.native_id = 'cx1'",
        )
        .fetch_one(&env.index.reader)
        .await
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stored_remote_places_a_session_with_a_dead_cwd_in_its_repository_project() {
        let (env, cx) = codex_env().await;
        write_codex(&cx, Some("git@github.com:Acme/widgets.git"));
        discover_codex(&env).await;
        let remote: Option<String> =
            sqlx::query_scalar("SELECT remote FROM sessions WHERE native_id = 'cx1'")
                .fetch_one(&env.index.reader)
                .await
                .unwrap();
        assert_eq!(remote.as_deref(), Some("github.com/Acme/widgets"));

        sqlx::query("UPDATE sessions SET project_id = NULL")
            .execute(&env.index.writer)
            .await
            .unwrap();
        run(&env, 10, 500).await;
        assert_eq!(
            codex_project(&env).await,
            ("git_remote".into(), "github.com/Acme/widgets".into())
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_codex_session_without_a_stored_remote_gets_it_from_its_source_header() {
        let (env, cx) = codex_env().await;
        write_codex(&cx, Some("https://github.com/Acme/widgets"));
        discover_codex(&env).await;
        sqlx::query("UPDATE sessions SET project_id = NULL, remote = NULL")
            .execute(&env.index.writer)
            .await
            .unwrap();

        let r = run(&env, 10, 500).await;
        assert_eq!(r["remotes_backfilled"], 1);
        assert_eq!(
            codex_project(&env).await,
            ("git_remote".into(), "github.com/Acme/widgets".into())
        );

        std::fs::remove_file(cx.path().join("rollout-x.jsonl")).unwrap();
        sqlx::query("UPDATE sessions SET project_id = NULL, remote = NULL")
            .execute(&env.index.writer)
            .await
            .unwrap();
        sqlx::query("DELETE FROM project_paths")
            .execute(&env.index.writer)
            .await
            .unwrap();
        let r = run(&env, 20, 500).await;
        assert_eq!(r["remotes_backfilled"], 0);
        assert_eq!(codex_project(&env).await.0, "path");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_later_parse_without_a_remote_keeps_the_stored_one() {
        use spool::ingest::engine::IndexRequest;
        let (env, cx) = codex_env().await;
        write_codex(&cx, Some("https://github.com/Acme/widgets"));
        discover_codex(&env).await;
        let sid = env.session_by_native("cx1").await.unwrap().id;

        write_codex(&cx, None);
        env.engine
            .index_session(
                IndexRequest {
                    session_id: sid,
                    observed_source_revision: None,
                    fingerprint: None,
                },
                flag(),
            )
            .await
            .unwrap();
        let (state, remote): (String, Option<String>) =
            sqlx::query_as("SELECT index_state, remote FROM sessions WHERE native_id = 'cx1'")
                .fetch_one(&env.index.reader)
                .await
                .unwrap();
        assert_eq!(state, "indexed");
        assert_eq!(remote.as_deref(), Some("github.com/Acme/widgets"));
    }
}

mod antigravity_discovery {
    use super::*;
    use spool::discovery::PROBE_BYTES;
    use spool::domain::SessionKind;
    use spool::ingest::engine::IndexRequest;
    use sqlx::{Connection, Executor, SqliteConnection, sqlite::SqliteConnectOptions};

    fn write_antigravity_transcript(
        root: &std::path::Path,
        conv_id: &str,
        body: &str,
    ) -> std::path::PathBuf {
        let logs = root
            .join("brain")
            .join(conv_id)
            .join(".system_generated")
            .join("logs");
        std::fs::create_dir_all(&logs).unwrap();
        let path = logs.join("transcript_full.jsonl");
        std::fs::write(&path, body).unwrap();
        set_mtime(&path, T0 - DAY);
        path
    }

    async fn write_summary_db(
        root: &std::path::Path,
        conv_id: &str,
        title: &str,
        workspace: &std::path::Path,
        parent_id: &str,
        nesting_depth: i64,
    ) {
        let mut conn = SqliteConnection::connect_with(
            &SqliteConnectOptions::new()
                .filename(root.join("conversation_summaries.db"))
                .create_if_missing(true),
        )
        .await
        .unwrap();
        conn.execute(
            "CREATE TABLE conversation_summaries (
                conversation_id TEXT PRIMARY KEY,
                title TEXT NOT NULL DEFAULT '',
                workspace_uris TEXT NOT NULL,
                parent_conversation_id TEXT NOT NULL DEFAULT '',
                nesting_depth INTEGER NOT NULL DEFAULT 0
            );",
        )
        .await
        .unwrap();
        let uris = serde_json::to_string(&vec![format!("file://{}", workspace.display())]).unwrap();
        sqlx::query("INSERT INTO conversation_summaries VALUES (?, ?, ?, ?, ?)")
            .bind(conv_id)
            .bind(title)
            .bind(uris)
            .bind(parent_id)
            .bind(nesting_depth)
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn antigravity_probes_and_indexes_oversized_step_zero_records() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let ok_id = "a1b2c3d4-0000-4000-8000-000000000010";
        let bad_id = "a1b2c3d4-0000-4000-8000-000000000011";
        let big = "x".repeat(PROBE_BYTES as usize + 8192);
        let ok_body = format!(
            "{{\"step_index\":0,\"source\":\"USER_EXPLICIT\",\"type\":\"USER_INPUT\",\"status\":\"DONE\",\"created_at\":\"2026-09-21T12:00:00Z\",\"content\":\"<USER_REQUEST>\\n{big}\\n</USER_REQUEST>\"}}\n\
{{\"step_index\":1,\"source\":\"MODEL\",\"type\":\"PLANNER_RESPONSE\",\"status\":\"DONE\",\"created_at\":\"2026-09-21T12:00:01Z\",\"content\":\"reply\"}}\n"
        );
        let bad_body = format!(
            "{{\"step_index\":1,\"source\":\"USER_EXPLICIT\",\"type\":\"USER_INPUT\",\"status\":\"DONE\",\"content\":\"{big}\"}}\n"
        );
        write_antigravity_transcript(&root, ok_id, &ok_body);
        write_antigravity_transcript(&root, bad_id, &bad_body);

        let root_str = root.to_string_lossy().into_owned();
        let env = Env::with(move |c| {
            c.sources.push(SourceConfig {
                id: "ag".into(),
                kind: HarnessKind::Antigravity,
                enabled: true,
                roots: vec![root_str],
                include_subagents: true,
            })
        })
        .await;

        let rep = svc(&env).run_auto("ag", flag()).await.unwrap();
        assert!(rep.complete, "{rep:?}");
        assert_eq!(rep.probe_failed, 1, "{rep:?}");

        let ok_row = env.session_by_native(ok_id).await.unwrap();
        assert_eq!(ok_row.native_id, ok_id);
        assert_eq!(ok_row.session_kind, "interactive");
        assert_eq!(ok_row.index_state, "pending");

        env.engine
            .index_session(
                IndexRequest {
                    session_id: ok_row.id.clone(),
                    observed_source_revision: None,
                    fingerprint: None,
                },
                flag(),
            )
            .await
            .unwrap();
        assert_eq!(env.state_of(ok_id).await, "indexed");

        let (bad_sid, bad_native, bad_state, bad_err): (String, String, String, Option<String>) = sqlx::query_as(
            "SELECT s.id, s.native_id, s.index_state, s.index_error FROM sessions s JOIN source_files f ON f.session_id = s.id WHERE f.path LIKE '%000000000011%'",
        )
        .fetch_one(&env.index.reader)
        .await
        .unwrap();
        assert_eq!(bad_native, bad_id);
        assert_eq!(bad_state, "unsupported");
        assert_eq!(bad_err.as_deref(), Some("probe_failed"));

        let repaired = "{\"step_index\":0,\"source\":\"USER_EXPLICIT\",\"type\":\"USER_INPUT\",\"status\":\"DONE\",\"created_at\":\"2026-09-21T12:00:00Z\",\"content\":\"<USER_REQUEST>\\nrepaired\\n</USER_REQUEST>\"}\n\
{\"step_index\":1,\"source\":\"MODEL\",\"type\":\"PLANNER_RESPONSE\",\"status\":\"DONE\",\"created_at\":\"2026-09-21T12:00:01Z\",\"content\":\"repaired reply\"}\n";
        let repaired_path = write_antigravity_transcript(&root, bad_id, repaired);
        set_mtime(&repaired_path, T0 - DAY + 1_000);
        let rep = svc(&env).run_auto("ag", flag()).await.unwrap();
        assert!(rep.complete, "{rep:?}");
        assert_eq!(rep.changed, 1);
        env.engine
            .index_session(
                IndexRequest {
                    session_id: bad_sid,
                    observed_source_revision: None,
                    fingerprint: None,
                },
                flag(),
            )
            .await
            .unwrap();
        assert_eq!(env.state_of(bad_id).await, "indexed");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn antigravity_keeps_summary_metadata_scoped_to_each_source_root() {
        let tmp = tempfile::tempdir().unwrap();
        let base = std::fs::canonicalize(tmp.path()).unwrap();
        let root_a = base.join("root-a");
        let root_b = base.join("root-b");
        let proj_a = base.join("proj-a");
        let proj_b = base.join("proj-b");
        std::fs::create_dir_all(&root_a).unwrap();
        std::fs::create_dir_all(&root_b).unwrap();
        std::fs::create_dir_all(&proj_a).unwrap();
        std::fs::create_dir_all(&proj_b).unwrap();

        let conv_id = "a1b2c3d4-0000-4000-8000-000000000020";
        let transcript = "{\"step_index\":0,\"source\":\"USER_EXPLICIT\",\"type\":\"USER_INPUT\",\"status\":\"DONE\",\"created_at\":\"2026-09-21T12:00:00Z\",\"content\":\"<USER_REQUEST>\\nhello\\n</USER_REQUEST>\"}\n\
{\"step_index\":1,\"source\":\"MODEL\",\"type\":\"PLANNER_RESPONSE\",\"status\":\"DONE\",\"created_at\":\"2026-09-21T12:00:01Z\",\"content\":\"hi\"}\n";
        let path_a = write_antigravity_transcript(&root_a, conv_id, transcript);
        let path_b = write_antigravity_transcript(&root_b, conv_id, transcript);
        write_summary_db(&root_a, conv_id, "Title Alpha", &proj_a, "", 0).await;
        write_summary_db(&root_b, conv_id, "Title Beta", &proj_b, "parent-root-b", 1).await;

        let roots = vec![
            root_a.to_string_lossy().into_owned(),
            root_b.to_string_lossy().into_owned(),
        ];
        let env = Env::with(move |c| {
            c.sources.push(SourceConfig {
                id: "ag".into(),
                kind: HarnessKind::Antigravity,
                enabled: true,
                roots,
                include_subagents: true,
            })
        })
        .await;

        let rep = svc(&env).run_auto("ag", flag()).await.unwrap();
        assert!(rep.complete, "{rep:?}");
        assert_eq!(rep.probe_failed, 0, "{rep:?}");

        let rows: Vec<(String, String, Option<String>)> = sqlx::query_as(
            "SELECT f.path, s.session_kind, s.cwd FROM sessions s JOIN source_files f ON f.session_id = s.id WHERE s.source_id = 'ag' ORDER BY f.path",
        )
        .fetch_all(&env.index.reader)
        .await
        .unwrap();
        assert_eq!(rows.len(), 2);
        let proj_a_str = proj_a.to_string_lossy().into_owned();
        let proj_b_str = proj_b.to_string_lossy().into_owned();
        for (path, kind, cwd) in rows {
            if std::path::Path::new(&path).starts_with(&root_a) {
                assert_eq!(kind, "interactive");
                assert_eq!(cwd.as_deref(), Some(proj_a_str.as_str()));
            } else {
                assert!(std::path::Path::new(&path).starts_with(&root_b), "{path}");
                assert_eq!(kind, "subagent");
                assert_eq!(cwd.as_deref(), Some(proj_b_str.as_str()));
            }
        }

        let manifests = svc(&env)
            .probe_headers(
                HarnessKind::Antigravity,
                vec![("ag".into(), path_a), ("ag".into(), path_b)],
            )
            .await
            .unwrap();
        let m_a = manifests[0].as_ref().unwrap();
        assert_eq!(m_a.native_title.as_deref(), Some("Title Alpha"));
        assert_eq!(m_a.cwd.as_deref(), Some(proj_a_str.as_str()));
        assert_eq!(m_a.session_kind, SessionKind::Interactive);
        assert_eq!(m_a.parent_native_session, None);
        assert!(!m_a.lineage_verified);

        let m_b = manifests[1].as_ref().unwrap();
        assert_eq!(m_b.native_title.as_deref(), Some("Title Beta"));
        assert_eq!(m_b.cwd.as_deref(), Some(proj_b_str.as_str()));
        assert_eq!(m_b.session_kind, SessionKind::Subagent);
        assert_eq!(m_b.parent_native_session.as_deref(), Some("parent-root-b"));
        assert!(m_b.lineage_verified);
    }

    async fn upsert_summary_cwd(
        root: &std::path::Path,
        conv_id: &str,
        workspace: &std::path::Path,
    ) {
        let mut conn = SqliteConnection::connect_with(
            &SqliteConnectOptions::new()
                .filename(root.join("conversation_summaries.db"))
                .create_if_missing(true),
        )
        .await
        .unwrap();
        conn.execute(
            "CREATE TABLE IF NOT EXISTS conversation_summaries (
                conversation_id TEXT PRIMARY KEY,
                title TEXT NOT NULL DEFAULT '',
                workspace_uris TEXT NOT NULL,
                parent_conversation_id TEXT NOT NULL DEFAULT '',
                nesting_depth INTEGER NOT NULL DEFAULT 0
            );",
        )
        .await
        .unwrap();
        let uris = serde_json::to_string(&vec![format!("file://{}", workspace.display())]).unwrap();
        sqlx::query("INSERT OR REPLACE INTO conversation_summaries VALUES (?, 'Title', ?, '', 0)")
            .bind(conv_id)
            .bind(uris)
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn antigravity_recomputes_project_correlation_when_summary_appears_or_changes() {
        let tmp = tempfile::tempdir().unwrap();
        let base = std::fs::canonicalize(tmp.path()).unwrap();
        let root = base.join("ag");
        let proj_a = base.join("proj-a");
        let repo_b = base.join("repo-b");
        let proj_c = base.join("proj-c");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&proj_a).unwrap();
        std::fs::create_dir_all(&repo_b).unwrap();
        std::fs::create_dir_all(&proj_c).unwrap();
        let git_b = repo_b.join(".git");
        std::fs::create_dir_all(git_b.join("objects")).unwrap();
        std::fs::create_dir_all(git_b.join("refs")).unwrap();
        std::fs::write(git_b.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        std::fs::write(
            git_b.join("config"),
            "[remote \"origin\"]\n\turl = https://github.com/acme/repo-b.git\n",
        )
        .unwrap();

        let conv_id = "a1b2c3d4-0000-4000-8000-000000000030";
        let path = write_antigravity_transcript(
            &root,
            conv_id,
            "{\"step_index\":0,\"source\":\"USER_EXPLICIT\",\"type\":\"USER_INPUT\",\"status\":\"DONE\",\"created_at\":\"2026-09-21T12:00:00Z\",\"content\":\"<USER_REQUEST>\\nturn one\\n</USER_REQUEST>\"}\n\
{\"step_index\":1,\"source\":\"MODEL\",\"type\":\"PLANNER_RESPONSE\",\"status\":\"DONE\",\"created_at\":\"2026-09-21T12:00:01Z\",\"content\":\"reply one\"}\n",
        );

        let root_str = root.to_string_lossy().into_owned();
        let env = Env::with(move |c| {
            c.sources.push(SourceConfig {
                id: "ag".into(),
                kind: HarnessKind::Antigravity,
                enabled: true,
                roots: vec![root_str],
                include_subagents: true,
            })
        })
        .await;

        let rep = svc(&env).run_auto("ag", flag()).await.unwrap();
        assert!(rep.complete, "{rep:?}");
        let row = env.session_by_native(conv_id).await.unwrap();
        let (initial_cwd, initial_project): (Option<String>, Option<String>) =
            sqlx::query_as("SELECT cwd, project_id FROM sessions WHERE id = ?")
                .bind(&row.id)
                .fetch_one(&env.index.reader)
                .await
                .unwrap();
        assert_eq!(initial_cwd, None);
        assert_eq!(initial_project, None);

        let proj_a_str = proj_a.to_string_lossy().into_owned();
        upsert_summary_cwd(&root, conv_id, &proj_a).await;
        env.engine
            .index_session(
                IndexRequest {
                    session_id: row.id.clone(),
                    observed_source_revision: None,
                    fingerprint: None,
                },
                flag(),
            )
            .await
            .unwrap();
        let (cwd_a, project_a): (Option<String>, Option<String>) =
            sqlx::query_as("SELECT cwd, project_id FROM sessions WHERE id = ?")
                .bind(&row.id)
                .fetch_one(&env.index.reader)
                .await
                .unwrap();
        assert_eq!(cwd_a.as_deref(), Some(proj_a_str.as_str()));
        assert_eq!(
            project_a,
            Some(spool::projects::resolve(&proj_a_str, None).id())
        );

        let repo_b_str = repo_b.to_string_lossy().into_owned();
        upsert_summary_cwd(&root, conv_id, &repo_b).await;
        {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            writeln!(
                file,
                "{{\"step_index\":2,\"source\":\"USER_EXPLICIT\",\"type\":\"USER_INPUT\",\"status\":\"DONE\",\"created_at\":\"2026-09-21T12:00:02Z\",\"content\":\"<USER_REQUEST>\\nturn two\\n</USER_REQUEST>\"}}"
            )
            .unwrap();
        }
        set_mtime(&path, T0 - DAY + 1_000);
        env.engine
            .index_session(
                IndexRequest {
                    session_id: row.id.clone(),
                    observed_source_revision: None,
                    fingerprint: None,
                },
                flag(),
            )
            .await
            .unwrap();
        let (cwd_b, project_b): (Option<String>, Option<String>) =
            sqlx::query_as("SELECT cwd, project_id FROM sessions WHERE id = ?")
                .bind(&row.id)
                .fetch_one(&env.index.reader)
                .await
                .unwrap();
        assert_eq!(cwd_b.as_deref(), Some(repo_b_str.as_str()));
        assert_eq!(
            project_b,
            Some(spool::projects::resolve(&repo_b_str, None).id())
        );

        {
            let mut conn = SqliteConnection::connect_with(
                &SqliteConnectOptions::new().filename(root.join("conversation_summaries.db")),
            )
            .await
            .unwrap();
            sqlx::query(
                "UPDATE conversation_summaries SET workspace_uris = '[]' WHERE conversation_id = ?",
            )
            .bind(conv_id)
            .execute(&mut conn)
            .await
            .unwrap();
            conn.close().await.unwrap();
        }
        env.engine
            .index_session(
                IndexRequest {
                    session_id: row.id.clone(),
                    observed_source_revision: None,
                    fingerprint: None,
                },
                flag(),
            )
            .await
            .unwrap();
        let (cwd_cleared, project_cleared): (Option<String>, Option<String>) =
            sqlx::query_as("SELECT cwd, project_id FROM sessions WHERE id = ?")
                .bind(&row.id)
                .fetch_one(&env.index.reader)
                .await
                .unwrap();
        assert_eq!(cwd_cleared, None);
        assert_eq!(project_cleared, None);

        let proj_c_str = proj_c.to_string_lossy().into_owned();
        upsert_summary_cwd(&root, conv_id, &proj_c).await;
        {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            writeln!(
                file,
                "{{\"step_index\":3,\"source\":\"USER_EXPLICIT\",\"type\":\"USER_INPUT\",\"status\":\"DONE\",\"created_at\":\"2026-09-21T12:00:03Z\",\"content\":\"<USER_REQUEST>\\nturn three\\n</USER_REQUEST>\"}}"
            )
            .unwrap();
        }
        set_mtime(&path, T0 - DAY + 2_000);
        env.engine
            .index_session(
                IndexRequest {
                    session_id: row.id.clone(),
                    observed_source_revision: None,
                    fingerprint: None,
                },
                flag(),
            )
            .await
            .unwrap();
        let (cwd_c, project_c): (Option<String>, Option<String>) =
            sqlx::query_as("SELECT cwd, project_id FROM sessions WHERE id = ?")
                .bind(&row.id)
                .fetch_one(&env.index.reader)
                .await
                .unwrap();
        assert_eq!(cwd_c.as_deref(), Some(proj_c_str.as_str()));
        assert_eq!(
            project_c,
            Some(spool::projects::resolve(&proj_c_str, None).id())
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn antigravity_excludes_messages_when_summary_marks_session_as_subagent_before_ingest() {
        for include_subagents in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let base = std::fs::canonicalize(tmp.path()).unwrap();
            let root = base.join("ag");
            let proj = base.join("proj");
            std::fs::create_dir_all(&root).unwrap();
            std::fs::create_dir_all(&proj).unwrap();

            let conv_id = "a1b2c3d4-0000-4000-8000-000000000040";
            write_antigravity_transcript(
                &root,
                conv_id,
                "{\"step_index\":0,\"source\":\"USER_EXPLICIT\",\"type\":\"USER_INPUT\",\"status\":\"DONE\",\"created_at\":\"2026-09-21T12:00:00Z\",\"content\":\"<USER_REQUEST>\\nsubagent prompt\\n</USER_REQUEST>\"}\n\
{\"step_index\":1,\"source\":\"MODEL\",\"type\":\"PLANNER_RESPONSE\",\"status\":\"DONE\",\"created_at\":\"2026-09-21T12:00:01Z\",\"content\":\"subagent reply\"}\n",
            );

            let root_str = root.to_string_lossy().into_owned();
            let env = Env::with(move |c| {
                c.sources.push(SourceConfig {
                    id: "ag".into(),
                    kind: HarnessKind::Antigravity,
                    enabled: true,
                    roots: vec![root_str],
                    include_subagents,
                })
            })
            .await;

            let rep = svc(&env).run_auto("ag", flag()).await.unwrap();
            assert!(rep.complete, "{rep:?}");
            let row = env.session_by_native(conv_id).await.unwrap();
            assert_eq!(row.session_kind, "interactive");
            assert_eq!(row.index_state, "pending");

            write_summary_db(&root, conv_id, "Subagent Title", &proj, "parent-conv", 1).await;
            env.engine
                .index_session(
                    IndexRequest {
                        session_id: row.id.clone(),
                        observed_source_revision: None,
                        fingerprint: None,
                    },
                    flag(),
                )
                .await
                .unwrap();

            let (kind, lineage, verified, state, active_snap): (
                String,
                Option<String>,
                i64,
                String,
                Option<String>,
            ) = sqlx::query_as(
                "SELECT session_kind, lineage_native_id, lineage_verified, index_state, active_snapshot_id FROM sessions WHERE id = ?",
            )
            .bind(&row.id)
            .fetch_one(&env.index.reader)
            .await
            .unwrap();
            assert_eq!(kind, "subagent");
            assert_eq!(lineage.as_deref(), Some("parent-conv"));
            assert_eq!(verified, 1);

            if include_subagents {
                assert_eq!(state, "indexed");
                assert!(active_snap.is_some());
                assert_eq!(env.count("SELECT count(*) FROM messages").await, 2);
            } else {
                assert_eq!(state, "empty");
                assert_eq!(active_snap, None);
                assert_eq!(env.count("SELECT count(*) FROM messages").await, 0);
                assert_eq!(env.count("SELECT count(*) FROM blocks").await, 0);
                assert_eq!(env.count("SELECT count(*) FROM chunks").await, 0);
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn antigravity_refreshes_known_unchanged_sessions_when_summary_db_changes() {
        let tmp = tempfile::tempdir().unwrap();
        let base = std::fs::canonicalize(tmp.path()).unwrap();
        let root = base.join("ag");
        let proj_a = base.join("proj-a");
        let proj_b = base.join("proj-b");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&proj_a).unwrap();
        std::fs::create_dir_all(&proj_b).unwrap();

        let conv_id = "a1b2c3d4-0000-4000-8000-000000000050";
        write_antigravity_transcript(
            &root,
            conv_id,
            "{\"step_index\":0,\"source\":\"USER_EXPLICIT\",\"type\":\"USER_INPUT\",\"status\":\"DONE\",\"created_at\":\"2026-09-21T12:00:00Z\",\"content\":\"<USER_REQUEST>\\ndrift test\\n</USER_REQUEST>\"}\n\
{\"step_index\":1,\"source\":\"MODEL\",\"type\":\"PLANNER_RESPONSE\",\"status\":\"DONE\",\"created_at\":\"2026-09-21T12:00:01Z\",\"content\":\"drift reply\"}\n",
        );
        write_summary_db(&root, conv_id, "Initial Title", &proj_a, "", 0).await;

        let root_str = root.to_string_lossy().into_owned();
        let env = Env::with(move |c| {
            c.sources.push(SourceConfig {
                id: "ag".into(),
                kind: HarnessKind::Antigravity,
                enabled: true,
                roots: vec![root_str],
                include_subagents: false,
            })
        })
        .await;

        let rep = svc(&env).run_auto("ag", flag()).await.unwrap();
        assert!(rep.complete, "{rep:?}");
        let row = env.session_by_native(conv_id).await.unwrap();
        env.engine
            .index_session(
                IndexRequest {
                    session_id: row.id.clone(),
                    observed_source_revision: None,
                    fingerprint: None,
                },
                flag(),
            )
            .await
            .unwrap();
        assert_eq!(env.state_of(conv_id).await, "indexed");

        let mut conn = SqliteConnection::connect_with(
            &SqliteConnectOptions::new().filename(root.join("conversation_summaries.db")),
        )
        .await
        .unwrap();
        let proj_b_str = proj_b.to_string_lossy().into_owned();
        let uris_b = serde_json::to_string(&vec![format!("file://{}", proj_b.display())]).unwrap();
        sqlx::query(
            "UPDATE conversation_summaries SET title = 'Updated Title', workspace_uris = ? WHERE conversation_id = ?",
        )
        .bind(&uris_b)
        .bind(conv_id)
        .execute(&mut conn)
        .await
        .unwrap();
        conn.close().await.unwrap();

        let rep = svc(&env).run_auto("ag", flag()).await.unwrap();
        assert!(rep.complete, "{rep:?}");
        assert_eq!(rep.changed, 1, "{rep:?}");
        assert_eq!(env.state_of(conv_id).await, "pending");

        env.engine
            .index_session(
                IndexRequest {
                    session_id: row.id.clone(),
                    observed_source_revision: None,
                    fingerprint: None,
                },
                flag(),
            )
            .await
            .unwrap();
        let (state, title, cwd, project_id): (
            String,
            Option<String>,
            Option<String>,
            Option<String>,
        ) = sqlx::query_as(
            "SELECT index_state, native_title, cwd, project_id FROM sessions WHERE id = ?",
        )
        .bind(&row.id)
        .fetch_one(&env.index.reader)
        .await
        .unwrap();
        assert_eq!(state, "indexed");
        assert_eq!(title.as_deref(), Some("Updated Title"));
        assert_eq!(cwd.as_deref(), Some(proj_b_str.as_str()));
        assert_eq!(
            project_id,
            Some(spool::projects::resolve(&proj_b_str, None).id())
        );

        let rep = svc(&env).run_auto("ag", flag()).await.unwrap();
        assert!(rep.complete, "{rep:?}");
        assert_eq!(rep.changed, 0, "{rep:?}");

        let mut conn = SqliteConnection::connect_with(
            &SqliteConnectOptions::new().filename(root.join("conversation_summaries.db")),
        )
        .await
        .unwrap();
        sqlx::query(
            "UPDATE conversation_summaries SET parent_conversation_id = 'parent-1', nesting_depth = 1 WHERE conversation_id = ?",
        )
        .bind(conv_id)
        .execute(&mut conn)
        .await
        .unwrap();
        conn.close().await.unwrap();

        let rep = svc(&env).run_auto("ag", flag()).await.unwrap();
        assert!(rep.complete, "{rep:?}");
        assert_eq!(rep.changed, 1, "{rep:?}");
        assert_eq!(env.state_of(conv_id).await, "pending");

        env.engine
            .index_session(
                IndexRequest {
                    session_id: row.id.clone(),
                    observed_source_revision: None,
                    fingerprint: None,
                },
                flag(),
            )
            .await
            .unwrap();
        let (state, active_snap, kind, lineage, verified): (
            String,
            Option<String>,
            String,
            Option<String>,
            i64,
        ) = sqlx::query_as(
            "SELECT index_state, active_snapshot_id, session_kind, lineage_native_id, lineage_verified FROM sessions WHERE id = ?",
        )
        .bind(&row.id)
        .fetch_one(&env.index.reader)
        .await
        .unwrap();
        assert_eq!(state, "empty");
        assert_eq!(active_snap, None);
        assert_eq!(kind, "subagent");
        assert_eq!(lineage.as_deref(), Some("parent-1"));
        assert_eq!(verified, 1);
        assert_eq!(
            env.count(
                "SELECT count(*) FROM chunks c JOIN sessions s ON s.active_snapshot_id = c.snapshot_id",
            )
            .await,
            0
        );

        let rep = svc(&env).run_auto("ag", flag()).await.unwrap();
        assert!(rep.complete, "{rep:?}");
        assert_eq!(rep.changed, 0, "{rep:?}");
    }
}
