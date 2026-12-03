//! Guarded publication (spec 10.4, 10.5): ONE short transaction inserts the chunks of a staged
//! snapshot, switches the session's active snapshot and bumps the index epoch.

use super::chunk::ChunkPlan;
use super::stage::{StageError, StageMeta, kind_str};
use crate::clock::SharedClock;
use crate::ids::hex;
use crate::source::opencode::{self, GuardedDb};
use crate::sources::SourceRegistry;
use crate::storage::index::{Index, bump_epoch, retire_snapshot};
use sqlx::{QueryBuilder, Row, Sqlite};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

/// Binds per INSERT, matching the ~500 used by the other batched queries (SQLite's limit is far higher).
const MAX_BINDS: usize = 500;
const CHUNK_COLS: usize = 10;
const SPAN_COLS: usize = 7;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishOutcome {
    Published {
        generation: i64,
        retired_snapshot: Option<String>,
    },
    Empty,
    /// The session moved on (generation, fingerprint or the staging row is gone). Staging deleted.
    Superseded,
    /// The session is excluded/tombstoned. Staging deleted; nothing was published.
    Excluded,
}

/// hash(session id, chunker version, ordered spans, context flags, input hash). Independent of the
/// snapshot, so an unchanged sealed chunk keeps its logical id across re-parses.
pub fn chunk_logical_id(session_id: &str, chunker_version: u32, c: &ChunkPlan) -> String {
    let mut h = blake3::Hasher::new();
    h.update(b"spool-chunk-v1");
    h.update(&(session_id.len() as u64).to_le_bytes());
    h.update(session_id.as_bytes());
    h.update(&chunker_version.to_le_bytes());
    for s in &c.spans {
        h.update(&(s.message_key.len() as u64).to_le_bytes());
        h.update(s.message_key.as_bytes());
        h.update(&s.block_index.to_le_bytes());
        h.update(&(s.start as u64).to_le_bytes());
        h.update(&(s.end as u64).to_le_bytes());
        h.update(&[s.is_context as u8]);
    }
    h.update(&c.input_hash);
    format!("ck_{}", &hex(h.finalize().as_bytes())[..32])
}

pub async fn publish(
    index: &Index,
    clock: &SharedClock,
    session_id: &str,
    snapshot_id: &str,
    expected_generation: i64,
    fingerprint: &str,
    plan: &[ChunkPlan],
) -> Result<PublishOutcome, StageError> {
    publish_guarded(
        index,
        clock,
        session_id,
        snapshot_id,
        PublishExpectation {
            generation: expected_generation,
            fingerprint,
            native: None,
            follow_up: false,
        },
        plan,
    )
    .await
}

pub(crate) struct NativePublishGuard<'a> {
    pub source_id: &'a str,
    pub sources: &'a SourceRegistry,
    pub path: &'a Path,
    pub seq: i64,
    pub db: &'a mut GuardedDb,
    pub cancel: &'a AtomicBool,
}

pub(crate) struct PublishExpectation<'a> {
    pub generation: i64,
    pub fingerprint: &'a str,
    pub native: Option<NativePublishGuard<'a>>,
    pub follow_up: bool,
}

async fn resolve_antigravity_project(
    index: &Index,
    session_id: &str,
    snapshot_id: &str,
) -> Result<Option<(String, crate::projects::ProjectKey)>, StageError> {
    let row = sqlx::query(
        "SELECT src.kind, s.cwd, s.project_id, sn.counts_json \
         FROM sessions s \
         JOIN sources src ON src.id = s.source_id \
         JOIN snapshots sn ON sn.session_id = s.id \
         WHERE s.id = ? AND sn.id = ? AND sn.kind = 'indexed' AND sn.state = 'staging'",
    )
    .bind(session_id)
    .bind(snapshot_id)
    .fetch_optional(&index.reader)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    if row.get::<&str, _>("kind") != "antigravity" {
        return Ok(None);
    }
    let meta: StageMeta = serde_json::from_str(row.get::<&str, _>("counts_json"))
        .map_err(|_| StageError::Storage("snapshot meta".into()))?;
    let Some(cwd) = meta.cwd else {
        return Ok(None);
    };
    let existing_cwd: Option<&str> = row.get("cwd");
    let existing_project_id: Option<&str> = row.get("project_id");
    if existing_project_id.is_some() && existing_cwd == Some(cwd.as_str()) {
        return Ok(None);
    }
    let resolve_cwd = cwd.clone();
    let remote = meta.remote.clone();
    let project = tokio::task::spawn_blocking(move || {
        crate::projects::resolve(&resolve_cwd, remote.as_deref())
    })
    .await
    .map_err(|_| StageError::Storage("project resolution failed".into()))?;
    Ok(Some((cwd, project)))
}

pub(crate) async fn publish_guarded(
    index: &Index,
    clock: &SharedClock,
    session_id: &str,
    snapshot_id: &str,
    expected: PublishExpectation<'_>,
    plan: &[ChunkPlan],
) -> Result<PublishOutcome, StageError> {
    let PublishExpectation {
        generation: expected_generation,
        fingerprint,
        native,
        follow_up,
    } = expected;
    let resolved_project = resolve_antigravity_project(index, session_id, snapshot_id).await?;
    let now = clock.now_ms();
    let mut tx = index.writer.begin().await?;

    let sess = sqlx::query(
        "SELECT s.generation, s.active_snapshot_id, s.last_activity_at, src.kind, src.enabled, s.tombstoned_at IS NOT NULL AS tomb, \
                (s.excluded = 1 OR EXISTS (SELECT 1 FROM exclusions e WHERE (e.kind='session' AND e.target_id = s.id) \
                                           OR (e.kind='source' AND e.target_id = s.source_id))) AS excl \
         FROM sessions s JOIN sources src ON src.id = s.source_id WHERE s.id = ?",
    )
    .bind(session_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(sess) = sess else {
        tx.rollback().await?;
        return Err(StageError::Source("unknown session".into()));
    };
    let generation: i64 = sess.get("generation");
    let active: Option<&str> = sess.get("active_snapshot_id");
    let excluded = sess.get::<i64, _>("excl") != 0 || sess.get::<i64, _>("tomb") != 0;
    let is_antigravity = sess.get::<&str, _>("kind") == "antigravity";
    let experimental_jsonl = is_antigravity || sess.get::<&str, _>("kind") == "factory";

    let snap = sqlx::query("SELECT state, fingerprint, counts_json, coverage, source_revision FROM snapshots WHERE id = ? AND session_id = ? AND kind = 'indexed'")
        .bind(snapshot_id)
        .bind(session_id)
        .fetch_optional(&mut *tx)
        .await?;

    let reject = if excluded {
        Some(PublishOutcome::Excluded)
    } else if generation != expected_generation
        || (experimental_jsonl && !sess.get::<bool, _>("enabled"))
    {
        Some(PublishOutcome::Superseded)
    } else {
        match &snap {
            Some(s)
                if s.get::<&str, _>("state") == "staging"
                    && s.get::<&str, _>("fingerprint") == fingerprint =>
            {
                None
            }
            _ => Some(PublishOutcome::Superseded),
        }
    };
    if let Some(outcome) = reject {
        sqlx::query("DELETE FROM snapshots WHERE id = ? AND session_id = ? AND state = 'staging'")
            .bind(snapshot_id)
            .bind(session_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        return Ok(outcome);
    }
    let snap = snap.expect("checked above");
    if let Some(guard) = &native {
        let authorized: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM native_session_observations o \
             JOIN sessions s ON s.id=o.session_id JOIN sources src ON src.id=s.source_id \
             JOIN native_source_identities i ON i.source_id=src.id \
             WHERE s.id=? AND s.source_id=? AND o.event_sequence=? \
             AND src.enabled=1 AND src.kind='opencode' AND i.diagnostic IS NULL \
             AND EXISTS (SELECT 1 FROM json_each(src.roots_json) WHERE value=?))",
        )
        .bind(session_id)
        .bind(guard.source_id)
        .bind(guard.seq)
        .bind(guard.path.to_string_lossy().as_ref())
        .fetch_one(&mut *tx)
        .await?;
        if !authorized {
            tx.rollback().await?;
            return Err(StageError::SourceChanged);
        }
    }
    let meta: StageMeta = serde_json::from_str(snap.get::<&str, _>("counts_json"))
        .map_err(|_| StageError::Storage("snapshot meta".into()))?;
    let coverage: &str = snap.get("coverage");
    let empty = experimental_jsonl && plan.is_empty() && coverage == "complete";
    let last_activity = if empty {
        meta.last_activity_at
            .or_else(|| sess.get("last_activity_at"))
    } else {
        meta.last_activity_at
    };
    let index_state = match (empty, follow_up) {
        (true, true) => "pending",
        (true, false) => "empty",
        (false, _) => "indexed",
    };

    for batch in plan.chunks(MAX_BINDS / CHUNK_COLS) {
        let ids: Vec<String> = batch
            .iter()
            .map(|c| chunk_logical_id(session_id, meta.chunker_version, c))
            .collect();
        let mut qb = QueryBuilder::<Sqlite>::new(
            "INSERT INTO chunks(logical_id,snapshot_id,session_id,run_key,ordinal,body,input_hash,time_anchor,rendered_tokens,is_tail) ",
        );
        qb.push_values(batch.iter().zip(&ids), |mut b, (c, id)| {
            b.push_bind(id)
                .push_bind(snapshot_id)
                .push_bind(session_id)
                .push_bind(&c.run_key)
                .push_bind(c.ordinal as i64)
                .push_bind(&c.rendered)
                .push_bind(&c.input_hash[..])
                .push_bind(c.time_anchor)
                .push_bind(c.rendered_tokens as i64)
                .push_bind(c.is_tail as i64);
        });
        qb.push(" RETURNING rowid, logical_id");
        let rows = qb.build().fetch_all(&mut *tx).await?;
        let rowids: HashMap<&str, i64> = rows
            .iter()
            .map(|r| (r.get::<&str, _>("logical_id"), r.get::<i64, _>("rowid")))
            .collect();

        let mut spans = Vec::new();
        for (c, id) in batch.iter().zip(&ids) {
            let rowid = *rowids
                .get(id.as_str())
                .ok_or_else(|| StageError::Storage("chunk rowid missing".into()))?;
            spans.extend(
                c.spans
                    .iter()
                    .enumerate()
                    .map(|(i, s)| (rowid, i as i64, s)),
            );
        }
        for part in spans.chunks(MAX_BINDS / SPAN_COLS) {
            let mut qb = QueryBuilder::<Sqlite>::new(
                "INSERT INTO chunk_spans(chunk_rowid,seq,record_key,block_index,start_byte,end_byte,is_context) ",
            );
            qb.push_values(part, |mut b, &(rowid, seq, s)| {
                b.push_bind(rowid)
                    .push_bind(seq)
                    .push_bind(&s.message_key)
                    .push_bind(s.block_index as i64)
                    .push_bind(s.start as i64)
                    .push_bind(s.end as i64)
                    .push_bind(s.is_context as i64);
            });
            qb.build().execute(&mut *tx).await?;
        }
    }

    let new_generation = generation + 1;
    if !empty {
        sqlx::query(
            "UPDATE snapshots SET state='published', published_at=?, generation=? WHERE id=?",
        )
        .bind(now)
        .bind(new_generation)
        .bind(snapshot_id)
        .execute(&mut *tx)
        .await?;
    }
    sqlx::query(
        "UPDATE sessions SET active_snapshot_id=?, generation=?, native_title=?, cwd=?, session_kind=?, lineage_native_id=?, lineage_verified=?, \
         created_at=?, last_activity_at=?, coverage_status=?, index_state=?, index_error=NULL, observed_fingerprint=?, empty_source_revision=?, remote=COALESCE(?, remote), \
         index_attempts=CASE WHEN ? THEN 0 ELSE index_attempts END, defer_until=CASE WHEN ? THEN NULL ELSE defer_until END, \
         project_id=CASE WHEN cwd IS NOT ? AND (project_id IN (SELECT id FROM projects WHERE kind='path') OR ?) THEN NULL ELSE project_id END WHERE id=?",
    )
    .bind((!empty).then_some(snapshot_id))
    .bind(new_generation)
    .bind(&meta.title)
    .bind(&meta.cwd)
    .bind(kind_str(meta.session_kind))
    .bind(&meta.lineage)
    .bind(meta.lineage_verified as i64)
    .bind(meta.started_at)
    .bind(last_activity)
    .bind(coverage)
    .bind(index_state)
    .bind(fingerprint)
    .bind(empty.then(|| snap.get::<&str, _>("source_revision")))
    .bind(&meta.remote)
    .bind(empty)
    .bind(empty)
    .bind(&meta.cwd)
    .bind(is_antigravity && meta.cwd.is_some())
    .bind(session_id)
    .execute(&mut *tx)
    .await?;
    if is_antigravity
        && let Some((resolved_cwd, project)) = resolved_project.as_ref()
        && meta.cwd.as_deref() == Some(resolved_cwd.as_str())
    {
        crate::storage::catalog::assign_project(&mut tx, session_id, resolved_cwd, project, now)
            .await?;
    }

    let retired = match active {
        Some(prev) if prev != snapshot_id => {
            retire_snapshot(&mut tx, prev, now).await?;
            Some(prev.to_owned())
        }
        _ => None,
    };
    // Obsolete concurrent stagings of this session can never publish now.
    sqlx::query("DELETE FROM snapshots WHERE session_id=? AND kind='indexed' AND state='staging'")
        .bind(session_id)
        .execute(&mut *tx)
        .await?;
    if !empty || retired.is_some() {
        bump_epoch(&mut tx).await?;
    }
    if let Some(guard) = native {
        if guard.cancel.load(Ordering::Relaxed) {
            tx.rollback().await?;
            return Err(StageError::Cancelled);
        }
        if guard
            .sources
            .opencode_database_path(guard.source_id)
            .as_deref()
            != Some(guard.path)
        {
            tx.rollback().await?;
            return Err(StageError::SourceChanged);
        }
        if let Err(error) = guard.db.checkpoint() {
            tx.rollback().await?;
            opencode::persist_movement(index, guard.source_id, &error)
                .await
                .map_err(super::stage::map_native_error)?;
            return Err(super::stage::map_native_error(error));
        }
    }
    tx.commit().await?;
    if empty {
        return Ok(PublishOutcome::Empty);
    }
    Ok(PublishOutcome::Published {
        generation: new_generation,
        retired_snapshot: retired,
    })
}
