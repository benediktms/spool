//! Guarded read-only metadata lookup from Antigravity's sibling `conversation_summaries.db`.

use crate::domain::{ParsedSessionManifest, SessionKind};
use rustix::fs::{AtFlags, FileType, Mode, OFlags, openat, statat};
use sqlx::{Connection, Row, SqliteConnection, sqlite::SqliteConnectOptions};
use std::collections::HashMap;
use std::fs::File;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::Path;
use std::time::Duration;

const DB_NAME: &str = "conversation_summaries.db";
const SIDECARS: [&str; 3] = [
    "conversation_summaries.db-wal",
    "conversation_summaries.db-shm",
    "conversation_summaries.db-journal",
];
const REQUIRED_COLUMNS: [&str; 5] = [
    "conversation_id",
    "title",
    "workspace_uris",
    "parent_conversation_id",
    "nesting_depth",
];
const IN_BATCH: usize = 500;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SummaryMetadata {
    pub(crate) title: Option<String>,
    pub(crate) cwd: Option<String>,
    pub(crate) parent_conversation_id: Option<String>,
    pub(crate) is_subagent: bool,
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn percent_decode_utf8(input: &str) -> Option<String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hi = hex_val(*bytes.get(i + 1)?)?;
            let lo = hex_val(*bytes.get(i + 2)?)?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn parse_file_uri(uri: &str) -> Option<String> {
    let raw_path = if let Some(rest) = uri.strip_prefix("file://localhost") {
        rest.starts_with('/').then_some(rest)
    } else if let Some(rest) = uri.strip_prefix("file://") {
        rest.starts_with('/').then_some(rest)
    } else {
        None
    }?;
    let decoded = percent_decode_utf8(raw_path)?;
    crate::projects::normalize_abs_path(&decoded)
}

/// Extract the first valid local `file://` URI from Antigravity's `workspace_uris` JSON array.
pub(crate) fn parse_workspace_cwd(workspace_uris_json: &str) -> Option<String> {
    let uris: Vec<String> = serde_json::from_str(workspace_uris_json).ok()?;
    uris.iter().find_map(|uri| parse_file_uri(uri))
}

fn checked_file(dir: &File, name: &str, optional: bool) -> Option<Option<(u64, u64)>> {
    match statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat)
            if FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile
                && stat.st_uid == rustix::process::geteuid().as_raw() =>
        {
            let dev = u64::try_from(i128::from(stat.st_dev)).ok()?;
            let ino = u64::try_from(i128::from(stat.st_ino)).ok()?;
            Some(Some((dev, ino)))
        }
        Err(error) if optional && error.kind() == std::io::ErrorKind::NotFound => Some(None),
        _ => None,
    }
}

fn verify_root(root: &Path) -> Option<(std::path::PathBuf, File, (u64, u64))> {
    let canonical = std::fs::canonicalize(root).ok()?;
    let fd = openat(
        rustix::fs::CWD,
        canonical.as_path(),
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::empty(),
    )
    .ok()?;
    let dir = File::from(fd);
    let meta = dir.metadata().ok()?;
    if !meta.is_dir()
        || meta.uid() != rustix::process::geteuid().as_raw()
        || meta.permissions().mode() & 0o022 != 0
    {
        return None;
    }
    Some((canonical, dir, (meta.dev(), meta.ino())))
}

fn verify_root_unchanged(
    root: &Path,
    dir: &File,
    expected_root: (u64, u64),
    main: (u64, u64),
) -> bool {
    let Ok(meta) = std::fs::metadata(root) else {
        return false;
    };
    if (meta.dev(), meta.ino()) != expected_root
        || !meta.is_dir()
        || meta.uid() != rustix::process::geteuid().as_raw()
        || meta.permissions().mode() & 0o022 != 0
    {
        return false;
    }
    if checked_file(dir, DB_NAME, false) != Some(Some(main)) {
        return false;
    }
    SIDECARS
        .iter()
        .all(|sidecar| checked_file(dir, sidecar, true).is_some())
}

async fn has_required_columns(conn: &mut SqliteConnection) -> bool {
    let Ok(found) = sqlx::query_scalar::<_, String>(
        "SELECT name FROM pragma_table_info('conversation_summaries')",
    )
    .fetch_all(conn)
    .await
    else {
        return false;
    };
    REQUIRED_COLUMNS
        .iter()
        .all(|col| found.iter().any(|name| name == col))
}

fn decode_summary_row(row: &sqlx::sqlite::SqliteRow) -> Option<(String, SummaryMetadata)> {
    if row.try_get::<i64, _>("types_ok").ok()? != 1 {
        return None;
    }
    let id: String = row.try_get("conversation_id").ok()?;
    let raw_title: String = row.try_get("title").ok()?;
    let raw_uris: String = row.try_get("workspace_uris").ok()?;
    let raw_parent: String = row.try_get("parent_conversation_id").ok()?;
    let nesting_depth: i64 = row.try_get("nesting_depth").ok()?;

    let title = {
        let trimmed = raw_title.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_owned())
    };
    let parent_conversation_id = {
        let trimmed = raw_parent.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_owned())
    };
    let is_subagent = parent_conversation_id.is_some() || nesting_depth > 0;
    Some((
        id,
        SummaryMetadata {
            title,
            cwd: parse_workspace_cwd(&raw_uris),
            parent_conversation_id,
            is_subagent,
        },
    ))
}

/// Read-only, guarded lookup of `conversation_summaries.db` under an Antigravity root directory.
/// Any safety, schema, or I/O failure degrades cleanly to an empty map.
pub(crate) async fn lookup_summaries(
    root: &Path,
    ids: &[String],
) -> HashMap<String, SummaryMetadata> {
    if ids.is_empty() {
        return HashMap::new();
    }
    let Some((canonical_root, dir, root_identity)) = verify_root(root) else {
        return HashMap::new();
    };
    let Some(Some(main_identity)) = checked_file(&dir, DB_NAME, false) else {
        return HashMap::new();
    };
    for sidecar in SIDECARS {
        if checked_file(&dir, sidecar, true).is_none() {
            return HashMap::new();
        }
    }

    let db_path = canonical_root.join(DB_NAME);
    let options = SqliteConnectOptions::new()
        .filename(&db_path)
        .read_only(true)
        .create_if_missing(false)
        .busy_timeout(Duration::from_secs(1))
        .pragma("query_only", "ON");
    let Ok(mut conn) = SqliteConnection::connect_with(&options).await else {
        return HashMap::new();
    };

    if !verify_root_unchanged(&canonical_root, &dir, root_identity, main_identity)
        || !has_required_columns(&mut conn).await
    {
        let _ = conn.close().await;
        return HashMap::new();
    }

    let mut out = HashMap::new();
    for chunk in ids.chunks(IN_BATCH) {
        let mut qb = sqlx::QueryBuilder::new(
            "SELECT conversation_id, title, workspace_uris, parent_conversation_id, nesting_depth, \
             (typeof(conversation_id) = 'text' \
              AND typeof(title) = 'text' \
              AND typeof(workspace_uris) = 'text' \
              AND typeof(parent_conversation_id) = 'text' \
              AND typeof(nesting_depth) = 'integer') AS types_ok \
             FROM conversation_summaries WHERE conversation_id IN (",
        );
        let mut separated = qb.separated(", ");
        for id in chunk {
            separated.push_bind(id);
        }
        separated.push_unseparated(")");

        let Ok(rows) = qb.build().fetch_all(&mut conn).await else {
            let _ = conn.close().await;
            return HashMap::new();
        };
        for row in rows {
            let Some((id, meta)) = decode_summary_row(&row) else {
                let _ = conn.close().await;
                return HashMap::new();
            };
            out.insert(id, meta);
        }
    }

    let still_safe = verify_root_unchanged(&canonical_root, &dir, root_identity, main_identity);
    let _ = conn.close().await;
    if still_safe { out } else { HashMap::new() }
}

pub(crate) async fn lookup_summary_for_transcript(
    path: &Path,
    conversation_id: &str,
) -> Option<SummaryMetadata> {
    let root = super::antigravity_root_from_transcript(path)?;
    lookup_summaries(&root, &[conversation_id.to_owned()])
        .await
        .remove(conversation_id)
}

pub(crate) struct StoredSummaryState<'a> {
    pub(crate) native_title: Option<&'a str>,
    pub(crate) cwd: Option<&'a str>,
    pub(crate) session_kind: &'a str,
    pub(crate) lineage_native_id: Option<&'a str>,
    pub(crate) lineage_verified: bool,
}

pub(crate) fn summary_drifted(stored: &StoredSummaryState<'_>, meta: &SummaryMetadata) -> bool {
    if stored.native_title != meta.title.as_deref() || stored.cwd != meta.cwd.as_deref() {
        return true;
    }
    if meta.is_subagent {
        stored.session_kind != "subagent"
            || (meta.parent_conversation_id.is_some()
                && (stored.lineage_native_id != meta.parent_conversation_id.as_deref()
                    || !stored.lineage_verified))
    } else {
        stored.lineage_verified
    }
}

pub(crate) fn apply_summary(manifest: &mut ParsedSessionManifest, meta: &SummaryMetadata) {
    if let Some(title) = &meta.title {
        manifest.native_title = Some(title.clone());
    }
    if let Some(cwd) = &meta.cwd {
        manifest.cwd = Some(cwd.clone());
    }
    if meta.is_subagent {
        manifest.session_kind = SessionKind::Subagent;
        if let Some(parent) = &meta.parent_conversation_id {
            manifest.parent_native_session = Some(parent.clone());
            manifest.lineage_verified = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::Executor;
    use sqlx::sqlite::SqliteJournalMode;
    use std::os::unix::fs::symlink;

    async fn create_summary_db(path: &Path) -> SqliteConnection {
        let mut conn = SqliteConnection::connect_with(
            &SqliteConnectOptions::new()
                .filename(path)
                .create_if_missing(true)
                .journal_mode(SqliteJournalMode::Wal),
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
        conn
    }

    #[test]
    fn parses_local_file_workspace_uris_and_rejects_invalid_ones() {
        assert_eq!(
            parse_workspace_cwd(r#"["file:///Users/dev/code/spool/"]"#).as_deref(),
            Some("/Users/dev/code/spool")
        );
        assert_eq!(
            parse_workspace_cwd(r#"["file://localhost/Users/dev/my%20repo/%E6%BC%A2"]"#).as_deref(),
            Some("/Users/dev/my repo/漢")
        );
        assert_eq!(
            parse_workspace_cwd(
                r#"["https://example.com/repo","file://remotehost/path","file:///Users/dev/ok"]"#
            )
            .as_deref(),
            Some("/Users/dev/ok")
        );
        assert_eq!(parse_workspace_cwd(r#"["file:///Users/%ZZ"]"#), None);
        assert_eq!(parse_workspace_cwd("not-json"), None);
        assert_eq!(parse_workspace_cwd("[]"), None);
    }

    #[tokio::test]
    async fn lookup_reads_wal_db_batches_over_500_and_enforces_safety_guards() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("antigravity");
        std::fs::create_dir_all(&root).unwrap();
        let db_path = root.join(DB_NAME);
        let mut writer = create_summary_db(&db_path).await;

        writer
            .execute(
                "INSERT INTO conversation_summaries VALUES
                 ('c1', '  Mineral Survey  ', '[\"file:///tmp/repo-alpha\"]', '', 0),
                 ('c2', '', '[\"file:///tmp/repo-alpha\"]', 'c1', 1),
                 ('c3', 'Nested Worker', '[]', '', 2);",
            )
            .await
            .unwrap();
        for i in 0..520 {
            sqlx::query("INSERT INTO conversation_summaries VALUES (?, ?, '[\"file:///tmp/batch\"]', '', 0)")
                .bind(format!("batch-{i}"))
                .bind(format!("Title {i}"))
                .execute(&mut writer)
                .await
                .unwrap();
        }
        assert!(root.join("conversation_summaries.db-wal").exists());

        let mut ids: Vec<String> = (0..520).map(|i| format!("batch-{i}")).collect();
        ids.extend(["c1".into(), "c2".into(), "c3".into(), "missing".into()]);
        let map = lookup_summaries(&root, &ids).await;
        assert_eq!(map.len(), 523);
        assert_eq!(
            map.get("c1"),
            Some(&SummaryMetadata {
                title: Some("Mineral Survey".into()),
                cwd: Some("/tmp/repo-alpha".into()),
                parent_conversation_id: None,
                is_subagent: false,
            })
        );
        assert_eq!(
            map.get("c2"),
            Some(&SummaryMetadata {
                title: None,
                cwd: Some("/tmp/repo-alpha".into()),
                parent_conversation_id: Some("c1".into()),
                is_subagent: true,
            })
        );
        assert_eq!(
            map.get("c3"),
            Some(&SummaryMetadata {
                title: Some("Nested Worker".into()),
                cwd: None,
                parent_conversation_id: None,
                is_subagent: true,
            })
        );
        writer.close().await.unwrap();

        let empty_root = tmp.path().join("no-db");
        std::fs::create_dir_all(&empty_root).unwrap();
        assert!(
            lookup_summaries(&empty_root, &["c1".into()])
                .await
                .is_empty()
        );

        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o777)).unwrap();
        assert!(lookup_summaries(&root, &["c1".into()]).await.is_empty());
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o755)).unwrap();

        let sym_root = tmp.path().join("sym");
        std::fs::create_dir_all(&sym_root).unwrap();
        symlink(&db_path, sym_root.join(DB_NAME)).unwrap();
        assert!(lookup_summaries(&sym_root, &["c1".into()]).await.is_empty());

        let bad_schema_root = tmp.path().join("bad-schema");
        std::fs::create_dir_all(&bad_schema_root).unwrap();
        let mut bad = SqliteConnection::connect_with(
            &SqliteConnectOptions::new()
                .filename(bad_schema_root.join(DB_NAME))
                .create_if_missing(true),
        )
        .await
        .unwrap();
        bad.execute("CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY);")
            .await
            .unwrap();
        bad.close().await.unwrap();
        assert!(
            lookup_summaries(&bad_schema_root, &["c1".into()])
                .await
                .is_empty()
        );
    }

    #[tokio::test]
    async fn lookup_degrades_cleanly_on_null_or_incompatible_column_values() {
        let tmp = tempfile::tempdir().unwrap();
        for (dir_name, id, insert_sql) in [
            (
                "null-cols",
                "null-row",
                "INSERT INTO conversation_summaries VALUES ('null-row', NULL, NULL, NULL, NULL);",
            ),
            (
                "bad-int",
                "bad-int",
                "INSERT INTO conversation_summaries VALUES ('bad-int', 'Title', '[]', '', 'not-an-int');",
            ),
            (
                "bad-blob",
                "bad-blob",
                "INSERT INTO conversation_summaries VALUES ('bad-blob', X'FF', '[]', '', 0);",
            ),
            (
                "bad-text",
                "bad-text",
                "INSERT INTO conversation_summaries VALUES ('bad-text', 42, '[]', '', 0);",
            ),
        ] {
            let root = tmp.path().join(dir_name);
            std::fs::create_dir_all(&root).unwrap();
            let mut conn = SqliteConnection::connect_with(
                &SqliteConnectOptions::new()
                    .filename(root.join(DB_NAME))
                    .create_if_missing(true),
            )
            .await
            .unwrap();
            conn.execute(
                "CREATE TABLE conversation_summaries (
                    conversation_id TEXT PRIMARY KEY,
                    title,
                    workspace_uris,
                    parent_conversation_id,
                    nesting_depth
                );",
            )
            .await
            .unwrap();
            conn.execute(insert_sql).await.unwrap();
            conn.close().await.unwrap();
            assert!(
                lookup_summaries(&root, &[id.to_owned()]).await.is_empty(),
                "expected empty map for {dir_name}"
            );
        }
    }
}
