use rustix::{
    fd::OwnedFd,
    fs::{AtFlags, Dir, FileType, Mode, OFlags, fstat, openat, statat},
};
use std::{
    ffi::{OsStr, OsString},
    fs::{self, File},
    io,
    os::unix::ffi::OsStringExt,
    path::{Component, Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
};

pub(crate) mod antigravity;
pub(crate) mod opencode;
pub(crate) mod session;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum JsonlLayout {
    #[default]
    AnyJsonl,
    AntigravityRoot,
}

fn valid_antigravity_id(name: &OsStr) -> Option<&str> {
    let s = name.to_str()?;
    (!s.is_empty()
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'))
    .then_some(s)
}

pub(crate) fn antigravity_conversation_id(path: &Path) -> Option<String> {
    let mut rev = path.components().rev();
    let (
        Some(Component::Normal(file)),
        Some(Component::Normal(logs)),
        Some(Component::Normal(sg)),
        Some(Component::Normal(id)),
        Some(Component::Normal(brain)),
    ) = (rev.next(), rev.next(), rev.next(), rev.next(), rev.next())
    else {
        return None;
    };
    if brain == "brain"
        && file == "transcript_full.jsonl"
        && logs == "logs"
        && sg == ".system_generated"
    {
        valid_antigravity_id(id).map(str::to_owned)
    } else {
        None
    }
}

pub(crate) fn antigravity_root_from_transcript(path: &Path) -> Option<PathBuf> {
    antigravity_conversation_id(path)?;
    path.ancestors().nth(5).map(Path::to_path_buf)
}

fn antigravity_relative_ok(relative: &Path) -> bool {
    let mut it = relative.components();
    matches!(
        (
            it.next(),
            it.next(),
            it.next(),
            it.next(),
            it.next(),
            it.next()
        ),
        (
            Some(Component::Normal(brain)),
            Some(Component::Normal(id)),
            Some(Component::Normal(sg)),
            Some(Component::Normal(logs)),
            Some(Component::Normal(file)),
            None
        ) if brain == "brain"
            && valid_antigravity_id(id).is_some()
            && sg == ".system_generated"
            && logs == "logs"
            && file == "transcript_full.jsonl"
    )
}

#[derive(Debug, Clone)]
pub struct SourceFileInfo {
    pub path: PathBuf,
    pub len: u64,
    pub mtime_ms: i64,
    pub dev: u64,
    pub ino: u64,
}

/// Encode the existing JSONL file observation used by catalog and snapshot comparisons.
pub fn revision4(info: &SourceFileInfo) -> String {
    format!("{}:{}:{}:{}", info.len, info.mtime_ms, info.dev, info.ino)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ObservationChange {
    Unchanged,
    Grew,
    Changed,
}

pub(crate) fn compare_observation(
    observed: &SourceFileInfo,
    current: &SourceFileInfo,
) -> ObservationChange {
    if current.dev != observed.dev || current.ino != observed.ino || current.len < observed.len {
        ObservationChange::Changed
    } else if current.len > observed.len {
        ObservationChange::Grew
    } else if current.mtime_ms != observed.mtime_ms {
        ObservationChange::Changed
    } else {
        ObservationChange::Unchanged
    }
}

#[derive(Debug)]
pub struct OpenedSource {
    pub file: File,
    pub info: SourceFileInfo,
}
#[derive(Debug, Clone)]
pub struct ScanError {
    pub path: PathBuf,
    pub kind: io::ErrorKind,
}
#[derive(Debug, Default)]
pub struct ScanOutcome {
    pub files: Vec<SourceFileInfo>,
    pub complete: bool,
    pub truncated: bool,
    pub next_after: Option<PathBuf>,
    pub errors: Vec<ScanError>,
}
#[derive(Debug, thiserror::Error)]
pub enum SourceError {
    #[error("source is outside enabled roots")]
    OutsideRoot,
    #[error("source is not a regular file owned by this user")]
    UnsafeFile,
    #[error("source IO: {0}")]
    Io(#[from] io::Error),
}
struct Root {
    path: PathBuf,
    fd: OwnedFd,
}
pub struct SourceRoots {
    roots: Vec<Root>,
    layout: JsonlLayout,
}
impl SourceRoots {
    pub fn new(paths: &[PathBuf]) -> io::Result<Self> {
        Self::with_layout(paths, JsonlLayout::AnyJsonl)
    }

    pub(crate) fn with_layout(paths: &[PathBuf], layout: JsonlLayout) -> io::Result<Self> {
        let mut roots = Vec::with_capacity(paths.len());
        for path in paths {
            // Configured root symlinks are resolved once; every child is walked by held dirfd.
            let canonical = fs::canonicalize(path)?;
            let fd = openat(
                rustix::fs::CWD,
                canonical.as_path(),
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
                Mode::empty(),
            )
            .map_err(io::Error::from)?;
            let st = fstat(&fd).map_err(io::Error::from)?;
            if FileType::from_raw_mode(st.st_mode) != FileType::Directory
                || st.st_uid != rustix::process::geteuid().as_raw()
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "source root must be a current-user directory",
                ));
            }
            roots.push(Root {
                path: canonical,
                fd,
            });
        }
        roots.sort_by(|a, b| a.path.cmp(&b.path));
        let mut filtered = Vec::with_capacity(roots.len());
        for root in roots {
            if !filtered
                .iter()
                .any(|parent: &Root| root.path.starts_with(&parent.path))
            {
                filtered.push(root);
            }
        }
        Ok(Self {
            roots: filtered,
            layout,
        })
    }

    fn allow_dir(&self, depth: usize, name: &OsStr) -> bool {
        match self.layout {
            JsonlLayout::AnyJsonl => true,
            JsonlLayout::AntigravityRoot => match depth {
                0 => name == "brain",
                1 => valid_antigravity_id(name).is_some(),
                2 => name == ".system_generated",
                3 => name == "logs",
                _ => false,
            },
        }
    }

    fn allow_file(&self, depth: usize, name: &OsStr) -> bool {
        match self.layout {
            JsonlLayout::AnyJsonl => Path::new(name).extension() == Some(OsStr::new("jsonl")),
            JsonlLayout::AntigravityRoot => depth == 4 && name == "transcript_full.jsonl",
        }
    }

    pub fn scan(&self, cancel: &AtomicBool, max_entries: usize) -> ScanOutcome {
        self.scan_from(cancel, max_entries, None)
    }
    /// Yields only regular *.jsonl files (or the canonical transcript_full.jsonl under Antigravity brain roots).
    pub fn scan_from(
        &self,
        cancel: &AtomicBool,
        max_entries: usize,
        after: Option<&Path>,
    ) -> ScanOutcome {
        let mut out = ScanOutcome::default();
        let scan = ScanCtx {
            after,
            limit: max_entries.max(1),
            cancel,
        };
        for root in &self.roots {
            if cancel.load(Ordering::Relaxed) {
                break;
            }
            if let Err(kind) = self.walk_dir(&root.fd, &root.path, 0, &scan, &mut out) {
                out.errors.push(ScanError {
                    path: root.path.clone(),
                    kind,
                });
            }
            if out.truncated {
                break;
            }
        }
        if out.truncated {
            out.next_after = out.files.last().map(|file| file.path.clone());
        } else {
            out.complete = !cancel.load(Ordering::Relaxed) && out.errors.is_empty();
        }
        out
    }
    fn walk_dir(
        &self,
        fd: &OwnedFd,
        dir: &Path,
        depth: usize,
        scan: &ScanCtx<'_>,
        out: &mut ScanOutcome,
    ) -> Result<(), io::ErrorKind> {
        if scan.cancel.load(Ordering::Relaxed) {
            return Ok(());
        }
        let mut entries = Vec::new();
        let iter = Dir::read_from(fd).map_err(|e| e.kind())?;
        for item in iter {
            match item {
                Ok(entry) => entries.push(entry.file_name().to_bytes().to_vec()),
                Err(e) => out.errors.push(ScanError {
                    path: dir.to_owned(),
                    kind: e.kind(),
                }),
            }
        }
        entries.sort_unstable();
        for name in entries {
            if scan.cancel.load(Ordering::Relaxed) {
                return Ok(());
            }
            if name == b"." || name == b".." {
                continue;
            }
            let name = OsString::from_vec(name);
            let path = dir.join(&name);
            let stat = match statat(fd, &name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(stat) => stat,
                Err(e) => {
                    out.errors.push(ScanError {
                        path,
                        kind: e.kind(),
                    });
                    continue;
                }
            };
            match FileType::from_raw_mode(stat.st_mode) {
                FileType::Directory
                    if self.allow_dir(depth, &name)
                        && scan
                            .after
                            .is_none_or(|a| path.as_path() > a || a.starts_with(&path)) =>
                {
                    let child = match openat(
                        fd,
                        &name,
                        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
                        Mode::empty(),
                    ) {
                        Ok(child) => child,
                        Err(e) => {
                            out.errors.push(ScanError {
                                path,
                                kind: e.kind(),
                            });
                            continue;
                        }
                    };
                    let child_stat = match fstat(&child) {
                        Ok(stat) => stat,
                        Err(e) => {
                            out.errors.push(ScanError {
                                path,
                                kind: e.kind(),
                            });
                            continue;
                        }
                    };
                    if child_stat.st_uid != rustix::process::geteuid().as_raw() {
                        out.errors.push(ScanError {
                            path,
                            kind: io::ErrorKind::PermissionDenied,
                        });
                        continue;
                    }
                    self.walk_dir(&child, &path, depth + 1, scan, out)?;
                    if out.truncated || scan.cancel.load(Ordering::Relaxed) {
                        return Ok(());
                    }
                }
                FileType::RegularFile
                    if scan.after.is_none_or(|a| path.as_path() > a)
                        && self.allow_file(depth, &name) =>
                {
                    if out.files.len() == scan.limit {
                        out.truncated = true;
                        return Ok(());
                    }
                    match self.open(&path) {
                        Ok(opened) => out.files.push(opened.info),
                        Err(e) => out.errors.push(ScanError {
                            path,
                            kind: match e {
                                SourceError::Io(e) => e.kind(),
                                _ => io::ErrorKind::PermissionDenied,
                            },
                        }),
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
    pub fn open(&self, path: &Path) -> Result<OpenedSource, SourceError> {
        for root in &self.roots {
            let Ok(relative) = path.strip_prefix(&root.path) else {
                continue;
            };
            if relative
                .components()
                .any(|c| !matches!(c, std::path::Component::Normal(_)))
            {
                return Err(SourceError::OutsideRoot);
            }
            if self.layout == JsonlLayout::AntigravityRoot && !antigravity_relative_ok(relative) {
                return Err(SourceError::OutsideRoot);
            }
            let mut current = File::from(dup_fd(&root.fd)?);
            let parts: Vec<_> = relative.components().collect();
            if parts.is_empty() {
                return Err(SourceError::UnsafeFile);
            }
            for (index, component) in parts.iter().enumerate() {
                let final_part = index + 1 == parts.len();
                let flags = OFlags::RDONLY
                    | OFlags::CLOEXEC
                    | OFlags::NOFOLLOW
                    | if final_part {
                        OFlags::empty()
                    } else {
                        OFlags::DIRECTORY
                    };
                let fd = openat(&current, component.as_os_str(), flags, Mode::empty())
                    .map_err(io::Error::from)?;
                let st = fstat(&fd).map_err(io::Error::from)?;
                if st.st_uid != rustix::process::geteuid().as_raw() {
                    return Err(SourceError::UnsafeFile);
                }
                let ty = FileType::from_raw_mode(st.st_mode);
                if (final_part && ty != FileType::RegularFile)
                    || (!final_part && ty != FileType::Directory)
                {
                    return Err(SourceError::UnsafeFile);
                }
                current = File::from(fd);
            }
            let st = fstat(&current).map_err(io::Error::from)?;
            let mtime_ms = st
                .st_mtime
                .saturating_mul(1000)
                .saturating_add((st.st_mtime_nsec / 1_000_000) as i64);
            return Ok(OpenedSource {
                file: current,
                info: SourceFileInfo {
                    path: path.to_owned(),
                    len: st.st_size.max(0) as u64,
                    mtime_ms,
                    dev: st.st_dev as u64,
                    ino: st.st_ino as u64,
                },
            });
        }
        Err(SourceError::OutsideRoot)
    }
}
struct ScanCtx<'a> {
    after: Option<&'a Path>,
    limit: usize,
    cancel: &'a AtomicBool,
}

fn dup_fd(fd: &OwnedFd) -> io::Result<OwnedFd> {
    rustix::io::fcntl_dupfd_cloexec(fd, 0).map_err(io::Error::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn antigravity_layout_admits_only_canonical_transcript_full() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("antigravity-cli");
        let brain = root.join("brain");
        let conv = "a1b2c3d4-0000-4000-8000-000000000001";
        let logs = brain.join(conv).join(".system_generated/logs");
        fs::create_dir_all(logs.join("chunks/transcript_full")).unwrap();
        fs::create_dir_all(logs.join("chunks/transcript")).unwrap();
        fs::create_dir_all(brain.join(conv).join(".system_generated/steps/1")).unwrap();
        fs::create_dir_all(brain.join(conv).join("scratch")).unwrap();
        fs::create_dir_all(brain.join("bad dir").join(".system_generated/logs")).unwrap();
        fs::create_dir_all(root.join("conversations")).unwrap();

        let canonical = logs.join("transcript_full.jsonl");
        fs::write(&canonical, b"{}\n").unwrap();
        fs::write(logs.join("transcript.jsonl"), b"{}\n").unwrap();
        fs::write(logs.join("chunks/transcript_full/00000000.jsonl"), b"{}\n").unwrap();
        fs::write(logs.join("chunks/transcript/00000000.jsonl"), b"{}\n").unwrap();
        fs::write(
            brain
                .join(conv)
                .join(".system_generated/steps/1/output.txt"),
            b"x",
        )
        .unwrap();
        fs::write(brain.join(conv).join("scratch/notes.jsonl"), b"{}\n").unwrap();
        fs::write(brain.join("stray.jsonl"), b"{}\n").unwrap();
        fs::write(root.join("history.jsonl"), b"{}\n").unwrap();
        fs::write(root.join("conversations/foo.jsonl"), b"{}\n").unwrap();
        fs::write(
            brain
                .join("bad dir")
                .join(".system_generated/logs/transcript_full.jsonl"),
            b"{}\n",
        )
        .unwrap();

        let roots =
            SourceRoots::with_layout(std::slice::from_ref(&root), JsonlLayout::AntigravityRoot)
                .unwrap();
        let outcome = roots.scan(&AtomicBool::new(false), 100);
        assert!(outcome.complete);
        assert!(outcome.errors.is_empty());
        let expected = fs::canonicalize(&canonical).unwrap();
        let paths: Vec<_> = outcome.files.iter().map(|f| f.path.clone()).collect();
        assert_eq!(paths, std::slice::from_ref(&expected));
        assert_eq!(
            antigravity_conversation_id(&expected).as_deref(),
            Some(conv)
        );
        let canon_root = fs::canonicalize(&root).unwrap();
        assert_eq!(
            antigravity_root_from_transcript(&expected).as_deref(),
            Some(canon_root.as_path())
        );

        let canon_brain = canon_root.join("brain");
        assert!(matches!(
            roots.open(
                &canon_brain
                    .join(conv)
                    .join(".system_generated/logs/transcript.jsonl")
            ),
            Err(SourceError::OutsideRoot)
        ));
        assert!(matches!(
            roots.open(
                &canon_brain
                    .join(conv)
                    .join(".system_generated/logs/chunks/transcript_full/00000000.jsonl")
            ),
            Err(SourceError::OutsideRoot)
        ));
        assert!(matches!(
            roots.open(&canon_root.join("history.jsonl")),
            Err(SourceError::OutsideRoot)
        ));
        assert!(roots.open(&expected).is_ok());
    }
}
