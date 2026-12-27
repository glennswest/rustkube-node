//! No log fills its volume (#493): every node service's log directory and
//! `/var/log/pods` are held under a cap, the oldest files deleted first.
//!
//! **Why.** forge1's kubelet log could not be written for hours: its volume
//! has 53.5 MiB, and stormd keeps files by *count*. One live file, three
//! rotations and five finished runs of 8 MiB each may be 72 MiB, so the volume
//! filled inside the limits. And once full it stayed full, because nothing
//! deletes for want of room.
//!
//! **Whose directories.** Each node service's stormd log directory: those the
//! boot units name ([`node_logs::log_dirs`]), and every directory under the
//! host's `/logs`, where a static pod's service (the apiserver) has its volume
//! too. Whatever limits a service's own stormd was given, these hold.
//!
//! **What is done**, every [`INTERVAL`], in this order:
//!
//! 1. *Rotate* (services): a live file larger than [`LIVE_MAX`], or whose
//!    first line is older than [`DAILY`], becomes `<proc>.1.log`. stormd opens
//!    the file by name for each write, so a rename loses no line. Pods' files
//!    are rotated by size in [`crate::container_logs`], whose writer holds the
//!    file open.
//! 2. *Keep a few* (services): per process the newest [`KEEP`] rotations and
//!    the newest [`KEEP`] finished runs.
//! 3. *Cap*: over the cap, files are deleted oldest first, never a live one.
//!    The cap is [`FS_PERCENT`] of the directory's filesystem, and for a
//!    service at most `--node-log-max-size`. That leaves the live files room to
//!    grow between two passes. Only if the live files alone are over it are
//!    they emptied, the largest first.
//! 4. *Warn* at [`WARN_PERCENT`] of the filesystem used, once until it falls:
//!    before it is full, and about whatever filled it.
//!
//! A file whose name is not a log's (`.cloudid`) is never touched or counted.

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use tracing::{info, warn};

use crate::node_logs::{self, Kind};

/// How often every directory is looked at. A live file would have to grow by
/// a quarter of its volume within this to fill it.
pub const INTERVAL: Duration = Duration::from_secs(30);
/// `--node-log-max-size`'s default: the most one service's logs take.
pub const DEFAULT_MAX_SIZE: u64 = 40 << 20;
/// The most of its filesystem a log directory takes. Below stormblock's
/// `VolumeFilling` (80 %).
pub const FS_PERCENT: u64 = 75;
/// Filesystem use worth a warning.
pub const WARN_PERCENT: u64 = 80;
/// A service's live file is rotated past this, if its stormd did not.
pub const LIVE_MAX: u64 = 8 << 20;
/// A service's live file is rotated when its first line is older than this.
pub const DAILY: chrono::Duration = chrono::Duration::hours(24);
/// Rotations, and finished runs, kept per process.
pub const KEEP: usize = 5;

/// One log file.
#[derive(Debug, Clone)]
struct File {
    path: PathBuf,
    size: u64,
    modified: SystemTime,
    live: bool,
}

fn file(path: PathBuf, live: bool) -> Option<File> {
    // Not followed: a link is not a log file of this directory.
    let m = std::fs::symlink_metadata(&path).ok().filter(|m| m.is_file())?;
    Some(File { size: m.len(), modified: m.modified().unwrap_or(SystemTime::UNIX_EPOCH), path, live })
}

/// What a pass over one directory did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Done {
    pub rotated: usize,
    pub deleted: usize,
    pub emptied: usize,
    /// Bytes deleted or emptied.
    pub freed: u64,
}

/// The cap of a directory on a filesystem of `fs_total` bytes (`None`: not
/// known), for a service also at most `max`.
pub fn cap(fs_total: Option<u64>, max: Option<u64>) -> Option<u64> {
    let share = fs_total.filter(|t| *t > 0).map(|t| t / 100 * FS_PERCENT);
    match (share, max) {
        (Some(s), Some(m)) => Some(s.min(m)),
        (s, m) => s.or(m),
    }
}

/// Delete `files` that are not live, oldest first, until all are at most
/// `cap`; then empty live ones, the largest first.
fn enforce(mut files: Vec<File>, cap: u64, done: &mut Done) {
    let mut total: u64 = files.iter().map(|f| f.size).sum();
    files.sort_by(|a, b| a.modified.cmp(&b.modified).then_with(|| a.path.cmp(&b.path)));
    for f in files.iter().filter(|f| !f.live) {
        if total <= cap {
            return;
        }
        if remove(f, done) {
            total -= f.size;
        }
    }
    files.sort_by_key(|f| std::cmp::Reverse(f.size));
    for f in files.iter().filter(|f| f.live) {
        if total <= cap {
            return;
        }
        // Its writer appends, so its next line is at the start.
        match std::fs::OpenOptions::new().write(true).open(&f.path).and_then(|h| h.set_len(0)) {
            Ok(()) => {
                warn!(path = %f.path.display(), bytes = f.size, "live log emptied: the live logs alone are over their directory's cap");
                total -= f.size;
                done.emptied += 1;
                done.freed += f.size;
            }
            Err(e) => warn!(path = %f.path.display(), "live log over its directory's cap not emptied: {e}"),
        }
    }
}

fn remove(f: &File, done: &mut Done) -> bool {
    match std::fs::remove_file(&f.path) {
        Ok(()) => {
            done.deleted += 1;
            done.freed += f.size;
            true
        }
        // Its writer rotated or pruned it meanwhile.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
        Err(e) => {
            warn!(path = %f.path.display(), "old log not deleted: {e}");
            false
        }
    }
}

/// The time a stormd log file's first line carries.
fn first_line_time(path: &Path) -> Option<chrono::DateTime<chrono::Utc>> {
    use std::io::Read;
    let mut head = Vec::new();
    std::fs::File::open(path).ok()?.take(64).read_to_end(&mut head).ok()?;
    let text = String::from_utf8_lossy(&head);
    let t = chrono::DateTime::parse_from_rfc3339(text.split([' ', '\n']).next()?).ok()?;
    Some(t.with_timezone(&chrono::Utc))
}

/// A stormd log directory's files, by process.
fn stormd_files(dir: &Path) -> BTreeMap<String, Vec<(Kind, PathBuf)>> {
    let mut out: BTreeMap<String, Vec<(Kind, PathBuf)>> = BTreeMap::new();
    for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        if let Some((proc_name, kind)) = e.file_name().to_str().and_then(node_logs::classify) {
            out.entry(proc_name).or_default().push((kind, e.path()));
        }
    }
    out
}

/// One pass over a node service's stormd log directory.
pub fn tidy_service(dir: &Path, cap: Option<u64>, now: chrono::DateTime<chrono::Utc>) -> Done {
    let mut done = Done::default();
    for (proc_name, files) in stormd_files(dir) {
        let Some((_, live)) = files.iter().find(|(k, _)| *k == Kind::Live) else { continue };
        let size = std::fs::symlink_metadata(live).map(|m| m.len()).unwrap_or(0);
        let old = || first_line_time(live).is_some_and(|t| now.signed_duration_since(t) >= DAILY);
        if size == 0 || (size <= LIVE_MAX && !old()) {
            continue;
        }
        // `.N` becomes `.N+1`, the highest first, then the live file `.1`.
        let mut rotations: Vec<(u32, &PathBuf)> =
            files.iter().filter_map(|(k, p)| if let Kind::Rotation(n) = k { Some((*n, p)) } else { None }).collect();
        rotations.sort_by_key(|r| std::cmp::Reverse(r.0));
        for (n, p) in rotations {
            let _ = std::fs::rename(p, dir.join(format!("{proc_name}.{}.log", n.saturating_add(1))));
        }
        match std::fs::rename(live, dir.join(format!("{proc_name}.1.log"))) {
            Ok(()) => done.rotated += 1,
            Err(e) => warn!(path = %live.display(), "log not rotated: {e}"),
        }
    }
    let mut left = Vec::new();
    for files in stormd_files(dir).into_values() {
        let (mut rotations, mut runs) = (Vec::new(), Vec::new());
        for (kind, path) in files {
            match kind {
                Kind::Live => left.extend(file(path, true)),
                Kind::Rotation(n) => rotations.push((n, path)),
                Kind::Failed(run) | Kind::Exited(run) => runs.push((run, path)),
            }
        }
        rotations.sort();
        runs.sort_by(|a, b| b.cmp(a));
        let newest_first = [
            rotations.into_iter().map(|r| r.1).collect::<Vec<_>>(),
            runs.into_iter().map(|r| r.1).collect(),
        ];
        for paths in newest_first {
            for (i, f) in paths.into_iter().enumerate().filter_map(|(i, p)| Some((i, file(p, false)?))) {
                if i < KEEP || !remove(&f, &mut done) {
                    left.push(f);
                }
            }
        }
    }
    if let Some(cap) = cap {
        enforce(left, cap, &mut done);
    }
    done
}

/// One pass over `/var/log/pods`: each container's newest run is live, its
/// earlier runs and every rotation may go.
pub fn tidy_pods(root: &Path, cap: Option<u64>) -> Done {
    let mut done = Done::default();
    let Some(cap) = cap else { return done };
    let mut files = Vec::new();
    for pod in std::fs::read_dir(root).into_iter().flatten().flatten() {
        for container in std::fs::read_dir(pod.path()).into_iter().flatten().flatten() {
            let dir = container.path();
            let live = crate::container_logs::runs(&dir).last().map(|n| format!("{n}.log"));
            for e in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
                let name = e.file_name().to_string_lossy().into_owned();
                let is_run = name.split_once(".log").is_some_and(|(n, _)| n.parse::<u32>().is_ok());
                if is_run {
                    files.extend(file(e.path(), Some(&name) == live.as_ref()));
                }
            }
        }
    }
    enforce(files, cap, &mut done);
    done
}

/// Every node service's log directory, by service: the boot units' and those
/// under the host's `/logs`, each directory once.
pub fn service_dirs(host_root: &Path) -> BTreeMap<String, PathBuf> {
    let mut out = BTreeMap::new();
    let mut seen = HashSet::new();
    let mut add = |name: String, dir: PathBuf| {
        if let Some(real) = dir.canonicalize().ok().filter(|d| d.is_dir()) {
            if seen.insert(real) {
                out.insert(name, dir);
            }
        }
    };
    for (name, dir) in node_logs::log_dirs(host_root) {
        add(name, dir);
    }
    for e in std::fs::read_dir(host_root.join("logs")).into_iter().flatten().flatten() {
        add(e.file_name().to_string_lossy().into_owned(), e.path());
    }
    out
}

/// Percent used of a filesystem of `total` bytes with `available` left.
fn used_percent((total, available): (u64, u64)) -> u64 {
    if total == 0 {
        return 0;
    }
    total.saturating_sub(available).saturating_mul(100) / total
}

fn fs_of(dir: &Path) -> Option<(u64, u64)> {
    crate::node_status::statvfs_bytes(dir.to_str()?)
}

/// The directories already warned about, and those whose cap was logged.
#[derive(Debug, Default)]
pub struct Warned(HashSet<PathBuf>, HashSet<PathBuf>);

impl Warned {
    /// Whether `dir` at `used` percent is to be warned about now: once, until
    /// it has fallen a little below (the filesystem's own reserve counts as
    /// used, so the cap's share is not what is read back).
    fn now(&mut self, dir: &Path, used: u64) -> bool {
        if used >= WARN_PERCENT {
            return self.0.insert(dir.to_path_buf());
        }
        if used + 2 < WARN_PERCENT && self.0.remove(dir) {
            info!(path = %dir.display(), used_percent = used, "log volume has room again");
        }
        false
    }
}

/// One pass over every service's directory and the pods'.
pub fn pass(host_root: &Path, pods: &Path, max: u64, warned: &mut Warned) {
    let now = chrono::Utc::now();
    let mut dirs: Vec<(String, PathBuf, bool)> =
        service_dirs(host_root).into_iter().map(|(name, dir)| (name, dir, false)).collect();
    dirs.push(("pods".into(), pods.to_path_buf(), true));
    for (name, dir, is_pods) in dirs {
        let before = fs_of(&dir);
        let total = before.map(|b| b.0);
        let limit = cap(total, (!is_pods).then_some(max));
        let done = if is_pods { tidy_pods(&dir, limit) } else { tidy_service(&dir, limit, now) };
        // Once per directory: what holds it, for whoever asks why a log went.
        if let Some(limit) = limit.filter(|_| warned.1.insert(dir.clone())) {
            info!(service = %name, path = %dir.display(), cap_bytes = limit, volume_bytes = total, "log directory held under a cap");
        }
        if done.deleted + done.emptied > 0 {
            info!(
                service = %name, path = %dir.display(), deleted = done.deleted, emptied = done.emptied,
                rotated = done.rotated, freed_bytes = done.freed, used_percent_before = before.map(used_percent),
                "old logs deleted"
            );
        }
        if let Some(used) = fs_of(&dir).map(used_percent) {
            if warned.now(&dir, used) {
                warn!(
                    service = %name, path = %dir.display(), used_percent = used,
                    "log volume is filling, and not with logs this kubelet may delete"
                );
            }
        }
    }
}

/// [`pass`] for ever, every [`INTERVAL`].
pub async fn monitor(host_root: PathBuf, pods: PathBuf, max: u64) {
    let mut warned = Warned::default();
    loop {
        let (h, p) = (host_root.clone(), pods.clone());
        warned = tokio::task::spawn_blocking(move || {
            pass(&h, &p, max, &mut warned);
            warned
        })
        .await
        .unwrap_or_default();
        tokio::time::sleep(INTERVAL).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: &str = "2026-12-27T02:00:00Z";
    const MIB: u64 = 1 << 20;

    fn now() -> chrono::DateTime<chrono::Utc> {
        NOW.parse().unwrap()
    }

    /// A log file of `size` bytes whose first line is at `first`, last
    /// written `age` seconds ago.
    fn put(dir: &Path, name: &str, size: u64, first: &str, age: u64) {
        std::fs::create_dir_all(dir).unwrap();
        let p = dir.join(name);
        std::fs::write(&p, format!("{first} stdout info hello\n")).unwrap();
        let f = std::fs::OpenOptions::new().write(true).open(&p).unwrap();
        f.set_len(size).unwrap();
        f.set_modified(SystemTime::now() - Duration::from_secs(age)).unwrap();
    }

    fn names(dir: &Path) -> Vec<String> {
        let mut v: Vec<String> =
            std::fs::read_dir(dir).unwrap().flatten().map(|e| e.file_name().to_string_lossy().into_owned()).collect();
        v.sort();
        v
    }

    fn total(dir: &Path) -> u64 {
        std::fs::read_dir(dir).unwrap().flatten().map(|e| e.metadata().unwrap().len()).sum()
    }

    /// forge1's directory as its stormd listed it on 2026-12-27: full, every
    /// file within stormd's own limits.
    #[test]
    fn forge1s_full_volume_is_brought_under_the_cap_oldest_first() {
        let t = tempfile::tempdir().unwrap();
        let d = t.path();
        let recent = "2026-12-26T15:53:02.294Z";
        put(d, "kubelet.20261220T160144.exited.log", 7_550_945, recent, 4 * 86_400);
        put(d, "kubelet.20261222T131450.exited.log", 6_905_946, recent, 3 * 86_400);
        put(d, "kubelet.20261223T132556.exited.log", 3_644_173, recent, 2 * 86_400);
        put(d, "kubelet.20261224T143129.exited.log", 7_189_354, recent, 86_400);
        put(d, "kubelet.20261225T154118.exited.log", 5_246_976, recent, 36_000);
        put(d, "kubelet.3.log", 8_388_702, recent, 5 * 86_400);
        put(d, "kubelet.2.log", 8_388_799, recent, 90_000);
        put(d, "kubelet.1.log", 8_388_660, recent, 80_000);
        put(d, "kubelet.log", 1_273_856, recent, 0);
        std::fs::write(d.join(".cloudid"), "709de717").unwrap();
        let fs = 56_098_816; // 53.5 MiB
        let c = cap(Some(fs), Some(DEFAULT_MAX_SIZE)).unwrap();
        assert!(total(d) > c);
        let done = tidy_service(d, Some(c), now());
        assert!(total(d) <= c + 8, "{} over {c}", total(d));
        assert!(total(d) * 100 / fs < WARN_PERCENT);
        assert_eq!((done.deleted, done.emptied, done.rotated), (2, 0, 0), "{done:?}");
        let left = names(d);
        for gone in ["kubelet.3.log", "kubelet.20261220T160144.exited.log"] {
            assert!(!left.contains(&gone.to_string()), "{gone} is the oldest: {left:?}");
        }
        assert!(left.contains(&"kubelet.log".to_string()) && left.contains(&".cloudid".to_string()), "{left:?}");
        assert_eq!(tidy_service(d, Some(c), now()), Done::default(), "nothing more to do");
    }

    #[test]
    fn a_live_log_is_rotated_by_size_and_daily_and_no_line_is_lost() {
        let t = tempfile::tempdir().unwrap();
        let d = t.path();
        put(d, "big.log", LIVE_MAX + 1, "2026-12-27T01:00:00Z", 0);
        put(d, "big.1.log", 10, "2026-12-26T20:00:00Z", 60);
        put(d, "quiet.log", 100, "2026-12-26T01:59:00Z", 0);
        put(d, "fresh.log", 100, "2026-12-26T02:01:00Z", 0);
        std::fs::write(d.join("odd.log"), "no time here\n").unwrap();
        let done = tidy_service(d, Some(40 * MIB), now());
        assert_eq!((done.rotated, done.deleted), (2, 0), "{done:?}");
        assert_eq!(names(d), ["big.1.log", "big.2.log", "fresh.log", "odd.log", "quiet.1.log"]);
        assert_eq!(std::fs::metadata(d.join("big.1.log")).unwrap().len(), LIVE_MAX + 1);
        assert_eq!(std::fs::metadata(d.join("big.2.log")).unwrap().len(), 10);
    }

    #[test]
    fn a_few_rotations_and_runs_are_kept_per_process() {
        let t = tempfile::tempdir().unwrap();
        let d = t.path();
        for n in 1..=8 {
            put(d, &format!("a.{n}.log"), 10, NOW, n * 60);
            put(d, &format!("a.2026122{n}T000000.failed.log"), 10, NOW, (10 - n) * 60);
        }
        put(d, "b.7.log", 10, NOW, 0);
        assert_eq!(tidy_service(d, Some(MIB), now()).deleted, 6);
        let left = names(d);
        assert_eq!(left.iter().filter(|n| n.contains("failed")).count(), KEEP);
        assert!(left.contains(&"a.5.log".into()) && !left.contains(&"a.6.log".into()), "the newest stay: {left:?}");
        assert!(left.contains(&"a.20261228T000000.failed.log".into()) && !left.contains(&"a.20261223T000000.failed.log".into()));
        assert!(left.contains(&"b.7.log".into()), "another process's own count: {left:?}");
    }

    /// Several live files over the cap by themselves: the largest is emptied,
    /// and a writer that appends goes on at its start.
    #[test]
    fn live_logs_alone_over_the_cap_are_emptied_largest_first() {
        let t = tempfile::tempdir().unwrap();
        let d = t.path();
        put(d, "a.log", 600, NOW, 0);
        put(d, "b.log", 500, NOW, 0);
        put(d, "b.1.log", 50, NOW, 9);
        let done = tidy_service(d, Some(700), now());
        assert_eq!((done.deleted, done.emptied, done.freed), (1, 1, 650));
        assert_eq!(std::fs::metadata(d.join("a.log")).unwrap().len(), 0);
        assert_eq!(std::fs::metadata(d.join("b.log")).unwrap().len(), 500);
    }

    #[test]
    fn pods_lose_rotations_and_earlier_runs_first() {
        let t = tempfile::tempdir().unwrap();
        let c1 = t.path().join("default_web_u1/web");
        let c2 = t.path().join("default_db_u2/db");
        put(&c1, "0.log", 100, NOW, 500);
        put(&c1, "1.log.20261226-010101.gz", 100, NOW, 400);
        put(&c1, "1.log", 100, NOW, 900);
        put(&c2, "0.log", 100, NOW, 1000);
        put(&c2, "notes.txt", 100, NOW, 2000);
        assert_eq!(tidy_pods(t.path(), Some(400)), Done::default());
        assert_eq!(tidy_pods(t.path(), Some(300)).deleted, 1);
        assert_eq!(names(&c1), ["1.log", "1.log.20261226-010101.gz"], "the earlier run went");
        assert_eq!(names(&c2), ["0.log", "notes.txt"], "the oldest file is live, and stays");
        assert_eq!(tidy_pods(t.path(), Some(200)).deleted, 1);
        assert_eq!(names(&c1), ["1.log"]);
    }

    #[test]
    fn the_cap_is_a_share_of_the_volume_and_at_most_the_flag() {
        assert_eq!(cap(Some(1000), Some(900)), Some(750));
        assert_eq!(cap(Some(1000), Some(500)), Some(500));
        assert_eq!(cap(Some(1000), None), Some(750));
        assert_eq!(cap(None, Some(500)), Some(500));
        assert_eq!(cap(Some(0), None), None, "nothing known: nothing deleted");
    }

    /// The apiserver's is a static pod's: no boot unit names it, `/logs` does.
    #[test]
    fn every_services_directory_is_found_once() {
        let t = tempfile::tempdir().unwrap();
        let r = t.path();
        std::fs::create_dir_all(r.join("etc/stormpump/boot.d")).unwrap();
        std::fs::write(
            r.join("etc/stormpump/boot.d/30-kube"),
            "volume nl /logs/rustkube-node\nspec kube-node-agent\n  mount nl /var/log/stormd\n",
        )
        .unwrap();
        for d in ["l/rustkube-node", "l/rustkube-apiserver"] {
            std::fs::create_dir_all(r.join(d)).unwrap();
        }
        std::os::unix::fs::symlink("l", r.join("logs")).unwrap();
        let dirs = service_dirs(r);
        assert_eq!(dirs.keys().collect::<Vec<_>>(), ["kube-node-agent", "rustkube-apiserver"]);
        assert!(service_dirs(&r.join("none")).is_empty());
    }

    /// One pass finds a service's directory and rotates its day-old log.
    #[test]
    fn a_pass_covers_the_services_and_the_pods() {
        let t = tempfile::tempdir().unwrap();
        let svc = t.path().join("logs/stormlb");
        put(&svc, "stormlb.log", 100, "2020-01-01T00:00:00Z", 0);
        let mut seen = Warned::default();
        pass(t.path(), &t.path().join("pods"), DEFAULT_MAX_SIZE, &mut seen);
        assert!(seen.1.contains(&svc), "its cap is logged: {seen:?}");
        assert_eq!(names(&svc), ["stormlb.1.log"]);
    }

    #[test]
    fn a_filling_volume_is_warned_of_once_until_it_has_room() {
        let mut w = Warned::default();
        let d = Path::new("/logs/x");
        assert!(!w.now(d, 79));
        assert!(w.now(d, 80));
        assert!(!w.now(d, 95), "said already");
        assert!(!w.now(d, 78), "not yet back");
        assert!(!w.now(d, 80));
        assert!(!w.now(d, 75));
        assert!(w.now(d, 81), "filling again");
        assert_eq!(used_percent((1000, 200)), 80);
        assert_eq!(used_percent((0, 0)), 0);
    }
}
