//! What the state keeps is its owner's alone: each file it makes is 0600 and each directory 0700
//! whatever the umask, and one found letting others in is made so when the state is opened.

#![cfg(feature = "std")]

use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Mutex;

use pigeonhole_protocols::protocols::katzenqt1::client::sealed_file::write_in_place_at;
use pigeonhole_protocols::protocols::katzenqt1::client::state_dir::StateDir;
use pigeonhole_protocols::protocols::katzenqt1::client::store::{Options, Store};
use pigeonhole_protocols::protocols::katzenqt1::engine::{
    Changes, Chat, FileWrite, Line, State, StepResult,
};
use pigeonhole_protocols::secret::Secret;

const ATTACHMENT: &str = "attachments/g/a.bin";

/// The umask is the process's: one test at a time sets it.
static UMASK: Mutex<()> = Mutex::new(());

/// `f` run with the umask 0, so that only the modes the state asks for are what it gets.
fn with_umask_0<T>(f: impl FnOnce() -> T) -> T {
    let _held = UMASK.lock().unwrap_or_else(|x| x.into_inner());
    // SAFETY: umask only sets the process's file mode creation mask.
    let old = unsafe { libc::umask(0) };
    let out = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
    unsafe { libc::umask(old) };
    out.unwrap_or_else(|x| std::panic::resume_unwind(x))
}

fn tmp() -> tempfile::TempDir {
    tempfile::TempDir::new_in(
        std::env::var("TMPDIR")
            .unwrap_or_else(|_| format!("{}/scratch/tmp", std::env::var("HOME").unwrap())),
    )
    .unwrap()
}

fn opts(key: Option<Secret>) -> Options {
    Options { no_sync: false, key }
}

/// Saves a chat with one line, and a file in directories of its own.
fn fill(st: &mut Store) {
    let state = State {
        me: "alice".into(),
        chats: vec![Chat {
            id: "g".into(),
            log: vec![Line { id: 0, text: "hello".into(), ..Line::default() }],
            ..Chat::default()
        }],
    };
    let r = StepResult {
        files: vec![FileWrite { file: ATTACHMENT.into(), bytes: b"attached".to_vec() }],
        changes: Changes {
            chats: BTreeSet::from(["g".to_string()]),
            lines: BTreeMap::from([("g".to_string(), BTreeSet::from([0]))]),
            ..Changes::default()
        },
        ..StepResult::default()
    };
    st.commit(&state, &r).unwrap();
}

fn mode(p: &Path) -> u32 {
    std::fs::symlink_metadata(p).unwrap().permissions().mode() & 0o7777
}

fn set_mode(p: &Path, m: u32) {
    std::fs::set_permissions(p, std::fs::Permissions::from_mode(m)).unwrap();
}

/// Everything under `dir`, with `dir` itself, by its path relative to `dir` and its mode; links
/// not followed.
fn modes(dir: &Path) -> BTreeMap<String, u32> {
    fn walk(root: &Path, at: &Path, out: &mut BTreeMap<String, u32>) {
        let rel = at.strip_prefix(root).unwrap().to_string_lossy().into_owned();
        out.insert(if rel.is_empty() { ".".into() } else { rel }, mode(at));
        if std::fs::symlink_metadata(at).unwrap().is_dir() {
            for x in std::fs::read_dir(at).unwrap() {
                walk(root, &x.unwrap().path(), out);
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(dir, dir, &mut out);
    out
}

/// Every directory under `dir` is 0700, and every file 0600.
fn owner_only(dir: &Path) {
    for (name, m) in modes(dir) {
        let p = if name == "." { dir.to_path_buf() } else { dir.join(&name) };
        let want = if p.is_dir() { 0o700 } else { 0o600 };
        assert_eq!(m, want, "{name}: {m:o}, not {want:o}");
    }
}

/// A store made afresh, with the umask 0, unsealed and then sealed: all it makes is its owner's
/// alone.
#[test]
fn a_new_state_is_its_owners_alone_whatever_the_umask() {
    with_umask_0(|| {
        let root = tmp();
        let at = root.path().join("state");
        {
            let mut st = Store::open(&at, opts(None)).unwrap();
            fill(&mut st);
        }
        let got = modes(&at);
        assert_eq!(got["."], 0o700);
        assert_eq!(got["state.redb"], 0o600);
        assert_eq!(got["attachments"], 0o700);
        assert_eq!(got["attachments/g"], 0o700);
        assert_eq!(got[ATTACHMENT], 0o600);
        owner_only(&at);

        let dir = StateDir::open(&at).unwrap();
        Store::reseal_dir(&dir, Secret::new(&[1; 32])).unwrap();
        {
            let mut st = Store::open_dir(dir.clone(), opts(Some(Secret::new(&[1; 32])))).unwrap();
            fill(&mut st);
        }
        write_in_place_at(&dir, Path::new("notes"), b"kept", false).unwrap();
        let got = modes(&at);
        assert_eq!(got["state.sealed"], 0o600);
        assert_eq!(got["notes"], 0o600);
        assert!(!got.contains_key("state.redb"));
        owner_only(&at);
    });
}

/// A directory made by [`StateDir::create`] with the umask 0 is 0700; only it, not those it is
/// under, which are made as any other directory.
#[test]
fn a_state_directory_made_is_its_owners_alone() {
    with_umask_0(|| {
        let root = tmp();
        let at = root.path().join("up").join("state");
        StateDir::create(&at).unwrap();
        assert_eq!(mode(&at), 0o700);
        assert_eq!(mode(&root.path().join("up")), 0o777);
    });
}

/// A state found letting others in, a pre-existing 0644 state.redb among it, is made its owner's
/// alone when the store opens; a link in it is not followed, and what it points at is left as
/// it was.
#[test]
fn a_state_found_open_to_others_is_made_its_owners_alone() {
    with_umask_0(|| {
        let root = tmp();
        let at = root.path().join("state");
        {
            let mut st = Store::open(&at, opts(None)).unwrap();
            fill(&mut st);
        }
        let outside = root.path().join("outside");
        std::fs::write(&outside, b"not the state's").unwrap();
        set_mode(&outside, 0o644);
        std::os::unix::fs::symlink(&outside, at.join("link")).unwrap();
        set_mode(&at.join("state.redb"), 0o644);
        set_mode(&at.join(ATTACHMENT), 0o666);
        set_mode(&at.join("attachments/g"), 0o755);
        set_mode(&at, 0o755);

        let st = Store::open(&at, opts(None)).unwrap();
        let got = modes(&at);
        assert_eq!(got["."], 0o700);
        assert_eq!(got["state.redb"], 0o600);
        assert_eq!(got["attachments/g"], 0o700);
        assert_eq!(got[ATTACHMENT], 0o600);
        assert!(std::fs::symlink_metadata(at.join("link")).unwrap().file_type().is_symlink());
        assert_eq!(mode(&outside), 0o644);
        drop(st);

        // The state.redb alone: made so through the descriptor it is opened by.
        std::fs::remove_file(at.join("link")).unwrap();
        set_mode(&at.join("state.redb"), 0o640);
        let dir = StateDir::open(&at).unwrap();
        drop(dir.read_write("state.redb").unwrap());
        assert_eq!(mode(&at.join("state.redb")), 0o600);
        drop(Store::open(&at, opts(None)).unwrap());
        owner_only(&at);
    });
}
