//! The state through its directory held open: once the directory is opened, nothing of the state
//! is reached by a path, so it works the same when the directory has been moved, and in a process
//! that can no longer name paths at all, as under Capsicum's capability mode.

#![cfg(feature = "std")]

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use pigeonhole_protocols::protocols::katzenqt1::client::Files;
use pigeonhole_protocols::protocols::katzenqt1::client::sealed_file::{MAGIC, write_in_place_at};
use pigeonhole_protocols::protocols::katzenqt1::client::state_dir::StateDir;
use pigeonhole_protocols::protocols::katzenqt1::client::store::{Options, Store, StoreError};
use pigeonhole_protocols::protocols::katzenqt1::engine::{
    Changes, Chat, FileWrite, Line, State, StepResult,
};
use pigeonhole_protocols::secret::Secret;

const WORDS: &str = "meet me by the old mill";
const FILE: &[u8] = b"the contents of an attachment";
const ATTACHMENT: &str = "attachments/g/a.bin";

fn tmp() -> tempfile::TempDir {
    tempfile::TempDir::new_in(
        std::env::var("TMPDIR")
            .unwrap_or_else(|_| format!("{}/scratch/tmp", std::env::var("HOME").unwrap())),
    )
    .unwrap()
}

fn key() -> Secret {
    Secret::new(&[1; 32])
}

fn opts(key: Option<Secret>) -> Options {
    Options { no_sync: false, key }
}

/// Saves a chat with one line, and a file.
fn fill(st: &mut Store) {
    let state = State {
        me: "alice".into(),
        chats: vec![Chat {
            id: "g".into(),
            name: "friends".into(),
            log: vec![Line { id: 0, text: WORDS.into(), ..Line::default() }],
            ..Chat::default()
        }],
    };
    let r = StepResult {
        files: vec![FileWrite { file: ATTACHMENT.into(), bytes: FILE.to_vec() }],
        changes: Changes {
            chats: BTreeSet::from(["g".to_string()]),
            lines: BTreeMap::from([("g".to_string(), BTreeSet::from([0]))]),
            ..Changes::default()
        },
        ..StepResult::default()
    };
    st.commit(&state, &r).unwrap();
}

/// What the store holds is what [`fill`] saved.
fn holds_what_was_filled(st: &mut Store) {
    let state = st.load("bob").unwrap();
    assert_eq!(state.me, "alice");
    assert_eq!(state.chats[0].log[0].text, WORDS);
    assert_eq!(st.files().read(ATTACHMENT).unwrap(), FILE);
}

/// Everything the state does, all through `dir`: a plain store filled, sealed in place, opened
/// with its key, one store at a time, a file written in place and one removed.
fn exercise(dir: &StateDir) {
    {
        let mut st = Store::open_dir(dir.clone(), opts(None)).unwrap();
        fill(&mut st);
        holds_what_was_filled(&mut st);
    }
    assert!(matches!(Store::open_dir(dir.clone(), opts(Some(key()))), Err(StoreError::Unsealed)));
    Store::reseal_dir(dir, key()).unwrap();
    assert!(!dir.exists("state.redb").unwrap());
    assert!(!dir.exists(".sealing").unwrap());
    assert!(dir.read(ATTACHMENT).unwrap().starts_with(MAGIC));
    {
        let mut st = Store::open_dir(dir.clone(), opts(Some(key()))).unwrap();
        holds_what_was_filled(&mut st);
        assert!(matches!(
            Store::open_dir(dir.clone(), opts(Some(key()))),
            Err(StoreError::Other(_))
        ));
        fill(&mut st);
        st.files().remove(ATTACHMENT).unwrap();
        assert!(!dir.exists(ATTACHMENT).unwrap());
    }
    assert!(matches!(Store::open_dir(dir.clone(), opts(None)), Err(StoreError::Locked)));
    write_in_place_at(dir, Path::new("notes"), b"kept", false).unwrap();
    assert_eq!(dir.read("notes").unwrap(), b"kept");
    let mut names = dir.files().unwrap();
    names.sort();
    assert_eq!(names, ["notes", "state.sealed"]);
}

/// The directory renamed away after it is opened, and another made where it was: the state is
/// all in the one that was opened, and nothing is in the other.
#[test]
fn the_state_follows_its_directory_not_its_path() {
    let root = tmp();
    let (at, moved) = (root.path().join("state"), root.path().join("moved"));
    let dir = StateDir::create(&at).unwrap();
    std::fs::rename(&at, &moved).unwrap();
    std::fs::create_dir(&at).unwrap();
    exercise(&dir);
    assert_eq!(std::fs::read_dir(&at).unwrap().count(), 0);
    assert!(std::fs::read(moved.join("state.sealed")).unwrap().starts_with(MAGIC));
    assert_eq!(std::fs::read(moved.join("notes")).unwrap(), b"kept");
}

/// A name that would leave the directory is refused.
#[test]
fn a_name_may_not_leave_the_directory() {
    let root = tmp();
    let dir = StateDir::create(root.path().join("state")).unwrap();
    for bad in ["../escaped", "/tmp/escaped", ""] {
        assert!(write_in_place_at(&dir, Path::new(bad), b"x", true).is_err(), "{bad:?}");
    }
    assert!(!root.path().join("escaped").exists());
    let st = Store::open_dir(dir, opts(None)).unwrap();
    assert!(st.files().read("../state/state.redb").is_err());
}

/// A file that is not a directory is not taken for one.
#[test]
fn only_a_directory_is_a_state_directory() {
    let root = tmp();
    let f = root.path().join("file");
    std::fs::write(&f, b"").unwrap();
    assert!(StateDir::from_fd(std::fs::File::open(&f).unwrap()).is_err());
    assert!(StateDir::from_fd(std::fs::File::open(root.path()).unwrap()).is_ok());
}

/// In Capsicum's capability mode, where no path can be named, the state works through the
/// directory opened before it was entered. The test runs itself again as a child process, which
/// enters capability mode, since a process cannot leave it.
#[cfg(target_os = "freebsd")]
#[test]
fn in_capability_mode_the_state_works_through_its_directory() {
    const CHILD: &str = "PH_CAPSICUM_STATE_DIR";
    if let Some(at) = std::env::var_os(CHILD) {
        let dir = StateDir::from_fd(std::fs::File::open(&at).unwrap()).unwrap();
        assert_eq!(unsafe { libc::cap_enter() }, 0, "cap_enter");
        // Paths are refused from here on.
        assert!(std::fs::File::open(&at).is_err());
        assert!(StateDir::open(&at).is_err());
        exercise(&dir);
        return;
    }
    let root = tmp();
    let at = root.path().join("state");
    std::fs::create_dir(&at).unwrap();
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "in_capability_mode_the_state_works_through_its_directory",
            "--test-threads=1",
            "--nocapture",
        ])
        .env(CHILD, &at)
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "the child failed: {said}");
    assert!(said.contains("1 passed"), "the child ran no test: {said}");
    assert!(std::fs::read(at.join("state.sealed")).unwrap().starts_with(MAGIC));
    assert_eq!(std::fs::read(at.join("notes")).unwrap(), b"kept");
}
