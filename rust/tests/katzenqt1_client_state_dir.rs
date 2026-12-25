//! The state through its directory held open: once the directory is opened, nothing of the state
//! is reached by a path, so it works the same when the directory has been moved, and in a process
//! that can no longer name paths at all, as under Capsicum's capability mode.

#![cfg(feature = "std")]

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use pigeonhole_protocols::protocols::katzenqt1::client::Files;
use pigeonhole_protocols::protocols::katzenqt1::client::sealed_file::{MAGIC, write_in_place_at};
use pigeonhole_protocols::protocols::katzenqt1::client::state_dir::StateDir;
use pigeonhole_protocols::protocols::katzenqt1::client::store::{Options, Store, StoreError, StoreFiles};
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

/// Symbolic links under the state directory, each set to reach something outside it: none is
/// followed, and what is outside is neither read nor written.
mod symlinks {
    use super::*;
    use pigeonhole_protocols::protocols::katzenqt1::client::state_dir::is_symlink_refused;
    use std::os::unix::fs::symlink;
    use std::path::PathBuf;

    const OUTSIDE: &[u8] = b"outside the state directory";

    /// A state directory, and beside it a directory `outside` holding the file `secret`.
    struct Setup {
        _root: tempfile::TempDir,
        at: PathBuf,
        outside: PathBuf,
        dir: StateDir,
    }

    fn setup() -> Setup {
        let root = tmp();
        let (at, outside) = (root.path().join("state"), root.path().join("outside"));
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("secret"), OUTSIDE).unwrap();
        let dir = StateDir::create(&at).unwrap();
        Setup { _root: root, at, outside, dir }
    }

    impl Setup {
        /// Nothing outside was written: `secret` is all there is there, as it was.
        fn untouched(&self) {
            let mut names: Vec<_> = std::fs::read_dir(&self.outside)
                .unwrap()
                .map(|e| e.unwrap().file_name().into_string().unwrap())
                .collect();
            names.sort();
            assert_eq!(names, ["secret"]);
            assert_eq!(std::fs::read(self.outside.join("secret")).unwrap(), OUTSIDE);
        }
    }

    fn refused<T: std::fmt::Debug>(r: std::io::Result<T>) {
        match r {
            Err(x) => assert!(is_symlink_refused(&x), "not refused as a link: {x}"),
            Ok(v) => panic!("followed a link: {v:?}"),
        }
    }

    /// Every way a file of the state is reached, on a link at `name`: none follows it.
    fn none_follow(s: &Setup, name: &str) {
        refused(s.dir.read(name));
        refused(s.dir.exists(name));
        refused(s.dir.len(name));
        refused(s.dir.write_over(name));
        refused(s.dir.read_write(name));
        assert!(s.dir.create_new(name).is_err());
        let files = StoreFiles::in_dir(s.dir.clone(), None);
        refused(files.read(name));
        s.untouched();
    }

    #[test]
    fn a_link_to_an_absolute_path_outside() {
        let s = setup();
        symlink(s.outside.join("secret"), s.at.join("abs")).unwrap();
        none_follow(&s, "abs");
        // Written in place, the link is replaced; what it pointed at is not written.
        write_in_place_at(&s.dir, Path::new("abs"), b"in place", false).unwrap();
        assert_eq!(std::fs::read(s.at.join("abs")).unwrap(), b"in place");
        assert!(!std::fs::symlink_metadata(s.at.join("abs")).unwrap().is_symlink());
        s.untouched();
    }

    #[test]
    fn a_relative_link_up_and_out() {
        let s = setup();
        symlink("../outside/secret", s.at.join("rel")).unwrap();
        none_follow(&s, "rel");
        // Removed, the link goes, and not what it points at.
        s.dir.remove("rel").unwrap();
        s.untouched();
    }

    #[test]
    fn a_dangling_link() {
        let s = setup();
        symlink(s.outside.join("made"), s.at.join("dangling")).unwrap();
        none_follow(&s, "dangling");
        assert!(!s.outside.join("made").exists());
    }

    /// The state file a link to a whole sealed state outside, that would open with the key: the
    /// store does not open it.
    #[test]
    fn a_linked_state_file() {
        let s = setup();
        {
            let mut st = Store::open(&s.outside, opts(Some(key()))).unwrap();
            fill(&mut st);
        }
        let kept = std::fs::read(s.outside.join("state.sealed")).unwrap();
        symlink(s.outside.join("state.sealed"), s.at.join("state.sealed")).unwrap();
        match Store::open_dir(s.dir.clone(), opts(Some(key()))) {
            Err(StoreError::Other(x)) => assert!(x.contains("symbolic link"), "{x}"),
            Err(x) => panic!("{x}"),
            Ok(_) => panic!("opened the state outside"),
        }
        assert_eq!(std::fs::read(s.outside.join("state.sealed")).unwrap(), kept);
        // Unsealed, the database is not opened through a link either.
        let plain = setup();
        symlink(plain.outside.join("secret"), plain.at.join("state.redb")).unwrap();
        assert!(Store::open_dir(plain.dir.clone(), opts(None)).is_err());
        plain.untouched();
    }

    /// A link planted where the temporary file of a write in place goes: the link is removed and
    /// the file made in its place, and what it pointed at is not written.
    #[test]
    fn a_link_planted_at_the_temporary_name() {
        let s = setup();
        symlink(s.outside.join("secret"), s.at.join("state.sealed.tmp")).unwrap();
        assert!(s.dir.create_new("state.sealed.tmp").is_err());
        s.untouched();
        let mut st = Store::open_dir(s.dir.clone(), opts(Some(key()))).unwrap();
        fill(&mut st);
        drop(st);
        assert!(std::fs::read(s.at.join("state.sealed")).unwrap().starts_with(MAGIC));
        assert!(!s.at.join("state.sealed.tmp").exists());
        s.untouched();
    }

    /// A directory under the state a link to one outside: nothing is written into it, made in it,
    /// read from it or listed from it.
    #[test]
    fn a_linked_subdirectory() {
        let s = setup();
        symlink(&s.outside, s.at.join("attachments")).unwrap();
        let mut st = Store::open_dir(s.dir.clone(), opts(None)).unwrap();
        let state = State { me: "alice".into(), chats: Vec::new() };
        let r = StepResult {
            files: vec![FileWrite { file: ATTACHMENT.into(), bytes: FILE.to_vec() }],
            ..StepResult::default()
        };
        match st.commit(&state, &r) {
            Err(StoreError::Other(x)) => assert!(x.contains("symbolic link"), "{x}"),
            r => panic!("{r:?}"),
        }
        refused(s.dir.read("attachments/secret"));
        refused(s.dir.create_dirs("attachments/g"));
        refused(write_in_place_at(&s.dir, Path::new("attachments/new"), b"x", false));
        refused(s.dir.remove("attachments/secret"));
        refused(s.dir.rename("attachments/secret", "taken"));
        refused(s.dir.sync("attachments"));
        refused(st.files().read("attachments/secret"));
        assert_eq!(st.files().remove("attachments/secret").map_err(|x| is_symlink_refused(&x)), Err(true));
        drop(st);
        // Listed, the link is a name, not a directory walked into; sealing the state does not
        // read through it.
        assert!(s.dir.files().unwrap().contains(&"attachments".to_string()));
        assert!(Store::reseal_dir(&s.dir, key()).is_err());
        s.untouched();
    }

    /// A file, then a link swapped in for it between one use and the next: the next is refused.
    /// And a directory swapped for a link the same way.
    #[test]
    fn a_link_swapped_in_after_a_check() {
        let s = setup();
        std::fs::write(s.at.join("f"), b"inside").unwrap();
        assert!(s.dir.exists("f").unwrap());
        assert_eq!(s.dir.len("f").unwrap(), 6);
        std::fs::remove_file(s.at.join("f")).unwrap();
        symlink(s.outside.join("secret"), s.at.join("f")).unwrap();
        refused(s.dir.read("f"));
        refused(s.dir.write_over("f"));
        s.untouched();

        s.dir.create_dirs("a/b").unwrap();
        assert!(s.dir.exists("a/b").unwrap());
        std::fs::remove_dir(s.at.join("a/b")).unwrap();
        std::fs::remove_dir(s.at.join("a")).unwrap();
        symlink(&s.outside, s.at.join("a")).unwrap();
        refused(write_in_place_at(&s.dir, Path::new("a/b/f"), b"x", false));
        refused(s.dir.create_dirs("a/b"));
        s.untouched();
    }
}
