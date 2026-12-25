//! The state directory, held open by a descriptor: each file of the state is read, written,
//! renamed, removed, listed and synced relative to it (`openat`, `renameat`, `unlinkat`,
//! `fstatat`, `mkdirat`, `fdopendir`, `fsync`, `flock`), never by a path from the process's
//! working directory or root. So the directory can be opened first and every other access to the
//! file system given up, as under Capsicum's capability mode, and the state still works.
//!
//! Every name is relative to the directory and may not leave it: a name with a root, a `..` or a
//! `.` in it is refused. Nor is any symbolic link under the directory followed: a name is
//! walked one component at a time, so that each call is given a single component under a
//! directory descriptor. Each directory on the way is opened from the last, and the last
//! component opened, with `O_NOFOLLOW`; on Linux by `openat2` with `RESOLVE_BENEATH |
//! RESOLVE_NO_SYMLINKS` too, with nothing opened if the kernel has no `openat2`, and on FreeBSD
//! with `O_RESOLVE_BENEATH` too. Stats are `AT_SYMLINK_NOFOLLOW`, and renames and removals of
//! a last component never follow it.
//! A link met on the way is an error, [`is_symlink_refused`], whatever it points at; renaming
//! over a link or removing one replaces or removes the link itself, never what it points at.
//! Only the directory itself, when [`StateDir::open`] opens it by its path, may be reached
//! through a link.
//!
//! What the state keeps is its owner's alone: each file is made readable and writable by its
//! owner only, and each directory usable by its owner only, whatever the umask, and
//! [`StateDir::owner_only`] takes away from the directory and what is under it any access that
//! others have been given.

use std::ffi::OsStr;
use std::io::Read;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::path::{Component, Path};
use std::sync::Arc;

use rustix::fs::{AtFlags, FileType, Mode, OFlags};
use rustix::io::Errno;

/// A directory held open, that the state's files are kept in.
#[derive(Clone, Debug)]
pub struct StateDir(Arc<OwnedFd>);

fn outside() -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidInput, "outside the state directory")
}

const SYMLINK: &str = "a symbolic link in the state directory, which is not followed";

fn symlink(name: &Path) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("{}: {SYMLINK}", name.display()))
}

/// Whether `x` is the error for a symbolic link met under the state directory.
pub fn is_symlink_refused(x: &std::io::Error) -> bool {
    x.kind() == std::io::ErrorKind::InvalidInput && x.to_string().ends_with(SYMLINK)
}

/// `name`, if it names something under the directory without leaving it.
fn checked(name: &Path) -> std::io::Result<&Path> {
    if name.as_os_str().is_empty() || name.components().any(|c| !matches!(c, Component::Normal(_))) {
        return Err(outside());
    }
    Ok(name)
}

fn is_dir(fd: BorrowedFd<'_>) -> std::io::Result<()> {
    if FileType::from_raw_mode(rustix::fs::fstat(fd)?.st_mode) != FileType::Directory {
        return Err(std::io::Error::new(std::io::ErrorKind::NotADirectory, "not a directory"));
    }
    Ok(())
}

const DIR: OFlags = OFlags::RDONLY.union(OFlags::DIRECTORY).union(OFlags::CLOEXEC);

/// The mode of a file of the state: its owner's to read and write, no one else's.
const FILE_MODE: Mode = Mode::from_bits_truncate(0o600);
/// The mode of a directory of the state: its owner's alone.
const DIR_MODE: Mode = Mode::from_bits_truncate(0o700);
/// [`DIR_MODE`] as [`std::os::unix::fs::DirBuilderExt::mode`] takes it, a `u32` everywhere.
const DIR_BITS: u32 = 0o700;

/// Whether a mode lets anyone in but the owner.
fn others_let_in(mode: impl Into<u32>) -> bool {
    mode.into() & 0o077 != 0
}

/// What `fd` is open on, made `mode` if it lets anyone in but its owner; by the descriptor, not
/// a name, so it is the very file that was opened.
fn tighten(fd: BorrowedFd<'_>, mode: Mode) -> std::io::Result<()> {
    if others_let_in(rustix::fs::fstat(fd)?.st_mode) {
        rustix::fs::fchmod(fd, mode)?;
    }
    Ok(())
}

/// The one component `c` under `at`, opened with `flags`, not following a link: on Linux by
/// `openat2` with `RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS` as well as `O_NOFOLLOW`, and nothing
/// opened if the kernel has no `openat2`.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn open_step(at: BorrowedFd<'_>, c: &OsStr, flags: OFlags, mode: Mode) -> rustix::io::Result<OwnedFd> {
    use rustix::fs::ResolveFlags;
    let resolve = ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS;
    rustix::fs::openat2(at, c, flags | OFlags::NOFOLLOW | OFlags::CLOEXEC, mode, resolve)
}

/// The one component `c` under `at`, opened with `flags` and `O_NOFOLLOW`, and on FreeBSD
/// `O_RESOLVE_BENEATH` as well.
#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn open_step(at: BorrowedFd<'_>, c: &OsStr, flags: OFlags, mode: Mode) -> rustix::io::Result<OwnedFd> {
    let flags = flags | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    #[cfg(target_os = "freebsd")]
    let flags = flags | OFlags::RESOLVE_BENEATH;
    rustix::fs::openat(at, c, flags, mode)
}

/// `c` under `at` opened by [`open_step`]; a link there is refused as one, under whichever error
/// the system gives for it (`ELOOP` on Linux, `EMLINK` on FreeBSD).
fn open_nofollow(
    at: BorrowedFd<'_>,
    c: &OsStr,
    flags: OFlags,
    mode: Mode,
    name: &Path,
) -> std::io::Result<OwnedFd> {
    match open_step(at, c, flags, mode) {
        Ok(fd) => Ok(fd),
        Err(Errno::NOSYS) => Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "openat2 is not available, and the state directory is not opened without it",
        )),
        Err(x @ (Errno::LOOP | Errno::MLINK | Errno::NOTDIR)) => {
            match rustix::fs::statat(at, c, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(st) if FileType::from_raw_mode(st.st_mode) == FileType::Symlink => {
                    Err(symlink(name))
                }
                _ => Err(x.into()),
            }
        }
        Err(x) => Err(x.into()),
    }
}

/// A directory reached under the state directory, or the state directory itself.
struct At<'a> {
    root: BorrowedFd<'a>,
    sub: Option<OwnedFd>,
}

impl AsFd for At<'_> {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.sub.as_ref().map_or(self.root, |d| d.as_fd())
    }
}

impl StateDir {
    /// The directory at `path`, made first if it is not there. This is the one step that names a
    /// path; see [`StateDir::from_fd`] for a directory opened by the caller.
    /// The directory, if it is made, is its owner's alone; those it is under, made as need be,
    /// are made as [`std::fs::create_dir_all`] makes them.
    pub fn create(path: impl AsRef<Path>) -> std::io::Result<StateDir> {
        use std::os::unix::fs::DirBuilderExt;
        let path = path.as_ref();
        if let Some(up) = path.parent().filter(|up| !up.as_os_str().is_empty()) {
            std::fs::create_dir_all(up)?;
        }
        match std::fs::DirBuilder::new().mode(DIR_BITS).create(path) {
            Err(x) if x.kind() == std::io::ErrorKind::AlreadyExists => {}
            r => r?,
        }
        StateDir::open(path)
    }

    /// The directory at `path`, which must be there.
    pub fn open(path: impl AsRef<Path>) -> std::io::Result<StateDir> {
        let fd = rustix::fs::openat(rustix::fs::CWD, path.as_ref(), DIR, Mode::empty())?;
        Ok(StateDir(Arc::new(fd)))
    }

    /// A directory the caller has opened already, as a sandboxed process does before it gives up
    /// its other access to the file system.
    pub fn from_fd(fd: impl Into<OwnedFd>) -> std::io::Result<StateDir> {
        let fd = fd.into();
        is_dir(fd.as_fd())?;
        Ok(StateDir(Arc::new(fd)))
    }

    /// The directory `dirs` lead to, each opened from the last without following a link, and
    /// made first if `make`; `name` is what they are part of, for errors.
    fn descend<'a>(
        &self,
        dirs: impl IntoIterator<Item = &'a OsStr>,
        make: bool,
        name: &Path,
    ) -> std::io::Result<At<'_>> {
        let mut at = At { root: self.0.as_fd(), sub: None };
        for c in dirs {
            if make {
                match rustix::fs::mkdirat(&at, c, DIR_MODE) {
                    Ok(()) | Err(Errno::EXIST) => {}
                    Err(x) => return Err(x.into()),
                }
            }
            at.sub = Some(open_nofollow(at.as_fd(), c, DIR, Mode::empty(), name)?);
        }
        Ok(at)
    }

    /// The directory `name` is in, reached without following a link, and its last component.
    fn split<'n>(&self, name: &'n Path) -> std::io::Result<(At<'_>, &'n OsStr)> {
        let name = checked(name)?;
        let mut cs: Vec<&OsStr> = name.components().map(|c| c.as_os_str()).collect();
        let last = cs.pop().ok_or_else(outside)?;
        Ok((self.descend(cs, false, name)?, last))
    }

    /// The file `name` opened with `flags`, made with `mode` if `flags` say so; a link is not
    /// followed, nor made through.
    fn file(&self, name: &Path, flags: OFlags, mode: Mode) -> std::io::Result<std::fs::File> {
        let (at, last) = self.split(name)?;
        Ok(std::fs::File::from(open_nofollow(at.as_fd(), last, flags, mode, name)?))
    }

    /// The directory `name` under this one, or this one if `name` is empty.
    fn sub(&self, name: &Path) -> std::io::Result<OwnedFd> {
        if name.as_os_str().is_empty() {
            return open_nofollow(self.0.as_fd(), OsStr::new("."), DIR, Mode::empty(), name);
        }
        let name = checked(name)?;
        let at = self.descend(name.components().map(|c| c.as_os_str()), false, name)?;
        match at.sub {
            Some(fd) => Ok(fd),
            None => Err(outside()),
        }
    }

    /// What is named `name`, not following a link; a link is refused.
    fn stat(&self, name: &Path) -> std::io::Result<rustix::fs::Stat> {
        let (at, last) = self.split(name)?;
        let st = rustix::fs::statat(&at, last, AtFlags::SYMLINK_NOFOLLOW)?;
        if FileType::from_raw_mode(st.st_mode) == FileType::Symlink {
            return Err(symlink(name));
        }
        Ok(st)
    }

    /// All of the file `name`.
    pub fn read(&self, name: impl AsRef<Path>) -> std::io::Result<Vec<u8>> {
        let mut out = Vec::new();
        self.file(name.as_ref(), OFlags::RDONLY, Mode::empty())?.read_to_end(&mut out)?;
        Ok(out)
    }

    /// Whether there is anything named `name`; a link there is refused, not taken for what it
    /// points at.
    pub fn exists(&self, name: impl AsRef<Path>) -> std::io::Result<bool> {
        match self.stat(name.as_ref()) {
            Ok(_) => Ok(true),
            Err(x) if x.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(x) => Err(x),
        }
    }

    /// The length of the file `name`.
    pub fn len(&self, name: impl AsRef<Path>) -> std::io::Result<u64> {
        Ok(self.stat(name.as_ref())?.st_size as u64)
    }

    /// A new file `name`, for writing, readable and writable by its owner only; it may not be
    /// there already, not even as a link.
    pub fn create_new(&self, name: impl AsRef<Path>) -> std::io::Result<std::fs::File> {
        let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL;
        self.file(name.as_ref(), flags, FILE_MODE)
    }

    /// The file `name` for reading and writing, made if it is not there; readable and writable by
    /// its owner only, made so if it was there and let others in.
    pub fn read_write(&self, name: impl AsRef<Path>) -> std::io::Result<std::fs::File> {
        let flags = OFlags::RDWR | OFlags::CREATE;
        let f = self.file(name.as_ref(), flags, FILE_MODE)?;
        tighten(f.as_fd(), FILE_MODE)?;
        Ok(f)
    }

    /// Take away any access others have to the directory, and to each directory and file under
    /// it: a directory becomes its owner's alone and a file its owner's to read and write. Each
    /// is changed through a descriptor opened on it, the directory itself through the one held;
    /// a link is neither followed nor changed, nor is anything that is not a file or directory.
    pub fn owner_only(&self) -> std::io::Result<()> {
        tighten(self.0.as_fd(), DIR_MODE)?;
        owner_only_under(self.sub(Path::new(""))?, "")
    }

    /// The file `name`, which must be there, for writing over.
    pub fn write_over(&self, name: impl AsRef<Path>) -> std::io::Result<std::fs::File> {
        self.file(name.as_ref(), OFlags::WRONLY, Mode::empty())
    }

    /// Rename `from` to `to`, in place of anything `to` there was, a link too.
    pub fn rename(&self, from: impl AsRef<Path>, to: impl AsRef<Path>) -> std::io::Result<()> {
        let (fa, fl) = self.split(from.as_ref())?;
        let (ta, tl) = self.split(to.as_ref())?;
        Ok(rustix::fs::renameat(&fa, fl, &ta, tl)?)
    }

    /// Remove the file `name`; a link is removed itself.
    pub fn remove(&self, name: impl AsRef<Path>) -> std::io::Result<()> {
        let (at, last) = self.split(name.as_ref())?;
        Ok(rustix::fs::unlinkat(&at, last, AtFlags::empty())?)
    }

    /// Make the directory `name` and those it is under, as need be; nothing if `name` is empty.
    pub fn create_dirs(&self, name: impl AsRef<Path>) -> std::io::Result<()> {
        let name = name.as_ref();
        if name.as_os_str().is_empty() {
            return Ok(());
        }
        let name = checked(name)?;
        self.descend(name.components().map(|c| c.as_os_str()), true, name)?;
        Ok(())
    }

    /// Sync the directory `name` under this one, or this one if `name` is empty, so that what
    /// was renamed or removed in it is on disk.
    pub fn sync(&self, name: impl AsRef<Path>) -> std::io::Result<()> {
        Ok(rustix::fs::fsync(self.sub(name.as_ref())?)?)
    }

    /// The directory opened anew and locked for as long as what is returned is held, so that one
    /// holder at a time has it. Another open of the directory, not this descriptor, so that the
    /// lock goes when it is dropped, whoever else holds this one.
    pub fn lock(&self) -> std::io::Result<std::fs::File> {
        let f = std::fs::File::from(self.sub(Path::new(""))?);
        f.try_lock().map_err(|x| match x {
            std::fs::TryLockError::Error(x) => x,
            std::fs::TryLockError::WouldBlock => std::io::ErrorKind::WouldBlock.into(),
        })?;
        Ok(f)
    }

    /// The files under the directory, at any depth, by their names relative to it. A link is
    /// listed as a file, not followed; reading it is refused.
    pub fn files(&self) -> std::io::Result<Vec<String>> {
        let mut out = Vec::new();
        walk(self.sub(Path::new(""))?, "", &mut out)?;
        Ok(out)
    }
}

/// The files under `dir`, whose name is `rel`.
fn walk(dir: OwnedFd, rel: &str, out: &mut Vec<String>) -> std::io::Result<()> {
    let mut subs = Vec::new();
    // A descriptor of its own for the listing, so that the walk opens nothing by name to list.
    for x in rustix::fs::Dir::new(rustix::io::dup(&dir)?)? {
        let x = x?;
        let c = x.file_name().to_bytes();
        if c == b"." || c == b".." {
            continue;
        }
        let c = <OsStr as std::os::unix::ffi::OsStrExt>::from_bytes(c).to_owned();
        let kind = match x.file_type() {
            FileType::Unknown => {
                FileType::from_raw_mode(rustix::fs::statat(&dir, &c, AtFlags::SYMLINK_NOFOLLOW)?.st_mode)
            }
            k => k,
        };
        let s = c.to_string_lossy();
        let name = if rel.is_empty() { s.into_owned() } else { format!("{rel}/{s}") };
        if kind == FileType::Directory {
            subs.push((c, name));
        } else {
            out.push(name);
        }
    }
    for (c, name) in subs {
        let fd = open_nofollow(dir.as_fd(), &c, DIR, Mode::empty(), Path::new(&name))?;
        walk(fd, &name, out)?;
    }
    Ok(())
}

/// What is under `dir`, whose name is `rel`, made its owner's alone as [`StateDir::owner_only`]
/// makes it.
fn owner_only_under(dir: OwnedFd, rel: &str) -> std::io::Result<()> {
    for x in rustix::fs::Dir::new(rustix::io::dup(&dir)?)? {
        let x = x?;
        let c = x.file_name().to_bytes();
        if c == b"." || c == b".." {
            continue;
        }
        let c = <OsStr as std::os::unix::ffi::OsStrExt>::from_bytes(c).to_owned();
        let st = rustix::fs::statat(&dir, &c, AtFlags::SYMLINK_NOFOLLOW)?;
        let s = c.to_string_lossy();
        let name = if rel.is_empty() { s.into_owned() } else { format!("{rel}/{s}") };
        match FileType::from_raw_mode(st.st_mode) {
            FileType::Directory => {
                let fd = open_nofollow(dir.as_fd(), &c, DIR, Mode::empty(), Path::new(&name))?;
                tighten(fd.as_fd(), DIR_MODE)?;
                owner_only_under(fd, &name)?;
            }
            FileType::RegularFile if others_let_in(st.st_mode) => {
                // Not to block, should it be something else by the time it is opened.
                let flags = OFlags::RDONLY | OFlags::NONBLOCK;
                let fd = open_nofollow(dir.as_fd(), &c, flags, Mode::empty(), Path::new(&name))?;
                if FileType::from_raw_mode(rustix::fs::fstat(&fd)?.st_mode) == FileType::RegularFile {
                    tighten(fd.as_fd(), FILE_MODE)?;
                }
            }
            _ => {}
        }
    }
    Ok(())
}

impl AsFd for StateDir {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.0.as_fd()
    }
}

/// `name` with `.tmp` after it.
pub(crate) fn tmp_name(name: &Path) -> std::path::PathBuf {
    let mut tmp = name.as_os_str().to_owned();
    tmp.push(OsStr::new(".tmp"));
    tmp.into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_may_not_leave_the_directory() {
        for bad in ["", "/etc/passwd", "../x", "a/../../x", "./x"] {
            assert!(checked(Path::new(bad)).is_err(), "{bad:?}");
        }
        for good in ["x", "a/b/c.bin", ".sealing", "state.sealed.tmp"] {
            assert!(checked(Path::new(good)).is_ok(), "{good:?}");
        }
    }
}
