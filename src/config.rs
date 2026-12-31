use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
#[cfg(windows)]
use std::os::windows::fs::MetadataExt;
use std::{
    collections::BTreeMap,
    env,
    fs::{self, File, OpenOptions},
    io::{ErrorKind, Read, Write},
    path::{Path, PathBuf},
};

pub fn home() -> Result<PathBuf> {
    let path = env::home_dir().context("cannot locate your home directory")?;
    ensure!(path.is_absolute(), "use an absolute home directory");
    Ok(path)
}

pub fn folder() -> Result<PathBuf> {
    Ok(home()?.join(".config").join("vapor-grid"))
}

fn verify(meta: &fs::Metadata, mask: u32) -> Result<()> {
    ensure!(
        !meta.is_symlink(),
        "Grid settings cannot use symbolic links"
    );
    #[cfg(unix)]
    {
        // SAFETY: getuid takes no arguments and always returns a uid.
        ensure!(
            meta.uid() == unsafe { libc::getuid() } && meta.mode() & mask == 0,
            "check ownership and permissions"
        );
    }
    #[cfg(windows)]
    {
        let _ = mask;
        ensure!(
            meta.file_attributes() & 0x400 == 0,
            "Grid cannot use a reparse point"
        );
    }
    Ok(())
}

pub fn directory(dir: &Path, private: bool) -> Result<()> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    builder.mode(0o700);
    builder.recursive(true).create(dir)?;
    let m = dir.symlink_metadata()?;
    ensure!(m.is_dir(), "expected a directory");
    verify(&m, if private { 0o077 } else { 0o022 })
        .with_context(|| format!("check {}", dir.display()))
}

fn open(path: &Path, create: bool) -> Result<File> {
    match path.symlink_metadata() {
        Ok(meta) => {
            ensure!(meta.is_file(), "expected a regular file");
            verify(&meta, 0o022)?;
        }
        Err(err) if err.kind() == ErrorKind::NotFound && create => (),
        Err(err) => return Err(err.into()),
    }
    let mut opts = OpenOptions::new();
    #[cfg(unix)]
    opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .mode(0o600);
    let file = opts.read(true).write(create).create(create).open(path)?;
    let meta = file.metadata()?;
    ensure!(meta.is_file(), "expected a regular file");
    verify(&meta, 0o022)?;
    Ok(file)
}

pub fn lock(path: &Path) -> Result<File> {
    let file = open(path, true)?;
    file.lock()?;
    Ok(file)
}

pub fn atomic(path: &Path, data: &[u8]) -> Result<()> {
    let mut file = tempfile::NamedTempFile::new_in(path.parent().context("invalid path")?)?;
    file.write_all(data)?;
    file.persist(path)?;
    Ok(())
}

pub fn lane(s: &str, limit: usize) -> bool {
    (1..=limit).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

pub fn name(s: &str, limit: usize) -> bool {
    s.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric) && lane(s, limit)
}

pub fn digest(value: &impl Serialize) -> String {
    use sha2::{Digest, Sha256};
    format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(value).expect("serializable Grid identity"))
    )
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Check {
    pub cwd: PathBuf,
    pub command: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lane: Option<String>,
    #[serde(default = "default_mem")]
    pub mem: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    #[serde(default)]
    pub accept: bool,
}

fn default_mem() -> f64 {
    2.0
}

impl Check {
    pub fn path(&self) -> Result<PathBuf> {
        if let Ok(tail) = self.cwd.strip_prefix("~") {
            return Ok(home()?.join(tail));
        }
        ensure!(self.cwd.is_absolute(), "use an absolute working directory");
        Ok(self.cwd.clone())
    }
    pub fn validate(&self, id: &str) -> Result<()> {
        ensure!(
            name(id, 80) && self.lane.as_ref().is_none_or(|s| name(s, 80)),
            "use a check and lane name starting with a letter or digit"
        );
        ensure!(
            self.host
                .as_ref()
                .is_none_or(|s| !self.accept && name(s, 253)),
            "use an SSH host alias or accept checks, choose one"
        );
        ensure!(
            self.mem.is_finite() && self.mem > 0.,
            "use a positive number of GB"
        );
        ensure!(
            self.command.first().is_some_and(|s| !s.is_empty())
                && self.command.iter().all(|s| !s.contains('\0')),
            "use -- COMMAND [ARG...]"
        );
        ensure!(
            !self.path()?.as_os_str().as_encoded_bytes().contains(&0),
            "invalid folder"
        );
        Ok(())
    }
}
pub type Checks = BTreeMap<String, Check>;
const LIMIT: u64 = 256 * 1024;

pub fn private_bytes(dir: &Path, name: &str) -> Result<Vec<u8>> {
    let file = open(&dir.join(name), false)?;
    for parent in [dir.parent().unwrap(), dir] {
        let m = parent.symlink_metadata()?;
        ensure!(m.is_dir(), "expected a settings folder");
        verify(&m, 0o022)?;
    }
    let mut bytes = vec![];
    file.take(LIMIT + 1).read_to_end(&mut bytes)?;
    ensure!(bytes.len() as u64 <= LIMIT, "{name} exceeds 256 KB");
    Ok(bytes)
}

fn read(dir: &Path) -> Result<Checks> {
    let map: Checks = serde_json::from_slice(&private_bytes(dir, "checks.json")?)?;
    for (id, check) in &map {
        check.validate(id)?;
    }
    Ok(map)
}

pub fn checks() -> Result<Checks> {
    match read(&folder()?) {
        Err(e)
            if e.downcast_ref::<std::io::Error>()
                .is_some_and(|e| e.kind() == ErrorKind::NotFound) =>
        {
            Ok(Checks::new())
        }
        result => result.context("cannot read checks.json"),
    }
}

pub fn save(id: &str, spec: Check) -> Result<()> {
    spec.validate(id)?;
    let dir = folder()?;
    directory(dir.parent().unwrap(), false)?;
    directory(&dir, false)?;
    let _guard = lock(&dir.join("checks.lock"))?;
    let mut map = checks()?;
    if let Some(old) = map.get_mut(id) {
        // Only an explicit allow or a successful connect can give a local
        // check a remote role. Never change a command or switch its peer.
        let mut updated = old.clone();
        if old.host.is_none() && !old.accept {
            updated.host.clone_from(&spec.host);
            updated.accept = spec.accept;
        }
        if updated != spec {
            bail!(
                "{id} already exists. Choose another name or edit {}",
                dir.join("checks.json").display()
            );
        }
        if *old == spec {
            return Ok(());
        }
    }
    map.insert(id.to_owned(), spec);
    let mut bytes = serde_json::to_vec_pretty(&map)?;
    bytes.push(b'\n');
    ensure!(
        bytes.len() as u64 <= LIMIT,
        "checks.json would exceed 256 KB"
    );
    atomic(&dir.join("checks.json"), &bytes)
}
