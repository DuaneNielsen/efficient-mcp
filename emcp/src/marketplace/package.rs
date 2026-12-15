use super::*;
use std::io::{Cursor, Read, Write};
use zip::{ZipArchive, ZipWriter, write::SimpleFileOptions};

const MAX_FILES: usize = 512;
const MANIFEST: &str = ".claude-plugin/plugin.json";

#[derive(Default)]
pub(crate) struct Package {
    pub files: BTreeMap<String, (Vec<u8>, bool)>,
    bytes: usize,
}

fn valid_path(path: &str) -> bool {
    path.len() <= 1024
        && !path.contains([':', '\\'])
        && !path.chars().any(char::is_control)
        && path
            .split('/')
            .all(|part| !matches!(part, "" | "." | ".." | ".git" | ".env"))
}

impl Package {
    fn add(&mut self, name: String, source: impl Read, executable: bool) -> Result<(), Status> {
        if !valid_path(&name) || self.files.contains_key(&name) {
            return Err(Status::BAD_REQUEST);
        }
        let mut data = Vec::new();
        source
            .take((LIMIT - self.bytes + 1) as u64)
            .read_to_end(&mut data)
            .map_err(|_| Status::BAD_REQUEST)?;
        self.bytes += data.len();
        if self.bytes > LIMIT || self.files.len() >= MAX_FILES {
            return Err(Status::PAYLOAD_TOO_LARGE);
        }
        self.files.insert(name, (data, executable));
        Ok(())
    }

    pub fn from_zip(data: &[u8]) -> Result<Self, Status> {
        let mut zip = ZipArchive::new(Cursor::new(data)).map_err(|_| Status::BAD_REQUEST)?;
        if zip.len() > MAX_FILES {
            return Err(Status::PAYLOAD_TOO_LARGE);
        }
        let mut package = Self::default();
        for i in 0..zip.len() {
            let file = zip.by_index(i).map_err(|_| Status::BAD_REQUEST)?;
            if file.is_symlink() || !valid_path(file.name().trim_end_matches('/')) {
                return Err(Status::BAD_REQUEST);
            }
            if file.is_dir() {
                continue;
            }
            let executable = file.unix_mode().unwrap_or_default() & 0o111 != 0;
            package.add(file.name().to_owned(), file, executable)?;
        }
        Ok(package)
    }

    fn walk(&mut self, root: &Path, dir: &Path, depth: usize) -> Result<(), Status> {
        if depth > 32 {
            return Err(Status::BAD_REQUEST);
        }
        for entry in fs::read_dir(dir).map_err(io_error)? {
            let entry = entry.map_err(io_error)?;
            let path = entry.path();
            let name = path
                .strip_prefix(root)
                .unwrap()
                .to_str()
                .ok_or(Status::BAD_REQUEST)?
                .replace(std::path::MAIN_SEPARATOR, "/");
            if !valid_path(&name) {
                return Err(Status::BAD_REQUEST);
            }
            let kind = entry.file_type().map_err(io_error)?;
            if kind.is_dir() {
                self.walk(root, &path, depth + 1)?;
            } else if kind.is_file() {
                #[cfg(unix)]
                let executable = {
                    use std::os::unix::fs::PermissionsExt;
                    entry.metadata().map_err(io_error)?.permissions().mode() & 0o111 != 0
                };
                #[cfg(not(unix))]
                let executable = false;
                self.add(name, fs::File::open(path).map_err(io_error)?, executable)?;
            } else {
                return Err(Status::BAD_REQUEST);
            }
        }
        Ok(())
    }

    pub fn load(path: &Path) -> Result<Self, Status> {
        let meta = fs::symlink_metadata(path).map_err(io_error)?;
        if meta.is_dir() {
            let mut package = Self::default();
            package.walk(path, path, 0)?;
            Ok(package)
        } else if meta.is_file() && meta.len() <= MAX_ZIP as u64 {
            Self::from_zip(&fs::read(path).map_err(io_error)?)
        } else {
            Err(Status::BAD_REQUEST)
        }
    }

    pub(super) fn manifest(&self) -> Result<Manifest, Status> {
        let (bytes, _) = self.files.get(MANIFEST).ok_or(Status::BAD_REQUEST)?;
        let mut m: Manifest = serde_json::from_slice(bytes).map_err(|_| Status::BAD_REQUEST)?;
        if !crate::app::is_kebab(&m.name)
            || m.name.len() > 100
            || m.version.len() > 100
            || semver::Version::parse(&m.version).is_err()
        {
            return Err(Status::BAD_REQUEST);
        }
        for client in ["codex", "antigravity"] {
            if let Some((bytes, _)) = self.files.get(&format!(".{client}-plugin/plugin.json")) {
                let other: Manifest =
                    serde_json::from_slice(bytes).map_err(|_| Status::BAD_REQUEST)?;
                if other.name != m.name || other.version != m.version {
                    return Err(Status::BAD_REQUEST);
                }
            }
        }
        let source: Value = serde_json::from_slice(bytes).map_err(|_| Status::BAD_REQUEST)?;
        for field in [
            "hooks",
            "mcpServers",
            "skills",
            "commands",
            "agents",
            "lspServers",
            "outputStyles",
            "dependencies",
        ] {
            if source.get(field).is_some() {
                m.warnings.push(format!(
                    "Claude {field} configuration is not translated for Codex or Antigravity"
                ));
            }
        }
        for (file, alternative) in [
            (".mcp.json", "mcp_config.json"),
            ("hooks/hooks.json", "hooks.json"),
        ] {
            if self.files.contains_key(file) {
                m.warnings
                    .push(format!("Antigravity ignores {file}. Use {alternative}"));
            }
        }
        Ok(m)
    }

    pub fn zip(&self) -> Result<Vec<u8>, Status> {
        let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
        for (name, (bytes, executable)) in &self.files {
            let options = SimpleFileOptions::default()
                .compression_method(zip::CompressionMethod::Stored)
                .unix_permissions(if *executable { 0o755 } else { 0o644 });
            writer
                .start_file(name, options)
                .map_err(|_| Status::INTERNAL_SERVER_ERROR)?;
            writer.write_all(bytes).map_err(io_error)?;
        }
        Ok(writer
            .finish()
            .map_err(|_| Status::INTERNAL_SERVER_ERROR)?
            .into_inner())
    }
}
