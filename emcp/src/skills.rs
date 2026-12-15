//! Opt-in SEP-2640 snapshots. The wire URI is an index key, never a filesystem path.
use crate::{BuildError, Skill, app::is_kebab, marketplace::Package};
use base64::{Engine, engine::general_purpose::STANDARD};
use rmcp::{ErrorData as McpError, model::*};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::PathBuf};

pub(crate) const EXT: &str = "io.modelcontextprotocol/skills";
const PAGE: usize = 32;

#[derive(Default)]
pub(crate) struct Catalog {
    entries: BTreeMap<String, Value>,
    files: BTreeMap<String, Vec<u8>>,
}

pub(crate) fn skill_md(s: &crate::Skill) -> String {
    let esc = |x: &str| serde_json::to_string(x).unwrap_or_default();
    let name = match serde_yaml_ng::from_str::<Value>(s.name) {
        Ok(Value::String(x)) if x == s.name => x,
        _ => esc(s.name),
    };
    format!(
        "---\nname: {}\ndescription: {}\n---\n\n{}",
        name,
        esc(s.summary),
        s.body
    )
}

fn segment(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
            out.push(b as char)
        } else {
            use std::fmt::Write;
            write!(out, "%{b:02X}").unwrap();
        }
    }
    out
}

fn frontmatter(data: &[u8]) -> Option<Value> {
    let text = std::str::from_utf8(data).ok()?;
    let mut lines = text.lines();
    if lines.next()? != "---" {
        return None;
    }
    let mut yaml = String::new();
    for line in lines {
        if line == "---" {
            return serde_yaml_ng::from_str(&yaml).ok();
        }
        yaml.push_str(line);
        yaml.push('\n');
    }
    None
}

impl Catalog {
    pub fn build(skills: &[Skill], dirs: Vec<(String, PathBuf)>) -> Result<Self, BuildError> {
        let mut cat = Self::default();
        for s in skills {
            let mut pkg = Package::default();
            pkg.files
                .insert("SKILL.md".into(), (skill_md(s).into_bytes(), false));
            cat.insert("", s.name, pkg)?;
        }
        for (prefix, dir) in dirs {
            let invalid = || BuildError::InvalidSkillDirectory(dir.display().to_string());
            let name = dir
                .file_name()
                .and_then(|n| n.to_str())
                .ok_or_else(invalid)?;
            if !dir.is_dir() || (!prefix.is_empty() && !prefix.split('/').all(is_kebab)) {
                return Err(invalid());
            }
            let pkg = Package::load(&dir).map_err(|_| invalid())?;
            cat.insert(&prefix, name, pkg)?;
        }
        Ok(cat)
    }

    fn insert(&mut self, prefix: &str, name: &str, pkg: Package) -> Result<(), BuildError> {
        let invalid = || BuildError::InvalidSkillDirectory(name.into());
        let (doc, _) = pkg.files.get("SKILL.md").ok_or_else(invalid)?;
        let meta = frontmatter(doc).ok_or_else(invalid)?;
        let desc = meta["description"].as_str().ok_or_else(invalid)?;
        if !is_kebab(name)
            || name.len() > 64
            || meta["name"] != name
            || desc.trim().is_empty()
            || desc.chars().count() > 1024
            || doc.len() > 16 * 1024 * 1024
        {
            return Err(invalid());
        }
        let root = if prefix.is_empty() {
            format!("skill://{name}")
        } else {
            format!("skill://{prefix}/{name}")
        };
        let uri = format!("{root}/SKILL.md");
        let mut resources = vec![];
        for (path, (bytes, _)) in pkg.files {
            let encoded = path.split('/').map(segment).collect::<Vec<_>>().join("/");
            let file = format!("{root}/{encoded}");
            resources.push(json!({"uri":file,"size":bytes.len(),"digest":format!("sha256:{:x}",Sha256::digest(&bytes))}));
            if self.files.insert(file.clone(), bytes).is_some() {
                return Err(BuildError::DuplicateSkill(file));
            }
        }
        self.entries.insert(
            uri.clone(),
            json!({"uri":uri,"frontmatter":meta,"resources":resources}),
        );
        Ok(())
    }

    pub fn resources(&self) -> impl Iterator<Item = Resource> + '_ {
        self.entries.iter().map(|(uri, entry)| {
            let meta = &entry["frontmatter"];
            let mut r = Resource::new(uri.clone(), meta["name"].as_str().unwrap().to_owned());
            r.description = meta["description"].as_str().map(str::to_owned);
            r.mime_type = Some("text/markdown".into());
            r
        })
    }

    pub fn read(&self, uri: &str) -> Option<ResourceContents> {
        let data = self.files.get(uri)?;
        let mime = match uri.rsplit('.').next()? {
            "md" => "text/markdown",
            "txt" => "text/plain",
            "py" => "text/x-python",
            "sh" => "text/x-shellscript",
            "json" => "application/json",
            "yaml" | "yml" => "application/yaml",
            "csv" => "text/csv",
            "png" => "image/png",
            "jpg" | "jpeg" => "image/jpeg",
            "pdf" => "application/pdf",
            _ => "application/octet-stream",
        };
        if (mime.starts_with("text/") || matches!(mime, "application/json" | "application/yaml"))
            && let Ok(text) = std::str::from_utf8(data)
        {
            return Some(ResourceContents::text(text, uri).with_mime_type(mime));
        }
        Some(ResourceContents::blob(STANDARD.encode(data), uri).with_mime_type(mime))
    }

    pub fn request(&self, req: CustomRequest, private: bool) -> Result<CustomResult, McpError> {
        let params = req.params.unwrap_or_else(|| json!({}));
        let mut result = json!({"resultType":"complete","ttlMs":0,"cacheScope":if private {"private"}else{"public"}});
        match req.method.as_str() {
            "skills/list" => {
                let start = match params.get("cursor") {
                    None => 0,
                    Some(v) => v
                        .as_str()
                        .and_then(|s| s.parse::<usize>().ok())
                        .filter(|&i| i > 0 && i < self.entries.len() && i % PAGE == 0)
                        .ok_or_else(|| McpError::invalid_params("invalid skills cursor", None))?,
                };
                result["skills"] = json!(
                    self.entries
                        .values()
                        .skip(start)
                        .take(PAGE)
                        .collect::<Vec<_>>()
                );
                if start + PAGE < self.entries.len() {
                    result["nextCursor"] = json!((start + PAGE).to_string());
                }
            }
            "skills/get" => {
                result["skill"] = params["uri"]
                    .as_str()
                    .and_then(|uri| self.entries.get(uri))
                    .ok_or_else(|| McpError::invalid_params("unknown skill URI", None))?
                    .clone();
            }
            _ => return Err(McpError::new(ErrorCode::METHOD_NOT_FOUND, req.method, None)),
        }
        Ok(CustomResult(result))
    }
}
