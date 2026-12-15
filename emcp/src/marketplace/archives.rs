//! Derive client packages without changing the publisher's source.
use super::*;
use sha2::{Digest, Sha256};

impl Package {
    pub(super) fn portable(path: &Path, m: &Manifest) -> Result<Self, Status> {
        let mut p = Self::load(path)?;
        let found = p.manifest()?;
        if found.name != m.name || found.version != m.version {
            return Err(Status::CONFLICT);
        }
        for client in ["codex", "antigravity"] {
            let filename = format!(".{client}-plugin/plugin.json");
            if !p.files.contains_key(&filename) {
                let mut data =
                    json!({"name":m.name,"version":m.version,"description":m.description});
                if client == "codex" && p.files.keys().any(|k| k.starts_with("skills/")) {
                    data["skills"] = json!("./skills/");
                }
                p.files
                    .insert(filename, (data.to_string().into_bytes(), false));
            }
        }
        Ok(p)
    }
}

impl Marketplace {
    /// A fixed HTTPS origin for native hosted catalog links. Never inferred from a request.
    pub fn public_origin(mut self, origin: impl Into<String>) -> Self {
        self.origin = Some(origin.into());
        self
    }

    fn latest(&self) -> Result<BTreeMap<String, (Manifest, PathBuf)>, Status> {
        let mut selected = BTreeMap::new();
        for (m, path) in self.inventory()?.into_values() {
            let version = semver::Version::parse(&m.version).map_err(|_| Status::BAD_REQUEST)?;
            if let Some((current, _)) = selected.get(&m.name) {
                if current >= &version {
                    continue;
                }
            }
            selected.insert(m.name.clone(), (version, (m, path)));
        }
        Ok(selected
            .into_iter()
            .map(|(name, (_, item))| (name, item))
            .collect())
    }

    pub(super) fn bundle(&self, name: &str) -> Result<Vec<u8>, Status> {
        let mut bundle = Package::default();
        let mut claude = vec![];
        let mut codex = vec![];
        let mut total = 0;
        for (m, path) in self.latest()?.into_values() {
            let package = Package::portable(&path, &m)?;
            let dir = format!("plugins/{}", m.name);
            for (file, (data, mode)) in package.files {
                total += data.len();
                if total > 64 * 1024 * 1024 || bundle.files.len() >= 4096 {
                    return Err(Status::PAYLOAD_TOO_LARGE);
                }
                bundle.files.insert(format!("{dir}/{file}"), (data, mode));
            }
            let source = format!("./{dir}");
            claude.push(json!({"name":m.name,"version":m.version,"description":m.description,"source":source}));
            codex.push(json!({"name":m.name,"source":{"source":"local","path":source},"policy":{"installation":"AVAILABLE","authentication":"ON_INSTALL"},"category":"Productivity"}));
        }
        for (file, data) in [
            (
                ".claude-plugin/marketplace.json",
                json!({"name":name,"owner":{"name":name},"plugins":claude}),
            ),
            (
                ".agents/plugins/marketplace.json",
                json!({"name":name,"plugins":codex}),
            ),
        ] {
            bundle
                .files
                .insert(file.into(), (data.to_string().into_bytes(), false));
        }
        bundle.zip()
    }
}

pub(super) async fn bundle(State(rt): State<Arc<Runtime>>) -> Result<Response, Status> {
    let market = rt.marketplace.clone().unwrap();
    let name = rt.identity.name;
    tokio::task::spawn_blocking(move || Ok(zip_response("bundle.zip", market.bundle(name)?)))
        .await
        .map_err(|_| Status::INTERNAL_SERVER_ERROR)?
}

pub(super) async fn native(
    State(rt): State<Arc<Runtime>>,
    Params(target): Params<String>,
) -> Result<Json<Value>, Status> {
    let market = rt.marketplace.clone().unwrap();
    let name = rt.identity.name;
    tokio::task::spawn_blocking(move || {
        let origin = market
            .origin
            .as_ref()
            .ok_or(Status::NOT_FOUND)?
            .trim_end_matches('/');
        let kind = match target.as_str() {
            "claude" => "source",
            "antigravity" => "type",
            _ => return Err(Status::NOT_FOUND),
        };
        let mut plugins = vec![];
        for (m, path) in market.latest()?.into_values() {
            let bytes = Package::portable(&path, &m)?.zip()?;
            let url = format!("{origin}/marketplace/archives/{}/{}.zip", m.name, m.version);
            let source = json!({
                (kind): "archive", "url": url,
                "sha256": format!("{:x}",Sha256::digest(bytes))
            });
            plugins.push(json!({
                "name": m.name, "version": m.version,
                "description": m.description, "source": source
            }));
        }
        Ok(Json(
            json!({"name":name,"owner":{"name":name},"plugins":plugins}),
        ))
    })
    .await
    .map_err(|_| Status::INTERNAL_SERVER_ERROR)?
}

pub(super) async fn archive(
    State(rt): State<Arc<Runtime>>,
    Params((name, file)): Params<(String, String)>,
) -> Result<Response, Status> {
    let version = file
        .strip_suffix(".zip")
        .ok_or(Status::NOT_FOUND)?
        .to_owned();
    serve(rt, (name, version), true).await
}
