//! File-backed plugin marketplace. Each request sees newly published packages.
mod archives;
mod package;
use crate::{Principal, runtime::Runtime};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path as Params, Request, State},
    http::{StatusCode as Status, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
pub(crate) use package::Package;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

const LIMIT: usize = 16 * 1024 * 1024;
const MAX_ZIP: usize = LIMIT + 2 * 1024 * 1024;

/// Who can browse the catalog and download packages.
#[derive(Clone, Copy, PartialEq)]
pub enum Visibility {
    Public,
    Authenticated,
}

/// A dedicated directory of Claude Code plugin directories and ZIPs.
/// Defaults to public reads and disabled HTTP publishing.
#[derive(Clone)]
pub struct Marketplace {
    root: PathBuf,
    origin: Option<String>,
    visibility: Visibility,
    publish_scope: Option<String>,
}

#[derive(Deserialize)]
struct Manifest {
    name: String,
    version: String,
    #[serde(default)]
    description: String,
    #[serde(skip)]
    warnings: Vec<String>,
}

fn io_error(_: std::io::Error) -> Status {
    Status::INTERNAL_SERVER_ERROR
}

impl Marketplace {
    pub(crate) fn validate(&self, auth_enabled: bool) -> Result<(), &'static str> {
        if let Some(origin) = &self.origin {
            if !url::Url::parse(origin).is_ok_and(|u| {
                u.scheme() == "https"
                    && u.origin().ascii_serialization()
                        == origin.strip_suffix('/').unwrap_or(origin)
            }) {
                return Err(
                    "marketplace public origin must be a canonical HTTPS origin without a path",
                );
            }
        }
        if !auth_enabled
            && (self.visibility == Visibility::Authenticated || self.publish_scope.is_some())
        {
            return Err("marketplace authentication or publishing requires auth.enabled");
        }
        if self
            .publish_scope
            .as_ref()
            .is_some_and(|s| s.is_empty() || s.contains(char::is_whitespace))
        {
            return Err("marketplace publishing requires one nonempty scope");
        }
        self.inventory().map_err(|status| match status {
            Status::CONFLICT => "duplicate marketplace plugin name and version",
            Status::INTERNAL_SERVER_ERROR => "cannot read marketplace directory",
            _ => "invalid marketplace plugin package",
        })?;
        Ok(())
    }

    pub fn from_directory(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            origin: None,
            visibility: Visibility::Public,
            publish_scope: None,
        }
    }
    pub fn visibility(mut self, visibility: Visibility) -> Self {
        self.visibility = visibility;
        self
    }
    /// Allow authenticated principals with this scope to publish new versions.
    pub fn publish_scope(mut self, scope: impl Into<String>) -> Self {
        self.publish_scope = Some(scope.into());
        self
    }

    fn inventory(&self) -> Result<BTreeMap<(String, String), (Manifest, PathBuf)>, Status> {
        let mut index = BTreeMap::new();
        for item in fs::read_dir(&self.root).map_err(io_error)? {
            let item = item.map_err(io_error)?;
            if item.file_name().to_string_lossy().starts_with('.') {
                continue;
            }
            let path = item.path();
            if !item.file_type().map_err(io_error)?.is_dir()
                && path.extension().is_none_or(|ext| ext != "zip")
            {
                continue;
            }
            let manifest = Package::load(&path)?.manifest()?;
            let key = (manifest.name.clone(), manifest.version.clone());
            if index.insert(key, (manifest, path)).is_some() {
                return Err(Status::CONFLICT);
            }
        }
        Ok(index)
    }

    fn publish(&self, key: (String, String), body: Bytes) -> Result<Status, Status> {
        use std::io::Write;
        let package = Package::from_zip(&body)?;
        let m = package.manifest()?;
        if (&key.0, &key.1) != (&m.name, &m.version) {
            return Err(Status::BAD_REQUEST);
        }
        if self.inventory()?.contains_key(&key) {
            return Err(Status::CONFLICT);
        }
        let path = self.root.join(format!("{}@{}.zip", m.name, m.version));
        let mut tmp = tempfile::NamedTempFile::new_in(&self.root).map_err(io_error)?;
        tmp.write_all(&package.zip()?).map_err(io_error)?;
        tmp.persist_noclobber(path).map_err(|err| {
            if err.error.kind() == std::io::ErrorKind::AlreadyExists {
                Status::CONFLICT
            } else {
                io_error(err.error)
            }
        })?;
        Ok(Status::CREATED)
    }
}

async fn catalog(State(rt): State<Arc<Runtime>>) -> Result<Json<Value>, Status> {
    let market = rt.marketplace.clone().unwrap();
    let plugins = tokio::task::spawn_blocking(move || market.inventory())
        .await
        .map_err(|_| Status::INTERNAL_SERVER_ERROR)?
        .map_err(|_| Status::INTERNAL_SERVER_ERROR)?
        .into_values()
        .map(|(m, _)| {
            json!({
                "name":m.name,"version":m.version,"description":m.description,
                "warnings":m.warnings,
                "archive":format!("/marketplace/archives/{}/{}.zip",m.name,m.version),
                "download":format!("/marketplace/plugins/{}/{}",m.name,m.version)
            })
        })
        .collect::<Vec<_>>();
    Ok(Json(json!({"name":rt.identity.name,"plugins":plugins})))
}

async fn download(
    State(rt): State<Arc<Runtime>>,
    Params(key): Params<(String, String)>,
) -> Result<Response, Status> {
    serve(rt, key, false).await
}

fn zip_response(filename: &str, bytes: Vec<u8>) -> Response {
    (
        [
            (header::CONTENT_TYPE, "application/zip".to_owned()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{filename}\""),
            ),
        ],
        bytes,
    )
        .into_response()
}

async fn serve(
    rt: Arc<Runtime>,
    key: (String, String),
    portable: bool,
) -> Result<Response, Status> {
    let market = rt.marketplace.clone().unwrap();
    tokio::task::spawn_blocking(move || {
        let (m, path) = market.inventory()?.remove(&key).ok_or(Status::NOT_FOUND)?;
        let package = if portable {
            Package::portable(&path, &m)?
        } else {
            let package = Package::load(&path)?;
            let m = package.manifest()?;
            if (m.name, m.version) != key {
                return Err(Status::CONFLICT);
            }
            package
        };
        Ok(zip_response(
            &format!("{}-{}.zip", key.0, key.1),
            package.zip()?,
        ))
    })
    .await
    .map_err(|_| Status::INTERNAL_SERVER_ERROR)?
}

async fn upload(
    State(rt): State<Arc<Runtime>>,
    Params(key): Params<(String, String)>,
    req: Request,
) -> Result<Status, Status> {
    let market = rt.marketplace.clone().unwrap();
    let body = axum::body::to_bytes(req.into_body(), MAX_ZIP)
        .await
        .map_err(|_| Status::PAYLOAD_TOO_LARGE)?;
    tokio::task::spawn_blocking(move || market.publish(key, body))
        .await
        .map_err(|_| Status::INTERNAL_SERVER_ERROR)?
}

async fn access(State(rt): State<Arc<Runtime>>, req: Request, next: Next) -> Response {
    let Some(p) = req
        .extensions()
        .get::<Arc<Principal>>()
        .filter(|p| p.authenticated)
    else {
        return crate::auth::handler_challenge(&rt, req.headers(), "marketplace");
    };
    let name = if req.method() == http::Method::PUT {
        let market = rt.marketplace.as_ref().unwrap();
        if !market
            .publish_scope
            .as_ref()
            .is_some_and(|s| p.has_scope(s))
        {
            return Status::FORBIDDEN.into_response();
        }
        "marketplace_publish"
    } else {
        "marketplace_read"
    };
    if let Some(check) = &rt.authorizer {
        let input = json!({"path":req.uri().path()});
        if !matches!(
            check(
                p,
                &crate::ToolCall {
                    name,
                    input: &input
                }
            ),
            crate::AuthDecision::Allow
        ) {
            return Status::FORBIDDEN.into_response();
        }
    }
    next.run(req).await
}

pub(crate) fn routes(rt: &Arc<Runtime>, market: &Marketplace) -> Router<Arc<Runtime>> {
    let protect = |routes: Router<Arc<Runtime>>| {
        let routes = routes.route_layer(middleware::from_fn_with_state(rt.clone(), access));
        if rt.auth.is_some() {
            routes.route_layer(middleware::from_fn_with_state(
                rt.clone(),
                crate::auth::authenticate,
            ))
        } else {
            routes
        }
    };
    let path = "/marketplace/plugins/{name}/{version}";
    let mut routes = Router::new()
        .route("/marketplace/marketplace.json", get(catalog))
        .route(
            "/marketplace/archives/{name}/{file}",
            get(archives::archive),
        )
        .route("/marketplace/bundle.zip", get(archives::bundle))
        .route(
            "/marketplace/{target}/marketplace.json",
            get(archives::native),
        )
        .route(path, get(download));
    if market.visibility == Visibility::Authenticated {
        routes = protect(routes);
    }
    if market.publish_scope.is_some() {
        routes = routes.merge(protect(
            Router::new().route(path, axum::routing::put(upload)),
        ));
    }
    routes
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn configuration_rejects_invalid_sources_and_duplicate_identities() {
        let root = tempfile::tempdir().unwrap();
        let market = Marketplace::from_directory(root.path());
        assert!(
            market
                .clone()
                .publish_scope("publish")
                .validate(false)
                .is_err()
        );
        for folder in ["first", "second"] {
            let metadata = root.path().join(folder).join(".claude-plugin");
            fs::create_dir_all(&metadata).unwrap();
            let file = metadata.join("plugin.json");
            fs::write(&file, r#"{"name":"../oops","version":"1.0.0"}"#).unwrap();
            assert!(market.validate(false).is_err());
            fs::write(file, r#"{"name":"demo","version":"1.0.0"}"#).unwrap();
            if folder == "first" {
                market.validate(false).unwrap();
            }
        }
        assert_eq!(market.inventory().err(), Some(Status::CONFLICT));
    }
    #[test]
    fn marketplace_bundle_selects_latest_and_preserves_assets() {
        use std::io::{Cursor, Read};
        let root = tempfile::tempdir().unwrap();
        let market = Marketplace::from_directory(root.path());
        for version in ["1.9.0", "1.10.0"] {
            let p = root.path().join(version);
            fs::create_dir_all(p.join(".claude-plugin")).unwrap();
            fs::write(
                p.join(".claude-plugin/plugin.json"),
                json!({"name":"hello","version":version,"hooks":"./hooks.json"}).to_string(),
            )
            .unwrap();
            fs::create_dir_all(p.join("skills/greet")).unwrap();
            fs::write(p.join("skills/greet/SKILL.md"), "Hello").unwrap();
            fs::write(p.join("binary"), [0, 255, 2]).unwrap();
        }
        assert!(
            market
                .clone()
                .public_origin("http://example.org")
                .validate(false)
                .is_err()
        );
        assert!(
            market
                .inventory()
                .unwrap()
                .values()
                .all(|(m, _)| m.warnings[0].contains("hooks"))
        );
        let bytes = market.bundle("demo").unwrap();
        let mut zip = zip::ZipArchive::new(Cursor::new(bytes)).unwrap();
        let mut read = |name: &str| {
            let mut buf = vec![];
            zip.by_name(name).unwrap().read_to_end(&mut buf).unwrap();
            buf
        };
        for client in ["claude", "codex", "antigravity"] {
            let manifest: Value = serde_json::from_slice(&read(&format!(
                "plugins/hello/.{client}-plugin/plugin.json"
            )))
            .unwrap();
            assert_eq!(manifest["version"], "1.10.0");
            assert_eq!(manifest["name"], "hello");
        }
        assert_eq!(read("plugins/hello/binary"), [0, 255, 2]);
        assert_eq!(read("plugins/hello/skills/greet/SKILL.md"), b"Hello");
        for path in [
            ".claude-plugin/marketplace.json",
            ".agents/plugins/marketplace.json",
        ] {
            let catalog: Value = serde_json::from_slice(&read(path)).unwrap();
            assert_eq!(catalog["plugins"].as_array().unwrap().len(), 1);
        }
    }

    #[test]
    fn marketplace_refuses_unsafe_archive_names_and_links() {
        for path in [
            "../escape",
            "/absolute",
            "data/../escape",
            "bad\\name",
            "C:/bad",
        ] {
            let mut package = Package::default();
            package.files.insert(path.into(), (vec![], false));
            assert!(Package::from_zip(&package.zip().unwrap()).is_err());
        }
        let mut zip = zip::ZipWriter::new(std::io::Cursor::new(vec![]));
        zip.add_symlink("link", "../file", zip::write::SimpleFileOptions::default())
            .unwrap();
        assert!(Package::from_zip(&zip.finish().unwrap().into_inner()).is_err());
    }
}
