//! File-backed plugin marketplace. Each request sees newly published packages.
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
use package::Package;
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
    visibility: Visibility,
    publish_scope: Option<String>,
}

#[derive(Deserialize)]
struct Manifest {
    name: String,
    version: String,
    #[serde(default)]
    description: String,
}

fn io_error(_: std::io::Error) -> Status {
    Status::INTERNAL_SERVER_ERROR
}

impl Marketplace {
    pub(crate) fn validate(&self, auth_enabled: bool) -> Result<(), &'static str> {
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
    let market = rt.marketplace.clone().unwrap();
    tokio::task::spawn_blocking(move || {
        let (_, path) = market.inventory()?.remove(&key).ok_or(Status::NOT_FOUND)?;
        let package = Package::load(&path)?;
        let m = package.manifest()?;
        if (m.name, m.version) != key {
            return Err(Status::CONFLICT);
        }
        let filename = format!("attachment; filename=\"{}-{}.zip\"", key.0, key.1);
        Ok((
            [
                (header::CONTENT_TYPE, "application/zip".to_owned()),
                (header::CONTENT_DISPOSITION, filename),
            ],
            package.zip()?,
        )
            .into_response())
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
}
