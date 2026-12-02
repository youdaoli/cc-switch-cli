//! Codex aggregation publishes one catalog and one exact model-to-provider map.
//! The daemon owns writes; workers read only the currently published manifest.

use std::{
    collections::BTreeMap,
    fs,
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use toml_edit::{value, DocumentMut, Item, Table, Value as TomlValue};
use uuid::Uuid;

use crate::proxy::providers::{codex_provider_catalog_tool_profile, codex_provider_upstream_model};
use crate::{
    codex_config,
    config::{delete_file, stage_write},
    database::Database,
    error::AppError,
    provider::Provider,
};

const APP: &str = "codex";
// Reuse Codex's shared `custom` history bucket so sessions remain visible
// when users switch between native custom and CC-Switch aggregation routing.
const ROUTE: &str = "custom";
const PREFIX: &str = "cc-switch-aggregation-models-";
const OWNED: &[&str] = &[
    "model_provider",
    "model",
    "model_catalog_json",
    "model_context_window",
    "model_auto_compact_token_limit",
];

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Selection {
    pub default: String,
    pub members: Vec<String>,
}

impl Selection {
    fn ids(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.default.as_str()).chain(self.members.iter().map(String::as_str))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ModelRoute {
    pub provider: String,
    pub model: String,
    pub official: bool,
    pub display: String,
    pub fingerprint: String,
}

#[derive(Clone, Serialize, Deserialize)]
struct Projection {
    selection: Selection,
    #[serde(with = "uuid_string")]
    generation: Uuid,
    config: String,
    before: Option<String>,
    catalog: Value,
    routes: BTreeMap<String, ModelRoute>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Session {
    directory: PathBuf,
    endpoint: SocketAddr,
    #[serde(with = "uuid_string")]
    catalog_generation: Uuid,
    #[serde(with = "uuid_string")]
    token: Uuid,
    active: Option<Projection>,
    pending: Option<Projection>,
    retired: Vec<String>,
}

#[derive(Default, Serialize, Deserialize)]
struct State {
    saved: Option<Selection>,
    session: Option<Session>,
}

#[derive(Default)]
pub(crate) struct View {
    pub saved: Option<Selection>,
    pub active: bool,
    pub models: BTreeMap<String, ModelRoute>,
}

mod uuid_string {
    use serde::{de, Deserialize, Deserializer, Serializer};
    use uuid::Uuid;

    pub fn serialize<S: Serializer>(uuid: &Uuid, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(uuid)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Uuid, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(de::Error::custom)
    }
}

fn error(text: impl Into<String>) -> AppError {
    AppError::Message(text.into())
}

fn state_path(db: &Database) -> PathBuf {
    // Do not put recovery data in SQLite: imports can replace the entire
    // database and portable SQL exports must not contain the live snapshot.
    let key = crate::live::engine::sha256_hex(db.runtime_key().as_bytes());
    crate::live::engine::DeviceStore::for_device().file(&format!("codex-aggregation-{key}.json"))
}

fn load(db: &Database) -> Result<State, AppError> {
    let path = state_path(db);
    match fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(|e| AppError::json(&path, e)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(State::default()),
        Err(e) => Err(AppError::io(&path, e)),
    }
}

fn save(db: &Database, state: &State) -> Result<(), AppError> {
    let path = state_path(db);
    let data = serde_json::to_vec(state).map_err(|e| AppError::json(&path, e))?;
    crate::config::atomic_write_private(&path, &data)
}

pub(crate) fn config_identity(db: &Database) -> String {
    crate::live::engine::sha256_hex(db.runtime_key().as_bytes())
}

pub(crate) fn codex_directory() -> Result<PathBuf, AppError> {
    let directory = codex_config::get_codex_config_dir();
    match fs::canonicalize(&directory) {
        Ok(dir) => Ok(dir),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && directory.is_absolute() => {
            Ok(directory)
        }
        Err(e) => Err(AppError::io(&directory, e)),
    }
}

pub(crate) fn require_directory(db: &Database, directory: &Path) -> Result<(), AppError> {
    if directory != codex_directory()?
        || load(db)?.session.is_some_and(|s| s.directory != directory)
    {
        return Err(error(
            "Codex home differs from the daemon or active aggregation; use the original CODEX_HOME",
        ));
    }
    Ok(())
}

fn read_config(dir: &Path) -> Result<Option<String>, AppError> {
    let path = dir.join("config.toml");
    if fs::symlink_metadata(&path).is_ok_and(|meta| meta.file_type().is_symlink()) {
        return Err(error(
            "Codex aggregation does not replace a symlinked config.toml",
        ));
    }
    match fs::read_to_string(&path) {
        Ok(text) => Ok(Some(text)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(AppError::io(&path, e)),
    }
}

fn catalog_path(dir: &Path, generation: Uuid) -> PathBuf {
    dir.join(format!("{PREFIX}{generation}.json"))
}

fn remove_catalog(dir: &Path, generation: Uuid) {
    if let Err(e) = delete_file(&catalog_path(dir, generation)) {
        log::warn!("[Codex aggregation] could not remove retired catalog: {e}");
    }
}

fn write_config(dir: &Path, text: Option<&str>) -> Result<(), AppError> {
    let path = dir.join("config.toml");
    match text {
        Some(text) => stage_write(&path, text.as_bytes(), Some(0o600), true)?.commit(),
        None => delete_file(&path),
    }
}

fn parse(text: &str) -> Result<DocumentMut, AppError> {
    text.parse().map_err(|_| error("Invalid Codex config.toml"))
}

fn same_toml_item(left: Option<&Item>, right: Option<&Item>) -> bool {
    fn semantic(item: &Item) -> Option<toml::Value> {
        let text = format!("value = {item}");
        toml::from_str::<toml::Value>(&text)
            .ok()?
            .get("value")
            .cloned()
    }
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) => semantic(left) == semantic(right),
        _ => false,
    }
}

fn route_table(doc: &DocumentMut) -> Option<&Item> {
    doc.get("model_providers")?.as_table_like()?.get(ROUTE)
}

fn owns_route(doc: &DocumentMut, token: Uuid) -> bool {
    route_table(doc)
        .and_then(Item::as_table_like)
        .and_then(|table| table.get("base_url"))
        .and_then(Item::as_str)
        .is_some_and(|url| url.ends_with(&format!("/codex-aggregation/{token}")))
}

fn check_directory(session: &Session) -> Result<(), AppError> {
    if session.directory != codex_directory()? {
        return Err(error(
            "Codex home changed; restore aggregation using its original Codex home",
        ));
    }
    Ok(())
}

fn current_projection(session: &Session) -> Result<Option<&Projection>, AppError> {
    let live = read_config(&session.directory)?;
    let doc = parse(live.as_deref().unwrap_or_default())?;
    let expected_path = catalog_path(&session.directory, session.catalog_generation);
    if !owns_route(&doc, session.token)
        || !doc
            .get("model_catalog_json")
            .and_then(Item::as_str)
            .is_some_and(|value| Path::new(value) == expected_path)
    {
        return Ok(session.active.as_ref());
    }
    let path = catalog_path(&session.directory, session.catalog_generation);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(session.active.as_ref())
        }
        Err(error) => return Err(AppError::io(&path, error)),
    };
    let catalog: Value =
        serde_json::from_slice(&bytes).map_err(|error| AppError::json(&path, error))?;
    if let Some(pending) = session
        .pending
        .as_ref()
        .filter(|projection| projection.catalog == catalog)
    {
        return Ok(Some(pending));
    }
    Ok(session
        .active
        .as_ref()
        .filter(|projection| projection.catalog == catalog))
}

pub(crate) fn view(db: &Database) -> Result<View, AppError> {
    let state = load(db)?;
    let active = state
        .session
        .as_ref()
        .map(current_projection)
        .transpose()?
        .flatten();
    Ok(View {
        saved: active.map(|p| p.selection.clone()).or(state.saved),
        active: active.is_some(),
        models: active.map(|p| p.routes.clone()).unwrap_or_default(),
    })
}

pub(crate) fn is_session_for_current_home(db: &Database) -> Result<bool, AppError> {
    let directory = codex_directory()?;
    Ok(load(db)?
        .session
        .is_some_and(|session| session.directory == directory))
}

pub(crate) fn has_session(db: &Database) -> Result<bool, AppError> {
    Ok(load(db)?.session.is_some())
}

pub(crate) fn guard_provider(db: &Database, id: Option<&str>) -> Result<(), AppError> {
    if let Some(session) = load(db)?.session {
        if id.is_none()
            || session
                .active
                .iter()
                .chain(&session.pending)
                .any(|p| p.selection.ids().any(|member| Some(member) == id))
        {
            return Err(error(crate::t!(
                "Disable Codex aggregation before changing this provider",
                "请先关闭 Codex 聚合，再修改此供应商"
            )));
        }
    }
    Ok(())
}

fn fingerprint(provider: &Provider) -> String {
    let value = json!([provider.settings_config, provider.meta]);
    format!("{:x}", Sha256::digest(value.to_string().as_bytes()))
}

fn provider(db: &Database, id: &str) -> Result<Provider, AppError> {
    db.get_provider_by_id(id, APP)?
        .ok_or_else(|| error(format!("Codex provider not found: {id}")))
}

fn is_official(provider: &Provider) -> bool {
    // Managed OAuth cards use the existing managed auth adapter, not the native login.
    !provider.is_codex_oauth()
        && (provider.is_codex_official() || provider.category.as_deref() == Some("official"))
}

fn provider_key(id: &str) -> String {
    format!("{:x}", Sha256::digest(id.as_bytes()))
}

struct Catalog {
    payload: Value,
    default_model: String,
    official: bool,
    routes: BTreeMap<String, ModelRoute>,
}

fn compile(db: &Database, selection: &Selection) -> Result<Catalog, AppError> {
    let mut ids = std::collections::HashSet::new();
    let mut routes = BTreeMap::new();
    let mut entries = Vec::new();
    let mut default_model = None;
    let mut official_default = false;
    if selection.members.is_empty() {
        return Err(error(
            "Codex aggregation requires a default and at least one additional provider",
        ));
    }
    for (index, id) in selection.ids().enumerate() {
        if !ids.insert(id) {
            return Err(error(format!("Duplicate Codex aggregation provider: {id}")));
        }
        let provider = provider(db, id)?;
        let official = is_official(&provider);
        if official && index != 0 {
            return Err(error(
                "OpenAI Official can only be the default aggregation provider",
            ));
        }
        official_default |= official;
        let configured_model = codex_provider_upstream_model(&provider);
        let config = provider
            .settings_config
            .get("config")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let rows = if official {
            codex_config::codex_official_aggregation_models()
        } else {
            let adapter = crate::proxy::providers::get_adapter(&crate::AppType::Codex)
                .expect("Codex adapter");
            let endpoint = adapter
                .extract_base_url(&provider)
                .map_err(|_| error(format!("Missing valid endpoint for Codex provider {id}")))?;
            if !url::Url::parse(&endpoint).is_ok_and(|url| {
                matches!(url.scheme(), "http" | "https") && url.host_str().is_some()
            }) {
                return Err(error(format!("Invalid endpoint for Codex provider {id}")));
            }
            codex_config::codex_aggregation_model_entries(
                &provider.settings_config,
                config,
                codex_provider_catalog_tool_profile(&provider),
                configured_model.as_deref(),
            )?
        };
        let fingerprint = fingerprint(&provider);
        let key = provider_key(id);
        let mut first = None;
        for mut row in rows {
            let Some(model) = row
                .get("slug")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
                .map(str::to_owned)
            else {
                continue;
            };
            if official
                && (model.starts_with("ccs-")
                    || row
                        .get("visibility")
                        .and_then(Value::as_str)
                        .is_some_and(|s| s != "list"))
            {
                continue;
            }
            let slug = if official {
                model.clone()
            } else {
                format!("ccs-{key}/{model}")
            };
            let name = row
                .get("display_name")
                .and_then(Value::as_str)
                .unwrap_or(&model);
            let display = format!("{name} · {}", provider.name);
            if routes
                .insert(
                    slug.clone(),
                    ModelRoute {
                        provider: id.to_owned(),
                        model: model.clone(),
                        official,
                        display: display.clone(),
                        fingerprint: fingerprint.clone(),
                    },
                )
                .is_some()
            {
                return Err(error(format!("Duplicate Codex aggregation model: {slug}")));
            }
            if index == 0 && configured_model.as_deref() == Some(model.as_str()) {
                default_model = Some(slug.clone());
            }
            first.get_or_insert_with(|| slug.clone());
            row["slug"] = json!(slug);
            row["display_name"] = json!(display);
            row["priority"] = json!(entries.len());
            entries.push(row);
        }
        let first = first.ok_or_else(|| {
            error(format!(
                "No selectable models configured for Codex provider {id}"
            ))
        })?;
        if index == 0 {
            default_model.get_or_insert(first);
        }
    }
    Ok(Catalog {
        payload: json!({"models": entries}),
        default_model: default_model.expect("validated default"),
        official: official_default,
        routes,
    })
}

fn project(
    text: &str,
    session: &Session,
    catalog: &Catalog,
    path: &Path,
    address: IpAddr,
    port: u16,
) -> Result<String, AppError> {
    let mut doc = parse(text)?;
    doc["model_provider"] = value(ROUTE);
    doc["model"] = value(&catalog.default_model);
    doc["model_catalog_json"] = value(
        path.to_str()
            .ok_or_else(|| error("Codex catalog path must be valid UTF-8"))?,
    );
    doc.remove("model_context_window");
    doc.remove("model_auto_compact_token_limit");
    let providers = doc
        .entry("model_providers")
        .or_insert_with(|| Item::Table(Table::new()))
        .as_table_like_mut()
        .ok_or_else(|| error("Invalid model_providers in Codex config"))?;
    // Preserve the user's existing custom-provider keys and table shape while
    // temporarily taking over only the routing fields below. `Projection::before`
    // and `unproject` restore those fields when aggregation is disabled.
    if !providers.contains_key(ROUTE) {
        providers.insert(ROUTE, Item::Table(Table::new()));
    }
    let route = providers
        .get_mut(ROUTE)
        .expect("custom provider inserted above");
    let base_url = format!(
        "http://{}/codex-aggregation/{}",
        std::net::SocketAddr::new(address, port),
        session.token
    );
    if let Some(route) = route.as_table_mut() {
        route["name"] = value("CC-Switch Aggregation");
        route["base_url"] = value(base_url);
        route["wire_api"] = value("responses");
        route["supports_websockets"] = value(false);
        route["requires_openai_auth"] = value(false);
        // Suppress native login, env_key and command-backed auth on the loopback.
        route.remove("env_key");
        route.remove("auth");
        route.remove("http_headers");
        route.remove("env_http_headers");
        route["experimental_bearer_token"] = value("CC_SWITCH_LOCAL_ONLY");
    } else if let Some(route) = route
        .as_value_mut()
        .and_then(TomlValue::as_inline_table_mut)
    {
        route.insert("name", TomlValue::from("CC-Switch Aggregation"));
        route.insert("base_url", TomlValue::from(base_url));
        route.insert("wire_api", TomlValue::from("responses"));
        route.insert("supports_websockets", TomlValue::from(false));
        route.insert("requires_openai_auth", TomlValue::from(false));
        route.remove("env_key");
        route.remove("auth");
        route.remove("http_headers");
        route.remove("env_http_headers");
        route.insert(
            "experimental_bearer_token",
            TomlValue::from("CC_SWITCH_LOCAL_ONLY"),
        );
    } else {
        return Err(error("Invalid custom Codex provider table"));
    }
    Ok(doc.to_string())
}

pub(crate) fn saved(db: &Database) -> Result<Selection, AppError> {
    load(db)?
        .saved
        .ok_or_else(|| error("Configure a Codex aggregation provider list first"))
}

pub(crate) fn set_inactive(db: &Database, selection: Selection) -> Result<(), AppError> {
    let mut state = load(db)?;
    if state.session.is_some() {
        return Err(error(
            "Apply changes to active Codex aggregation through the daemon",
        ));
    }
    compile(db, &selection)?;
    state.saved = Some(selection);
    save(db, &state)
}

pub(crate) fn publish(
    db: &Database,
    selection: Selection,
    address: &str,
    port: u16,
) -> Result<(), AppError> {
    let address: IpAddr = address
        .parse()
        .map_err(|_| error("Codex aggregation requires a loopback IP address"))?;
    if !address.is_loopback() {
        return Err(error(
            "Codex aggregation requires a loopback proxy listener",
        ));
    }
    let mut state = load(db)?;
    reconcile_pending(db, &mut state)?;
    let catalog = compile(db, &selection)?;
    let directory = codex_directory()?;
    let live = read_config(&directory)?;
    if catalog.official {
        validate_official_store(live.as_deref().unwrap_or_default())?;
        native_auth(&directory)?;
    }
    let endpoint = SocketAddr::new(address, port);
    let is_new = state.session.is_none();
    let mut session = state.session.clone().unwrap_or_else(|| Session {
        directory: directory.clone(),
        endpoint,
        catalog_generation: Uuid::new_v4(),
        token: Uuid::new_v4(),
        active: None,
        pending: None,
        retired: Vec::new(),
    });
    check_directory(&session)?;
    if session.endpoint != endpoint {
        return Err(error("Codex aggregation worker changed endpoint"));
    }
    let before = if let Some(applied) = session.active.as_ref() {
        if !owns_route(&parse(live.as_deref().unwrap_or_default())?, session.token) {
            return Err(error("Codex aggregation route changed on disk; disable aggregation before replacing the list"));
        }
        unproject(live.as_deref(), applied, session.token)?
    } else {
        live.clone()
    };
    fs::create_dir_all(&directory).map_err(|e| AppError::io(&directory, e))?;
    let generation = Uuid::new_v4();
    let path = catalog_path(&directory, session.catalog_generation);
    let config = if is_new {
        project(
            live.as_deref().unwrap_or_default(),
            &session,
            &catalog,
            &path,
            address,
            port,
        )?
    } else {
        let current = session
            .active
            .as_ref()
            .expect("active session has an active projection");
        let current_document = current
            .config
            .parse::<DocumentMut>()
            .map_err(|_| error("Invalid active Codex config"))?;
        let current_model = current_document["model"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        if !catalog.routes.contains_key(&current_model) {
            return Err(error("The active default model must remain in the aggregation list; select a valid model before removing it"));
        }
        current.config.clone()
    };
    // Journal before publishing either file. config.toml is the commit marker:
    // it only ever points to a catalog whose complete route map is in the journal.
    let catalog_generation = session.catalog_generation;
    session.pending = Some(Projection {
        selection,
        generation,
        config: config.clone(),
        before,
        catalog: catalog.payload.clone(),
        routes: catalog.routes,
    });
    let previous = state.session.replace(session);
    save(db, &state)?;
    let result = (|| {
        let payload =
            serde_json::to_vec_pretty(&catalog.payload).map_err(|e| error(e.to_string()))?;
        stage_write(&path, &payload, Some(0o600), true)?.commit()?;
        if is_new {
            if read_config(&directory)? != live {
                return Err(error(
                    "Codex config changed during aggregation enable; retry",
                ));
            }
            write_config(&directory, Some(&config))
        } else {
            Ok(())
        }
    })();
    if let Err(e) = result {
        state.session = previous;
        if save(db, &state).is_ok() && is_new {
            remove_catalog(&directory, catalog_generation);
        }
        return Err(e);
    }
    // A failure settling the journal does not invalidate the published route;
    // readers use the commit marker and the next mutation settles it first.
    if let Err(e) = reconcile_pending(db, &mut state) {
        log::warn!("[Codex aggregation] pending commit will be recovered: {e}");
    }
    Ok(())
}

fn reconcile_pending(db: &Database, state: &mut State) -> Result<(), AppError> {
    let Some(session) = state.session.as_mut() else {
        return Ok(());
    };
    let Some(pending) = session.pending.as_ref() else {
        return Ok(());
    };
    check_directory(session)?;
    let projection = current_projection(session)?;
    let published = projection.is_some_and(|active| active.generation == pending.generation);
    if !published {
        let live = read_config(&session.directory)?;
        let initial_unpublished = session.active.is_none() && live == pending.before;
        let active_update_unpublished = session.active.is_some()
            && projection.is_some_and(|active| active.generation != pending.generation);
        if !initial_unpublished && !active_update_unpublished {
            return Err(error(
                "Codex aggregation publication is ambiguous; recovery state was retained",
            ));
        }
    }
    let pending = session.pending.take().expect("pending checked");
    let discarded = if published {
        state.saved = Some(pending.selection.clone());
        session.active = Some(pending);
        None
    } else {
        Some(pending.generation)
    };
    let dir = session.directory.clone();
    let catalog_generation = session.catalog_generation;
    if session.active.is_none() {
        state.session = None;
    }
    save(db, state)?;
    if discarded.is_some() && state.session.is_none() {
        remove_catalog(&dir, catalog_generation);
    }
    Ok(())
}

pub(crate) fn recover_running(db: &Database) -> Result<bool, AppError> {
    let mut state = load(db)?;
    reconcile_pending(db, &mut state)?;
    let active = state
        .session
        .as_ref()
        .and_then(|s| s.active.as_ref())
        .is_some();
    db.set_proxy_flags_sync(APP, active, false)?;
    Ok(active)
}

pub(crate) fn endpoint_matches(db: &Database, address: &str, port: u16) -> Result<bool, AppError> {
    let ip = address
        .parse::<IpAddr>()
        .map_err(|_| error("Invalid aggregation worker address"))?;
    Ok(load(db)?
        .session
        .is_some_and(|session| session.endpoint == SocketAddr::new(ip, port)))
}

fn unproject(
    live: Option<&str>,
    applied: &Projection,
    token: Uuid,
) -> Result<Option<String>, AppError> {
    let Some(text) = live else {
        return Ok(None);
    };
    if text == applied.config {
        return Ok(applied.before.clone());
    }
    let mut current = parse(text)?;
    let before = parse(applied.before.as_deref().unwrap_or_default())?;
    let projected = parse(&applied.config)?;
    let table_owned = owns_route(&current, token);
    let catalog_owned = current
        .get("model_catalog_json")
        .and_then(Item::as_str)
        .is_some_and(|value| {
            projected.get("model_catalog_json").and_then(Item::as_str) == Some(value)
        });
    for key in OWNED {
        let value = current.get(key);
        let expected = projected.get(key);
        let matches_projection = match (value, expected) {
            (None, None) => true,
            (Some(value), Some(expected)) => {
                value.as_str().is_some_and(|s| expected.as_str() == Some(s))
            }
            _ => false,
        };
        let marker_owned = if *key == "model_catalog_json" {
            table_owned || catalog_owned
        } else {
            table_owned
        };
        if matches_projection && marker_owned {
            match before.get(key) {
                Some(item) => {
                    current.insert(key, item.clone());
                }
                None => {
                    current.remove(key);
                }
            }
        }
    }
    if table_owned {
        if let Some(route) = current
            .get_mut("model_providers")
            .and_then(Item::as_table_like_mut)
            .and_then(|providers| providers.get_mut(ROUTE))
            .and_then(Item::as_table_like_mut)
        {
            let prior = before
                .get("model_providers")
                .and_then(Item::as_table_like)
                .and_then(|providers| providers.get(ROUTE));
            let projected = projected
                .get("model_providers")
                .and_then(Item::as_table_like)
                .and_then(|providers| providers.get(ROUTE));
            let routing_auth_fields = [
                "base_url",
                "env_key",
                "auth",
                "experimental_bearer_token",
                "requires_openai_auth",
                "http_headers",
                "env_http_headers",
            ];
            let routing_auth_unchanged = routing_auth_fields.iter().all(|key| {
                same_toml_item(route.get(key), projected.and_then(|table| table.get(*key)))
            });
            if !routing_auth_unchanged {
                return Err(error(
                "Codex custom route or credentials changed during aggregation; resolve the config conflict before disabling",
            ));
            }
            for key in [
                "name",
                "base_url",
                "wire_api",
                "supports_websockets",
                "requires_openai_auth",
                "experimental_bearer_token",
                "env_key",
                "auth",
                "http_headers",
                "env_http_headers",
            ] {
                if same_toml_item(route.get(key), projected.and_then(|table| table.get(key))) {
                    match prior.and_then(|table| table.get(key)) {
                        Some(item) => {
                            route.insert(key, item.clone());
                        }
                        None => {
                            route.remove(key);
                        }
                    }
                }
            }
            if route.iter().next().is_none() {
                current["model_providers"]
                    .as_table_like_mut()
                    .unwrap()
                    .remove(ROUTE);
            }
        }
    }
    Ok(Some(current.to_string()))
}

fn projection_for_restore<'a>(
    session: &'a Session,
    live: Option<&str>,
) -> Result<Option<&'a Projection>, AppError> {
    let Some(text) = live else {
        return Ok(session.active.as_ref().or(session.pending.as_ref()));
    };
    let doc = parse(text)?;
    let expected_catalog = catalog_path(&session.directory, session.catalog_generation);
    if !owns_route(&doc, session.token) {
        let references_catalog = doc
            .get("model_catalog_json")
            .and_then(Item::as_str)
            .is_some_and(|value| Path::new(value) == expected_catalog);
        let projected_model =
            session
                .active
                .iter()
                .chain(session.pending.iter())
                .any(|projection| {
                    projection
                        .config
                        .parse::<DocumentMut>()
                        .ok()
                        .and_then(|config| {
                            config
                                .get("model")
                                .and_then(Item::as_str)
                                .map(str::to_owned)
                        })
                        .is_some_and(|model| {
                            doc.get("model").and_then(Item::as_str) == Some(model.as_str())
                        })
                });
        if references_catalog || projected_model {
            return Err(error(
                "Codex aggregation route was partially changed; resolve the config conflict before disabling",
            ));
        }
        return Ok(None);
    }
    let points_to_our_catalog = doc
        .get("model_catalog_json")
        .and_then(Item::as_str)
        .is_some_and(|value| Path::new(value) == expected_catalog);
    if !points_to_our_catalog {
        return Err(error(
            "Codex aggregation route marker changed; config was left untouched",
        ));
    }
    if !owns_route(&doc, session.token) {
        return Err(error(
            "Codex aggregation catalog remains but its route marker changed; config was left untouched",
        ));
    }
    let model = doc.get("model").and_then(Item::as_str);
    if let Some(pending) = session.pending.as_ref() {
        let pending_doc = parse(&pending.config)?;
        if model == pending_doc.get("model").and_then(Item::as_str) {
            return Ok(Some(pending));
        }
    }
    if let Some(active) = session.active.as_ref() {
        return Ok(Some(active));
    }
    Ok(session.pending.as_ref())
}

pub(crate) fn restore(db: &Database) -> Result<bool, AppError> {
    let mut state = load(db)?;
    let Some(session) = state.session.as_ref() else {
        return Ok(false);
    };
    check_directory(session)?;
    let live = read_config(&session.directory)?;
    if let Some(applied) = projection_for_restore(session, live.as_deref())? {
        let restored = unproject(live.as_deref(), applied, session.token)?;
        if restored != live {
            if live.is_none() && restored.is_none() { /* both absent */
            } else if read_config(&session.directory)? != live {
                return Err(error(
                    "Codex config changed during aggregation restore; retry",
                ));
            }
            write_config(&session.directory, restored.as_deref())?;
        }
    }
    let session = state.session.take().expect("session checked");
    db.set_proxy_flags_sync(APP, false, false)?;
    save(db, &state)?;
    remove_catalog(&session.directory, session.catalog_generation);
    Ok(true)
}

fn validate_official_store(config: &str) -> Result<(), AppError> {
    if codex_config::codex_config_auth_store_mode(config) != codex_config::CodexAuthStoreMode::File
    {
        return Err(error(
            "OpenAI Official aggregation requires Codex's file-backed ChatGPT login",
        ));
    }
    Ok(())
}

pub(crate) fn native_auth(directory: &Path) -> Result<(String, String), AppError> {
    let missing = || {
        error("Sign in with ChatGPT using Codex's file-backed login to use OpenAI Official aggregation")
    };
    validate_official_store(read_config(directory)?.as_deref().unwrap_or_default())?;
    let path = directory.join("auth.json");
    let raw = fs::read(path).map_err(|_| missing())?;
    let auth: Value = serde_json::from_slice(&raw).map_err(|_| missing())?;
    if !matches!(
        auth.get("auth_mode").and_then(Value::as_str),
        Some("chatgpt" | "chatgptAuthTokens")
    ) && !(auth.get("auth_mode").is_none_or(Value::is_null)
        && auth.get("OPENAI_API_KEY").is_none_or(Value::is_null))
    {
        return Err(missing());
    }
    let tokens = auth.get("tokens").ok_or_else(missing)?;
    let field = |name| {
        tokens
            .get(name)
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .map(str::to_owned)
            .ok_or_else(missing)
    };
    Ok((field("access_token")?, field("account_id")?))
}

pub(crate) fn route(
    db: &Database,
    token: &str,
    slug: &str,
) -> Result<Option<(ModelRoute, Provider, PathBuf)>, AppError> {
    let state = load(db)?;
    let Some(session) = state
        .session
        .as_ref()
        .filter(|session| Uuid::parse_str(token).ok() == Some(session.token))
    else {
        return Ok(None);
    };
    let Some(model) = current_projection(session)?.and_then(|p| p.routes.get(slug)) else {
        return Ok(None);
    };
    let provider = provider(db, &model.provider)?;
    if fingerprint(&provider) != model.fingerprint {
        return Err(error(
            "Codex aggregation provider changed; reapply the provider list before sending requests",
        ));
    }
    Ok(Some((model.clone(), provider, session.directory.clone())))
}

pub(crate) fn read_catalog(db: &Database, token: &str) -> Result<Option<Value>, AppError> {
    let state = load(db)?;
    let Some(session) = state
        .session
        .as_ref()
        .filter(|session| Uuid::parse_str(token).ok() == Some(session.token))
    else {
        return Ok(None);
    };
    let Some(_projection) = current_projection(session)? else {
        return Ok(None);
    };
    let path = catalog_path(&session.directory, session.catalog_generation);
    let content = fs::read(&path).map_err(|e| AppError::io(&path, e))?;
    serde_json::from_slice(&content)
        .map(Some)
        .map_err(|e| AppError::json(&path, e))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serial_test::serial;

    #[test]
    #[serial(home_settings)]
    fn recovery_discards_unpublished_initial_journal_without_leaving_ordinary_proxy_enabled() {
        let home = tempfile::tempdir().unwrap();
        let _env = crate::test_support::TestEnvGuard::isolated(home.path());
        let directory = codex_directory().unwrap();
        fs::create_dir_all(&directory).unwrap();
        let db = Database::memory().unwrap();
        let selection = Selection {
            default: "a".into(),
            members: vec!["b".into()],
        };
        let generation = Uuid::new_v4();
        let original = "model = 'original'\n";
        write_config(&directory, Some(original)).unwrap();
        fs::write(catalog_path(&directory, generation), "{}").unwrap();
        save(
            &db,
            &State {
                saved: Some(selection.clone()),
                session: Some(Session {
                    directory: directory.clone(),
                    endpoint: "127.0.0.1:15722".parse().unwrap(),
                    catalog_generation: generation,
                    token: Uuid::new_v4(),
                    active: None,
                    retired: Vec::new(),
                    pending: Some(Projection {
                        selection: selection.clone(),
                        generation,
                        config: "model = 'pending'\n".into(),
                        before: Some(original.into()),
                        catalog: json!({"models": []}),
                        routes: BTreeMap::new(),
                    }),
                }),
            },
        )
        .unwrap();
        db.set_proxy_flags_sync(APP, true, false).unwrap();
        assert!(!recover_running(&db).unwrap());
        assert!(!has_session(&db).unwrap());
        assert_eq!(db.get_proxy_flags_sync(APP), (false, false));
        assert_eq!(saved(&db).unwrap(), selection);
        assert_eq!(read_config(&directory).unwrap().as_deref(), Some(original));
        assert!(!catalog_path(&directory, generation).exists());
    }

    #[test]
    fn restore_preserves_external_provider_table_edits_and_quote_style_changes() {
        let original = "model = 'original'\nmodel_provider = 'openai'\n";
        let selection = Selection {
            default: "a".into(),
            members: vec!["b".into()],
        };
        let session = Session {
            directory: PathBuf::from("/tmp/codex"),
            endpoint: "127.0.0.1:15722".parse().unwrap(),
            catalog_generation: Uuid::new_v4(),
            token: Uuid::new_v4(),
            active: None,
            pending: None,
            retired: Vec::new(),
        };
        let catalog = Catalog {
            payload: json!({"models": []}),
            default_model: "ccs-a/model".into(),
            official: false,
            routes: BTreeMap::new(),
        };
        let projected = project(
            original,
            &session,
            &catalog,
            Path::new("/tmp/catalog.json"),
            "127.0.0.1".parse().unwrap(),
            15722,
        )
        .unwrap();
        let mut projection: Projection = Projection {
            selection,
            generation: Uuid::new_v4(),
            before: Some(original.into()),
            catalog: json!({"models": []}),
            config: projected.clone(),
            routes: BTreeMap::new(),
        };
        let mut external: DocumentMut = projected.parse().unwrap();
        external["model_provider"] = value("custom");
        external["model_providers"][ROUTE]["stream_idle_timeout_ms"] = value(42);
        external["model_providers"][ROUTE]["name"] = value("User label");
        projection.config = projected;
        let restored = unproject(Some(&external.to_string()), &projection, session.token)
            .unwrap()
            .unwrap();
        let restored: DocumentMut = restored.parse().unwrap();
        assert_eq!(restored["model"].as_str(), Some("original"));
        assert_eq!(restored["model_provider"].as_str(), Some("openai"));
        let route = restored["model_providers"][ROUTE].as_table().unwrap();
        assert_eq!(route["stream_idle_timeout_ms"].as_integer(), Some(42));
        assert_eq!(route["name"].as_str(), Some("User label"));
        assert!(route.get("base_url").is_none());
    }

    #[test]
    fn restore_uses_private_route_marker_not_shared_custom_identity_or_catalog_contents() {
        let token = Uuid::new_v4();
        let generation = Uuid::new_v4();
        let session = Session {
            directory: PathBuf::from("/tmp/codex"),
            endpoint: "127.0.0.1:15722".parse().unwrap(),
            catalog_generation: generation,
            token,
            active: Some(Projection {
                selection: Selection {
                    default: "a".into(),
                    members: vec!["b".into()],
                },
                generation: Uuid::new_v4(),
                config: format!(
                    "model_provider = \"custom\"\nmodel = \"ccs-a/model\"\nmodel_catalog_json = \"{}\"\n[model_providers.custom]\nbase_url = \"http://127.0.0.1:15722/codex-aggregation/{}\"\n",
                    catalog_path(Path::new("/tmp/codex"), generation).display(),
                    token
                ),
                before: Some("model_provider = \"openai\"\n".into()),
                catalog: json!({"models": []}),
                routes: BTreeMap::new(),
            }),
            pending: None,
            retired: Vec::new(),
        };
        let projected = session.active.as_ref().unwrap();
        assert!(projection_for_restore(&session, Some(&projected.config))
            .unwrap()
            .is_some());
        let ordinary_custom = "model_provider = \"custom\"\nmodel = \"ccs-team/my-model\"\n[model_providers.custom]\nbase_url = \"https://custom.example/v1\"\n";
        assert!(projection_for_restore(&session, Some(ordinary_custom))
            .unwrap()
            .is_none());
    }

    #[test]
    fn aggregation_reuses_custom_bucket_and_preserves_existing_custom_provider_fields() {
        let original = r#"model_provider = "custom"
model = "legacy-model"
model_providers.custom = { name = "Existing custom", base_url = "https://custom.example/v1", wire_api = "responses", stream_idle_timeout_ms = 42, env_key = "CUSTOM_KEY", auth = { command = "credential-helper" } }
"#;
        let session = Session {
            directory: PathBuf::from("/tmp/codex"),
            endpoint: "127.0.0.1:15722".parse().unwrap(),
            catalog_generation: Uuid::new_v4(),
            token: Uuid::new_v4(),
            active: None,
            pending: None,
            retired: Vec::new(),
        };
        let catalog = Catalog {
            payload: json!({"models": []}),
            default_model: "ccs-a/model".into(),
            official: false,
            routes: BTreeMap::new(),
        };
        let projected = project(
            original,
            &session,
            &catalog,
            Path::new("/tmp/catalog.json"),
            "127.0.0.1".parse().unwrap(),
            15722,
        )
        .unwrap();
        let projected_doc: DocumentMut = projected.parse().unwrap();
        assert_eq!(projected_doc["model_provider"].as_str(), Some("custom"));
        let expected_base = format!("http://127.0.0.1:15722/codex-aggregation/{}", session.token);
        assert_eq!(
            projected_doc["model_providers"]["custom"]["base_url"].as_str(),
            Some(expected_base.as_str())
        );
        assert_eq!(
            projected_doc["model_providers"]["custom"]["stream_idle_timeout_ms"].as_integer(),
            Some(42)
        );
        assert!(projected_doc["model_providers"]["custom"]
            .get("env_key")
            .is_none());
        assert!(projected_doc["model_providers"]["custom"]
            .get("auth")
            .is_none());
        let projection = Projection {
            selection: Selection {
                default: "a".into(),
                members: vec!["b".into()],
            },
            generation: Uuid::new_v4(),
            before: Some(original.into()),
            catalog: json!({"models": []}),
            config: projected.clone(),
            routes: BTreeMap::new(),
        };
        let restored = unproject(Some(&projected), &projection, session.token)
            .unwrap()
            .unwrap();
        let restored_doc: DocumentMut = restored.parse().unwrap();
        assert_eq!(restored_doc["model_provider"].as_str(), Some("custom"));
        assert_eq!(restored_doc["model"].as_str(), Some("legacy-model"));
        assert_eq!(
            restored_doc["model_providers"]["custom"]["base_url"].as_str(),
            Some("https://custom.example/v1")
        );
        assert_eq!(
            restored_doc["model_providers"]["custom"]["stream_idle_timeout_ms"].as_integer(),
            Some(42)
        );
        assert_eq!(
            restored_doc["model_providers"]["custom"]["env_key"].as_str(),
            Some("CUSTOM_KEY")
        );
        assert!(restored_doc["model_providers"]["custom"]["auth"]
            .as_value()
            .is_some_and(TomlValue::is_inline_table));

        let mut edited: DocumentMut = projected.parse().unwrap();
        edited["model_providers"]["custom"]["base_url"] = value("https://user-edited.example/v1");
        let mut active_session = session.clone();
        active_session.active = Some(projection.clone());
        assert!(projection_for_restore(&active_session, Some(&edited.to_string())).is_err());
    }

    #[test]
    #[serial(home_settings)]
    fn official_and_two_members_have_independent_catalog_entries() {
        let home = tempfile::tempdir().unwrap();
        let _env = crate::test_support::TestEnvGuard::isolated(home.path());
        let directory = codex_directory().unwrap();
        fs::create_dir_all(&directory).unwrap();
        let mut official: Value =
            serde_json::from_str(include_str!("../resources/gpt5_5_template.json")).unwrap();
        official["slug"] = json!("official-model");
        fs::write(
            directory.join("models_cache.json"),
            json!({"models":[official]}).to_string(),
        )
        .unwrap();
        let db = Database::memory().unwrap();
        let mut official =
            Provider::with_id("official".into(), "OpenAI Official".into(), json!({}), None);
        official.category = Some("official".into());
        db.save_provider(APP, &official).unwrap();
        for source in ["a", "b"] {
            let provider = Provider::with_id(
                source.into(),
                source.into(),
                json!({"config":"model_provider = \"vendor\"\nmodel = \"vendor/model\"\n[model_providers.vendor]\nname = \"Vendor\"\nbase_url = \"https://gateway.example.test/v1\"\nwire_api = \"responses\"\n"}),
                None,
            );
            db.save_provider(APP, &provider).unwrap();
        }
        let selection = Selection {
            default: "official".into(),
            members: vec!["a".into(), "b".into()],
        };
        let catalog = compile(&db, &selection).unwrap();
        assert_eq!(catalog.default_model, "official-model");
        assert_eq!(catalog.routes.len(), 3);
        assert_eq!(catalog.routes["official-model"].provider, "official");
        for source in ["a", "b"] {
            let route = &catalog.routes[&format!("ccs-{}/vendor/model", provider_key(source))];
            assert_eq!(route.provider, source);
            assert_eq!(route.model, "vendor/model");
        }
        assert!(compile(
            &db,
            &Selection {
                default: "a".into(),
                members: vec!["official".into()]
            }
        )
        .is_err());
    }
}
