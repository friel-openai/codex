use super::cache::FileModelsCache;
use crate::ModelCatalogOriginator;
use crate::cache::ModelsCache;
use crate::cache::ModelsCacheEntry;
use crate::catalog::CatalogModel;
use crate::catalog::CatalogSelection;
use crate::catalog::CatalogState;
use crate::catalog::ModelOrigin;
use crate::catalog::SelectedCatalog;
use crate::collaboration_mode_presets::builtin_collaboration_mode_presets;
use crate::config::CustomModelConfig;
use crate::config::ModelsManagerConfig;
use crate::lookup::CatalogLookupPurpose;
use crate::lookup::LookupOutcome;
use crate::lookup::Resolution;
use crate::model_info;
use arc_swap::ArcSwap;
use chrono::DateTime;
use chrono::Utc;
use codex_http_client::HttpClientFactory;
use codex_login::AuthManager;
use codex_protocol::auth::AuthMode;
use codex_protocol::config_types::CollaborationModeMask;
use codex_protocol::error::CodexErrorDetails;
use codex_protocol::error::Result as CoreResult;
use codex_protocol::openai_models::ModelInfo;
use codex_protocol::openai_models::ModelPreset;
use codex_protocol::openai_models::ModelVisibility;
use codex_protocol::openai_models::ModelsResponse;
use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::LazyLock;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::sync::MutexGuard;
use tokio::sync::RwLock;
use tokio::sync::TryLockError;
use tokio::sync::watch;
use tracing::Instrument as _;
use tracing::error;
use tracing::info;

const MODEL_CACHE_FILE: &str = "models_cache.json";
const DEFAULT_MODEL_CACHE_TTL: Duration = Duration::from_secs(300);

// The embedded catalog cannot change during this process. Preserve the existing empty fallback
// on parse failure, and share the parsed data until a caller needs an owned catalog to mutate.
static BUNDLED_MODELS: LazyLock<Vec<ModelInfo>> =
    LazyLock::new(|| load_remote_models_from_file().unwrap_or_default());

/// Remote endpoint used by the OpenAI-compatible model manager.
///
/// Implementations own provider-specific auth and transport details. The model
/// manager owns refresh policy, cache behavior, and catalog merging; it calls
/// this endpoint only when it decides a remote refresh should happen.
pub trait ModelsEndpointClient: fmt::Debug + Send + Sync {
    /// Return an endpoint whose requests and identity use this catalog originator.
    fn for_originator(
        &self,
        _originator: ModelCatalogOriginator,
    ) -> Option<Arc<dyn ModelsEndpointClient>> {
        None
    }

    /// Opaque identity of the current provider and credentials, without resolving auth.
    ///
    /// Must distinguish provider routing and authenticated principals within the
    /// manager and cache's caller-established scope.
    /// Return `None` when identity is unavailable; cached catalog reuse is then disabled.
    fn identity(&self) -> Option<String>;

    /// Whether auth must be resolved before checking catalog identity.
    fn auth_requires_resolution(&self) -> bool {
        true
    }

    /// Returns whether this provider can authenticate command-scoped requests.
    fn has_command_auth(&self) -> bool;

    /// Returns whether the currently resolved auth can use Codex backend-only models.
    fn uses_codex_backend(&self) -> ModelsEndpointFuture<'_, bool>;

    /// Current auth for a direct OpenAI route where bundled metadata applies.
    fn bundled_model_auth(&self) -> Option<AuthMode> {
        None
    }

    /// Whether the inference route supports tool search without model metadata.
    fn supports_tool_search_fallback(&self) -> bool {
        false
    }

    /// Whether a failed first-party catalog refresh makes fallback capabilities unsafe.
    fn requires_first_party_catalog(&self) -> bool {
        false
    }

    /// Returns whether this provider supports an authoritative catalog with OpenAI API keys.
    fn supports_api_key_models(&self) -> bool {
        false
    }

    /// Returns whether explicit provider configuration supplies API-key authentication.
    /// This takes precedence over any unrelated first-party login used by the picker.
    fn has_provider_api_key(&self) -> bool {
        false
    }

    /// Whether this custom provider can serve a Codex catalog using its gateway credentials.
    fn supports_gateway_catalog(&self) -> bool {
        false
    }

    /// Determines whether this provider uses API key auth to fetch the model catalog.
    fn uses_api_key_auth(&self, login: Option<AuthMode>) -> bool {
        self.has_provider_api_key() || login == Some(AuthMode::ApiKey)
    }

    /// Fetches the latest remote model catalog and optional ETag.
    fn list_models<'a>(
        &'a self,
        client_version: &'a str,
        http_client_factory: HttpClientFactory,
    ) -> ModelsEndpointFuture<'a, CoreResult<ModelsEndpointResponse>>;
}

/// Catalog and validation metadata captured using the credentials for one request.
#[derive(Debug)]
pub struct ModelsEndpointResponse {
    pub models: Vec<ModelInfo>,
    pub etag: Option<String>,
    /// Identity of the credentials actually used to fetch this catalog.
    /// Successful responses must always identify their provider and authentication scope.
    pub identity: String,
}

pub type ModelsEndpointFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Strategy for refreshing available models.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshStrategy {
    /// Use the current in-memory catalog without loading cache or fetching from the network.
    InMemory,
    /// Always fetch from the network, ignoring cache.
    Online,
    /// Only use cached data, never fetch from the network.
    Offline,
    /// Use cache if available and fresh, otherwise fetch from the network.
    OnlineIfUncached,
}

impl RefreshStrategy {
    const fn as_str(self) -> &'static str {
        match self {
            Self::InMemory => "in_memory",
            Self::Online => "online",
            Self::Offline => "offline",
            Self::OnlineIfUncached => "online_if_uncached",
        }
    }
}

impl fmt::Display for RefreshStrategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Initialization preserves a loaded snapshot; explicit refreshes follow their requested policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CatalogLoadMode {
    Initialize,
    Refresh(RefreshStrategy),
}

type SharedModelsEndpointClient = Arc<dyn ModelsEndpointClient>;

/// A successful in-process provider response, before bundled fallback is merged in.
#[derive(Debug)]
pub struct RefreshedModelCatalog {
    identity: String,
    models: Arc<[ModelInfo]>,
}

/// Coordinates model discovery plus cached metadata on disk.
pub trait ModelsManager: fmt::Debug + Send + Sync {
    /// Whether to schedule initialization, without waiting on the catalog lock or auth.
    /// Return true when readiness is unknown or credentials must be resolved first.
    fn needs_initialization(&self) -> bool {
        true
    }

    /// Initialize a newly selected catalog without replacing an already-loaded snapshot.
    /// Stateful managers must check readiness for their current provider and credentials;
    /// a successful empty catalog is initialized too. Static catalogs need no work.
    fn ensure_initialized(
        &self,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, ()>;

    /// Observe successful provider refreshes and invalidations, never cache-only reads.
    fn model_catalog_updates(&self) -> Option<watch::Receiver<Option<Arc<RefreshedModelCatalog>>>> {
        None
    }

    /// Latest successful provider response, only while its credentials are still current.
    fn refreshed_model_catalog(&self) -> Option<Arc<[ModelInfo]>> {
        None
    }

    /// Refresh already-created originator catalogs using their own endpoint and credentials.
    fn refresh_originator_catalogs(
        &self,
        _http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    /// Select an isolated catalog for a supported thread originator. `None` retains this manager.
    fn for_originator(&self, _originator: &str) -> Option<SharedModelsManager> {
        None
    }

    /// Update API-key discovery for this catalog and its derived catalogs.
    /// Static catalogs ignore this setting.
    fn set_api_key_model_discovery_enabled(&self, _enabled: bool) {}

    /// List all available models, refreshing according to the specified strategy.
    ///
    /// Returns model presets sorted by priority and filtered by auth mode and visibility.
    fn list_models(
        &self,
        refresh_strategy: RefreshStrategy,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, Vec<ModelPreset>> {
        Box::pin(
            async move {
                let catalog = self
                    .raw_model_catalog(refresh_strategy, http_client_factory)
                    .await;
                self.build_available_models(catalog.models)
            }
            .instrument(tracing::info_span!(
                "list_models",
                refresh_strategy = %refresh_strategy
            )),
        )
    }

    /// Project model metadata from the source-aware read, using its refresh and fallback policy.
    fn raw_model_catalog(
        &self,
        refresh_strategy: RefreshStrategy,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, ModelsResponse> {
        Box::pin(async move {
            ModelsResponse {
                models: self
                    .model_catalog_with_origins(refresh_strategy, http_client_factory)
                    .await
                    .into_iter()
                    .map(|entry| Arc::unwrap_or_clone(entry.model))
                    .collect(),
            }
        })
    }

    /// Return model metadata and its locally determined source from the same snapshot.
    /// Implement refresh, error handling, and fallback here for both catalog views.
    fn model_catalog_with_origins(
        &self,
        refresh_strategy: RefreshStrategy,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, Vec<CatalogModel>>;

    /// Best-effort refresh after a credential change or failed first-party discovery.
    /// Static catalogs need no refresh. Failures follow the catalog's fallback policy.
    fn refresh_after_auth_change(
        &self,
        _http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    /// Return the current in-memory remote model catalog without refreshing or loading cache state.
    fn get_remote_models(&self) -> ModelsManagerFuture<'_, Vec<ModelInfo>>;

    /// Attempt to return the current in-memory remote model catalog without blocking.
    ///
    /// Returns an error if the internal lock cannot be acquired.
    fn try_get_remote_models(&self) -> Result<Vec<ModelInfo>, TryLockError>;

    /// Return the auth manager used for picker filtering.
    fn auth_manager(&self) -> Option<&AuthManager>;

    /// Return one consistent snapshot of the configured user-defined model aliases.
    fn custom_models_snapshot(&self) -> Arc<HashMap<String, CustomModelConfig>>;

    /// Replace the user-defined model aliases after their configuration has been validated.
    fn replace_custom_models(&self, custom_models: HashMap<String, CustomModelConfig>);

    /// Build picker-ready presets from the active catalog snapshot.
    fn build_available_models(&self, mut remote_models: Vec<ModelInfo>) -> Vec<ModelPreset> {
        remote_models.sort_by_key(|model| model.priority);

        let mut presets: Vec<ModelPreset> = remote_models.iter().cloned().map(Into::into).collect();
        let mut existing_models: HashSet<String> =
            presets.iter().map(|preset| preset.model.clone()).collect();
        let custom_models = self.custom_models_snapshot();
        let mut custom_presets = custom_models
            .iter()
            .filter(|(alias, _custom_model)| existing_models.insert((*alias).clone()))
            .map(|(alias, custom_model)| {
                let backing = find_model_from_candidates(&custom_model.model, &remote_models);
                construct_model_info_for_custom_alias(alias, custom_model, backing).into()
            })
            .collect::<Vec<ModelPreset>>();
        custom_presets.sort_by(|left, right| left.model.cmp(&right.model));
        presets.extend(custom_presets);
        let uses_codex_backend = self
            .auth_manager()
            .is_some_and(AuthManager::current_auth_uses_codex_backend);
        presets = ModelPreset::filter_by_auth(presets, uses_codex_backend);

        ModelPreset::mark_default_by_picker_visibility(&mut presets);

        presets
    }

    /// Build presets for upstream-owned contracts before custom aliases are added.
    fn build_upstream_available_models(
        &self,
        mut remote_models: Vec<ModelInfo>,
    ) -> Vec<ModelPreset> {
        remote_models.sort_by_key(|model| model.priority);
        let presets = remote_models.into_iter().map(Into::into).collect();
        let uses_codex_backend = self
            .auth_manager()
            .is_some_and(AuthManager::current_auth_uses_codex_backend);
        let mut presets = ModelPreset::filter_by_auth(presets, uses_codex_backend);
        ModelPreset::mark_default_by_picker_visibility(&mut presets);
        presets
    }

    /// List collaboration mode presets.
    ///
    /// Returns a static set of presets seeded with the configured model.
    fn list_collaboration_modes(&self) -> Vec<CollaborationModeMask>;

    /// Attempt to list models without blocking, using the current cached state.
    ///
    /// Returns an error if the internal lock cannot be acquired.
    fn try_list_models(&self) -> Result<Vec<ModelPreset>, TryLockError> {
        let remote_models = self.try_get_remote_models()?;
        Ok(self.build_available_models(remote_models))
    }

    /// Attempt to list presets for upstream-owned contracts without blocking.
    fn try_list_upstream_models(&self) -> Result<Vec<ModelPreset>, TryLockError> {
        let remote_models = self.try_get_remote_models()?;
        Ok(self.build_upstream_available_models(remote_models))
    }

    // todo(aibrahim): should be visible to core only and sent on session_configured event
    /// Get the model identifier to use, refreshing according to the specified strategy.
    ///
    /// If `model` is provided, preserves it unless the implementation supports and the policy
    /// allows provider fallback. Otherwise selects the default based on auth mode and available
    /// models.
    fn get_default_model<'a>(
        &'a self,
        model: &'a Option<String>,
        allow_provider_model_fallback: bool,
        refresh_strategy: RefreshStrategy,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'a, String> {
        Box::pin(
            async move {
                if let Some(model) = model.as_ref() {
                    return model.to_string();
                }
                default_model_from_available(
                    self.list_models(refresh_strategy, http_client_factory)
                        .await,
                )
            }
            .instrument(tracing::info_span!(
                "get_default_model",
                model.provided = model.is_some(),
                allow_provider_model_fallback,
                refresh_strategy = %refresh_strategy
            )),
        )
    }

    /// Select a default using a caller's picker view when the implementation supports it.
    /// Other implementations retain their existing default-selection behavior.
    fn get_default_model_with_view<'a>(
        &'a self,
        _view: &'a dyn ModelsManager,
        model: &'a Option<String>,
        allow_provider_model_fallback: bool,
        refresh_strategy: RefreshStrategy,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'a, String> {
        self.get_default_model(
            model,
            allow_provider_model_fallback,
            refresh_strategy,
            http_client_factory,
        )
    }

    // todo(aibrahim): look if we can tighten it to pub(crate)
    /// Resolve model metadata and its source, preserving provenance through config adjustments.
    fn get_model_info<'a>(
        &'a self,
        model: &'a str,
        config: &'a ModelsManagerConfig,
    ) -> ModelsManagerFuture<'a, CatalogModel>;

    /// Detect a fallback snapshot invalidated by a concurrent first-party catalog refresh.
    fn fallback_snapshot_requires_refresh<'a>(
        &'a self,
        _model: &'a CatalogModel,
    ) -> ModelsManagerFuture<'a, bool> {
        Box::pin(async { false })
    }

    /// Refresh models if the provided ETag differs from the cached ETag.
    ///
    /// Uses `Online` strategy to fetch latest models when ETags differ.
    fn refresh_if_new_etag(
        &self,
        etag: String,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, ()>;
}

pub type ModelsManagerFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Shared model manager handle used across runtime services.
pub type SharedModelsManager = Arc<dyn ModelsManager>;

/// A thread's validated aliases over a shared provider catalog.
#[derive(Debug)]
pub struct ThreadModelsManager {
    inner: SharedModelsManager,
    custom_models: Arc<ArcSwap<HashMap<String, CustomModelConfig>>>,
}

impl ThreadModelsManager {
    pub fn new(
        inner: SharedModelsManager,
        custom_models: HashMap<String, CustomModelConfig>,
    ) -> Self {
        Self {
            inner,
            custom_models: Arc::new(ArcSwap::from_pointee(custom_models)),
        }
    }
}

impl ModelsManager for ThreadModelsManager {
    fn needs_initialization(&self) -> bool {
        self.inner.needs_initialization()
    }

    fn ensure_initialized(&self, factory: HttpClientFactory) -> ModelsManagerFuture<'_, ()> {
        self.inner.ensure_initialized(factory)
    }
    fn model_catalog_updates(&self) -> Option<watch::Receiver<Option<Arc<RefreshedModelCatalog>>>> {
        self.inner.model_catalog_updates()
    }
    fn refreshed_model_catalog(&self) -> Option<Arc<[ModelInfo]>> {
        self.inner.refreshed_model_catalog()
    }
    fn refresh_originator_catalogs(
        &self,
        factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, ()> {
        self.inner.refresh_originator_catalogs(factory)
    }
    fn for_originator(&self, originator: &str) -> Option<SharedModelsManager> {
        self.inner.for_originator(originator).map(|inner| {
            Arc::new(Self {
                inner,
                custom_models: Arc::clone(&self.custom_models),
            }) as SharedModelsManager
        })
    }
    fn set_api_key_model_discovery_enabled(&self, enabled: bool) {
        self.inner.set_api_key_model_discovery_enabled(enabled);
    }
    fn raw_model_catalog(
        &self,
        strategy: RefreshStrategy,
        factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, ModelsResponse> {
        self.inner.raw_model_catalog(strategy, factory)
    }
    fn model_catalog_with_origins(
        &self,
        strategy: RefreshStrategy,
        factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, Vec<CatalogModel>> {
        self.inner.model_catalog_with_origins(strategy, factory)
    }
    fn refresh_after_auth_change(&self, factory: HttpClientFactory) -> ModelsManagerFuture<'_, ()> {
        self.inner.refresh_after_auth_change(factory)
    }
    fn get_remote_models(&self) -> ModelsManagerFuture<'_, Vec<ModelInfo>> {
        self.inner.get_remote_models()
    }
    fn try_get_remote_models(&self) -> Result<Vec<ModelInfo>, TryLockError> {
        self.inner.try_get_remote_models()
    }
    fn auth_manager(&self) -> Option<&AuthManager> {
        self.inner.auth_manager()
    }
    fn custom_models_snapshot(&self) -> Arc<HashMap<String, CustomModelConfig>> {
        self.custom_models.load_full()
    }
    fn replace_custom_models(&self, custom_models: HashMap<String, CustomModelConfig>) {
        self.custom_models.store(Arc::new(custom_models));
    }
    fn list_collaboration_modes(&self) -> Vec<CollaborationModeMask> {
        self.inner.list_collaboration_modes()
    }
    fn get_default_model<'a>(
        &'a self,
        model: &'a Option<String>,
        allow_fallback: bool,
        strategy: RefreshStrategy,
        factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'a, String> {
        self.inner
            .get_default_model_with_view(self, model, allow_fallback, strategy, factory)
    }
    fn get_model_info<'a>(
        &'a self,
        model: &'a str,
        config: &'a ModelsManagerConfig,
    ) -> ModelsManagerFuture<'a, CatalogModel> {
        Box::pin(async move {
            let mut config = config.clone();
            if !config.custom_models_authoritative {
                let mut custom_models = self.custom_models_snapshot().as_ref().clone();
                custom_models.extend(config.custom_models);
                config.custom_models = custom_models;
            }
            config.custom_models_authoritative = true;
            self.inner.get_model_info(model, &config).await
        })
    }
    fn fallback_snapshot_requires_refresh<'a>(
        &'a self,
        model: &'a CatalogModel,
    ) -> ModelsManagerFuture<'a, bool> {
        self.inner.fallback_snapshot_requires_refresh(model)
    }
    fn refresh_if_new_etag(
        &self,
        etag: String,
        factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, ()> {
        self.inner.refresh_if_new_etag(etag, factory)
    }
}

/// Only explicit catalogs serialize refresh and suppress bundled fallback. Auth and discovery
/// settings are still evaluated when models are requested.
#[derive(Debug)]
enum CatalogSource {
    Default,
    ExplicitProvider(Mutex<()>),
}

impl CatalogSource {
    fn fallback_models(&self) -> Option<&'static [ModelInfo]> {
        match self {
            Self::Default => Some(BUNDLED_MODELS.as_slice()),
            Self::ExplicitProvider(_) => None,
        }
    }

    async fn refresh_lock(&self) -> Option<MutexGuard<'_, ()>> {
        match self {
            Self::Default => None,
            Self::ExplicitProvider(lock) => Some(lock.lock().await),
        }
    }
}

/// Cache policy and live feature state shared by catalogs with different request credentials.
#[derive(Clone, Debug, Default)]
pub struct ModelCatalogSettings {
    cache: Option<Arc<dyn ModelsCache>>,
    pub api_key_model_discovery_default: bool,
    pub skip_bundled_seed: bool,
    // Before the host publishes a live change, each thread uses its configured default.
    live_discovery: Arc<std::sync::Mutex<Option<bool>>>,
}

impl ModelCatalogSettings {
    pub fn disk(codex_home: PathBuf) -> Self {
        Self::with_cache(Arc::new(FileModelsCache::new(
            codex_home.join(MODEL_CACHE_FILE),
            DEFAULT_MODEL_CACHE_TTL,
        )))
    }

    pub fn with_cache(cache: Arc<dyn ModelsCache>) -> Self {
        Self {
            cache: Some(cache),
            ..Self::default()
        }
    }

    pub fn set_api_key_model_discovery_enabled(&self, enabled: bool) {
        *self
            .live_discovery
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(enabled);
    }

    fn api_key_model_discovery_enabled(&self) -> bool {
        self.live_discovery
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .unwrap_or(self.api_key_model_discovery_default)
    }
}

/// OpenAI-compatible model manager backed by bundled models, cache, and `/models`.
#[derive(Debug)]
pub struct OpenAiModelsManager {
    originator_managers: std::sync::Mutex<HashMap<ModelCatalogOriginator, SharedModelsManager>>,
    remote_models: RwLock<CatalogState>,
    // Concurrent turn and child starts share one retry without blocking reads of known models.
    first_party_recovery: Mutex<()>,
    catalog_updates: watch::Sender<Option<Arc<RefreshedModelCatalog>>>,
    settings: ModelCatalogSettings,
    // Alias refreshes apply to every originator partition of this provider.
    custom_models: Arc<ArcSwap<HashMap<String, CustomModelConfig>>>,
    endpoint_client: SharedModelsEndpointClient,
    catalog_source: CatalogSource,
    auth_manager: Option<Arc<AuthManager>>,
}

/// Static model manager backed by an authoritative in-process catalog.
#[derive(Debug)]
pub struct StaticModelsManager {
    remote_models: Vec<ModelInfo>,
    custom_models: ArcSwap<HashMap<String, CustomModelConfig>>,
    auth_manager: Option<Arc<AuthManager>>,
    origin: ModelOrigin,
}

impl OpenAiModelsManager {
    /// Construct an OpenAI-compatible remote model manager.
    pub fn new(
        codex_home: PathBuf,
        endpoint_client: Arc<dyn ModelsEndpointClient>,
        auth_manager: Option<Arc<AuthManager>>,
    ) -> Self {
        Self::new_with_custom_models(codex_home, endpoint_client, auth_manager, HashMap::new())
    }

    pub fn new_with_custom_models(
        codex_home: PathBuf,
        endpoint_client: Arc<dyn ModelsEndpointClient>,
        auth_manager: Option<Arc<AuthManager>>,
        custom_models: HashMap<String, CustomModelConfig>,
    ) -> Self {
        Self::with_settings_and_custom_models(
            ModelCatalogSettings::disk(codex_home),
            endpoint_client,
            auth_manager,
            custom_models,
        )
    }

    /// Construct an OpenAI-compatible model manager with caching disabled.
    pub fn new_without_cache(
        endpoint_client: Arc<dyn ModelsEndpointClient>,
        auth_manager: Option<Arc<AuthManager>>,
    ) -> Self {
        Self::new_without_cache_and_custom_models(endpoint_client, auth_manager, HashMap::new())
    }

    pub fn new_without_cache_and_custom_models(
        endpoint_client: Arc<dyn ModelsEndpointClient>,
        auth_manager: Option<Arc<AuthManager>>,
        custom_models: HashMap<String, CustomModelConfig>,
    ) -> Self {
        Self::with_settings_and_custom_models(
            ModelCatalogSettings::default(),
            endpoint_client,
            auth_manager,
            custom_models,
        )
    }

    /// Constructs an OpenAI-compatible model manager with a caller-provided cache.
    ///
    /// The cache is consulted by cache-aware refresh strategies. Cache misses and backend errors
    /// fall back to the models endpoint, and cache write failures do not fail model discovery.
    pub fn new_with_cache(
        cache: Arc<dyn ModelsCache>,
        endpoint_client: Arc<dyn ModelsEndpointClient>,
        auth_manager: Option<Arc<AuthManager>>,
    ) -> Self {
        Self::new_with_cache_and_custom_models(cache, endpoint_client, auth_manager, HashMap::new())
    }

    pub fn new_with_cache_and_custom_models(
        cache: Arc<dyn ModelsCache>,
        endpoint_client: Arc<dyn ModelsEndpointClient>,
        auth_manager: Option<Arc<AuthManager>>,
        custom_models: HashMap<String, CustomModelConfig>,
    ) -> Self {
        Self::with_settings_and_custom_models(
            ModelCatalogSettings::with_cache(cache),
            endpoint_client,
            auth_manager,
            custom_models,
        )
    }

    pub fn with_settings(
        settings: ModelCatalogSettings,
        endpoint_client: Arc<dyn ModelsEndpointClient>,
        auth_manager: Option<Arc<AuthManager>>,
    ) -> Self {
        Self::with_settings_and_custom_models(
            settings,
            endpoint_client,
            auth_manager,
            HashMap::new(),
        )
    }

    pub fn with_settings_and_custom_models(
        settings: ModelCatalogSettings,
        endpoint_client: Arc<dyn ModelsEndpointClient>,
        auth_manager: Option<Arc<AuthManager>>,
        custom_models: HashMap<String, CustomModelConfig>,
    ) -> Self {
        Self {
            originator_managers: std::sync::Mutex::new(HashMap::new()),
            first_party_recovery: Mutex::new(()),
            catalog_updates: watch::Sender::new(None),
            remote_models: RwLock::new(CatalogState::bundled(ModelsCacheEntry {
                fetched_at: Utc::now(),
                etag: None,
                client_version: Some(crate::client_version_to_whole()),
                identity: endpoint_client.identity(),
                models: if settings.skip_bundled_seed {
                    Vec::new()
                } else {
                    BUNDLED_MODELS.to_vec()
                },
            })),
            settings,
            custom_models: Arc::new(ArcSwap::from_pointee(custom_models)),
            endpoint_client,
            catalog_source: CatalogSource::Default,
            auth_manager,
        }
    }

    /// Configure a newly constructed manager to use only the provider's explicit catalog.
    /// Clear the bundled seed before sharing it; the existing auth identity must be retained.
    pub fn with_provider_catalog(mut self) -> Self {
        self.catalog_source = CatalogSource::ExplicitProvider(Mutex::new(()));
        self.remote_models.get_mut().entry.models.clear();
        self
    }
}

impl StaticModelsManager {
    /// Construct a static model manager with the source of its supplied catalog.
    pub fn new(
        auth_manager: Option<Arc<AuthManager>>,
        model_catalog: ModelsResponse,
        origin: ModelOrigin,
    ) -> Self {
        Self::new_with_custom_models(auth_manager, model_catalog, origin, HashMap::new())
    }

    pub fn new_with_custom_models(
        auth_manager: Option<Arc<AuthManager>>,
        model_catalog: ModelsResponse,
        origin: ModelOrigin,
        custom_models: HashMap<String, CustomModelConfig>,
    ) -> Self {
        Self {
            remote_models: model_catalog.models,
            custom_models: ArcSwap::from_pointee(custom_models),
            auth_manager,
            origin,
        }
    }
}

impl ModelsManager for OpenAiModelsManager {
    fn needs_initialization(&self) -> bool {
        if self.endpoint_client.auth_requires_resolution() {
            return true;
        }
        if self.api_key_discovery_disabled() {
            return false;
        }
        !self
            .remote_models
            .try_read()
            .is_ok_and(|catalog| self.catalog_is_initialized(&catalog))
    }

    fn get_default_model_with_view<'a>(
        &'a self,
        view: &'a dyn ModelsManager,
        model: &'a Option<String>,
        _allow_fallback: bool,
        strategy: RefreshStrategy,
        factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'a, String> {
        Box::pin(async move {
            if let Some(model) = model {
                return model.clone();
            }
            default_model_from_available(view.list_models(strategy, factory).await)
        })
    }

    fn ensure_initialized(
        &self,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, ()> {
        Box::pin(async move {
            // Resolve lazy credentials before checking the selected catalog's identity.
            self.should_refresh_models().await;
            let initialized = {
                let state = self.remote_models.read().await;
                self.catalog_is_initialized(&state).then(|| {
                    let selection = if self.api_key_discovery_disabled() {
                        CatalogSelection::DiscoveryDisabled
                    } else {
                        CatalogSelection::CurrentSnapshot
                    };
                    Resolution::Snapshot.selected(&state, selection)
                })
            };
            if let Some(outcome) = initialized {
                outcome.record();
                return;
            }
            let resolution = self
                .load_catalog(CatalogLoadMode::Initialize, &http_client_factory)
                .await
                .unwrap_or_else(|err| {
                    error!("failed to initialize model catalog: {err}");
                    Resolution::Failed
                });
            let state = self.remote_models.read().await;
            let selected = self.models_for_entry(&state.entry);
            let outcome = resolution.selected(&state, selected.selection);
            drop(state);
            outcome.record();
        })
    }

    fn model_catalog_updates(&self) -> Option<watch::Receiver<Option<Arc<RefreshedModelCatalog>>>> {
        Some(self.catalog_updates.subscribe())
    }

    fn refreshed_model_catalog(&self) -> Option<Arc<[ModelInfo]>> {
        let catalog = self.catalog_updates.borrow();
        let catalog = catalog.as_ref()?;
        if self.api_key_discovery_disabled()
            || self.endpoint_client.identity().as_ref() != Some(&catalog.identity)
        {
            return None;
        }
        Some(Arc::clone(&catalog.models))
    }

    fn refresh_originator_catalogs(
        &self,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, ()> {
        let managers: Vec<_> = self
            .originator_managers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        Box::pin(async move {
            for manager in managers {
                CatalogLookupPurpose::Maintenance
                    .scope(
                        manager.list_models(RefreshStrategy::Online, http_client_factory.clone()),
                    )
                    .await;
            }
        })
    }

    fn model_catalog_with_origins(
        &self,
        refresh_strategy: RefreshStrategy,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, Vec<CatalogModel>> {
        Box::pin(async move {
            let resolution = if refresh_strategy == RefreshStrategy::InMemory {
                Resolution::Snapshot
            } else {
                self.load_catalog(
                    CatalogLoadMode::Refresh(refresh_strategy),
                    &http_client_factory,
                )
                .await
                .unwrap_or_else(|err| {
                    error!("failed to refresh available models: {err}");
                    Resolution::Failed
                })
            };
            let state = self.remote_models.read().await;
            let selected = self.models_for_entry(&state.entry);
            let outcome = resolution.selected(&state, selected.selection);
            let catalog = state.model_catalog(selected);
            drop(state);
            outcome.record();
            catalog
        })
    }

    fn for_originator(&self, originator: &str) -> Option<SharedModelsManager> {
        let originator = ModelCatalogOriginator::from_originator(originator)?;
        let mut managers = self
            .originator_managers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(manager) = managers.get(&originator) {
            return Some(Arc::clone(manager));
        }
        let endpoint = self.endpoint_client.for_originator(originator)?;
        // A backend that cannot partition must not overwrite the default catalog.
        let mut settings = self.settings.clone();
        settings.cache = settings
            .cache
            .as_ref()
            .and_then(|cache| cache.for_originator(originator));
        let mut manager = Self::with_settings_and_custom_models(
            settings,
            endpoint,
            self.auth_manager.clone(),
            HashMap::new(),
        );
        manager.custom_models = Arc::clone(&self.custom_models);
        if matches!(self.catalog_source, CatalogSource::ExplicitProvider(_)) {
            manager = manager.with_provider_catalog();
        }
        let manager: SharedModelsManager = Arc::new(manager);
        managers.insert(originator, Arc::clone(&manager));
        Some(manager)
    }

    fn set_api_key_model_discovery_enabled(&self, enabled: bool) {
        self.settings.set_api_key_model_discovery_enabled(enabled);
    }

    fn refresh_after_auth_change(
        &self,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, ()> {
        Box::pin(async move {
            let refresh = async {
                // Resolve lazy command credentials before comparing catalog identities.
                if !self.should_refresh_models().await {
                    return Ok(());
                }
                if self.can_reuse_without_refresh(&*self.remote_models.read().await) {
                    return Ok(());
                }
                self.refresh_available_models(
                    RefreshStrategy::OnlineIfUncached,
                    &http_client_factory,
                )
                .await
            };
            // Include auth resolution and cache access in the best-effort deadline.
            if !matches!(
                tokio::time::timeout(Duration::from_secs(/*secs*/ 5), refresh).await,
                Ok(Ok(()))
            ) {
                tracing::warn!("model catalog refresh before turn failed or timed out");
            }
        })
    }

    fn get_remote_models(&self) -> ModelsManagerFuture<'_, Vec<ModelInfo>> {
        Box::pin(async move { self.read_snapshot(self.remote_models.read().await) })
    }

    fn try_get_remote_models(&self) -> Result<Vec<ModelInfo>, TryLockError> {
        let state = self
            .remote_models
            .try_read()
            .inspect_err(|_| LookupOutcome::BUSY.record())?;
        Ok(self.read_snapshot(state))
    }

    fn auth_manager(&self) -> Option<&AuthManager> {
        self.auth_manager.as_deref()
    }

    #[tracing::instrument(skip_all, fields(model = model))]
    fn get_model_info<'a>(
        &'a self,
        model: &'a str,
        config: &'a ModelsManagerConfig,
    ) -> ModelsManagerFuture<'a, CatalogModel> {
        Box::pin(async move {
            let first_party_catalog = self.endpoint_client.requires_first_party_catalog()
                && matches!(&self.catalog_source, CatalogSource::Default);
            let (remote, failed_catalog, failure_revision) = {
                let entry = self.remote_models.read().await;
                let failed_catalog = entry
                    .failed_first_party_identities
                    .contains(&self.endpoint_client.identity());
                let selected = self.models_for_entry(&entry.entry);
                let models = &selected.models;
                let custom_models = self.custom_models_snapshot();
                if let Some(custom_model) = config.custom_models.get(model).or_else(|| {
                    (!config.custom_models_authoritative)
                        .then(|| custom_models.get(model))
                        .flatten()
                }) {
                    let resolved =
                        resolve_custom_alias(model, models, config, custom_model, |slug| {
                            entry.model_origin(&selected, slug)
                        });
                    return mark_catalog_fallback(
                        resolved,
                        first_party_catalog,
                        failed_catalog,
                        entry.first_party_failure_revision,
                    );
                }
                let model = match &self.catalog_source {
                    CatalogSource::Default => find_model_from_candidates(model, models),
                    CatalogSource::ExplicitProvider(_) => models
                        .iter()
                        .find(|candidate| candidate.slug == model)
                        .cloned(),
                };
                (
                    model.map(|model| CatalogModel {
                        origin: entry.model_origin(&selected, &model.slug),
                        model: model.into(),
                    }),
                    failed_catalog,
                    entry.first_party_failure_revision,
                )
            };
            // Recover settings for a requested model without adding it to the provider's picker.
            let remote = remote.or_else(|| {
                if config.model_catalog.is_some() || self.settings.skip_bundled_seed {
                    return None;
                }
                let bundled = self.catalog_source.fallback_models()?;
                let auth = self.endpoint_client.bundled_model_auth()?;
                let Some(entry) = bundled.iter().find(|entry| entry.slug == model) else {
                    if !auth.has_chatgpt_account() {
                        return None;
                    }
                    // Keep the bundled default's instructions, tools and request format together.
                    let default = bundled
                        .iter()
                        .filter(|entry| entry.visibility == ModelVisibility::List)
                        .min_by_key(|entry| entry.priority)?;
                    tracing::warn!("Unknown ChatGPT model. Using the bundled default's metadata.");
                    return Some(CatalogModel {
                        model: ModelInfo {
                            display_name: model.to_owned(),
                            ..default.clone()
                        }
                        .into(),
                        origin: ModelOrigin::Synthetic,
                    });
                };
                (auth.uses_codex_backend() || entry.supported_in_api).then(|| CatalogModel {
                    model: entry.clone().into(),
                    origin: ModelOrigin::Bundled,
                })
            });
            let mut resolved = construct_model_info(model, remote, config);
            // Sending every tool schema can exhaust the context even after compaction.
            if resolved.origin == ModelOrigin::Synthetic
                && config.model_catalog.is_none()
                && self.endpoint_client.supports_tool_search_fallback()
            {
                resolved.supports_search_tool = true;
            }
            mark_catalog_fallback(
                resolved,
                first_party_catalog,
                failed_catalog,
                failure_revision,
            )
        })
    }

    fn fallback_snapshot_requires_refresh<'a>(
        &'a self,
        model: &'a CatalogModel,
    ) -> ModelsManagerFuture<'a, bool> {
        Box::pin(async move {
            if model.origin.catalog_refresh_failed() {
                return true;
            }
            let snapshot_revision = match model.origin {
                ModelOrigin::BundledFirstParty { failure_revision }
                | ModelOrigin::SyntheticFirstParty { failure_revision } => failure_revision,
                ModelOrigin::Bundled | ModelOrigin::Synthetic => 0,
                _ => return false,
            };
            if !self.endpoint_client.requires_first_party_catalog()
                || matches!(&self.catalog_source, CatalogSource::ExplicitProvider(_))
            {
                return false;
            }
            let state = self.remote_models.read().await;
            let identity = self.endpoint_client.identity();
            if state.failed_first_party_identities.contains(&identity) {
                return true;
            }
            if snapshot_revision == state.first_party_failure_revision {
                return false;
            }
            // A global revision also invalidates a snapshot when the identity
            // changed after a failure. A current catalog can establish that the
            // slug is still unknown without using a stale known-model fallback.
            let selected = self.models_for_entry(&state.entry);
            if selected.selection != CatalogSelection::CurrentSnapshot {
                return true;
            }
            let slug = model.request_model.as_deref().unwrap_or(&model.slug);
            find_model_from_candidates(slug, &selected.models)
                .is_some_and(|candidate| state.provider_model_ids.contains(&candidate.slug))
        })
    }

    fn custom_models_snapshot(&self) -> Arc<HashMap<String, CustomModelConfig>> {
        self.custom_models.load_full()
    }

    fn replace_custom_models(&self, custom_models: HashMap<String, CustomModelConfig>) {
        self.custom_models.store(Arc::new(custom_models));
    }

    fn list_collaboration_modes(&self) -> Vec<CollaborationModeMask> {
        builtin_collaboration_mode_presets()
    }

    fn refresh_if_new_etag(
        &self,
        etag: String,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, ()> {
        Box::pin(OpenAiModelsManager::refresh_if_new_etag(
            self,
            etag,
            http_client_factory,
        ))
    }
}

impl OpenAiModelsManager {
    fn read_snapshot(
        &self,
        state: tokio::sync::RwLockReadGuard<'_, CatalogState>,
    ) -> Vec<ModelInfo> {
        let selected = self.models_for_entry(&state.entry);
        let outcome = Resolution::Snapshot.selected(&state, selected.selection);
        let models = selected.models.into_owned();
        drop(state);
        outcome.record();
        models
    }

    fn catalog_is_initialized(&self, catalog: &CatalogState) -> bool {
        catalog.initialized && self.can_reuse_without_refresh(catalog)
    }

    fn can_reuse_without_refresh(&self, catalog: &CatalogState) -> bool {
        catalog.entry.identity.is_some()
            && catalog.entry.identity == self.endpoint_client.identity()
            && !catalog
                .failed_first_party_identities
                .contains(&catalog.entry.identity)
    }

    /// Selects the catalog available under the current provider and auth identity.
    fn models_for_entry<'a>(&self, entry: &'a ModelsCacheEntry) -> SelectedCatalog<'a> {
        let selection = if self.api_key_discovery_disabled() {
            CatalogSelection::DiscoveryDisabled
        } else if entry.identity.is_some() && entry.identity == self.endpoint_client.identity() {
            CatalogSelection::CurrentSnapshot
        } else {
            CatalogSelection::Fallback
        };
        let models = match selection {
            CatalogSelection::CurrentSnapshot => entry.models.as_slice(),
            CatalogSelection::DiscoveryDisabled | CatalogSelection::Fallback => {
                self.catalog_source.fallback_models().unwrap_or_default()
            }
        };
        SelectedCatalog {
            selection,
            models: Cow::Borrowed(models),
        }
    }

    async fn refresh_if_new_etag(&self, etag: String, http_client_factory: HttpClientFactory) {
        let refresh_guard = self.catalog_source.refresh_lock().await;
        let (identity, current_etag) = {
            let entry = self.remote_models.read().await;
            (entry.entry.identity.clone(), entry.entry.etag.clone())
        };
        let identity = identity.filter(|id| Some(id) == self.endpoint_client.identity().as_ref());
        let (result, matched_identity) = match (identity.as_deref(), current_etag.as_deref()) {
            (Some(id), Some(cached)) if cached == etag => ("match", Some(id)),
            (Some(_), Some(_)) => ("mismatch", None),
            _ => ("no_baseline", None),
        };
        if let Some(metrics) = codex_otel::global() {
            let _ = metrics.counter(
                "codex.remote_models.etag_hint",
                /*inc*/ 1,
                &[("result", result)],
            );
        }
        if let Some(identity) = matched_identity {
            if let Some(cache) = self.settings.cache.as_ref()
                && let Err(err) = cache
                    .refresh_ttl(&crate::client_version_to_whole(), identity, &etag)
                    .await
            {
                error!("failed to renew cache TTL: {err}");
            }
            return;
        }
        drop(refresh_guard);
        if let Err(err) = self
            .refresh_available_models(RefreshStrategy::Online, &http_client_factory)
            .await
        {
            error!("failed to refresh available models: {err}");
        }
    }

    /// Refresh available models according to the specified strategy.
    async fn refresh_available_models(
        &self,
        refresh_strategy: RefreshStrategy,
        http_client_factory: &HttpClientFactory,
    ) -> CoreResult<()> {
        CatalogLookupPurpose::Maintenance
            .scope(self.load_catalog(
                CatalogLoadMode::Refresh(refresh_strategy),
                http_client_factory,
            ))
            .await
            .map(|_| ())
    }

    async fn load_catalog(
        &self,
        mode: CatalogLoadMode,
        http_client_factory: &HttpClientFactory,
    ) -> CoreResult<Resolution> {
        let _refresh_guard = self.catalog_source.refresh_lock().await;
        // API-key discovery must be enabled and supported before reusing a remote catalog.
        // Otherwise even a matching cache from an earlier run would bypass bundled-only behavior.
        // Command-auth providers retain their existing discovery behavior.
        if self.api_key_discovery_disabled() {
            return Ok(Resolution::Disabled);
        }
        let should_refresh = self.should_refresh_models().await;
        if mode == CatalogLoadMode::Initialize
            && self.catalog_is_initialized(&*self.remote_models.read().await)
        {
            return Ok(Resolution::Snapshot);
        }
        if !should_refresh {
            if matches!(
                mode,
                CatalogLoadMode::Initialize
                    | CatalogLoadMode::Refresh(
                        RefreshStrategy::Offline | RefreshStrategy::OnlineIfUncached
                    )
            ) {
                return Ok(self
                    .try_load_cache(mode)
                    .await
                    .unwrap_or(Resolution::Snapshot));
            }
            return Ok(Resolution::Snapshot);
        }
        match mode {
            CatalogLoadMode::Refresh(RefreshStrategy::InMemory) => Ok(Resolution::Snapshot),
            CatalogLoadMode::Refresh(RefreshStrategy::Offline) => Ok(self
                .try_load_cache(mode)
                .await
                .unwrap_or(Resolution::Snapshot)),
            CatalogLoadMode::Initialize
            | CatalogLoadMode::Refresh(RefreshStrategy::OnlineIfUncached) => {
                if let Some(resolution) = self.try_load_cache(mode).await {
                    return Ok(resolution);
                }
                let identity = self.endpoint_client.identity();
                if self
                    .remote_models
                    .read()
                    .await
                    .failed_first_party_identities
                    .contains(&identity)
                {
                    return tokio::time::timeout(
                        Duration::from_secs(5),
                        self.retry_failed_catalog(identity, mode, http_client_factory),
                    )
                    .await
                    .map_err(|_| codex_protocol::error::CodexErr::RequestTimeout)?;
                }
                self.fetch_and_update_models(http_client_factory, mode)
                    .await
            }
            CatalogLoadMode::Refresh(RefreshStrategy::Online) => {
                self.fetch_and_update_models(http_client_factory, mode)
                    .await
            }
        }
    }

    /// A retained provider snapshot can still serve known models, but only a successful
    /// request for the failed identity can establish that its missing models are unknown.
    async fn retry_failed_catalog(
        &self,
        identity: Option<String>,
        mode: CatalogLoadMode,
        http_client_factory: &HttpClientFactory,
    ) -> CoreResult<Resolution> {
        let Ok(_retry) = self.first_party_recovery.try_lock() else {
            // The caller resolves model metadata again after the in-flight attempt finishes.
            drop(self.first_party_recovery.lock().await);
            return Ok(Resolution::Snapshot);
        };
        if self.endpoint_client.identity() != identity
            || self.api_key_discovery_disabled()
            || !self
                .remote_models
                .read()
                .await
                .failed_first_party_identities
                .contains(&identity)
        {
            return Ok(Resolution::Snapshot);
        }
        self.fetch_and_update_models(http_client_factory, mode)
            .await
    }

    async fn fetch_and_update_models(
        &self,
        http_client_factory: &HttpClientFactory,
        mode: CatalogLoadMode,
    ) -> CoreResult<Resolution> {
        let client_version = crate::client_version_to_whole();
        let request_identity = self.endpoint_client.identity();
        let ModelsEndpointResponse {
            models,
            etag,
            identity,
        } = match self
            .endpoint_client
            .list_models(&client_version, http_client_factory.clone())
            .await
        {
            Ok(response) => response,
            Err(error) => {
                // A failed fetch is not an authoritative empty catalog. Keep the last
                // successful snapshot (and its original freshness) unless access was
                // explicitly rejected. Provider/auth identity checks still govern reuse.
                let implicit_gateway = matches!(self.catalog_source, CatalogSource::Default)
                    && self.endpoint_client.supports_gateway_catalog();
                let is_provider_catalog = implicit_gateway
                    || matches!(&self.catalog_source, CatalogSource::ExplicitProvider(_));
                if !is_provider_catalog && self.endpoint_client.requires_first_party_catalog() {
                    let mut current = self.remote_models.write().await;
                    // An auth change during the request makes its failing identity
                    // ambiguous. Neither identity may use fallback capabilities
                    // until a catalog refresh succeeds for that identity.
                    current
                        .failed_first_party_identities
                        .insert(request_identity.clone());
                    current
                        .failed_first_party_identities
                        .insert(self.endpoint_client.identity());
                    current.first_party_failure_revision =
                        current.first_party_failure_revision.saturating_add(1);
                }
                let access_denied = matches!(error.http_status_code_value(), Some(401 | 403));
                let credentials_rejected = matches!(
                    error.details(),
                    CodexErrorDetails::RefreshTokenFailed(_)
                        | CodexErrorDetails::GatewayLoginRequired(_)
                );

                if is_provider_catalog && (access_denied || credentials_rejected) {
                    {
                        let mut current = self.remote_models.write().await;
                        let CatalogState {
                            entry: current,
                            provider_model_ids,
                            initialized,
                            ..
                        } = &mut *current;
                        if request_identity != self.endpoint_client.identity() {
                            return Err(error);
                        }
                        // Keep this failure in memory even if persistent invalidation fails.
                        current.fetched_at = DateTime::<Utc>::MIN_UTC;
                        current.models.clear();
                        provider_model_ids.clear();
                        current.etag = None;
                        // A gateway can deny the optional catalog route and still allow inference.
                        // Drop its snapshot identity so the picker uses the bundled models.
                        if implicit_gateway && !credentials_rejected {
                            current.identity = None;
                        } else {
                            current.identity.clone_from(&request_identity);
                        }
                        *initialized = true;
                        self.catalog_updates.send_replace(None);
                    }
                    if let Some(identity) = request_identity
                        && let Some(cache) = self.settings.cache.as_ref()
                    {
                        let invalidation = async {
                            if let Some(mut entry) = CatalogLookupPurpose::Maintenance
                                .scope(cache.load(&client_version))
                                .await?
                                && entry.identity.as_deref() == Some(&identity)
                                && entry.client_version.as_deref() == Some(&client_version)
                            {
                                // Preserve backend lookup keys, but force a cache miss after restart.
                                entry.fetched_at = DateTime::<Utc>::MIN_UTC;
                                entry.etag = None;
                                entry.models.clear();
                                cache.store(&entry).await?;
                            }
                            Ok::<_, crate::cache::ModelsCacheError>(())
                        };
                        if let Err(err) = invalidation.await {
                            error!("failed to invalidate models cache: {err}");
                        }
                    }
                }
                if implicit_gateway && !credentials_rejected {
                    // Automatic discovery is optional. Let the picker use the available catalog.
                    tracing::debug!(%error, "gateway model catalog unavailable");
                    return Ok(Resolution::Failed);
                }
                return Err(error);
            }
        };
        if Some(&identity) != self.endpoint_client.identity().as_ref()
            || (mode == CatalogLoadMode::Initialize
                && self.catalog_is_initialized(&*self.remote_models.read().await))
        {
            return Ok(Resolution::Fetched(None));
        }
        let refreshed = Arc::new(RefreshedModelCatalog {
            identity: identity.clone(),
            models: models.clone().into(),
        });
        let entry = ModelsCacheEntry {
            fetched_at: Utc::now(),
            etag,
            client_version: Some(client_version),
            identity: Some(identity),
            models,
        };
        if let Some(cache) = self.settings.cache.as_ref()
            && let Err(err) = cache.store(&entry).await
        {
            error!("failed to write models cache: {err}");
        }
        let mut current = self.remote_models.write().await;
        if self.apply_remote_models(&mut current, entry, mode) {
            self.catalog_updates.send_replace(Some(refreshed));
            Ok(Resolution::Fetched(Some(current.generation)))
        } else {
            Ok(Resolution::Fetched(None))
        }
    }

    fn supports_api_key_discovery(&self) -> bool {
        self.endpoint_client.supports_api_key_models()
            && !self.endpoint_client.has_command_auth()
            && self.uses_api_key_auth()
    }

    // A runtime opt-out must hide catalogs fetched before the flag was disabled, too.
    fn api_key_discovery_disabled(&self) -> bool {
        self.uses_api_key_auth()
            && !self.endpoint_client.has_command_auth()
            && (!self.endpoint_client.supports_api_key_models()
                || !self.settings.api_key_model_discovery_enabled())
    }

    fn uses_api_key_auth(&self) -> bool {
        self.endpoint_client.uses_api_key_auth(
            self.auth_manager
                .as_ref()
                .and_then(|manager| manager.auth_mode()),
        )
    }

    async fn should_refresh_models(&self) -> bool {
        self.endpoint_client.supports_gateway_catalog()
            || self.endpoint_client.uses_codex_backend().await
            || self.endpoint_client.has_command_auth()
            || self.supports_api_key_discovery()
    }

    /// Publish only while the request identity still matches, including after async storage.
    fn apply_remote_models(
        &self,
        current: &mut CatalogState,
        entry: ModelsCacheEntry,
        mode: CatalogLoadMode,
    ) -> bool {
        // A refresh may finish while initialization awaits cache or network I/O.
        // Check under the write lock so initialization cannot replace its loaded snapshot.
        if entry.identity != self.endpoint_client.identity()
            || (mode == CatalogLoadMode::Initialize && self.catalog_is_initialized(current))
        {
            return false;
        }
        let mut catalog = CatalogState::provider(entry);
        catalog.failed_first_party_identities = current.failed_first_party_identities.clone();
        catalog
            .failed_first_party_identities
            .remove(&catalog.entry.identity);
        catalog.first_party_failure_revision = current.first_party_failure_revision;
        let entry = &mut catalog.entry;
        let remote_only = entry
            .models
            .iter()
            .any(|model| model.visibility == ModelVisibility::List)
            && (self.supports_api_key_discovery()
                || self.auth_manager.as_ref().is_some_and(|auth_manager| {
                    auth_manager
                        .auth_mode()
                        .is_some_and(AuthMode::has_chatgpt_account)
                }));
        if !remote_only
            && !self.endpoint_client.supports_gateway_catalog()
            && let Some(models) = self.catalog_source.fallback_models()
        {
            let mut models = models.to_vec();
            for model in std::mem::take(&mut entry.models) {
                if let Some(index) = models
                    .iter()
                    .position(|existing| existing.slug == model.slug)
                {
                    models[index] = model;
                } else {
                    models.push(model);
                }
            }
            entry.models = models;
        }
        catalog.generation = current.generation.wrapping_add(1);
        *current = catalog;
        true
    }

    /// Attempt to satisfy the refresh from the cache when it matches the provider and TTL.
    async fn try_load_cache(&self, mode: CatalogLoadMode) -> Option<Resolution> {
        let cache = self.settings.cache.as_ref()?;
        let _timer =
            codex_otel::start_global_timer("codex.remote_models.load_cache.duration_ms", &[]);
        let client_version = crate::client_version_to_whole();
        info!(client_version, "models cache: evaluating cache eligibility");
        let identity = self.endpoint_client.identity();
        {
            let current = self.remote_models.read().await;
            if identity.is_none() || current.failed_first_party_identities.contains(&identity) {
                return None;
            }
            // An access rejection must not be replaced by stale cache data if invalidation failed.
            if current.entry.fetched_at == DateTime::<Utc>::MIN_UTC
                && current.entry.identity == identity
            {
                return None;
            }
        }
        let (cache_entry, layer) = match cache.load_with_source(&client_version).await {
            Ok(Some(cache_entry)) => cache_entry,
            Ok(None) => {
                info!("models cache: no usable cache entry");
                return None;
            }
            Err(err) => {
                error!("failed to load models cache: {err}");
                return None;
            }
        };
        if cache_entry.fetched_at == DateTime::<Utc>::MIN_UTC {
            return None;
        }
        if cache_entry.client_version.as_deref() != Some(client_version.as_str()) {
            info!(
                expected_version = client_version,
                cached_version = ?cache_entry.client_version,
                "models cache: cache version mismatch"
            );
            return None;
        }
        if cache_entry.identity != identity || self.endpoint_client.identity() != identity {
            info!("models cache: provider or auth identity mismatch");
            return None;
        }
        let mut current = self.remote_models.write().await;
        // Even a matching, unexpired disk entry can predate a failed online refresh.
        // Recheck under the publication lock in case discovery failed during cache I/O.
        if current
            .failed_first_party_identities
            .contains(&cache_entry.identity)
        {
            return None;
        }
        if mode == CatalogLoadMode::Initialize && self.catalog_is_initialized(&current) {
            return Some(Resolution::Snapshot);
        }
        self.apply_remote_models(&mut current, cache_entry, mode)
            .then_some(Resolution::Cached(layer, current.generation))
    }
}

impl ModelsManager for StaticModelsManager {
    fn needs_initialization(&self) -> bool {
        false
    }

    fn get_default_model_with_view<'a>(
        &'a self,
        view: &'a dyn ModelsManager,
        model: &'a Option<String>,
        allow_fallback: bool,
        strategy: RefreshStrategy,
        factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'a, String> {
        Box::pin(async move {
            let models = view.list_models(strategy, factory).await;
            if allow_fallback && !requested_model_is_available(model.as_deref(), &models) {
                return default_model_from_available(models);
            }
            model
                .clone()
                .unwrap_or_else(|| default_model_from_available(models))
        })
    }

    fn ensure_initialized(
        &self,
        _http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    fn model_catalog_with_origins(
        &self,
        _refresh_strategy: RefreshStrategy,
        _http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, Vec<CatalogModel>> {
        Box::pin(async move {
            self.remote_models
                .iter()
                .cloned()
                .map(|model| CatalogModel {
                    model: model.into(),
                    origin: self.origin,
                })
                .collect()
        })
    }
    #[tracing::instrument(skip_all, fields(model = model))]
    fn get_model_info<'a>(
        &'a self,
        model: &'a str,
        config: &'a ModelsManagerConfig,
    ) -> ModelsManagerFuture<'a, CatalogModel> {
        Box::pin(async move {
            let custom_models = self.custom_models_snapshot();
            if let Some(custom_model) = config.custom_models.get(model).or_else(|| {
                (!config.custom_models_authoritative)
                    .then(|| custom_models.get(model))
                    .flatten()
            }) {
                return resolve_custom_alias(
                    model,
                    &self.remote_models,
                    config,
                    custom_model,
                    |_| self.origin,
                );
            }
            construct_model_info_from_candidates(model, &self.remote_models, self.origin, config)
        })
    }

    fn get_default_model<'a>(
        &'a self,
        model: &'a Option<String>,
        allow_provider_model_fallback: bool,
        refresh_strategy: RefreshStrategy,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'a, String> {
        Box::pin(
            async move {
                let available_models = self
                    .list_models(refresh_strategy, http_client_factory)
                    .await;
                let requested_model = model.as_deref();

                if allow_provider_model_fallback {
                    if requested_model_is_available(requested_model, &available_models)
                        && let Some(requested_model) = requested_model
                    {
                        return requested_model.to_string();
                    }
                    return default_model_from_available(available_models);
                }

                model
                    .clone()
                    .unwrap_or_else(|| default_model_from_available(available_models))
            }
            .instrument(tracing::info_span!(
                "get_default_model",
                model.provided = model.is_some(),
                allow_provider_model_fallback,
                refresh_strategy = %refresh_strategy
            )),
        )
    }

    fn get_remote_models(&self) -> ModelsManagerFuture<'_, Vec<ModelInfo>> {
        Box::pin(async { self.remote_models.clone() })
    }

    fn try_get_remote_models(&self) -> Result<Vec<ModelInfo>, TryLockError> {
        Ok(self.remote_models.clone())
    }

    fn auth_manager(&self) -> Option<&AuthManager> {
        self.auth_manager.as_deref()
    }

    fn custom_models_snapshot(&self) -> Arc<HashMap<String, CustomModelConfig>> {
        self.custom_models.load_full()
    }

    fn replace_custom_models(&self, custom_models: HashMap<String, CustomModelConfig>) {
        self.custom_models.store(Arc::new(custom_models));
    }

    fn list_collaboration_modes(&self) -> Vec<CollaborationModeMask> {
        builtin_collaboration_mode_presets()
    }

    fn refresh_if_new_etag(
        &self,
        _etag: String,
        _http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, ()> {
        Box::pin(async {})
    }
}

fn load_remote_models_from_file() -> Result<Vec<ModelInfo>, std::io::Error> {
    Ok(crate::bundled_models_response()?.models)
}

fn default_model_from_available(available: Vec<ModelPreset>) -> String {
    available
        .iter()
        .find(|model| model.is_default)
        .or_else(|| available.first())
        .map(|model| model.model.clone())
        .unwrap_or_default()
}

fn requested_model_is_available(
    requested_model: Option<&str>,
    available_models: &[ModelPreset],
) -> bool {
    requested_model.is_some_and(|requested_model| {
        available_models
            .iter()
            .any(|available_model| available_model.model == requested_model)
    })
}

fn find_model_by_longest_prefix(model: &str, candidates: &[ModelInfo]) -> Option<ModelInfo> {
    let mut best: Option<ModelInfo> = None;
    for candidate in candidates {
        if !model.starts_with(&candidate.slug) {
            continue;
        }
        let is_better_match = if let Some(current) = best.as_ref() {
            candidate.slug.len() > current.slug.len()
        } else {
            true
        };
        if is_better_match {
            best = Some(candidate.clone());
        }
    }
    best
}

fn find_model_by_namespaced_suffix(model: &str, candidates: &[ModelInfo]) -> Option<ModelInfo> {
    // Retry metadata lookup for a single namespaced slug like `namespace/model-name`.
    //
    // This only strips one leading namespace segment and only when the namespace looks
    // like a simple provider id to avoid broadly matching arbitrary aliases.
    let (namespace, suffix) = model.split_once('/')?;
    if suffix.contains('/') {
        return None;
    }
    if namespace.is_empty()
        || !namespace
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return None;
    }
    find_model_by_longest_prefix(suffix, candidates)
}

/// Selects owned model metadata without applying configuration overrides.
fn find_model_from_candidates(model: &str, candidates: &[ModelInfo]) -> Option<ModelInfo> {
    // First use the normal longest-prefix match. If that misses, allow a narrowly scoped
    // retry for namespaced slugs like `custom/gpt-5.3-codex`.
    find_model_by_longest_prefix(model, candidates)
        .or_else(|| find_model_by_namespaced_suffix(model, candidates))
}

pub(crate) fn construct_model_info_from_candidates(
    model: &str,
    candidates: &[ModelInfo],
    origin: ModelOrigin,
    config: &ModelsManagerConfig,
) -> CatalogModel {
    if let Some(custom_model) = config.custom_models.get(model) {
        return resolve_custom_alias(model, candidates, config, custom_model, |_| origin);
    }
    let remote = find_model_from_candidates(model, candidates).map(|model| CatalogModel {
        model: model.into(),
        origin,
    });
    construct_model_info(model, remote, config)
}

fn resolve_custom_alias(
    alias: &str,
    candidates: &[ModelInfo],
    config: &ModelsManagerConfig,
    custom_model: &CustomModelConfig,
    origin_for_slug: impl FnOnce(&str) -> ModelOrigin,
) -> CatalogModel {
    let backing = find_model_from_candidates(&custom_model.model, candidates);
    // Use the backing slug before rewriting it to the alias.
    let origin = backing
        .as_ref()
        .map_or(ModelOrigin::Synthetic, |model| origin_for_slug(&model.slug));
    let mut config = config.clone();
    config.model_context_window = custom_model
        .model_context_window
        .or(config.model_context_window);
    config.model_auto_compact_token_limit = custom_model
        .model_auto_compact_token_limit
        .or(config.model_auto_compact_token_limit);
    let metadata = construct_model_info_for_custom_alias(alias, custom_model, backing);
    CatalogModel {
        model: model_info::with_config_overrides(metadata, &config).into(),
        origin,
    }
}

fn construct_model_info(
    model: &str,
    remote: Option<CatalogModel>,
    config: &ModelsManagerConfig,
) -> CatalogModel {
    let mut resolved = remote.unwrap_or_else(|| CatalogModel {
        model: model_info::model_info_from_slug(model).into(),
        origin: ModelOrigin::Synthetic,
    });
    let mut metadata = Arc::unwrap_or_clone(resolved.model);
    metadata.slug = model.to_owned();
    resolved.model = model_info::with_config_overrides(metadata, config).into();
    resolved
}

fn mark_catalog_fallback(
    mut model: CatalogModel,
    first_party_catalog: bool,
    failed_catalog: bool,
    failure_revision: u64,
) -> CatalogModel {
    if failed_catalog {
        model.origin = match model.origin {
            ModelOrigin::Bundled => ModelOrigin::BundledAfterCatalogFailure,
            ModelOrigin::Synthetic => ModelOrigin::SyntheticAfterCatalogFailure,
            origin => origin,
        };
    } else if first_party_catalog {
        model.origin = match model.origin {
            ModelOrigin::Bundled => ModelOrigin::BundledFirstParty { failure_revision },
            ModelOrigin::Synthetic => ModelOrigin::SyntheticFirstParty { failure_revision },
            origin => origin,
        };
    }
    model
}

fn construct_model_info_for_custom_alias(
    alias: &str,
    custom_model: &CustomModelConfig,
    backing: Option<ModelInfo>,
) -> ModelInfo {
    if let Some(backing) = backing {
        ModelInfo {
            slug: alias.to_string(),
            request_model: Some(custom_model.model.clone()),
            display_name: alias.to_string(),
            ..backing
        }
    } else {
        let mut fallback_model = model_info::model_info_from_slug(&custom_model.model);
        fallback_model.slug = alias.to_string();
        fallback_model.request_model = Some(custom_model.model.clone());
        fallback_model.display_name = alias.to_string();
        fallback_model
    }
}

#[cfg(test)]
#[path = "manager_tests.rs"]
mod tests;
