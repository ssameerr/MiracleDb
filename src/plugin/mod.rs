//! Plugin Module - Extension system for custom functionality

pub mod registry;
pub mod sdk;
pub use registry::{PluginDependency, PluginRegistry, resolve_dependencies};
pub use sdk::{PluginBuilder, PluginCapabilities, PluginContext, PluginManifest, PluginResult};

use libloading::{Library, Symbol};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::SystemTime;
use tokio::sync::RwLock;

/// Plugin metadata
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PluginMetadata {
    pub name: String,
    pub version: String,
    pub author: String,
    pub description: String,
    pub hooks: Vec<HookType>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum HookType {
    BeforeQuery,
    AfterQuery,
    BeforeInsert,
    AfterInsert,
    OnConnect,
    OnDisconnect,
    Custom(String),
}

/// Plugin state
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum PluginState {
    Loaded,
    Active,
    Disabled,
    Error(String),
}

/// Plugin instance
pub struct Plugin {
    pub metadata: PluginMetadata,
    pub state: PluginState,
    library: Option<Arc<Library>>,
}

/// Hook callback signature
pub type HookCallback = fn(&serde_json::Value) -> Result<serde_json::Value, String>;

/// Dynamic hook handler callback stored in the plugin callback registry
pub type HookHandler =
    Arc<dyn Fn(&serde_json::Value) -> Result<serde_json::Value, String> + Send + Sync>;

/// Tracks plugin file modification times for hot-reload detection
#[derive(Debug, Default)]
pub struct HotReloadTracker {
    watched: HashMap<String, (PathBuf, Option<SystemTime>)>,
}

impl HotReloadTracker {
    pub fn new() -> Self {
        Self {
            watched: HashMap::new(),
        }
    }

    /// Watch a plugin file path, recording its current modification time.
    pub fn watch_path(&mut self, plugin_id: impl Into<String>, path: impl Into<PathBuf>) {
        let path = path.into();
        let mtime = std::fs::metadata(&path).and_then(|m| m.modified()).ok();
        self.watched.insert(plugin_id.into(), (path, mtime));
    }

    /// Detect watched plugin files whose modification time has changed.
    pub fn detect_changes(&self) -> Vec<(String, PathBuf)> {
        let mut changed = Vec::new();
        for (plugin_id, (path, last_mtime)) in &self.watched {
            let current_mtime = std::fs::metadata(path).and_then(|m| m.modified()).ok();
            if current_mtime.is_some() && current_mtime != *last_mtime {
                changed.push((plugin_id.clone(), path.clone()));
            }
        }
        changed.sort_by(|a, b| a.0.cmp(&b.0));
        changed
    }

    /// Acknowledge a detected change by updating the stored modification time baseline.
    pub fn acknowledge(&mut self, plugin_id: &str) {
        if let Some((path, last_mtime)) = self.watched.get_mut(plugin_id) {
            *last_mtime = std::fs::metadata(path).and_then(|m| m.modified()).ok();
        }
    }
}

/// Plugin manager
pub struct PluginManager {
    plugins: RwLock<HashMap<String, Plugin>>,
    hooks: RwLock<HashMap<String, Vec<String>>>, // hook_type -> [plugin_names]
    hook_handlers: RwLock<HashMap<String, HashMap<String, HookHandler>>>, // hook_type -> {plugin_id -> handler}
    plugin_dir: String,
}

impl PluginManager {
    pub fn new(plugin_dir: &str) -> Self {
        Self {
            plugins: RwLock::new(HashMap::new()),
            hooks: RwLock::new(HashMap::new()),
            hook_handlers: RwLock::new(HashMap::new()),
            plugin_dir: plugin_dir.to_string(),
        }
    }

    /// Register a plugin from metadata (for built-in plugins)
    pub async fn register(&self, metadata: PluginMetadata) {
        let plugin_name = metadata.name.clone();
        let hooks = metadata.hooks.clone();

        let plugin = Plugin {
            metadata,
            state: PluginState::Loaded,
            library: None,
        };

        let mut plugins = self.plugins.write().await;
        plugins.insert(plugin_name.clone(), plugin);

        // Register hooks
        let mut hook_map = self.hooks.write().await;
        for hook in hooks {
            let hook_name = format!("{:?}", hook);
            let plugin_list = hook_map.entry(hook_name).or_insert_with(Vec::new);
            if !plugin_list.iter().any(|n| n == &plugin_name) {
                plugin_list.push(plugin_name.clone());
            }
        }
    }

    /// Register a callback handler for a hook and plugin ID.
    pub async fn register_hook_handler(
        &self,
        hook: HookType,
        plugin_id: &str,
        handler: HookHandler,
    ) {
        let hook_name = format!("{:?}", hook);

        let mut hooks = self.hooks.write().await;
        let mut hook_handlers = self.hook_handlers.write().await;

        let plugin_list = hooks.entry(hook_name.clone()).or_insert_with(Vec::new);
        if !plugin_list.iter().any(|n| n == plugin_id) {
            plugin_list.push(plugin_id.to_string());
        }

        hook_handlers
            .entry(hook_name)
            .or_insert_with(HashMap::new)
            .insert(plugin_id.to_string(), handler);
    }

    /// Load a dynamic plugin (.so/.dll)
    pub async fn load_dynamic(&self, path: &str) -> Result<(), String> {
        // In production: load shared library
        // unsafe {
        //     let lib = Library::new(path)
        //         .map_err(|e| format!("Failed to load plugin: {}", e))?;
        //
        //     let get_metadata: Symbol<fn() -> PluginMetadata> = lib.get(b"get_metadata")
        //         .map_err(|e| format!("Missing get_metadata function: {}", e))?;
        //
        //     let metadata = get_metadata();
        //     ...
        // }

        Ok(())
    }

    /// Enable a plugin
    pub async fn enable(&self, name: &str) -> Result<(), String> {
        let mut plugins = self.plugins.write().await;
        let plugin = plugins.get_mut(name).ok_or("Plugin not found")?;
        plugin.state = PluginState::Active;
        Ok(())
    }

    /// Disable a plugin
    pub async fn disable(&self, name: &str) -> Result<(), String> {
        let mut plugins = self.plugins.write().await;
        let plugin = plugins.get_mut(name).ok_or("Plugin not found")?;
        plugin.state = PluginState::Disabled;
        Ok(())
    }

    /// Trigger a hook
    pub async fn trigger_hook(
        &self,
        hook: HookType,
        data: &serde_json::Value,
    ) -> Vec<Result<serde_json::Value, String>> {
        let hook_name = format!("{:?}", hook);
        let handlers_to_run: Vec<HookHandler> = {
            let plugins = self.plugins.read().await;
            let hooks = self.hooks.read().await;
            let hook_handlers = self.hook_handlers.read().await;

            let mut handlers = Vec::new();
            if let (Some(plugin_names), Some(handler_map)) =
                (hooks.get(&hook_name), hook_handlers.get(&hook_name))
            {
                for plugin_name in plugin_names {
                    if let Some(plugin) = plugins.get(plugin_name) {
                        if matches!(plugin.state, PluginState::Active) {
                            if let Some(handler) = handler_map.get(plugin_name) {
                                handlers.push(Arc::clone(handler));
                            }
                        }
                    }
                }
            }
            handlers
        };

        handlers_to_run
            .into_iter()
            .map(|handler| handler(data))
            .collect()
    }

    /// List all plugins
    pub async fn list(&self) -> Vec<(String, PluginMetadata, PluginState)> {
        let plugins = self.plugins.read().await;
        plugins
            .iter()
            .map(|(name, p)| (name.clone(), p.metadata.clone(), p.state.clone()))
            .collect()
    }

    /// Get plugin info
    pub async fn get(&self, name: &str) -> Option<(PluginMetadata, PluginState)> {
        let plugins = self.plugins.read().await;
        plugins
            .get(name)
            .map(|p| (p.metadata.clone(), p.state.clone()))
    }

    /// Unload a plugin
    pub async fn unload(&self, name: &str) -> Result<(), String> {
        let mut plugins = self.plugins.write().await;
        plugins.remove(name).ok_or("Plugin not found")?;

        // Remove from hooks
        let mut hooks = self.hooks.write().await;
        for plugin_list in hooks.values_mut() {
            plugin_list.retain(|n| n != name);
        }

        // Remove registered hook handlers
        let mut hook_handlers = self.hook_handlers.write().await;
        for handler_map in hook_handlers.values_mut() {
            handler_map.remove(name);
        }

        Ok(())
    }
}

impl Default for PluginManager {
    fn default() -> Self {
        Self::new("./plugins")
    }
}

/// Example built-in plugin
pub fn create_audit_plugin() -> PluginMetadata {
    PluginMetadata {
        name: "audit_logger".to_string(),
        version: "1.0.0".to_string(),
        author: "MiracleDb".to_string(),
        description: "Logs all database operations".to_string(),
        hooks: vec![
            HookType::BeforeQuery,
            HookType::AfterQuery,
            HookType::BeforeInsert,
            HookType::AfterInsert,
        ],
    }
}

pub fn create_validation_plugin() -> PluginMetadata {
    PluginMetadata {
        name: "schema_validator".to_string(),
        version: "1.0.0".to_string(),
        author: "MiracleDb".to_string(),
        description: "Validates data against JSON Schema".to_string(),
        hooks: vec![HookType::BeforeInsert],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::io::Write;
    use std::time::Duration;

    struct TempFileGuard(PathBuf);

    impl Drop for TempFileGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    #[tokio::test]
    async fn test_trigger_hook_dispatches_registered_handlers() {
        let mgr = PluginManager::new("./plugins");

        mgr.register(create_audit_plugin()).await;
        mgr.register(PluginMetadata {
            name: "blocker".to_string(),
            version: "1.0.0".to_string(),
            author: "MiracleDb".to_string(),
            description: "Rejects query".to_string(),
            hooks: vec![HookType::BeforeQuery],
        })
        .await;
        mgr.register(PluginMetadata {
            name: "inactive".to_string(),
            version: "1.0.0".to_string(),
            author: "MiracleDb".to_string(),
            description: "Should not run".to_string(),
            hooks: vec![HookType::BeforeQuery],
        })
        .await;

        mgr.register_hook_handler(
            HookType::BeforeQuery,
            "audit_logger",
            Arc::new(|payload| {
                let mut obj = payload.clone();
                obj["audited"] = json!(true);
                Ok(obj)
            }),
        )
        .await;
        mgr.register_hook_handler(
            HookType::BeforeQuery,
            "blocker",
            Arc::new(|_| Err("blocked".to_string())),
        )
        .await;
        mgr.register_hook_handler(
            HookType::BeforeQuery,
            "inactive",
            Arc::new(|_| panic!("inactive plugin handler must not be called")),
        )
        .await;
        // Dynamically register a hook not listed in metadata.hooks
        mgr.register_hook_handler(
            HookType::Custom("metrics".to_string()),
            "audit_logger",
            Arc::new(|payload| Ok(json!({ "seen": payload }))),
        )
        .await;

        mgr.enable("audit_logger").await.unwrap();
        mgr.enable("blocker").await.unwrap();

        let input = json!({ "sql": "SELECT 1" });
        let results = mgr.trigger_hook(HookType::BeforeQuery, &input).await;
        assert_eq!(results.len(), 2);
        assert_eq!(
            results[0],
            Ok(json!({ "sql": "SELECT 1", "audited": true }))
        );
        assert_eq!(results[1], Err("blocked".to_string()));

        let custom_results = mgr
            .trigger_hook(HookType::Custom("metrics".to_string()), &input)
            .await;
        assert_eq!(custom_results.len(), 1);
        assert_eq!(custom_results[0], Ok(json!({ "seen": input })));

        // Disabling prevents invocation
        mgr.disable("audit_logger").await.unwrap();
        let results_after_disable = mgr.trigger_hook(HookType::BeforeQuery, &input).await;
        assert_eq!(results_after_disable.len(), 1);
        assert_eq!(results_after_disable[0], Err("blocked".to_string()));

        // Unloading removes handler
        mgr.unload("blocker").await.unwrap();
        let results_after_unload = mgr.trigger_hook(HookType::BeforeQuery, &input).await;
        assert!(results_after_unload.is_empty());
    }

    #[test]
    fn test_hot_reload_tracker_detects_modification() {
        let path = std::env::temp_dir().join(format!(
            "miracledb_plugin_hot_reload_{}.tmp",
            std::process::id()
        ));
        let _guard = TempFileGuard(path.clone());

        {
            let mut file = std::fs::File::create(&path).unwrap();
            file.write_all(b"v1").unwrap();
            file.flush().unwrap();
        }
        let original_mtime = std::fs::metadata(&path).unwrap().modified().unwrap();

        let mut tracker = HotReloadTracker::new();
        tracker.watch_path("sample_plugin", &path);
        assert!(tracker.detect_changes().is_empty());

        {
            let mut file = std::fs::File::create(&path).unwrap();
            file.write_all(b"v2").unwrap();
            file.flush().unwrap();
            file.set_modified(original_mtime + Duration::from_secs(2))
                .unwrap();
        }

        let changes = tracker.detect_changes();
        assert_eq!(changes, vec![("sample_plugin".to_string(), path.clone())]);

        // Unacknowledged changes remain reported
        assert_eq!(tracker.detect_changes().len(), 1);

        tracker.acknowledge("sample_plugin");
        assert!(tracker.detect_changes().is_empty());
    }
}
