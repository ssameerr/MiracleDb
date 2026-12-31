//! Plugin Registry - Central catalog of available plugins

use super::sdk::{ConfigFieldType, PluginBuilder, PluginManifest};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, HashSet};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginDependency {
    pub name: String,
    pub version_req: String,
}

fn parse_semver(version: &str) -> Result<(u64, u64, u64), String> {
    let trimmed = version.trim();
    if trimmed.is_empty() {
        return Err("Empty version string".to_string());
    }

    let parts: Vec<&str> = trimmed.split('.').collect();
    if parts.len() > 3 {
        return Err(format!("Invalid semver version '{}'", version));
    }

    let parse_part = |s: &str| {
        s.parse::<u64>()
            .map_err(|_| format!("Invalid semver component '{}' in '{}'", s, version))
    };

    let major = parse_part(parts[0])?;
    let minor = if parts.len() >= 2 {
        parse_part(parts[1])?
    } else {
        0
    };
    let patch = if parts.len() == 3 {
        parse_part(parts[2])?
    } else {
        0
    };

    Ok((major, minor, patch))
}

fn version_matches(version: (u64, u64, u64), req: &str) -> Result<bool, String> {
    let req = req.trim();
    if let Some(rest) = req.strip_prefix(">=") {
        let min = parse_semver(rest)?;
        Ok(version >= min)
    } else if let Some(rest) = req.strip_prefix('^') {
        let base = parse_semver(rest)?;
        let matches = if base.0 > 0 {
            version >= base && version.0 == base.0
        } else if base.1 > 0 {
            version >= base && version.0 == 0 && version.1 == base.1
        } else {
            version == base
        };
        Ok(matches)
    } else if let Some(rest) = req.strip_prefix('=') {
        let exact = parse_semver(rest)?;
        Ok(version == exact)
    } else {
        let exact = parse_semver(req)?;
        Ok(version == exact)
    }
}

/// Resolve plugin load order using Kahn's topological sort while validating
/// dependency presence, semver requirements (exact, `^`, `>=`), and acyclicity.
pub fn resolve_dependencies(
    plugins: &[(String, String, Vec<PluginDependency>)],
) -> Result<Vec<String>, String> {
    let mut versions: HashMap<&str, (u64, u64, u64)> = HashMap::with_capacity(plugins.len());
    let mut version_strs: HashMap<&str, &str> = HashMap::with_capacity(plugins.len());

    for (name, version, _) in plugins {
        if versions.contains_key(name.as_str()) {
            return Err(format!("Duplicate plugin '{}'", name));
        }
        let parsed = parse_semver(version)?;
        versions.insert(name.as_str(), parsed);
        version_strs.insert(name.as_str(), version.as_str());
    }

    let mut dependents: HashMap<&str, Vec<&str>> = HashMap::new();
    let mut in_degree: HashMap<&str, usize> = plugins.iter().map(|(n, _, _)| (n.as_str(), 0)).collect();

    for (name, _, deps) in plugins {
        let mut seen_deps: HashSet<&str> = HashSet::new();
        for dep in deps {
            let dep_version = *versions.get(dep.name.as_str()).ok_or_else(|| {
                format!(
                    "Missing dependency '{}' required by '{}'",
                    dep.name, name
                )
            })?;
            if !version_matches(dep_version, &dep.version_req)? {
                return Err(format!(
                    "Version mismatch for dependency '{}' required by '{}': found '{}', required '{}'",
                    dep.name,
                    name,
                    version_strs[dep.name.as_str()],
                    dep.version_req
                ));
            }
            if seen_deps.insert(dep.name.as_str()) {
                dependents
                    .entry(dep.name.as_str())
                    .or_default()
                    .push(name.as_str());
                *in_degree.entry(name.as_str()).or_insert(0) += 1;
            }
        }
    }

    let mut ready: BTreeSet<&str> = in_degree
        .iter()
        .filter_map(|(&name, &deg)| if deg == 0 { Some(name) } else { None })
        .collect();

    let mut load_order = Vec::with_capacity(plugins.len());

    while let Some(current) = ready.pop_first() {
        load_order.push(current.to_string());
        if let Some(children) = dependents.get(current) {
            for &child in children {
                if let Some(deg) = in_degree.get_mut(child) {
                    *deg -= 1;
                    if *deg == 0 {
                        ready.insert(child);
                    }
                }
            }
        }
    }

    if load_order.len() != plugins.len() {
        let mut cycle_nodes: Vec<&str> = in_degree
            .into_iter()
            .filter_map(|(name, deg)| if deg > 0 { Some(name) } else { None })
            .collect();
        cycle_nodes.sort();
        return Err(format!(
            "Dependency cycle detected involving: {}",
            cycle_nodes.join(", ")
        ));
    }

    Ok(load_order)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RegistryEntry {
    pub manifest: PluginManifest,
    pub download_url: Option<String>,
    pub checksum: Option<String>,
    pub install_count: u64,
    pub rating: f32,
}

pub struct PluginRegistry {
    entries: HashMap<String, RegistryEntry>,
}

impl PluginRegistry {
    pub fn new() -> Self {
        let mut reg = Self {
            entries: HashMap::new(),
        };
        reg.seed_builtin_plugins();
        reg
    }

    fn seed_builtin_plugins(&mut self) {
        // Audit logger plugin
        let audit = PluginBuilder::new("audit_logger")
            .version("1.0.0")
            .author("MiracleDB")
            .description("Logs all database operations to file or external service")
            .tag("security")
            .tag("compliance")
            .config_field(
                "log_file",
                ConfigFieldType::String,
                false,
                "Path to audit log file",
            )
            .config_field(
                "include_data",
                ConfigFieldType::Boolean,
                false,
                "Whether to log row data",
            )
            .build();
        self.register(audit, None, None);

        // Schema validator
        let validator = PluginBuilder::new("schema_validator")
            .version("1.0.0")
            .author("MiracleDB")
            .description("Validates inserted data against JSON Schema definitions")
            .tag("data-quality")
            .config_field(
                "schema_dir",
                ConfigFieldType::String,
                true,
                "Directory containing JSON schema files",
            )
            .build();
        self.register(validator, None, None);

        // PII masking
        let masking = PluginBuilder::new("pii_masking")
            .version("1.0.0")
            .author("MiracleDB")
            .description("Automatically masks PII fields in query results")
            .tag("security")
            .tag("privacy")
            .can_transform_data()
            .config_field(
                "fields",
                ConfigFieldType::Array,
                true,
                "List of field names to mask",
            )
            .config_field(
                "mask_char",
                ConfigFieldType::String,
                false,
                "Character to use for masking (default *)",
            )
            .build();
        self.register(masking, None, None);

        // Rate limiter
        let ratelimit = PluginBuilder::new("rate_limiter")
            .version("1.0.0")
            .author("MiracleDB")
            .description("Limits query rate per user/IP to prevent abuse")
            .tag("performance")
            .tag("security")
            .config_field(
                "requests_per_second",
                ConfigFieldType::Integer,
                true,
                "Max requests per second per client",
            )
            .config_field(
                "burst_size",
                ConfigFieldType::Integer,
                false,
                "Burst allowance",
            )
            .build();
        self.register(ratelimit, None, None);

        // Row-level security
        let rls = PluginBuilder::new("row_level_security")
            .version("1.0.0")
            .author("MiracleDB")
            .description("Adds WHERE clauses to queries based on user context")
            .tag("security")
            .tag("multitenancy")
            .config_field(
                "tenant_field",
                ConfigFieldType::String,
                true,
                "Field name for tenant isolation",
            )
            .build();
        self.register(rls, None, None);
    }

    pub fn register(
        &mut self,
        manifest: PluginManifest,
        url: Option<String>,
        checksum: Option<String>,
    ) {
        let name = manifest.name.clone();
        self.entries.insert(
            name,
            RegistryEntry {
                manifest,
                download_url: url,
                checksum,
                install_count: 0,
                rating: 0.0,
            },
        );
    }

    pub fn find(&self, name: &str) -> Option<&RegistryEntry> {
        self.entries.get(name)
    }

    pub fn search(&self, query: &str) -> Vec<&RegistryEntry> {
        let q = query.to_lowercase();
        self.entries
            .values()
            .filter(|e| {
                e.manifest.name.to_lowercase().contains(&q)
                    || e.manifest.description.to_lowercase().contains(&q)
                    || e.manifest.tags.iter().any(|t| t.contains(&q))
            })
            .collect()
    }

    pub fn list_by_tag(&self, tag: &str) -> Vec<&RegistryEntry> {
        self.entries
            .values()
            .filter(|e| e.manifest.tags.iter().any(|t| t == tag))
            .collect()
    }

    pub fn all(&self) -> Vec<&RegistryEntry> {
        self.entries.values().collect()
    }
}

impl Default for PluginRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dep(name: &str, version_req: &str) -> PluginDependency {
        PluginDependency {
            name: name.to_string(),
            version_req: version_req.to_string(),
        }
    }

    #[test]
    fn test_resolve_dependencies_valid_topo_order() {
        let plugins = vec![
            (
                "app".to_string(),
                "1.0.0".to_string(),
                vec![dep("auth", "^1.2.0"), dep("logger", ">=1.0.0")],
            ),
            (
                "auth".to_string(),
                "1.4.2".to_string(),
                vec![dep("core", "1.0.0")],
            ),
            (
                "logger".to_string(),
                "1.1.0".to_string(),
                vec![dep("core", "^1.0.0")],
            ),
            ("core".to_string(), "1.0.0".to_string(), vec![]),
        ];

        let order = resolve_dependencies(&plugins).unwrap();
        assert_eq!(order.len(), 4);

        let pos = |name: &str| order.iter().position(|p| p == name).unwrap();
        assert!(pos("core") < pos("auth"));
        assert!(pos("core") < pos("logger"));
        assert!(pos("auth") < pos("app"));
        assert!(pos("logger") < pos("app"));
    }

    #[test]
    fn test_resolve_dependencies_missing_dep() {
        let plugins = vec![(
            "app".to_string(),
            "1.0.0".to_string(),
            vec![dep("nonexistent", "^1.0.0")],
        )];

        let err = resolve_dependencies(&plugins).unwrap_err();
        assert!(err.contains("Missing dependency"), "unexpected error: {err}");
        assert!(err.contains("nonexistent"), "unexpected error: {err}");
    }

    #[test]
    fn test_resolve_dependencies_version_mismatch() {
        // Exact mismatch
        let exact_err = resolve_dependencies(&[
            ("core".to_string(), "1.0.0".to_string(), vec![]),
            (
                "app".to_string(),
                "1.0.0".to_string(),
                vec![dep("core", "1.0.1")],
            ),
        ])
        .unwrap_err();
        assert!(exact_err.contains("Version mismatch"), "{exact_err}");

        // Caret major mismatch
        let caret_major_err = resolve_dependencies(&[
            ("core".to_string(), "2.0.0".to_string(), vec![]),
            (
                "app".to_string(),
                "1.0.0".to_string(),
                vec![dep("core", "^1.2.0")],
            ),
        ])
        .unwrap_err();
        assert!(
            caret_major_err.contains("Version mismatch"),
            "{caret_major_err}"
        );

        // Caret 0.x minor mismatch
        let caret_minor_err = resolve_dependencies(&[
            ("core".to_string(), "0.3.0".to_string(), vec![]),
            (
                "app".to_string(),
                "1.0.0".to_string(),
                vec![dep("core", "^0.2.1")],
            ),
        ])
        .unwrap_err();
        assert!(
            caret_minor_err.contains("Version mismatch"),
            "{caret_minor_err}"
        );

        // Caret 0.0.x patch mismatch
        let caret_patch_err = resolve_dependencies(&[
            ("core".to_string(), "0.0.4".to_string(), vec![]),
            (
                "app".to_string(),
                "1.0.0".to_string(),
                vec![dep("core", "^0.0.3")],
            ),
        ])
        .unwrap_err();
        assert!(
            caret_patch_err.contains("Version mismatch"),
            "{caret_patch_err}"
        );

        // >= mismatch
        let ge_err = resolve_dependencies(&[
            ("core".to_string(), "0.9.9".to_string(), vec![]),
            (
                "app".to_string(),
                "1.0.0".to_string(),
                vec![dep("core", ">=1.0.0")],
            ),
        ])
        .unwrap_err();
        assert!(ge_err.contains("Version mismatch"), "{ge_err}");
    }

    #[test]
    fn test_resolve_dependencies_cycle() {
        let two_node = vec![
            (
                "a".to_string(),
                "1.0.0".to_string(),
                vec![dep("b", "^1.0.0")],
            ),
            (
                "b".to_string(),
                "1.0.0".to_string(),
                vec![dep("a", "^1.0.0")],
            ),
        ];
        let err = resolve_dependencies(&two_node).unwrap_err();
        assert!(err.contains("cycle"), "unexpected error: {err}");

        let self_cycle = vec![(
            "solo".to_string(),
            "1.0.0".to_string(),
            vec![dep("solo", "1.0.0")],
        )];
        let err = resolve_dependencies(&self_cycle).unwrap_err();
        assert!(err.contains("cycle"), "unexpected error: {err}");

        let three_node = vec![
            ("base".to_string(), "1.0.0".to_string(), vec![]),
            (
                "x".to_string(),
                "1.0.0".to_string(),
                vec![dep("base", "1.0.0"), dep("z", "^1.0.0")],
            ),
            (
                "y".to_string(),
                "1.0.0".to_string(),
                vec![dep("x", "^1.0.0")],
            ),
            (
                "z".to_string(),
                "1.0.0".to_string(),
                vec![dep("y", "^1.0.0")],
            ),
        ];
        let err = resolve_dependencies(&three_node).unwrap_err();
        assert!(err.contains("cycle"), "unexpected error: {err}");
        assert!(err.contains("x") && err.contains("y") && err.contains("z"));
    }
}
