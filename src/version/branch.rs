use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::RwLock;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Branch {
    pub name: String,
    pub base_snapshot_id: String,
    pub commits: Vec<String>, // snapshot IDs on this branch
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MergeResult {
    Merged {
        branch: String,
        target: String,
        commit: String,
    },
    Conflict {
        branch: String,
        target: String,
        reason: String,
    },
}

pub struct BranchManager {
    branches: RwLock<HashMap<String, Branch>>,
    current: String,
}

impl BranchManager {
    pub fn new() -> Self {
        let main = Branch {
            name: "main".to_string(),
            base_snapshot_id: String::new(),
            commits: vec![],
        };
        let mut branches = HashMap::new();
        branches.insert("main".to_string(), main);
        Self {
            branches: RwLock::new(branches),
            current: "main".to_string(),
        }
    }

    pub fn create_branch(&mut self, name: &str, from_snapshot_id: &str) -> Result<(), String> {
        let branches = self.branches.get_mut().unwrap_or_else(|e| e.into_inner());
        if branches.contains_key(name) {
            return Err(format!("Branch '{}' already exists", name));
        }
        branches.insert(
            name.to_string(),
            Branch {
                name: name.to_string(),
                base_snapshot_id: from_snapshot_id.to_string(),
                commits: vec![],
            },
        );
        Ok(())
    }

    pub fn checkout(&mut self, name: &str) -> Result<(), String> {
        let branches = self.branches.get_mut().unwrap_or_else(|e| e.into_inner());
        if !branches.contains_key(name) {
            return Err(format!("Branch '{}' not found", name));
        }
        self.current = name.to_string();
        Ok(())
    }

    pub fn current_branch(&self) -> &str {
        &self.current
    }

    /// Merge `source` into `target`, performing a fast-forward merge when possible
    /// and reporting a conflict if both branches have diverged.
    pub async fn merge(&self, source: &str, target: &str) -> Result<MergeResult, String> {
        if source == target {
            return Err(format!("Cannot merge branch '{}' into itself", source));
        }

        let mut branches = self.branches.write().unwrap_or_else(|e| e.into_inner());

        let source_branch = branches
            .get(source)
            .cloned()
            .ok_or_else(|| format!("Branch '{}' not found", source))?;
        let target_branch = branches
            .get_mut(target)
            .ok_or_else(|| format!("Branch '{}' not found", target))?;

        let source_head = source_branch
            .commits
            .last()
            .map(String::as_str)
            .unwrap_or(source_branch.base_snapshot_id.as_str());
        let target_head = target_branch
            .commits
            .last()
            .map(String::as_str)
            .unwrap_or(target_branch.base_snapshot_id.as_str());

        if source_branch.base_snapshot_id == target_head {
            // Direct fast-forward: source branched directly from target's HEAD.
            target_branch.commits.extend(source_branch.commits.iter().cloned());
            return Ok(MergeResult::Merged {
                branch: source.to_string(),
                target: target.to_string(),
                commit: source_head.to_string(),
            });
        }

        if let Some(pos) = source_branch.commits.iter().position(|c| c == target_head) {
            // Repeated fast-forward: target's HEAD is already in source's commit list.
            target_branch
                .commits
                .extend(source_branch.commits[pos + 1..].iter().cloned());
            return Ok(MergeResult::Merged {
                branch: source.to_string(),
                target: target.to_string(),
                commit: source_head.to_string(),
            });
        }

        if source_head == target_head
            || (!source_head.is_empty() && target_branch.base_snapshot_id == source_head)
            || target_branch.commits.iter().any(|c| c == source_head)
        {
            // Target already contains source's HEAD.
            return Ok(MergeResult::Merged {
                branch: source.to_string(),
                target: target.to_string(),
                commit: target_head.to_string(),
            });
        }

        fn fmt_head(h: &str) -> &str {
            if h.is_empty() {
                "<empty>"
            } else {
                h
            }
        }
        Ok(MergeResult::Conflict {
            branch: source.to_string(),
            target: target.to_string(),
            reason: format!(
                "Branches '{}' (HEAD: {}) and '{}' (HEAD: {}) have diverged",
                source,
                fmt_head(source_head),
                target,
                fmt_head(target_head)
            ),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_branch_merge_fast_forward_and_conflict() {
        let mut manager = BranchManager::new();
        {
            let branches = manager.branches.get_mut().unwrap();
            branches.get_mut("main").unwrap().commits.push("s1".to_string());
        }

        // Fast-forward merge: feature branches from s1 and adds s2, s3.
        manager.create_branch("feature", "s1").unwrap();
        {
            let branches = manager.branches.get_mut().unwrap();
            let feature = branches.get_mut("feature").unwrap();
            feature.commits.push("s2".to_string());
            feature.commits.push("s3".to_string());
        }

        let ff_result = manager.merge("feature", "main").await.unwrap();
        assert_eq!(
            ff_result,
            MergeResult::Merged {
                branch: "feature".to_string(),
                target: "main".to_string(),
                commit: "s3".to_string(),
            }
        );
        {
            let branches = manager.branches.read().unwrap();
            assert_eq!(branches["main"].commits, vec!["s1", "s2", "s3"]);
        }

        // Repeated fast-forward merge when feature advances further.
        {
            let branches = manager.branches.get_mut().unwrap();
            branches
                .get_mut("feature")
                .unwrap()
                .commits
                .push("s4".to_string());
        }
        let repeat_result = manager.merge("feature", "main").await.unwrap();
        assert_eq!(
            repeat_result,
            MergeResult::Merged {
                branch: "feature".to_string(),
                target: "main".to_string(),
                commit: "s4".to_string(),
            }
        );
        {
            let branches = manager.branches.read().unwrap();
            assert_eq!(branches["main"].commits, vec!["s1", "s2", "s3", "s4"]);
        }

        // Diverged HEAD conflict: both hotfix and main advance past s4.
        manager.create_branch("hotfix", "s4").unwrap();
        {
            let branches = manager.branches.get_mut().unwrap();
            branches
                .get_mut("main")
                .unwrap()
                .commits
                .push("s5-main".to_string());
            branches
                .get_mut("hotfix")
                .unwrap()
                .commits
                .push("s5-hotfix".to_string());
        }

        let conflict = manager.merge("hotfix", "main").await.unwrap();
        match conflict {
            MergeResult::Conflict {
                branch,
                target,
                reason,
            } => {
                assert_eq!(branch, "hotfix");
                assert_eq!(target, "main");
                assert!(reason.contains("diverged"));
            }
            other => panic!("expected Conflict, got {:?}", other),
        }
        {
            let branches = manager.branches.read().unwrap();
            assert_eq!(
                branches["main"].commits,
                vec!["s1", "s2", "s3", "s4", "s5-main"]
            );
        }

        // Missing branch and self-merge errors.
        assert!(manager.merge("missing", "main").await.is_err());
        assert!(manager.merge("main", "main").await.is_err());
    }
}
