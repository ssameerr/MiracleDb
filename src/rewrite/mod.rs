//! Rewrite Module - Query Rewriter

use serde::{Deserialize, Serialize};
use sqlparser::ast::{
    visit_expressions, Expr as SqlExpr, SelectItem, SetExpr, Statement, TableFactor, TableWithJoins,
};
use std::ops::ControlFlow;
use std::sync::Arc;
use tokio::sync::RwLock; // Replaced RawParseTree

/// Query tree (post-analysis)
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Query {
    pub command_type: CmdType,
    pub query_source: QuerySource,
    pub target_list: Vec<TargetEntry>,
    pub from_list: Vec<RangeTblEntry>,
    pub jointree: FromExpr,
    pub has_aggs: bool,
    pub has_window_funcs: bool,
    pub has_target_srfs: bool,
    pub has_sub_links: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CmdType {
    Select,
    Update,
    Insert,
    Delete,
    Utility,
    Unknown,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum QuerySource {
    #[default]
    Original,
    Rewrite,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TargetEntry {
    pub expr: Expr,
    pub resno: i16,
    pub resname: Option<String>,
    pub ressortgroupref: u32,
    pub resorigtbl: u64,
    pub resorigcol: i16,
    pub resjunk: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RangeTblEntry {
    pub rtekind: RteKind,
    pub relid: u64,
    pub relkind: char,
    pub eref: Alias,
    pub lateral: bool,
    pub inh: bool,
    pub in_from_cl: bool,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum RteKind {
    Relation,
    Subquery,
    Join,
    Function,
    TableFunc,
    Values,
    Cte,
    NamedTuplestore,
    Result,
    None,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Alias {
    pub aliasname: String,
    pub colnames: Option<Vec<String>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FromExpr {
    pub fromlist: Vec<Node>,
    pub qual: Option<Box<Node>>,
}

// Placeholder for Expr and Node
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Expr {
    Var(Var),
    Const(Const),
    OpExpr(OpExpr),
    // ...
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Var {
    pub varno: u32,
    pub varattno: i16,
    pub vartype: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Const {
    pub consttype: u64,
    pub constlen: i16,
    pub constvalue: serde_json::Value,
    pub constisnull: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OpExpr {
    pub opno: u64,
    pub args: Vec<Expr>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Node {
    Expr(Expr),
    // ...
}

/// Rewriter
pub struct Rewriter {
    rules: RwLock<Vec<RewriteRule>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RewriteRule {
    pub rule_id: u64,
    pub event: CmdType,
    pub qual: Option<Expr>,
    pub actions: Vec<Query>,
}

impl Rewriter {
    pub fn new() -> Self {
        Self {
            rules: RwLock::new(Vec::new()),
        }
    }

    /// Add a rewrite rule
    pub async fn add_rule(&self, rule: RewriteRule) {
        let mut rules = self.rules.write().await;
        rules.push(rule);
    }

    /// Remove a rewrite rule by ID; returns true if a rule was removed
    pub async fn remove_rule(&self, rule_id: u64) -> bool {
        let mut rules = self.rules.write().await;
        let before = rules.len();
        rules.retain(|r| r.rule_id != rule_id);
        rules.len() < before
    }

    /// List all registered rewrite rules
    pub async fn list_rules(&self) -> Vec<RewriteRule> {
        let rules = self.rules.read().await;
        rules.clone()
    }

    /// Rewrite a raw parse tree into a list of Queries
    pub async fn rewrite(&self, stmts: Vec<Statement>) -> Result<Vec<Query>, String> {
        let rules = self.rules.read().await;
        let mut results = Vec::new();

        for stmt in stmts {
            // 1. Analyze phase: turn raw parse tree into initial Query
            let query = statement_to_query(&stmt);

            // 2. Rewrite phase: apply matching rules to the original query only
            //    so injected action queries (marked QuerySource::Rewrite) cannot recurse.
            let mut rewritten_actions = Vec::new();
            for rule in rules.iter() {
                if rule.event == query.command_type {
                    let applied = self.apply_rule(query.clone(), rule).await;
                    rewritten_actions.extend(applied.into_iter().skip(1));
                }
            }

            results.push(query);
            results.extend(rewritten_actions);
        }

        Ok(results)
    }

    /// Apply specific rule
    pub async fn apply_rule(&self, query: Query, rule: &RewriteRule) -> Vec<Query> {
        let mut results = vec![query];
        for action in &rule.actions {
            let mut rewritten = action.clone();
            rewritten.query_source = QuerySource::Rewrite;
            results.push(rewritten);
        }
        results
    }
}

fn empty_query(command_type: CmdType) -> Query {
    Query {
        command_type,
        query_source: QuerySource::Original,
        target_list: Vec::new(),
        from_list: Vec::new(),
        jointree: FromExpr {
            fromlist: Vec::new(),
            qual: None,
        },
        has_aggs: false,
        has_window_funcs: false,
        has_target_srfs: false,
        has_sub_links: false,
    }
}

fn relation_rte(aliasname: String, colnames: Option<Vec<String>>) -> RangeTblEntry {
    RangeTblEntry {
        rtekind: RteKind::Relation,
        relid: 0,
        relkind: 'r',
        eref: Alias {
            aliasname,
            colnames,
        },
        lateral: false,
        inh: true,
        in_from_cl: true,
    }
}

fn extract_table_factor(factor: &TableFactor, from_list: &mut Vec<RangeTblEntry>) {
    match factor {
        TableFactor::Table { name, alias, .. } => {
            let (aliasname, colnames) = match alias {
                Some(a) => (
                    a.name.value.clone(),
                    if a.columns.is_empty() {
                        None
                    } else {
                        Some(a.columns.iter().map(|c| c.value.clone()).collect())
                    },
                ),
                None => (name.to_string(), None),
            };
            from_list.push(relation_rte(aliasname, colnames));
        }
        TableFactor::Derived { lateral, alias, .. } => {
            let (aliasname, colnames) = match alias {
                Some(a) => (
                    a.name.value.clone(),
                    if a.columns.is_empty() {
                        None
                    } else {
                        Some(a.columns.iter().map(|c| c.value.clone()).collect())
                    },
                ),
                None => ("subquery".to_string(), None),
            };
            from_list.push(RangeTblEntry {
                rtekind: RteKind::Subquery,
                relid: 0,
                relkind: 's',
                eref: Alias {
                    aliasname,
                    colnames,
                },
                lateral: *lateral,
                inh: false,
                in_from_cl: true,
            });
        }
        TableFactor::TableFunction { alias, .. } | TableFactor::Function { alias, .. } => {
            let (aliasname, colnames) = match alias {
                Some(a) => (
                    a.name.value.clone(),
                    if a.columns.is_empty() {
                        None
                    } else {
                        Some(a.columns.iter().map(|c| c.value.clone()).collect())
                    },
                ),
                None => ("function".to_string(), None),
            };
            from_list.push(RangeTblEntry {
                rtekind: RteKind::Function,
                relid: 0,
                relkind: 'f',
                eref: Alias {
                    aliasname,
                    colnames,
                },
                lateral: false,
                inh: false,
                in_from_cl: true,
            });
        }
        _ => {}
    }
}

fn extract_table_with_joins(twj: &TableWithJoins, from_list: &mut Vec<RangeTblEntry>) {
    extract_table_factor(&twj.relation, from_list);
    for join in &twj.joins {
        extract_table_factor(&join.relation, from_list);
    }
}

fn extract_set_expr(
    set_expr: &SetExpr,
    from_list: &mut Vec<RangeTblEntry>,
    target_list: &mut Vec<TargetEntry>,
    collect_targets: bool,
) {
    match set_expr {
        SetExpr::Select(select) => {
            if collect_targets {
                for (idx, item) in select.projection.iter().enumerate() {
                    let (raw_text, resname) = match item {
                        SelectItem::UnnamedExpr(expr) => {
                            let name = match expr {
                                SqlExpr::Identifier(id) => Some(id.value.clone()),
                                SqlExpr::CompoundIdentifier(ids) => {
                                    ids.last().map(|id| id.value.clone())
                                }
                                _ => None,
                            };
                            (expr.to_string(), name)
                        }
                        SelectItem::ExprWithAlias { expr, alias } => {
                            (expr.to_string(), Some(alias.value.clone()))
                        }
                        SelectItem::Wildcard(_) => ("*".to_string(), Some("*".to_string())),
                        SelectItem::QualifiedWildcard(name, _) => {
                            let q = format!("{}.*", name);
                            (q.clone(), Some(q))
                        }
                    };
                    target_list.push(TargetEntry {
                        expr: Expr::Const(Const {
                            consttype: 0,
                            constlen: -1,
                            constvalue: serde_json::Value::String(raw_text),
                            constisnull: false,
                        }),
                        resno: (idx + 1) as i16,
                        resname,
                        ressortgroupref: 0,
                        resorigtbl: 0,
                        resorigcol: 0,
                        resjunk: false,
                    });
                }
            }

            for twj in &select.from {
                extract_table_with_joins(twj, from_list);
            }
        }
        SetExpr::Query(inner) => {
            extract_set_expr(&inner.body, from_list, target_list, collect_targets);
        }
        SetExpr::SetOperation { left, right, .. } => {
            extract_set_expr(left, from_list, target_list, collect_targets);
            extract_set_expr(right, from_list, target_list, false);
        }
        SetExpr::Table(tbl) => {
            if let Some(name) = &tbl.table_name {
                from_list.push(relation_rte(name.clone(), None));
            }
        }
        _ => {}
    }
}

fn statement_to_query(stmt: &Statement) -> Query {
    match stmt {
        Statement::Query(q) => {
            let mut query = empty_query(CmdType::Select);
            extract_set_expr(&q.body, &mut query.from_list, &mut query.target_list, true);

            let _ = visit_expressions(q.as_ref(), |expr| -> ControlFlow<()> {
                match expr {
                    SqlExpr::Function(func) => {
                        if func.over.is_some() {
                            query.has_window_funcs = true;
                        }
                        if let Some(last) = func.name.0.last() {
                            let name = last.value.to_ascii_lowercase();
                            if matches!(name.as_str(), "count" | "sum" | "avg" | "min" | "max") {
                                query.has_aggs = true;
                            }
                        }
                    }
                    SqlExpr::Subquery(_)
                    | SqlExpr::InSubquery { .. }
                    | SqlExpr::Exists { .. } => {
                        query.has_sub_links = true;
                    }
                    _ => {}
                }
                ControlFlow::Continue(())
            });

            query
        }
        Statement::Insert {
            table_name,
            table_alias,
            ..
        } => {
            let mut query = empty_query(CmdType::Insert);
            let name = table_alias
                .as_ref()
                .map(|a| a.value.clone())
                .unwrap_or_else(|| table_name.to_string());
            query.from_list.push(relation_rte(name, None));
            query
        }
        Statement::Update { table, from, .. } => {
            let mut query = empty_query(CmdType::Update);
            extract_table_with_joins(table, &mut query.from_list);
            if let Some(from_twj) = from {
                extract_table_with_joins(from_twj, &mut query.from_list);
            }
            query
        }
        Statement::Delete {
            tables,
            from,
            using,
            ..
        } => {
            let mut query = empty_query(CmdType::Delete);
            for twj in from {
                extract_table_with_joins(twj, &mut query.from_list);
            }
            if let Some(using_list) = using {
                for twj in using_list {
                    extract_table_with_joins(twj, &mut query.from_list);
                }
            }
            for tbl in tables {
                let name = tbl.to_string();
                if !query.from_list.iter().any(|r| r.eref.aliasname == name) {
                    query.from_list.push(relation_rte(name, None));
                }
            }
            query
        }
        _ => empty_query(CmdType::Utility),
    }
}

impl Default for Rewriter {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    fn parse(sql: &str) -> Vec<Statement> {
        Parser::parse_sql(&GenericDialect {}, sql).expect("valid SQL")
    }

    #[tokio::test]
    async fn test_rewrite_select_agg_window_and_from() {
        let rewriter = Rewriter::new();
        let stmts = parse(
            "SELECT id, COUNT(*) AS cnt, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM users JOIN orders ON users.id = orders.user_id",
        );

        let queries = rewriter.rewrite(stmts).await.unwrap();
        assert_eq!(queries.len(), 1);
        let q = &queries[0];
        assert_eq!(q.command_type, CmdType::Select);
        assert_eq!(q.query_source, QuerySource::Original);
        assert!(q.has_aggs);
        assert!(q.has_window_funcs);
        assert_eq!(q.target_list.len(), 3);
        assert_eq!(q.target_list[0].resname.as_deref(), Some("id"));
        assert_eq!(q.target_list[1].resname.as_deref(), Some("cnt"));
        assert_eq!(q.target_list[2].resname.as_deref(), Some("rn"));
        let tables: Vec<&str> = q.from_list.iter().map(|r| r.eref.aliasname.as_str()).collect();
        assert_eq!(tables, vec!["users", "orders"]);
    }

    #[tokio::test]
    async fn test_rewrite_dml_and_utility_statements() {
        let rewriter = Rewriter::new();
        let stmts = parse(
            "INSERT INTO users (id) VALUES (1); \
             UPDATE users SET name = 'bob' WHERE id = 1; \
             DELETE FROM orders WHERE user_id = 1; \
             CREATE TABLE logs (id INT);",
        );

        let queries = rewriter.rewrite(stmts).await.unwrap();
        assert_eq!(queries.len(), 4);

        assert_eq!(queries[0].command_type, CmdType::Insert);
        assert_eq!(queries[0].from_list[0].eref.aliasname, "users");

        assert_eq!(queries[1].command_type, CmdType::Update);
        assert_eq!(queries[1].from_list[0].eref.aliasname, "users");

        assert_eq!(queries[2].command_type, CmdType::Delete);
        assert_eq!(queries[2].from_list[0].eref.aliasname, "orders");

        assert_eq!(queries[3].command_type, CmdType::Utility);
    }

    #[tokio::test]
    async fn test_rule_management_and_matching_application() {
        let rewriter = Rewriter::new();
        let action = empty_query(CmdType::Insert);
        rewriter
            .add_rule(RewriteRule {
                rule_id: 42,
                event: CmdType::Insert,
                qual: None,
                actions: vec![action],
            })
            .await;

        assert_eq!(rewriter.list_rules().await.len(), 1);

        // Matching INSERT triggers action tagged as Rewrite without recursing
        let insert_queries = rewriter
            .rewrite(parse("INSERT INTO events (id) VALUES (1)"))
            .await
            .unwrap();
        assert_eq!(insert_queries.len(), 2);
        assert_eq!(insert_queries[0].query_source, QuerySource::Original);
        assert_eq!(insert_queries[1].query_source, QuerySource::Rewrite);
        assert_eq!(insert_queries[1].command_type, CmdType::Insert);

        // Non-matching SELECT does not trigger the INSERT rule
        let select_queries = rewriter
            .rewrite(parse("SELECT id FROM events"))
            .await
            .unwrap();
        assert_eq!(select_queries.len(), 1);

        assert!(rewriter.remove_rule(42).await);
        assert!(!rewriter.remove_rule(42).await);
        assert!(rewriter.list_rules().await.is_empty());
    }
}
