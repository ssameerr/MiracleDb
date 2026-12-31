//! Documentation Module - API documentation generation

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// API endpoint documentation
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EndpointDoc {
    pub path: String,
    pub method: String,
    pub summary: String,
    pub description: String,
    pub parameters: Vec<ParameterDoc>,
    pub request_body: Option<BodyDoc>,
    pub responses: Vec<ResponseDoc>,
    pub tags: Vec<String>,
    pub deprecated: bool,
}

/// Parameter documentation
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ParameterDoc {
    pub name: String,
    pub location: ParameterLocation,
    pub description: String,
    pub required: bool,
    pub param_type: String,
    pub default: Option<String>,
    pub example: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ParameterLocation {
    Path,
    Query,
    Header,
    Cookie,
}

/// Request/response body documentation
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BodyDoc {
    pub content_type: String,
    pub schema: SchemaDoc,
    pub example: Option<serde_json::Value>,
}

/// Response documentation
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResponseDoc {
    pub status_code: u16,
    pub description: String,
    pub body: Option<BodyDoc>,
}

/// Schema documentation
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SchemaDoc {
    pub schema_type: String,
    pub properties: Vec<PropertyDoc>,
    pub required: Vec<String>,
}

/// Property documentation
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PropertyDoc {
    pub name: String,
    pub property_type: String,
    pub description: String,
    pub nullable: bool,
    pub example: Option<serde_json::Value>,
}

/// Function documentation
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FunctionDoc {
    pub name: String,
    pub description: String,
    pub category: String,
    pub parameters: Vec<FunctionParamDoc>,
    pub return_type: String,
    pub examples: Vec<ExampleDoc>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FunctionParamDoc {
    pub name: String,
    pub param_type: String,
    pub description: String,
    pub optional: bool,
    pub default: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExampleDoc {
    pub title: String,
    pub sql: String,
    pub result: Option<String>,
}

/// Documentation generator
pub struct DocGenerator {
    endpoints: Vec<EndpointDoc>,
    functions: Vec<FunctionDoc>,
    schemas: HashMap<String, serde_json::Value>,
    info: ApiInfo,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ApiInfo {
    pub title: String,
    pub version: String,
    pub description: String,
    pub contact: Option<String>,
    pub license: Option<String>,
}

/// Convert a [`SchemaDoc`] into an OpenAPI 3.0 JSON Schema object.
pub fn schema_doc_to_json(schema: &SchemaDoc) -> serde_json::Value {
    let mut obj = serde_json::Map::new();
    obj.insert(
        "type".to_string(),
        serde_json::Value::String(schema.schema_type.clone()),
    );

    if !schema.properties.is_empty() {
        let mut properties = serde_json::Map::new();
        for prop in &schema.properties {
            let mut prop_obj = serde_json::Map::new();
            prop_obj.insert(
                "type".to_string(),
                serde_json::Value::String(prop.property_type.clone()),
            );
            if !prop.description.is_empty() {
                prop_obj.insert(
                    "description".to_string(),
                    serde_json::Value::String(prop.description.clone()),
                );
            }
            prop_obj.insert(
                "nullable".to_string(),
                serde_json::Value::Bool(prop.nullable),
            );
            if let Some(ref example) = prop.example {
                prop_obj.insert("example".to_string(), example.clone());
            }
            properties.insert(prop.name.clone(), serde_json::Value::Object(prop_obj));
        }
        obj.insert(
            "properties".to_string(),
            serde_json::Value::Object(properties),
        );
    }

    if !schema.required.is_empty() {
        obj.insert(
            "required".to_string(),
            serde_json::Value::Array(
                schema
                    .required
                    .iter()
                    .cloned()
                    .map(serde_json::Value::String)
                    .collect(),
            ),
        );
    }

    serde_json::Value::Object(obj)
}

fn body_doc_to_content(body: &BodyDoc) -> serde_json::Value {
    let mut media_obj = serde_json::Map::new();
    media_obj.insert("schema".to_string(), schema_doc_to_json(&body.schema));
    if let Some(ref example) = body.example {
        media_obj.insert("example".to_string(), example.clone());
    }
    let mut content = serde_json::Map::new();
    content.insert(
        body.content_type.clone(),
        serde_json::Value::Object(media_obj),
    );
    serde_json::Value::Object(content)
}

impl DocGenerator {
    pub fn new(info: ApiInfo) -> Self {
        Self {
            endpoints: vec![],
            functions: vec![],
            schemas: HashMap::new(),
            info,
        }
    }

    pub fn add_endpoint(&mut self, endpoint: EndpointDoc) {
        self.endpoints.push(endpoint);
    }

    pub fn add_function(&mut self, function: FunctionDoc) {
        self.functions.push(function);
    }

    pub fn add_schema(&mut self, name: impl Into<String>, schema: serde_json::Value) {
        self.schemas.insert(name.into(), schema);
    }

    /// Generate OpenAPI spec
    pub fn to_openapi(&self) -> serde_json::Value {
        let mut paths: HashMap<String, serde_json::Value> = HashMap::new();

        for endpoint in &self.endpoints {
            let responses: HashMap<String, serde_json::Value> = endpoint
                .responses
                .iter()
                .map(|r| {
                    let mut resp = serde_json::Map::new();
                    resp.insert(
                        "description".to_string(),
                        serde_json::Value::String(r.description.clone()),
                    );
                    if let Some(ref body) = r.body {
                        resp.insert("content".to_string(), body_doc_to_content(body));
                    }
                    (r.status_code.to_string(), serde_json::Value::Object(resp))
                })
                .collect();

            let mut operation = serde_json::Map::new();
            operation.insert(
                "summary".to_string(),
                serde_json::Value::String(endpoint.summary.clone()),
            );
            operation.insert(
                "description".to_string(),
                serde_json::Value::String(endpoint.description.clone()),
            );
            operation.insert("tags".to_string(), serde_json::json!(endpoint.tags));
            operation.insert(
                "deprecated".to_string(),
                serde_json::Value::Bool(endpoint.deprecated),
            );
            operation.insert(
                "parameters".to_string(),
                serde_json::Value::Array(
                    endpoint
                        .parameters
                        .iter()
                        .map(|p| {
                            let mut schema = serde_json::Map::new();
                            schema.insert(
                                "type".to_string(),
                                serde_json::Value::String(p.param_type.clone()),
                            );
                            if let Some(ref default) = p.default {
                                schema.insert(
                                    "default".to_string(),
                                    serde_json::Value::String(default.clone()),
                                );
                            }
                            let mut param = serde_json::Map::new();
                            param.insert(
                                "name".to_string(),
                                serde_json::Value::String(p.name.clone()),
                            );
                            param.insert(
                                "in".to_string(),
                                serde_json::Value::String(
                                    match p.location {
                                        ParameterLocation::Path => "path",
                                        ParameterLocation::Query => "query",
                                        ParameterLocation::Header => "header",
                                        ParameterLocation::Cookie => "cookie",
                                    }
                                    .to_string(),
                                ),
                            );
                            param.insert(
                                "description".to_string(),
                                serde_json::Value::String(p.description.clone()),
                            );
                            param.insert(
                                "required".to_string(),
                                serde_json::Value::Bool(p.required),
                            );
                            param.insert(
                                "schema".to_string(),
                                serde_json::Value::Object(schema),
                            );
                            if let Some(ref example) = p.example {
                                param.insert(
                                    "example".to_string(),
                                    serde_json::Value::String(example.clone()),
                                );
                            }
                            serde_json::Value::Object(param)
                        })
                        .collect(),
                ),
            );

            if let Some(ref body) = endpoint.request_body {
                operation.insert(
                    "requestBody".to_string(),
                    serde_json::json!({
                        "required": true,
                        "content": body_doc_to_content(body),
                    }),
                );
            }

            operation.insert("responses".to_string(), serde_json::json!(responses));

            let path_item = paths
                .entry(endpoint.path.clone())
                .or_insert_with(|| serde_json::json!({}));
            if let Some(obj) = path_item.as_object_mut() {
                obj.insert(
                    endpoint.method.to_lowercase(),
                    serde_json::Value::Object(operation),
                );
            }
        }

        serde_json::json!({
            "openapi": "3.0.0",
            "info": {
                "title": self.info.title,
                "version": self.info.version,
                "description": self.info.description,
            },
            "paths": paths,
            "components": {
                "schemas": self.schemas,
                "securitySchemes": {
                    "bearerAuth": {
                        "type": "http",
                        "scheme": "bearer",
                        "bearerFormat": "JWT",
                        "description": "Enter JWT token. Use /api/v1/token endpoint to generate a token."
                    }
                }
            },
            "security": [
                {
                    "bearerAuth": []
                }
            ]
        })
    }

    /// Generate function reference
    pub fn to_function_reference(&self) -> serde_json::Value {
        let by_category: HashMap<String, Vec<&FunctionDoc>> =
            self.functions.iter().fold(HashMap::new(), |mut acc, f| {
                acc.entry(f.category.clone())
                    .or_insert_with(Vec::new)
                    .push(f);
                acc
            });

        serde_json::json!({
            "title": "Function Reference",
            "categories": by_category.iter().map(|(cat, funcs)| {
                serde_json::json!({
                    "name": cat,
                    "functions": funcs.iter().map(|f| {
                        serde_json::json!({
                            "name": f.name,
                            "description": f.description,
                            "parameters": f.parameters,
                            "return_type": f.return_type,
                            "examples": f.examples,
                        })
                    }).collect::<Vec<_>>(),
                })
            }).collect::<Vec<_>>(),
        })
    }

    /// Generate Markdown documentation
    pub fn to_markdown(&self) -> String {
        let mut md = String::new();

        md.push_str(&format!("# {}\n\n", self.info.title));
        md.push_str(&format!("{}\n\n", self.info.description));
        md.push_str(&format!("**Version:** {}\n\n", self.info.version));

        md.push_str("## Endpoints\n\n");
        for endpoint in &self.endpoints {
            md.push_str(&format!("### {} {}\n\n", endpoint.method, endpoint.path));
            md.push_str(&format!("{}\n\n", endpoint.description));

            if !endpoint.parameters.is_empty() {
                md.push_str("**Parameters:**\n\n");
                md.push_str("| Name | Type | Required | Description |\n");
                md.push_str("|------|------|----------|-------------|\n");
                for param in &endpoint.parameters {
                    md.push_str(&format!(
                        "| {} | {} | {} | {} |\n",
                        param.name,
                        param.param_type,
                        if param.required { "Yes" } else { "No" },
                        param.description
                    ));
                }
                md.push('\n');
            }

            md.push_str("**Responses:**\n\n");
            for response in &endpoint.responses {
                md.push_str(&format!(
                    "- **{}**: {}\n",
                    response.status_code, response.description
                ));
            }
            md.push_str("\n---\n\n");
        }

        md.push_str("## Functions\n\n");
        for func in &self.functions {
            md.push_str(&format!("### {}\n\n", func.name));
            md.push_str(&format!("{}\n\n", func.description));
            md.push_str(&format!("**Category:** {}\n\n", func.category));
            md.push_str(&format!("**Returns:** {}\n\n", func.return_type));

            if !func.examples.is_empty() {
                md.push_str("**Examples:**\n\n");
                for example in &func.examples {
                    md.push_str(&format!(
                        "_{}_\n```sql\n{}\n```\n\n",
                        example.title, example.sql
                    ));
                }
            }
        }

        md
    }
}

/// Column entry in a generated data dictionary.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataDictionaryColumn {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
    pub primary_key: bool,
    pub foreign_key: Option<String>,
    pub description: Option<String>,
}

/// Table entry in a generated data dictionary.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataDictionaryTable {
    pub name: String,
    pub description: Option<String>,
    pub columns: Vec<DataDictionaryColumn>,
}

/// Detected or declared foreign-key relationship between two tables.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ForeignKeyLink {
    pub from_table: String,
    pub from_column: String,
    pub to_table: String,
    pub to_column: String,
}

/// Generated data dictionary containing table definitions and detected relationships.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataDictionary {
    pub table_count: usize,
    pub column_count: usize,
    pub relationship_count: usize,
    pub tables: Vec<DataDictionaryTable>,
    pub relationships: Vec<ForeignKeyLink>,
}

fn sanitize_mermaid_ident(raw: &str) -> String {
    let mut out: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if out.is_empty() {
        return "unknown".to_string();
    }
    if out.as_bytes()[0].is_ascii_digit() {
        out.insert(0, '_');
    }
    out
}

fn escape_mermaid_comment(raw: &str) -> String {
    raw.replace('\\', "\\\\")
        .replace('"', "'")
        .replace(['\r', '\n'], " ")
        .trim()
        .to_string()
}

/// Infer foreign-key links from explicit `column.foreign_key` annotations and from
/// columns ending in `_id` matching a singular or plural table name that exposes an `id` column.
pub fn infer_foreign_keys(tables: &[DataDictionaryTable]) -> Vec<ForeignKeyLink> {
    let mut table_by_lower: HashMap<String, &DataDictionaryTable> = HashMap::new();
    for table in tables {
        table_by_lower.insert(table.name.to_ascii_lowercase(), table);
    }

    let mut links = Vec::new();
    let mut seen: std::collections::HashSet<(String, String, String, String)> =
        std::collections::HashSet::new();

    for table in tables {
        for col in &table.columns {
            if let Some(ref fk) = col.foreign_key {
                if let Some((target_table, target_col)) = fk.split_once('.') {
                    let key = (
                        table.name.clone(),
                        col.name.clone(),
                        target_table.to_string(),
                        target_col.to_string(),
                    );
                    if seen.insert(key.clone()) {
                        links.push(ForeignKeyLink {
                            from_table: key.0,
                            from_column: key.1,
                            to_table: key.2,
                            to_column: key.3,
                        });
                    }
                    continue;
                }
            }

            let lower_col = col.name.to_ascii_lowercase();
            let Some(prefix) = lower_col.strip_suffix("_id") else {
                continue;
            };
            if prefix.is_empty() {
                continue;
            }

            let mut candidates = vec![
                prefix.to_string(),
                format!("{}s", prefix),
                format!("{}es", prefix),
            ];
            if prefix.len() > 1 && prefix.ends_with('y') {
                candidates.push(format!("{}ies", &prefix[..prefix.len() - 1]));
            }
            if prefix.len() > 1 && prefix.ends_with('s') {
                candidates.push(prefix[..prefix.len() - 1].to_string());
            }

            for candidate in candidates {
                if let Some(target) = table_by_lower.get(&candidate) {
                    let id_col = target
                        .columns
                        .iter()
                        .find(|c| c.name.eq_ignore_ascii_case("id"));
                    if let Some(id_col) = id_col {
                        let key = (
                            table.name.clone(),
                            col.name.clone(),
                            target.name.clone(),
                            id_col.name.clone(),
                        );
                        if seen.insert(key.clone()) {
                            links.push(ForeignKeyLink {
                                from_table: key.0,
                                from_column: key.1,
                                to_table: key.2,
                                to_column: key.3,
                            });
                        }
                        break;
                    }
                }
            }
        }
    }

    links
}

/// Build a structured [`DataDictionary`] from table definitions, inferring FK relationships.
pub fn generate_data_dictionary(tables: &[DataDictionaryTable]) -> DataDictionary {
    let relationships = infer_foreign_keys(tables);
    let fk_map: HashMap<(&str, &str), String> = relationships
        .iter()
        .map(|l| {
            (
                (l.from_table.as_str(), l.from_column.as_str()),
                format!("{}.{}", l.to_table, l.to_column),
            )
        })
        .collect();

    let mut normalized_tables = Vec::with_capacity(tables.len());
    let mut column_count = 0usize;

    for table in tables {
        let mut cols = Vec::with_capacity(table.columns.len());
        for col in &table.columns {
            column_count += 1;
            let mut normalized = col.clone();
            if normalized.foreign_key.is_none() {
                if let Some(inferred) = fk_map.get(&(table.name.as_str(), col.name.as_str())) {
                    normalized.foreign_key = Some(inferred.clone());
                }
            }
            cols.push(normalized);
        }
        normalized_tables.push(DataDictionaryTable {
            name: table.name.clone(),
            description: table.description.clone(),
            columns: cols,
        });
    }

    DataDictionary {
        table_count: normalized_tables.len(),
        column_count,
        relationship_count: relationships.len(),
        tables: normalized_tables,
        relationships,
    }
}

/// Generate a valid Mermaid `erDiagram` string for the provided tables and foreign-key links.
pub fn generate_erd_mermaid(tables: &[DataDictionaryTable], links: &[ForeignKeyLink]) -> String {
    let mut fk_cols: std::collections::HashSet<(&str, &str)> = std::collections::HashSet::new();
    for link in links {
        fk_cols.insert((link.from_table.as_str(), link.from_column.as_str()));
    }

    let mut out = String::from("erDiagram\n");

    for table in tables {
        let table_ident = sanitize_mermaid_ident(&table.name);
        out.push_str(&format!("    {} {{\n", table_ident));
        for col in &table.columns {
            let col_type = sanitize_mermaid_ident(&col.data_type);
            let col_name = sanitize_mermaid_ident(&col.name);
            let is_fk = col.foreign_key.is_some()
                || fk_cols.contains(&(table.name.as_str(), col.name.as_str()));

            let mut line = format!("        {} {}", col_type, col_name);
            if col.primary_key && is_fk {
                line.push_str(" PK, FK");
            } else if col.primary_key {
                line.push_str(" PK");
            } else if is_fk {
                line.push_str(" FK");
            }

            if let Some(ref desc) = col.description {
                let escaped = escape_mermaid_comment(desc);
                if !escaped.is_empty() {
                    line.push_str(&format!(" \"{}\"", escaped));
                }
            }
            line.push('\n');
            out.push_str(&line);
        }
        out.push_str("    }\n");
    }

    for link in links {
        let to_ident = sanitize_mermaid_ident(&link.to_table);
        let from_ident = sanitize_mermaid_ident(&link.from_table);
        let label = escape_mermaid_comment(&link.from_column);
        out.push_str(&format!(
            "    {} ||--o{{ {} : \"{}\"\n",
            to_ident, from_ident, label
        ));
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_to_openapi_emits_request_body_response_content_and_schemas() {
        let mut gen = DocGenerator::new(ApiInfo {
            title: "Test API".to_string(),
            version: "1.0.0".to_string(),
            description: "Test".to_string(),
            contact: None,
            license: None,
        });

        gen.add_schema(
            "Order",
            serde_json::json!({
                "type": "object",
                "properties": {
                    "id": { "type": "integer" }
                }
            }),
        );

        gen.add_endpoint(EndpointDoc {
            path: "/items".to_string(),
            method: "POST".to_string(),
            summary: "Create item".to_string(),
            description: "Creates an item".to_string(),
            parameters: vec![],
            request_body: Some(BodyDoc {
                content_type: "application/json".to_string(),
                schema: SchemaDoc {
                    schema_type: "object".to_string(),
                    properties: vec![PropertyDoc {
                        name: "name".to_string(),
                        property_type: "string".to_string(),
                        description: "Item name".to_string(),
                        nullable: false,
                        example: Some(serde_json::json!("widget")),
                    }],
                    required: vec!["name".to_string()],
                },
                example: None,
            }),
            responses: vec![ResponseDoc {
                status_code: 200,
                description: "Created".to_string(),
                body: Some(BodyDoc {
                    content_type: "application/json".to_string(),
                    schema: SchemaDoc {
                        schema_type: "object".to_string(),
                        properties: vec![PropertyDoc {
                            name: "id".to_string(),
                            property_type: "integer".to_string(),
                            description: "Assigned id".to_string(),
                            nullable: false,
                            example: None,
                        }],
                        required: vec!["id".to_string()],
                    },
                    example: None,
                }),
            }],
            tags: vec!["Items".to_string()],
            deprecated: false,
        });

        let spec = gen.to_openapi();
        let post = &spec["paths"]["/items"]["post"];
        assert_eq!(post["requestBody"]["required"], true);
        assert_eq!(
            post["requestBody"]["content"]["application/json"]["schema"]["properties"]["name"]
                ["type"],
            "string"
        );
        assert_eq!(
            post["requestBody"]["content"]["application/json"]["schema"]["required"],
            serde_json::json!(["name"])
        );
        assert_eq!(
            post["responses"]["200"]["content"]["application/json"]["schema"]["properties"]["id"]
                ["type"],
            "integer"
        );
        assert!(spec["components"]["schemas"]["Order"].is_object());
        assert!(spec["components"]["securitySchemes"]["bearerAuth"].is_object());
    }

    #[test]
    fn test_generate_data_dictionary_and_erd_mermaid() {
        let tables = vec![
            DataDictionaryTable {
                name: "users".to_string(),
                description: Some("Registered accounts".to_string()),
                columns: vec![
                    DataDictionaryColumn {
                        name: "id".to_string(),
                        data_type: "Int32".to_string(),
                        nullable: false,
                        primary_key: true,
                        foreign_key: None,
                        description: Some("Primary \"user\" id".to_string()),
                    },
                    DataDictionaryColumn {
                        name: "email".to_string(),
                        data_type: "Utf8".to_string(),
                        nullable: false,
                        primary_key: false,
                        foreign_key: None,
                        description: Some("Line1\nLine2".to_string()),
                    },
                ],
            },
            DataDictionaryTable {
                name: "orders-v2".to_string(),
                description: Some("Customer orders".to_string()),
                columns: vec![
                    DataDictionaryColumn {
                        name: "id".to_string(),
                        data_type: "Int32".to_string(),
                        nullable: false,
                        primary_key: true,
                        foreign_key: None,
                        description: None,
                    },
                    DataDictionaryColumn {
                        name: "user_id".to_string(),
                        data_type: "Int32".to_string(),
                        nullable: false,
                        primary_key: false,
                        foreign_key: None,
                        description: Some("Owner reference".to_string()),
                    },
                    DataDictionaryColumn {
                        name: "embedding".to_string(),
                        data_type: "FixedSizeList(384)".to_string(),
                        nullable: true,
                        primary_key: false,
                        foreign_key: None,
                        description: None,
                    },
                ],
            },
        ];

        let dict = generate_data_dictionary(&tables);
        assert_eq!(dict.table_count, 2);
        assert_eq!(dict.column_count, 5);
        assert_eq!(dict.relationship_count, 1);
        assert_eq!(
            dict.relationships[0],
            ForeignKeyLink {
                from_table: "orders-v2".to_string(),
                from_column: "user_id".to_string(),
                to_table: "users".to_string(),
                to_column: "id".to_string(),
            }
        );

        let dict_json = serde_json::to_value(&dict).unwrap();
        assert_eq!(dict_json["table_count"], 2);
        assert_eq!(
            dict_json["tables"][1]["columns"][1]["foreign_key"],
            "users.id"
        );

        let mermaid = generate_erd_mermaid(&dict.tables, &dict.relationships);
        assert!(mermaid.starts_with("erDiagram\n"));
        assert!(mermaid.contains("    users {\n"));
        assert!(mermaid.contains("        Int32 id PK \"Primary 'user' id\"\n"));
        assert!(mermaid.contains("        Utf8 email \"Line1 Line2\"\n"));
        // Non-alphanumeric identifier characters are sanitized.
        assert!(mermaid.contains("    orders_v2 {\n"));
        assert!(mermaid.contains("        Int32 user_id FK \"Owner reference\"\n"));
        assert!(mermaid.contains("        FixedSizeList_384_ embedding\n"));
        assert!(mermaid.contains("    users ||--o{ orders_v2 : \"user_id\"\n"));
    }
}
