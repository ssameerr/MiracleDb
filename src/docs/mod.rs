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
}
