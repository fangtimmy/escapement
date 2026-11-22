//! Durable session configuration and its latest-change projection.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::{Entry, Event, ToolDecl};

pub type McpServers = BTreeMap<String, McpServer>;

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "transport", rename_all = "snake_case", deny_unknown_fields)]
pub enum McpServer {
    StreamableHttp {
        url: String,
        /// Name of an operator-provisioned environment variable, never a token value.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bearer_token_env: Option<String>,
    },
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpBinding {
    pub server: String,
    /// Original name passed to MCP tools/call, independent of the model-facing alias.
    pub name: String,
}

/// Configuration at the end of the supplied journal prefix. The compaction floor only
/// applies to messages; none of these lookups are limited by it.
#[derive(Debug, Default)]
pub struct RequestConfig<'a> {
    pub instructions: Option<&'a str>,
    pub provider_model: Option<i64>,
    pub reasoning_effort: Option<&'a str>,
    pub compaction_prompt: Option<&'a str>,
    pub tools: &'a [ToolDecl],
    pub mcp_servers: Option<&'a McpServers>,
}

impl<'a> RequestConfig<'a> {
    pub fn from_entries(entries: &'a [Entry]) -> Self {
        let mut config = Self::default();
        let mut reasoning_found = false;
        let mut compaction_found = false;
        for entry in entries.iter().rev() {
            match &entry.event {
                Event::InstructionsChanged { text } if config.instructions.is_none() => {
                    config.instructions = Some(text);
                }
                Event::ProviderModelChanged { provider_model }
                    if config.provider_model.is_none() =>
                {
                    config.provider_model = Some(*provider_model);
                }
                Event::ReasoningChanged { effort } if !reasoning_found => {
                    config.reasoning_effort = effort.as_deref();
                    reasoning_found = true;
                }
                Event::CompactionPromptChanged { text } if !compaction_found => {
                    config.compaction_prompt = text.as_deref();
                    compaction_found = true;
                }
                Event::ToolsChanged { mcp_servers, tools } if config.mcp_servers.is_none() => {
                    config.tools = tools;
                    config.mcp_servers = Some(mcp_servers);
                }
                _ => {}
            }
            if config.instructions.is_some()
                && config.provider_model.is_some()
                && config.mcp_servers.is_some()
                && reasoning_found
                && compaction_found
            {
                break;
            }
        }
        config
    }
}

pub(super) fn validate_tools(servers: &McpServers, tools: &[ToolDecl]) -> Result<(), &'static str> {
    let mut names = std::collections::HashSet::new();
    for tool in tools {
        if tool.name.trim().is_empty() {
            return Err("empty tool name");
        }
        if !names.insert(tool.name.as_str()) {
            return Err("duplicate tool name");
        }
        if let Some(binding) = &tool.mcp {
            if !servers.contains_key(&binding.server) {
                return Err("MCP binding references an unknown server");
            }
            if binding.name.trim().is_empty()
                || tool
                    .parameters
                    .get("type")
                    .and_then(serde_json::Value::as_str)
                    != Some("object")
            {
                return Err("invalid MCP tool declaration");
            }
            if !tool.name.starts_with("mcp__")
                || tool.name.len() > 64
                || !tool
                    .name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            {
                return Err("invalid MCP tool alias");
            }
        }
        super::schema::validate_declaration(&tool.parameters)?;
    }
    Ok(())
}
