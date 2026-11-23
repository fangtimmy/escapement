//! Streamable HTTP tool discovery and calls. Only the frozen catalog is durable;
//! a runner owns its own live MCP clients and opens them only when needed.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use rmcp::ServiceExt;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, PaginatedRequestParams,
};
use rmcp::service::{RoleClient, RunningService};
use rmcp::transport::{
    StreamableHttpClientTransport, streamable_http_client::StreamableHttpClientTransportConfig,
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::OnceCell;
use tokio::time::timeout;

use crate::provider::Cancel;
use crate::session::{
    Content, Effect, McpBinding, McpServer, McpServers, ToolDecl, ToolOutcome, schema,
};
use crate::tools::ToolResult;
use crate::{Error, Limits, Result, truncate};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(30);
const CALL_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_SERVERS: usize = 16;
const MAX_PAGES: usize = 32;

type Client = RunningService<RoleClient, ()>;
pub type McpServerInputs = BTreeMap<String, McpServerInput>;

/// Connection configuration plus the optional selector used at discovery time.
#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "transport", rename_all = "snake_case", deny_unknown_fields)]
pub enum McpServerInput {
    StreamableHttp {
        url: String,
        #[serde(default)]
        bearer_token_env: Option<String>,
        /// Remote tool names. Omit for all; an empty array exposes none.
        #[serde(default)]
        allowed_tools: Option<Vec<String>>,
    },
}

fn name_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')
}

fn validate_endpoint(id: &str, url: &str, token_env: Option<&str>) -> Result<()> {
    let invalid = |reason| Error::InvalidArgument(format!("MCP server {id:?}: {reason}"));
    if id.is_empty() || id.len() > 32 || !id.bytes().all(name_byte) || id.contains("__") {
        return Err(invalid(
            "id must be 1–32 ASCII letters, digits, hyphens or underscores (no double underscore)",
        ));
    }
    let url = reqwest::Url::parse(url).map_err(|_| invalid("invalid URL"))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid(
            "URL must be HTTP(S) and contain no userinfo or fragment",
        ));
    }
    if let Some(env) = token_env
        && !env
            .strip_prefix("ESCAPEMENT_MCP_TOKEN_")
            .is_some_and(|suffix| {
                !suffix.is_empty()
                    && suffix
                        .bytes()
                        .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
            })
    {
        return Err(invalid(
            "bearer_token_env must name an ESCAPEMENT_MCP_TOKEN_* variable",
        ));
    }
    Ok(())
}

fn tool_alias(server: &str, name: &str) -> String {
    let prefix = format!("mcp__{server}__");
    if name.bytes().all(name_byte) && prefix.len() + name.len() <= 64 {
        return format!("{prefix}{name}");
    }
    // OpenAI-compatible providers impose a shorter, ASCII-only name than MCP.
    let hash: String = Sha256::digest(name.as_bytes())[..6]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let readable: String = name
        .bytes()
        .take(63 - prefix.len() - hash.len())
        .map(|b| if name_byte(b) { b as char } else { '_' })
        .collect();
    format!("{prefix}{readable}_{hash}")
}

async fn connect(server: &McpServer) -> std::result::Result<Client, &'static str> {
    let McpServer::StreamableHttp {
        url,
        bearer_token_env,
    } = server;
    let mut config = StreamableHttpClientTransportConfig::with_uri(url.as_str())
        // A tool may have performed a side effect. Do not resend on session expiry.
        .reinit_on_expired_session(false);
    if let Some(env) = bearer_token_env {
        let token = std::env::var(env)
            .ok()
            .filter(|s| !s.trim().is_empty())
            .ok_or("bearer token is not set")?;
        config = config.auth_header(token);
    }
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .connect_timeout(CONNECT_TIMEOUT)
        .build()
        .map_err(|_| "could not build HTTP client")?;
    let transport = StreamableHttpClientTransport::with_client(http, config);
    timeout(CONNECT_TIMEOUT, ().serve(transport))
        .await
        .map_err(|_| "initialize timed out")?
        .map_err(|_| "initialize failed")
}

pub(crate) async fn discover(
    inputs: McpServerInputs,
    limits: &Limits,
) -> Result<(McpServers, Vec<ToolDecl>)> {
    if inputs.len() > MAX_SERVERS {
        return Err(Error::InvalidArgument("too many MCP servers".into()));
    }
    for (id, input) in &inputs {
        let McpServerInput::StreamableHttp {
            url,
            bearer_token_env,
            ..
        } = input;
        validate_endpoint(id, url, bearer_token_env.as_deref())?;
    }
    timeout(DISCOVERY_TIMEOUT, async move {
        let mut servers = McpServers::new();
        let mut tools = Vec::new();
        let mut budget = limits.max_entry_bytes;
        for (id, input) in inputs {
            let McpServerInput::StreamableHttp {
                url,
                bearer_token_env,
                allowed_tools,
            } = input;
            let server = McpServer::StreamableHttp {
                url,
                bearer_token_env,
            };
            if !allowed_tools.as_ref().is_some_and(Vec::is_empty) {
                tools.extend(discover_server(&id, &server, allowed_tools, &mut budget).await?);
            }
            servers.insert(id, server);
        }
        Ok((servers, tools))
    })
    .await
    .map_err(|_| Error::Upstream("MCP discovery timed out".into()))?
}

async fn discover_server(
    id: &str,
    server: &McpServer,
    allowed_tools: Option<Vec<String>>,
    budget: &mut usize,
) -> Result<Vec<ToolDecl>> {
    let upstream = |reason| Error::Upstream(format!("MCP server {id:?}: {reason}"));
    let client = connect(server).await.map_err(upstream)?;
    let mut tools = BTreeMap::new();
    let allowed = allowed_tools.map(|names| names.into_iter().collect::<BTreeSet<_>>());
    let mut cursors = BTreeSet::new();
    let mut cursor = None;
    for _ in 0..MAX_PAGES {
        let params =
            cursor.map(|cursor| PaginatedRequestParams::default().with_cursor(Some(cursor)));
        let page = client
            .list_tools(params)
            .await
            .map_err(|_| upstream("tools/list failed"))?;
        for tool in page.tools {
            let name = tool.name.into_owned();
            if allowed.as_ref().is_some_and(|names| !names.contains(&name)) {
                continue;
            }
            let parameters = Value::Object((*tool.input_schema).clone());
            if parameters["type"] != "object" {
                return Err(Error::InvalidArgument(format!(
                    "MCP tool {id}/{name}: input schema must have type object"
                )));
            }
            schema::validate_declaration(&parameters).map_err(|reason| {
                Error::InvalidArgument(format!("MCP tool {id}/{name}: {reason}"))
            })?;
            let decl = ToolDecl {
                name: tool_alias(id, &name),
                description: tool.description.unwrap_or_default().into_owned(),
                parameters,
                mcp: Some(McpBinding {
                    server: id.to_owned(),
                    name: name.clone(),
                }),
            };
            *budget = budget
                .checked_sub(serde_json::to_vec(&decl)?.len())
                .ok_or_else(|| Error::InvalidArgument("MCP tool catalog is too large".into()))?;
            if tools.insert(name, decl).is_some() {
                return Err(upstream("duplicate tool name"));
            }
        }
        let Some(next) = page.next_cursor else {
            if let Some(missing) = allowed
                .iter()
                .flatten()
                .find(|name| !tools.contains_key(*name))
            {
                return Err(Error::InvalidArgument(format!(
                    "MCP server {id:?} does not list tool {missing:?}"
                )));
            }
            return Ok(tools.into_values().collect());
        };
        if !cursors.insert(next.clone()) {
            break;
        }
        cursor = Some(next);
    }
    Err(upstream("tools/list did not terminate"))
}

/// Dropping a client shuts down its transport, including best-effort HTTP session deletion.
/// The map is behind a mutex only for lookup/insertion; calls run on cloned handles and
/// therefore overlap, which is what makes parallel `codemode` tool calls real.
#[derive(Default)]
pub(crate) struct McpClients(tokio::sync::Mutex<BTreeMap<String, Arc<OnceCell<Arc<Client>>>>>);

pub(crate) struct ToolContext<'a> {
    pub idempotency_key: &'a str,
    pub session_id: &'a str,
    pub limits: &'a Limits,
    pub cancel: &'a Cancel,
}

impl McpClients {
    pub async fn call(
        &self,
        binding: &McpBinding,
        server: &McpServer,
        arguments: &Value,
        ctx: ToolContext<'_>,
    ) -> ToolResult {
        let Some(arguments) = arguments.as_object() else {
            return ToolResult::failed("MCP tool arguments must be an object");
        };
        let cell = {
            let mut clients = self.0.lock().await;
            clients.entry(binding.server.clone()).or_default().clone()
        };
        let client = match cell
            .get_or_try_init(|| async { connect(server).await.map(Arc::new) })
            .await
        {
            Ok(client) => client.clone(),
            Err(reason) => {
                return ToolResult::failed(format!("MCP {}: {reason}", binding.server));
            }
        };
        let request = async {
            let mut params =
                CallToolRequestParams::new(binding.name.clone()).with_arguments(arguments.clone());
            params.meta = json!({
                "escapement/idempotencyKey": ctx.idempotency_key,
                "escapement/sessionId": ctx.session_id,
            })
            .as_object()
            .cloned()
            .map(Into::into);
            match client.call_tool_once(params).await {
                Ok(CallToolResponse::Complete(result)) => Ok(result),
                Ok(_) => Err("interactive or asynchronous tool results are not supported"),
                Err(_) => Err("tools/call failed; the tool may already have run"),
            }
        };
        let outcome = tokio::select! {
            biased;
            _ = ctx.cancel.wait() => None,
            result = timeout(CALL_TIMEOUT, request) => Some(result),
        };
        if let Some(Ok(Ok(result))) = outcome {
            return render_result(result, ctx.limits);
        }
        // A subsequent, distinct model call can reconnect. Never resend this call.
        self.0.lock().await.remove(&binding.server);
        match outcome {
            None => ToolResult {
                status: ToolOutcome::Interrupted,
                effect: Effect::Unknown,
                content: vec![Content::text(
                    "MCP tool interrupted; it may already have run",
                )],
            },
            Some(Err(_)) => ToolResult::failed("MCP tool timed out; it may already have run"),
            Some(Ok(Err(reason))) => {
                ToolResult::failed(format!("MCP {}: {reason}", binding.server))
            }
            Some(Ok(Ok(_))) => unreachable!(),
        }
    }
}

fn render_result(result: CallToolResult, limits: &Limits) -> ToolResult {
    let mut text = Vec::new();
    let mut content = Vec::new();
    let mut omitted = false;
    let mut image_budget = limits.max_entry_bytes / 4;
    for part in result.content {
        match part {
            ContentBlock::Text(part) if !part.text.is_empty() => text.push(part.text),
            ContentBlock::Text(_) => {}
            ContentBlock::Image(part) if content.len() < 2 && part.data.len() <= image_budget => {
                image_budget -= part.data.len();
                content.push(Content::Image {
                    mime_type: part.mime_type,
                    data: part.data,
                    detail: None,
                });
            }
            _ => omitted = true,
        }
    }
    if text.is_empty()
        && let Some(value) = result.structured_content
    {
        text.push(value.to_string());
    }
    if omitted {
        text.push("[MCP content omitted: unsupported type or image limit]".into());
    }
    let text = text.join("\n");
    let mut clipped = truncate::head(
        &text,
        limits.max_output_lines,
        limits.max_output_bytes.min(limits.max_entry_bytes / 8),
    );
    if clipped.truncated {
        clipped.content.push_str("\n[MCP text output truncated]");
    }
    if !clipped.content.is_empty() {
        content.insert(0, Content::text(clipped.content));
    }
    if content.is_empty() {
        content.push(Content::text("[MCP tool returned no content]"));
    }
    ToolResult {
        status: if result.is_error == Some(true) {
            ToolOutcome::Failed
        } else {
            ToolOutcome::Completed
        },
        // MCP annotations are hints, not proof of whether a side effect occurred.
        effect: Effect::Unknown,
        content,
    }
}
