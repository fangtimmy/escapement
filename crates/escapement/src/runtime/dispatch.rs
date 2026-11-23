//! Shared lookup, validation and execution for direct and nested tool calls.

use serde_json::Value;

use crate::Limits;
use crate::codemode;
use crate::environment::Environment;
use crate::mcp::{McpClients, ToolContext};
use crate::provider::Cancel;
use crate::session::{McpBinding, McpServer, McpServers, ToolDecl, validate_arguments};
use crate::tools::{self, ToolResult};

#[derive(Clone, Copy)]
pub(super) enum Surface {
    Model,
    Script,
}

pub(super) enum Target {
    Builtin(String),
    Mcp(Box<(McpBinding, McpServer)>),
    Codemode,
}

impl Target {
    pub(super) fn uses_key(&self) -> bool {
        matches!(self, Self::Mcp(_) | Self::Codemode)
    }

    pub(super) fn preemptible(&self) -> bool {
        self.uses_key() || matches!(self, Self::Builtin(name) if name == "bash")
    }
}

pub(super) fn prepare(
    catalog: &[ToolDecl],
    servers: Option<&McpServers>,
    surface: Surface,
    name: &str,
    arguments: &Value,
) -> Result<Target, ToolResult> {
    let visible = match surface {
        Surface::Model => !codemode::is_enabled(catalog) || name == codemode::TOOL_NAME,
        Surface::Script => name != codemode::TOOL_NAME,
    };
    let Some(declaration) = visible
        .then(|| catalog.iter().find(|tool| tool.name == name))
        .flatten()
    else {
        return Err(ToolResult::rejected(format!("unknown tool {name:?}")));
    };
    validate_arguments(declaration, arguments).map_err(|reason| {
        ToolResult::rejected(format!("invalid arguments for {name}: {reason}"))
    })?;
    if let Some(binding) = &declaration.mcp {
        let server = servers
            .and_then(|servers| servers.get(&binding.server))
            .expect("journal validates MCP bindings");
        Ok(Target::Mcp(Box::new((binding.clone(), server.clone()))))
    } else if name == codemode::TOOL_NAME {
        Ok(Target::Codemode)
    } else {
        Ok(Target::Builtin(name.to_owned()))
    }
}

#[derive(Clone, Copy)]
pub(super) struct Dispatcher<'a> {
    pub env: &'a Environment,
    pub mcp: &'a McpClients,
    pub limits: &'a Limits,
    pub images: bool,
}

impl Dispatcher<'_> {
    pub(super) async fn execute(
        self,
        target: Target,
        arguments: &Value,
        session_id: &str,
        key: Option<&str>,
        cancel: &Cancel,
    ) -> ToolResult {
        let result = match target {
            Target::Builtin(name) => {
                tools::execute_builtin(self.env, &name, arguments, self.limits, cancel).await
            }
            Target::Mcp(route) => {
                let (binding, server) = &*route;
                let Some(key) = key else {
                    return ToolResult::failed("MCP execution has no recorded idempotency key");
                };
                self.mcp
                    .call(
                        binding,
                        server,
                        arguments,
                        ToolContext {
                            idempotency_key: key,
                            session_id,
                            limits: self.limits,
                            cancel,
                        },
                    )
                    .await
            }
            Target::Codemode => unreachable!("the runner owns script execution"),
        };
        self.normalize(result)
    }

    pub(super) fn normalize(self, mut result: ToolResult) -> ToolResult {
        result.content = crate::ingress::normalize_all(&result.content, self.images, self.limits);
        result
    }
}
