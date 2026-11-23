/**
 * escapement TS SDK — a thin client over the HTTP + SSE face.
 *
 * Deliberately dependency-free and thin: the runtime is the state holder, so this layer only
 * shapes requests and parses responses. Nothing here caches a session, reimplements the
 * journal, or decides when to run.
 */

import type { EventEntry } from "./generated/events.ts";

export type { Event, EventEntry } from "./generated/events.ts";
export type Entry = EventEntry;

export type ApiError = {
  code: string;
  message: string;
  details?: unknown;
};

export class EscapementError extends Error {
  readonly status: number;
  readonly code: string;
  readonly details?: unknown;

  constructor(status: number, body: ApiError) {
    super(`${body.code}: ${body.message}`);
    this.name = "EscapementError";
    this.status = status;
    this.code = body.code;
    this.details = body.details;
  }
}

export type Content =
  | { type: "text"; text: string }
  | {
      type: "image";
      mime_type: string;
      /** base64, no data-url prefix. Normalized by the core before it is journalled. */
      data: string;
      detail?: "low" | "high" | "auto";
    };

export type Inject = "turn" | "step" | "preempt" | "compact";

export type Agent = {
  id: string;
  name: string;
  status: "idle" | "running" | "error" | string;
  cwd: string;
  created_at: string;
  updated_at: string;
  session: { id: string; last_seq: number; format_version?: number };
  usage: {
    input: number;
    output: number;
    cache_read: number;
    cache_write: number;
    cost: string;
  };
  preview?: { seq: number; role: string; text: string };
};

export type ProviderModel = {
  id: number;
  base_url: string;
  api_key: string;
  model: string;
  content_hash: string;
  created_at: string;
  metadata: Record<string, unknown>;
};

export type ToolDeclaration = {
  name: string;
  description: string;
  parameters: Record<string, unknown> | boolean;
};

export type McpServer = {
  transport: "streamable_http";
  url: string;
  /** Operator-provisioned ESCAPEMENT_MCP_TOKEN_* variable name in the daemon. */
  bearer_token_env?: string;
  /** Remote tool names. Omit to expose all, or use [] to expose none. */
  allowed_tools?: string[];
};

export type McpServers = Record<string, McpServer>;

export type LiveFrame =
  | { type: "assistant_delta" | "thinking_delta"; assistant: number; text: string }
  | { type: "gap" };

export type CreateAgent = {
  name: string;
  /** Opt in to completed-item history and the separate live stream. Defaults to 1. */
  format_version?: 1 | 2;
  instructions: string;
  provider_model: number;
  reasoning?: string;
  /** Replace the default built-ins; [] disables them. Does not include MCP tools. */
  tools?: ToolDeclaration[];
  /**
   * Expose one `codemode` tool instead of the tools above; scripts call them directly.
   * Defaults to true. `false` restores direct calls.
   */
  code_mode?: boolean;
  /** Servers and tools visible only to this session. */
  mcp_servers?: McpServers;
  /** Replaces the default summarizer prompt for both manual and automatic compaction. */
  compaction_prompt?: string | null;
  cwd?: string;
  environment?: { kind: "local" } | { kind: "docker"; image: string };
};

/** Changes are atomic and only accepted when the session is idle. Omit fields to keep them. */
export type PatchAgent = {
  instructions?: string;
  provider_model?: number;
  reasoning?: string;
  tools?: ToolDeclaration[];
  /** Omitted = keep the current mode; true adds `codemode`, false removes it. */
  code_mode?: boolean;
  /** Replace the session's MCP configuration. {} removes every MCP server. */
  mcp_servers?: McpServers;
  /** Replace the summarizer prompt, or set null to restore the default. */
  compaction_prompt?: string | null;
};

export type Delivery = {
  id?: string;
  inject: Inject;
  /// Omitted for `compact`, which carries no message.
  content?: Content[];
  source?: string;
};

export type Checkpoint = {
  seq: number;
  at: string;
  /// `empty` (configured, no message yet) or `turn` (right after a run ended).
  kind: "empty" | "turn" | string;
};

export type RewindAck = {
  session_id: string;
  last_seq: number;
  removed: number;
};

export type DeliverAck = {
  delivery_id: string;
  duplicate: boolean;
  position: number;
};

export type ClientOptions = {
  baseUrl?: string;
  token: string;
  /** Abort a request after this many ms (default: no timeout). */
  timeoutMs?: number;
};

export class Escapement {
  readonly baseUrl: string;
  private readonly token: string;
  private readonly timeoutMs?: number;

  constructor(options: ClientOptions) {
    this.baseUrl = (options.baseUrl ?? "http://127.0.0.1:7411").replace(/\/$/, "");
    this.token = options.token;
    this.timeoutMs = options.timeoutMs;
  }

  // ------------------------------------------------------------------ health

  health() {
    return this.request<{
      ok: boolean;
      api_version: number;
      format_version: number;
      compile_version: number;
      time: string;
    }>("GET", "/health", { auth: false });
  }

  // ---------------------------------------------------------- provider models

  createProviderModel(input: { base_url: string; api_key: string; model: string }) {
    return this.request<ProviderModel>("POST", "/provider-models", { body: input });
  }

  getProviderModel(id: number) {
    return this.request<ProviderModel>("GET", `/provider-models/${id}`);
  }

  listProviderModels(query: { after?: number; limit?: number } = {}) {
    return this.request<{ items: ProviderModel[]; next_cursor: string | null }>(
      "GET",
      "/provider-models",
      { query },
    );
  }

  // ------------------------------------------------------------------- agents

  createAgent(input: CreateAgent) {
    return this.request<Agent>("POST", "/agents", { body: input });
  }

  getAgent(id: string) {
    return this.request<Agent>("GET", `/agents/${id}`);
  }

  listAgents(
    query: {
      cursor?: string;
      limit?: number;
      status?: string;
      include?: "preview";
    } = {},
  ) {
    return this.request<{ items: Agent[]; next_cursor: string | null }>("GET", "/agents", {
      query,
    });
  }

  patchAgent(id: string, patch: PatchAgent) {
    return this.request<Agent>("PATCH", `/agents/${id}`, { body: patch });
  }

  deleteAgent(id: string, options: { purgeSession?: boolean } = {}) {
    return this.request<void>("DELETE", `/agents/${id}`, {
      query: options.purgeSession ? { purge_session: true } : {},
      empty: true,
    });
  }

  /// Queue input. 202 means accepted, not done: watch the session for completion.
  deliver(agentId: string, delivery: Delivery) {
    return this.request<DeliverAck>("POST", `/agents/${agentId}/deliver`, { body: delivery });
  }

  /** Queue input for one active format 2 run. The run is its run.start sequence. */
  steer(agentId: string, delivery: { run: number; id?: string; content: Content[]; source?: string }) {
    return this.request<DeliverAck>("POST", `/agents/${agentId}/steer`, { body: delivery });
  }

  /// Drive an agent that already has queued input (idempotent).
  start(agentId: string) {
    return this.request<void>("POST", `/agents/${agentId}/start`, { empty: true });
  }

  cancel(agentId: string) {
    return this.request<void>("POST", `/agents/${agentId}/cancel`, { empty: true });
  }

  /**
   * Ask for one compaction at the next run boundary, whatever the context size says.
   *
   * Queue work like any other delivery: it is accepted (202) and happens later, at a boundary.
   * A session with a single turn has nothing to summarise, so the request is consumed and does
   * nothing. Watch `context.compaction.*` entries for the outcome.
   */
  compact(agentId: string, id?: string) {
    return this.deliver(agentId, { id, inject: "compact" });
  }

  // ----------------------------------------------------------------- sessions

  getSession(id: string) {
    return this.request<{
      id: string;
      agent_id: string;
      status: string;
      first_seq: number;
      last_seq: number;
      format_version: number;
    }>("GET", `/sessions/${id}`);
  }

  entries(
    sessionId: string,
    query: { from_seq?: number; until_seq?: number; limit?: number } = {},
  ) {
    return this.request<{ items: Entry[]; next_seq: number | null }>(
      "GET",
      `/sessions/${sessionId}/events`,
      { query },
    );
  }

  messages(sessionId: string) {
    return this.request<{
      messages: unknown[];
      tools: ToolDeclaration[];
      max_output_tokens: number;
    }>("GET", `/sessions/${sessionId}/messages`);
  }

  usage(sessionId: string) {
    return this.request<{
      input_tokens: number;
      output_tokens: number;
      cache_read_tokens: number;
      cache_write_tokens: number;
      cost: string;
    }>("GET", `/sessions/${sessionId}/usage`);
  }

  /** Positions this session may be rewound to, derived from the journal on demand. */
  checkpoints(sessionId: string) {
    return this.request<{ items: Checkpoint[] }>("GET", `/sessions/${sessionId}/checkpoints`);
  }

  /**
   * Cut the journal back to `toSeq`: everything after it is deleted, not hidden.
   *
   * The target must be a checkpoint (a run boundary that still has the configuration). Returns
   * the new head. Usage is not refunded, and a client holding a stream past the new head will
   * simply see no more events — re-read the journal instead.
   */
  rewind(sessionId: string, toSeq: number) {
    return this.request<RewindAck>("POST", `/sessions/${sessionId}/rewind`, {
      body: { to_seq: toSeq },
    });
  }

  /**
   * Tail a session as SSE, resuming from `fromSeq` (or the last event received).
   *
   * Yields journal entries in seq order. The stream is a convenience: a caller that needs to
   * be certain it saw everything should poll `entries()` and treat the stream as an accelerator.
   */
  stream(
    sessionId: string,
    options: { fromSeq?: number; signal?: AbortSignal } = {},
  ): AsyncGenerator<Entry, void, void> {
    const query = new URLSearchParams();
    if (options.fromSeq !== undefined) query.set("from_seq", String(options.fromSeq));
    return this.sse<Entry>(`/sessions/${sessionId}/stream?${query}`, options.signal);
  }

  /** Best-effort frames for format 2. Read the journal after a gap or reconnect. */
  live(sessionId: string, options: { signal?: AbortSignal } = {}): AsyncGenerator<LiveFrame, void, void> {
    return this.sse<LiveFrame>(`/sessions/${sessionId}/live`, options.signal);
  }

  private async *sse<T>(path: string, signal?: AbortSignal): AsyncGenerator<T, void, void> {
    const response = await fetch(this.baseUrl + path, {
      headers: this.headers(true),
      signal,
    });
    if (!response.ok || !response.body) {
      throw await toError(response);
    }

    const decoder = new TextDecoder();
    let buffer = "";
    let data = "";
    for await (const chunk of response.body) {
      buffer += decoder.decode(chunk as Uint8Array, { stream: true });
      let index = buffer.indexOf("\n");
      while (index >= 0) {
        const line = buffer.slice(0, index).replace(/\r$/, "");
        buffer = buffer.slice(index + 1);
        if (line === "") {
          if (data) {
            const entry = JSON.parse(data) as T;
            data = "";
            yield entry;
          }
        } else if (line.startsWith("data:")) {
          data += line.slice(5).trimStart();
        }
        index = buffer.indexOf("\n");
      }
    }
  }

  /**
   * Poll until `predicate` returns a value, using the journal as the only source of truth.
   *
   * Nothing is pushed at a business layer, so this is the supported way to wait for a run to
   * reach a state: read entries from a resume point, test, sleep.
   */
  async waitFor<T>(
    sessionId: string,
    fromSeq: number,
    predicate: (entry: Entry) => T | undefined,
    options: { intervalMs?: number; signal?: AbortSignal } = {},
  ): Promise<{ value: T; seq: number }> {
    let cursor = fromSeq;
    const interval = options.intervalMs ?? 250;
    for (;;) {
      const page = await this.entries(sessionId, { from_seq: cursor, limit: 200 });
      for (const entry of page.items) {
        cursor = entry.seq + 1;
        const value = predicate(entry);
        if (value !== undefined) return { value, seq: entry.seq };
      }
      if (options.signal?.aborted) throw new Error("aborted");
      if (page.items.length === 0) {
        await new Promise((resolve) => setTimeout(resolve, interval));
      }
    }
  }

  // ------------------------------------------------------------------ plumbing

  private headers(auth: boolean): Record<string, string> {
    const headers: Record<string, string> = { "content-type": "application/json" };
    if (auth) headers.authorization = `Bearer ${this.token}`;
    return headers;
  }

  private async request<T>(
    method: string,
    path: string,
    options: {
      body?: unknown;
      query?: Record<string, unknown>;
      auth?: boolean;
      empty?: boolean;
    } = {},
  ): Promise<T> {
    const query = options.query
      ? Object.entries(options.query)
          .filter(([, value]) => value !== undefined && value !== null)
          .map(([key, value]) => `${key}=${encodeURIComponent(String(value))}`)
          .join("&")
      : "";
    const url = `${this.baseUrl}${path}${query ? `?${query}` : ""}`;
    const controller = this.timeoutMs ? new AbortController() : undefined;
    const timer = controller
      ? setTimeout(() => controller.abort(), this.timeoutMs)
      : undefined;
    try {
      const response = await fetch(url, {
        method,
        headers: this.headers(options.auth !== false),
        body: options.body === undefined ? undefined : JSON.stringify(options.body),
        signal: controller?.signal,
      });
      if (!response.ok) throw await toError(response);
      if (options.empty || response.status === 204) return undefined as T;
      return (await response.json()) as T;
    } finally {
      if (timer) clearTimeout(timer);
    }
  }
}

async function toError(response: Response): Promise<EscapementError> {
  let body: ApiError = { code: "internal", message: response.statusText };
  try {
    const parsed = (await response.json()) as { error?: ApiError };
    if (parsed.error) body = parsed.error;
  } catch {
    // A non-JSON error body is still an error; keep the status text.
  }
  return new EscapementError(response.status, body);
}
