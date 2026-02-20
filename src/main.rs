use anyhow::{Context, Result};
use lsp_types::{Hover, Location, SymbolKind, WorkspaceSymbolParams};
use rmcp::{
    ServerHandler,
    handler::server::{router::tool::ToolRouter, wrapper::Parameters},
    model::{ServerCapabilities, ServerInfo},
    schemars, tool, tool_handler, tool_router,
};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, process::Stdio, sync::Arc};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, Command},
    sync::{RwLock, mpsc, oneshot},
};

// ============================================================================
// LSP Client
// ============================================================================

/// LSP message ID type
type MessageId = i64;

/// Pending LSP request
struct PendingRequest {
    response_tx: oneshot::Sender<serde_json::Value>,
}

/// LSP client that communicates with rust-analyzer
pub struct LspClient {
    /// Process handle for the language server
    _process: Child,
    /// Channel to send requests to the writer task
    request_tx: mpsc::Sender<(MessageId, String, serde_json::Value)>,
    /// Map of pending requests waiting for responses
    pending: Arc<RwLock<HashMap<MessageId, PendingRequest>>>,
    /// Next request ID
    next_id: Arc<RwLock<MessageId>>,
    /// Whether the server is ready
    ready: Arc<RwLock<bool>>,
    /// Error from LSP server (if any)
    error: Arc<RwLock<Option<String>>>,
}

/// Type alias for stdin writer
type StdinWriter = tokio::process::ChildStdin;

impl LspClient {
    /// Create a new LSP client connected to rust-analyzer
    pub async fn new(workspace_root: &str) -> Result<Self> {
        let mut process = Command::new("rust-analyzer")
            .current_dir(workspace_root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context(
                "Failed to spawn rust-analyzer. Make sure rust-analyzer is installed and in PATH",
            )?;

        let stdin = process.stdin.take().context("Failed to get stdin")?;
        let stdout = process.stdout.take().context("Failed to get stdout")?;

        let (request_tx, request_rx) = mpsc::channel::<(MessageId, String, serde_json::Value)>(100);
        let pending = Arc::new(RwLock::new(HashMap::new()));
        let next_id = Arc::new(RwLock::new(1));
        let ready = Arc::new(RwLock::new(false));

        let error = Arc::new(RwLock::new(None));

        // Spawn writer task
        tokio::spawn(Self::writer_task(stdin, request_rx));

        // Spawn reader task
        tokio::spawn(Self::reader_task(stdout, pending.clone(), error.clone()));

        let client = Self {
            _process: process,
            request_tx,
            pending,
            next_id,
            ready,
            error,
        };

        // Initialize the language server
        client.initialize(workspace_root).await?;

        Ok(client)
    }

    /// Send initialize request to the language server
    async fn initialize(&self, workspace_root: &str) -> Result<()> {
        let root_uri = url::Url::from_file_path(workspace_root)
            .map_err(|_| anyhow::anyhow!("Invalid workspace root path"))?;

        let init_params = serde_json::json!({
            "processId": null,
            "rootUri": root_uri.as_str(),
            "rootPath": workspace_root,
            "capabilities": {
                "textDocument": {
                    "hover": {
                        "contentFormat": ["markdown", "plaintext"]
                    },
                    "definition": {
                        "linkSupport": true
                    },
                    "references": {}
                },
                "workspace": {
                    "symbol": {
                        "symbolKind": {
                            "valueSet": list_all_symbol_kinds()
                        }
                    }
                }
            },
            "trace": "verbose"
        });

        let _response = self
            .request("initialize", init_params)
            .await
            .context("Initialize request failed")?;

        // Send initialized notification
        self.notify("initialized", serde_json::json!({}))
            .await
            .context("Initialized notification failed")?;

        Ok(())
    }

    /// Send a request to the language server
    pub async fn request(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value> {
        let id = {
            let mut next_id = self.next_id.write().await;
            let id = *next_id;
            *next_id += 1;
            id
        };

        let (response_tx, response_rx) = oneshot::channel();

        {
            let mut pending = self.pending.write().await;
            pending.insert(id, PendingRequest { response_tx });
        }

        self.request_tx
            .send((id, method.to_string(), params))
            .await
            .context("Failed to send request")?;

        response_rx.await.context("Failed to receive response")
    }

    /// Send a notification to the language server
    pub async fn notify(&self, method: &str, params: serde_json::Value) -> Result<()> {
        let id = {
            let mut next_id = self.next_id.write().await;
            let id = *next_id;
            *next_id += 1;
            id
        };

        // Use negative ID to indicate notification (no response expected)
        self.request_tx
            .send((-id, method.to_string(), params))
            .await
            .context("Failed to send notification")?;

        Ok(())
    }

    /// Check if the language server is ready
    pub async fn is_ready(&self) -> bool {
        *self.ready.read().await
    }

    /// Writer task that sends messages to the language server
    async fn writer_task(
        mut stdin: StdinWriter,
        mut request_rx: mpsc::Receiver<(MessageId, String, serde_json::Value)>,
    ) {
        while let Some((id, method, params)) = request_rx.recv().await {
            let message = if id < 0 {
                // Notification
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "method": method,
                    "params": params
                })
            } else {
                // Request
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": method,
                    "params": params
                })
            };

            let content = serde_json::to_string(&message).unwrap();
            let header = format!("Content-Length: {}\r\n\r\n", content.len());

            stdin
                .write_all(header.as_bytes())
                .await
                .expect("Failed to write header to LSP server");
            stdin
                .write_all(content.as_bytes())
                .await
                .expect("Failed to write content to LSP server");
            stdin
                .flush()
                .await
                .expect("Failed to flush LSP server stdin");
        }
    }

    /// Reader task that receives messages from the language server
    async fn reader_task(
        stdout: tokio::process::ChildStdout,
        pending: Arc<RwLock<HashMap<MessageId, PendingRequest>>>,
        error: Arc<RwLock<Option<String>>>,
    ) {
        let mut reader = BufReader::new(stdout);
        let mut content_length: Option<usize> = None;

        loop {
            let mut line = String::new();
            match reader.read_line(&mut line).await {
                Ok(0) => {
                    // LSP server closed connection - this is normal shutdown
                    break;
                }
                Ok(_) => {
                    if line.starts_with("Content-Length:") {
                        content_length = line[15..].trim().parse().ok();
                    } else if line == "\r\n" || line.is_empty() {
                        // End of headers
                        if let Some(len) = content_length.take() {
                            let mut buffer = vec![0u8; len];
                            if let Err(e) = reader.read_exact(&mut buffer).await {
                                let mut err = error.write().await;
                                *err = Some(format!("Failed to read LSP message content: {}", e));
                                break;
                            }

                            let content = String::from_utf8_lossy(&buffer);
                            if let Err(e) = Self::handle_message(&content, pending.clone()).await {
                                eprintln!("Error handling LSP message: {}", e);
                            }
                        }
                    }
                }
                Err(e) => {
                    let mut err = error.write().await;
                    *err = Some(format!("Failed to read from LSP server: {}", e));
                    break;
                }
            }
        }
    }

    async fn handle_message(
        content: &str,
        pending: Arc<RwLock<HashMap<MessageId, PendingRequest>>>,
    ) -> Result<()> {
        let message: serde_json::Value =
            serde_json::from_str(content).context("Failed to parse LSP message")?;

        // Check if this is a response
        if let Some(id) = message.get("id").and_then(|id| id.as_i64()) {
            let result = message.get("result").cloned();
            let error = message.get("error").cloned();

            let response = if let Some(err) = error {
                Err(anyhow::anyhow!("LSP error: {:?}", err))
            } else {
                Ok(result.unwrap_or(serde_json::Value::Null))
            };

            let mut pending_guard = pending.write().await;
            if let Some(request) = pending_guard.remove(&id) {
                let response_value = match response {
                    Ok(v) => v,
                    Err(_) => serde_json::json!({"error": "LSP error"}),
                };
                let _ = request.response_tx.send(response_value);
            }
        }
        // Check if this is a notification
        else if let Some(method) = message.get("method").and_then(|m| m.as_str()) {
            // Handle specific notifications
            if method == "window/logMessage" {
                if let Some(_params) = message.get("params") {}
            }
        }

        Ok(())
    }
}

// ============================================================================
// Tool Input/Output Types
// ============================================================================

#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct FindSymbolInput {
    #[schemars(description = "The symbol name to search for")]
    pub query: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SymbolMatch {
    /// Full module path (e.g., "std::collections::HashMap")
    pub module_path: String,
    /// Symbol kind (e.g., "struct", "function", "enum")
    pub kind: String,
    /// Location in the source code
    pub location: LocationInfo,
}

#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct LocationInfo {
    #[schemars(description = "File URI")]
    pub uri: String,
    #[schemars(description = "Line number (0-based)")]
    pub line: u32,
    #[schemars(description = "Column number (0-based)")]
    pub column: u32,
}

#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct FindReferencesInput {
    #[schemars(description = "File URI")]
    pub uri: String,
    #[schemars(description = "Line number (0-based, optional)")]
    pub line: Option<u32>,
    #[schemars(description = "Column number (0-based, optional)")]
    pub column: Option<u32>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ReferenceMatch {
    /// Module path containing the reference
    pub module_path: String,
    /// Location of the reference
    pub location: LocationInfo,
}

#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ExamineInput {
    #[schemars(description = "File URI")]
    pub uri: String,
    #[schemars(description = "Line number (0-based)")]
    pub line: u32,
    #[schemars(description = "Column number (0-based)")]
    pub column: u32,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ExamineResult {
    /// Type signature
    pub signature: String,
    /// Documentation
    pub documentation: Option<String>,
    /// Symbol kind
    pub kind: String,
    /// Full module path
    pub module_path: String,
}

#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ReadSymbolInput {
    #[schemars(
        description = "Full module path (e.g., 'std::collections::HashMap' or 'rust_mcp::LspClient')"
    )]
    pub module_path: String,
}

// ============================================================================
// MCP Server Implementation
// ============================================================================

#[derive(Clone)]
pub struct LspMcpServer {
    lsp_client: Arc<RwLock<Option<Arc<LspClient>>>>,
    workspace_root: String,
    tool_router: ToolRouter<Self>,
    init_error: Arc<RwLock<Option<String>>>,
}

#[tool_handler]
impl ServerHandler for LspMcpServer {
    fn get_info(&self) -> ServerInfo {
        ServerInfo {
            instructions: Some(
                "LSP MCP Server - Intelligent code navigation through Language Server Protocol"
                    .into(),
            ),
            capabilities: ServerCapabilities::builder().enable_tools().build(),
            ..Default::default()
        }
    }
}

impl LspMcpServer {
    pub fn new(workspace_root: String) -> Self {
        Self {
            lsp_client: Arc::new(RwLock::new(None)),
            workspace_root,
            tool_router: Self::tool_router(),
            init_error: Arc::new(RwLock::new(None)),
        }
    }

    pub async fn initialize_lsp(&self) -> Result<()> {
        match LspClient::new(&self.workspace_root).await {
            Ok(client) => {
                let mut lsp = self.lsp_client.write().await;
                *lsp = Some(Arc::new(client));
                Ok(())
            }
            Err(e) => {
                let mut error = self.init_error.write().await;
                *error = Some(e.to_string());
                Err(e)
            }
        }
    }

    async fn get_client(&self) -> Result<Arc<LspClient>> {
        let lsp = self.lsp_client.read().await;
        if let Some(client) = lsp.clone() {
            {
                // Check for LSP server errors
                let error = client.error.read().await;
                if let Some(err) = error.as_ref() {
                    return Err(anyhow::anyhow!("LSP server error: {}", err));
                }
            }
            Ok(client)
        } else {
            let error = self.init_error.read().await;
            if let Some(err) = error.as_ref() {
                Err(anyhow::anyhow!("LSP initialization failed: {}", err))
            } else {
                Err(anyhow::anyhow!("LSP client not initialized yet"))
            }
        }
    }
}

#[tool_router]
impl LspMcpServer {
    #[tool(
        description = "Search for symbols by name. Returns matches with full module path, symbol kind, and location."
    )]
    async fn find_symbol(&self, Parameters(input): Parameters<FindSymbolInput>) -> String {
        let client = match self.get_client().await {
            Ok(c) => c,
            Err(e) => return format!("Error: {}", e),
        };

        let params = WorkspaceSymbolParams {
            query: input.query,
            ..Default::default()
        };

        let result = match client
            .request("workspace/symbol", serde_json::to_value(params).unwrap())
            .await
        {
            Ok(r) => r,
            Err(e) => return format!("Failed to call workspace/symbol: {}", e),
        };

        let symbols: Vec<lsp_types::SymbolInformation> =
            serde_json::from_value(result).unwrap_or_default();

        let mut matches = Vec::new();
        for symbol in symbols {
            let kind = symbol_kind_to_string(symbol.kind);

            // Use containerName as the module path (more efficient than hover requests)
            let module_path = symbol
                .container_name
                .clone()
                .unwrap_or_else(|| symbol.name.clone());

            matches.push(SymbolMatch {
                module_path,
                kind,
                location: LocationInfo {
                    uri: symbol.location.uri.to_string(),
                    line: symbol.location.range.start.line,
                    column: symbol.location.range.start.character,
                },
            });
        }

        // Format output in a more readable way
        let mut output = String::new();
        for (i, m) in matches.iter().enumerate() {
            if i > 0 {
                output.push_str("\n\n");
            }
            output.push_str(&format!(
                "{} [{}]\n  at {} line {}:{}",
                m.module_path, m.kind, m.location.uri, m.location.line, m.location.column
            ));
        }

        if output.is_empty() {
            "No symbols found".to_string()
        } else {
            output
        }
    }

    #[tool(
        description = "Find all references to a symbol. If line and column are provided, find references at that location. If only uri is provided, find references for the first symbol in the file."
    )]
    async fn find_references(&self, Parameters(input): Parameters<FindReferencesInput>) -> String {
        let client = match self.get_client().await {
            Ok(c) => c,
            Err(e) => return format!("Error: {}", e),
        };

        let location = if let (Some(line), Some(column)) = (input.line, input.column) {
            LocationInfo {
                uri: input.uri,
                line,
                column,
            }
        } else {
            // Resolve URI to location
            let result = match client
                .request(
                    "textDocument/documentSymbol",
                    serde_json::json!({
                        "textDocument": { "uri": input.uri }
                    }),
                )
                .await
            {
                Ok(r) => r,
                Err(e) => return format!("Failed to resolve URI: {}", e),
            };

            // Get first symbol from the document
            let symbols: Vec<lsp_types::DocumentSymbol> =
                serde_json::from_value(result).unwrap_or_default();

            if let Some(first) = symbols.first() {
                LocationInfo {
                    uri: input.uri,
                    line: first.selection_range.start.line,
                    column: first.selection_range.start.character,
                }
            } else {
                return "No symbols found in document".to_string();
            }
        };

        let result = match client
            .request(
                "textDocument/references",
                serde_json::json!({
                    "textDocument": { "uri": location.uri },
                    "position": { "line": location.line, "character": location.column },
                    "context": { "includeDeclaration": true }
                }),
            )
            .await
        {
            Ok(r) => r,
            Err(e) => return format!("Failed to find references: {}", e),
        };

        let references: Vec<Location> = serde_json::from_value(result).unwrap_or_default();

        let mut matches = Vec::new();
        for ref_loc in references {
            // Get module path for each reference
            let module_path = if let Ok(hover_result) = client
                .request(
                    "textDocument/hover",
                    serde_json::json!({
                        "textDocument": { "uri": ref_loc.uri.as_str() },
                        "position": ref_loc.range.start
                    }),
                )
                .await
            {
                parse_module_path_from_hover(&hover_result).unwrap_or_default()
            } else {
                String::new()
            };

            matches.push(ReferenceMatch {
                module_path,
                location: LocationInfo {
                    uri: ref_loc.uri.to_string(),
                    line: ref_loc.range.start.line,
                    column: ref_loc.range.start.character,
                },
            });
        }

        // Format output in a more readable way
        let mut output = String::new();
        for (i, m) in matches.iter().enumerate() {
            if i > 0 {
                output.push_str("\n\n");
            }
            if m.module_path.is_empty() {
                output.push_str(&format!(
                    "Reference at {}:{}:{}",
                    m.location.uri, m.location.line, m.location.column
                ));
            } else {
                output.push_str(&format!(
                    "{}\n  at {}:{}:{}",
                    m.module_path, m.location.uri, m.location.line, m.location.column
                ));
            }
        }

        if output.is_empty() {
            "No references found".to_string()
        } else {
            output
        }
    }

    #[tool(
        description = "Get detailed information (hover) about a symbol at a location. Returns type signature, documentation, symbol kind, and full module path."
    )]
    async fn examine(&self, Parameters(input): Parameters<ExamineInput>) -> String {
        let client = match self.get_client().await {
            Ok(c) => c,
            Err(e) => return format!("Error: {}", e),
        };

        let result = match client
            .request(
                "textDocument/hover",
                serde_json::json!({
                    "textDocument": { "uri": input.uri },
                    "position": { "line": input.line, "character": input.column }
                }),
            )
            .await
        {
            Ok(r) => r,
            Err(e) => return format!("Failed to examine location: {}", e),
        };

        let hover: Option<Hover> = match serde_json::from_value(result) {
            Ok(h) => h,
            Err(e) => return format!("Failed to parse hover result: {}", e),
        };

        if let Some(hover) = hover {
            match &hover.contents {
                lsp_types::HoverContents::Scalar(markup) => markup_content_to_string(markup),
                lsp_types::HoverContents::Array(markups) => markups
                    .iter()
                    .map(markup_content_to_string)
                    .collect::<Vec<_>>()
                    .join("\n"),
                lsp_types::HoverContents::Markup(markup) => markup.value.clone(),
            }
        } else {
            "No hover information available".to_string()
        }
    }

    #[tool(
        name = "read_symbol",
        description = "Read a symbol's definition by its module path (e.g., 'std::collections::HashMap' or 'rust_mcp::LspClient')"
    )]
    async fn read_symbol(&self, Parameters(input): Parameters<ReadSymbolInput>) -> String {
        let client = match self.get_client().await {
            Ok(c) => c,
            Err(e) => return format!("Error: {}", e),
        };

        // Extract the symbol name (last component of the module path)
        let symbol_name = input
            .module_path
            .split("::")
            .last()
            .unwrap_or(&input.module_path);

        // Search for the symbol
        let result = match client
            .request(
                "workspace/symbol",
                serde_json::json!({ "query": symbol_name }),
            )
            .await
        {
            Ok(r) => r,
            Err(e) => return format!("Failed to search for symbol: {}", e),
        };

        let symbols: Vec<lsp_types::SymbolInformation> =
            serde_json::from_value(result).unwrap_or_default();

        // Find the symbol with matching module path using containerName
        for symbol in symbols {
            // Construct full module path from containerName and symbol name
            let full_module_path = if let Some(container) = &symbol.container_name {
                format!("{}::{}", container, symbol.name)
            } else {
                symbol.name.clone()
            };

            // Check for exact match or partial match (last component)
            let matches = full_module_path == input.module_path
                || input.module_path.ends_with(&format!("::{}", symbol.name))
                || symbol_name == &symbol.name;

            if matches {
                // Found the symbol - get document symbols to find full range
                let doc_symbols_result = client
                    .request(
                        "textDocument/documentSymbol",
                        serde_json::json!({
                            "textDocument": { "uri": symbol.location.uri.as_str() }
                        }),
                    )
                    .await;

                let doc_symbols_result = match doc_symbols_result {
                    Ok(r) => r,
                    Err(e) => return format!("Error: Failed to get document symbols: {}", e),
                };

                // Parse the document symbols response
                let doc_symbols: Vec<lsp_types::DocumentSymbol> =
                    match serde_json::from_value(doc_symbols_result.clone()) {
                        Ok(s) => s,
                        Err(_) => {
                            // Try parsing as SymbolInformation array (some LSPs return this)
                            let info_symbols: Vec<lsp_types::SymbolInformation> =
                                match serde_json::from_value(doc_symbols_result) {
                                    Ok(s) => s,
                                    Err(_) => {
                                        return format!("Error: Failed to parse document symbols");
                                    }
                                };
                            // Convert to DocumentSymbol (with just the range)
                            info_symbols
                                .into_iter()
                                .map(|s| lsp_types::DocumentSymbol {
                                    name: s.name,
                                    detail: None,
                                    kind: s.kind,
                                    tags: None,
                                    deprecated: None,
                                    range: s.location.range,
                                    selection_range: s.location.range,
                                    children: None,
                                })
                                .collect()
                        }
                    };

                // Find the matching document symbol by name and position
                let target_name = symbol_name;
                if let Some(doc_symbol) =
                    find_symbol_by_name(&doc_symbols, target_name, &symbol.location.range.start)
                {
                    // Read the file content
                    let uri = symbol.location.uri.as_str();
                    let file_path = uri.trim_start_matches("file://");
                    let content = match std::fs::read_to_string(file_path) {
                        Ok(c) => c,
                        Err(e) => return format!("Error: Failed to read file: {}", e),
                    };

                    // Extract the definition from the range
                    let lines: Vec<&str> = content.lines().collect();
                    let start_line = doc_symbol.range.start.line as usize;
                    let end_line = doc_symbol.range.end.line as usize;

                    let definition: Vec<&str> = if end_line < lines.len() {
                        lines[start_line..=end_line].to_vec()
                    } else {
                        lines[start_line..].to_vec()
                    };

                    return definition.join("\n");
                } else {
                    return format!("Error: Could not find symbol '{}' in document", target_name);
                }
            }
        }

        format!("Error: Symbol not found: {}", input.module_path)
    }
}

// ============================================================================
// Helper Functions
// ============================================================================

/// Recursively find a document symbol by name that contains the given position
fn find_symbol_by_name(
    symbols: &[lsp_types::DocumentSymbol],
    target_name: &str,
    position: &lsp_types::Position,
) -> Option<lsp_types::DocumentSymbol> {
    for symbol in symbols {
        // Check if this symbol matches the name and contains the position
        if symbol.name == target_name && position_in_range(&symbol.selection_range, position) {
            return Some(symbol.clone());
        }
        // Check children recursively (for methods inside impl blocks)
        if let Some(children) = &symbol.children {
            if let Some(found) = find_symbol_by_name(children, target_name, position) {
                return Some(found);
            }
        }
    }
    None
}

/// Check if a position is within a range
fn position_in_range(range: &lsp_types::Range, position: &lsp_types::Position) -> bool {
    position.line >= range.start.line
        && position.line <= range.end.line
        && (position.line != range.start.line || position.character >= range.start.character)
        && (position.line != range.end.line || position.character <= range.end.character)
}

fn symbol_kind_to_string(kind: SymbolKind) -> String {
    match kind {
        SymbolKind::FILE => "file",
        SymbolKind::MODULE => "module",
        SymbolKind::NAMESPACE => "namespace",
        SymbolKind::PACKAGE => "package",
        SymbolKind::CLASS => "class",
        SymbolKind::METHOD => "method",
        SymbolKind::PROPERTY => "property",
        SymbolKind::FIELD => "field",
        SymbolKind::CONSTRUCTOR => "constructor",
        SymbolKind::ENUM => "enum",
        SymbolKind::INTERFACE => "interface",
        SymbolKind::FUNCTION => "function",
        SymbolKind::VARIABLE => "variable",
        SymbolKind::CONSTANT => "constant",
        SymbolKind::STRING => "string",
        SymbolKind::NUMBER => "number",
        SymbolKind::BOOLEAN => "boolean",
        SymbolKind::ARRAY => "array",
        SymbolKind::OBJECT => "object",
        SymbolKind::KEY => "key",
        SymbolKind::NULL => "null",
        SymbolKind::ENUM_MEMBER => "enum_member",
        SymbolKind::STRUCT => "struct",
        SymbolKind::EVENT => "event",
        SymbolKind::OPERATOR => "operator",
        SymbolKind::TYPE_PARAMETER => "type_parameter",
        _ => "unknown",
    }
    .to_string()
}

fn list_all_symbol_kinds() -> Vec<SymbolKind> {
    vec![
        SymbolKind::FILE,
        SymbolKind::MODULE,
        SymbolKind::NAMESPACE,
        SymbolKind::PACKAGE,
        SymbolKind::CLASS,
        SymbolKind::METHOD,
        SymbolKind::PROPERTY,
        SymbolKind::FIELD,
        SymbolKind::CONSTRUCTOR,
        SymbolKind::ENUM,
        SymbolKind::INTERFACE,
        SymbolKind::FUNCTION,
        SymbolKind::VARIABLE,
        SymbolKind::CONSTANT,
        SymbolKind::STRING,
        SymbolKind::NUMBER,
        SymbolKind::BOOLEAN,
        SymbolKind::ARRAY,
        SymbolKind::OBJECT,
        SymbolKind::KEY,
        SymbolKind::NULL,
        SymbolKind::ENUM_MEMBER,
        SymbolKind::STRUCT,
        SymbolKind::EVENT,
        SymbolKind::OPERATOR,
        SymbolKind::TYPE_PARAMETER,
    ]
    .into_iter()
    .collect()
}

fn markup_content_to_string(markup: &lsp_types::MarkedString) -> String {
    match markup {
        lsp_types::MarkedString::String(s) => s.clone(),
        lsp_types::MarkedString::LanguageString(ls) => {
            format!("```{}\n{}\n```", ls.language, ls.value)
        }
    }
}

fn parse_module_path_from_hover(value: &serde_json::Value) -> Option<String> {
    // rust-analyzer includes the module path in hover responses
    // The module path appears in the first code block
    if let Some(contents) = value.get("contents") {
        if let Some(markup) = contents.get("value") {
            let content = markup.as_str()?;

            // Extract content from the first code block
            let mut in_code_block = false;
            let mut code_block_count = 0;

            for line in content.lines() {
                let trimmed = line.trim();

                if trimmed.starts_with("```") {
                    in_code_block = !in_code_block;
                    if in_code_block {
                        code_block_count += 1;
                    }
                    continue;
                }

                // Get content from the first code block
                if in_code_block && code_block_count == 1 && !trimmed.is_empty() {
                    // This is the module path
                    return Some(trimmed.to_string());
                }
            }
        }
    }
    None
}

// ============================================================================
// Main Entry Point
// ============================================================================

#[tokio::main]
async fn main() -> Result<()> {
    // Get workspace root from environment or use current directory
    let workspace_root = std::env::var("WORKSPACE_ROOT").unwrap_or_else(|_| {
        std::env::current_dir()
            .unwrap()
            .to_string_lossy()
            .to_string()
    });

    // Create the server
    let server = LspMcpServer::new(workspace_root);

    // Start LSP initialization in the background
    let server_clone = server.clone();
    tokio::spawn(async move {
        let _ = server_clone.initialize_lsp().await;
    });

    // Create MCP server and run over stdio
    let io = (tokio::io::stdin(), tokio::io::stdout());
    let running_service = rmcp::serve_server(server, io).await?;

    // Wait for the service to complete
    running_service.waiting().await?;

    Ok(())
}
