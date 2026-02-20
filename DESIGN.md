# LSP MCP Server Design

## Overview

This MCP server gives AI agents intelligent code navigation through the Language Server Protocol. It uses MCP Tools to let agents browse, search, and examine code symbols without reading entire files.

## Tools

- `find_symbol` — search by name. Returns matches with: full module path, symbol kind, location.
- `find_references` — find all references to a symbol. Accepts a location or a URI. Returns a list with: full module path of the containing module, location.
- `examine` — get detailed info (hover) of a location. Returns type signature, documentation, symbol kind and full module path.
- `read_symbol` — read a symbol's definition by its module path. Accepts a module path (e.g., "std::collections::HashMap"). Returns the symbol definition and documentation.

## Architecture

### Initialization

- Spawn the language server process
- Send `initialize` request with workspace root to the LSP
- Send `initialized` notification to the agent
- Register MCP tools and resources

The language server takes a long time to get ready. We should start loading it right away and report back even if it isn't ready yet to make sure that we aren't killed via timeout.

## Implementation Notes

### `read_symbol`

Call `workspace/symbol` with the symbol name (last component of the module path). For each result, call `hover` at the location to get the full module path. Find the symbol whose module path matches exactly. Call `textDocument/hover` at that location to get type info and docs. Return the hover result as plain text.

### `find_symbol`

Call `workspace/symbol` with the query string. For each result, call `hover` at the location to get the full module path (rust-analyzer includes this in hover responses). Return the list with module paths, kinds, and locations.

### `find_references`

If given a URI, resolve it to a location first. Call `textDocument/references` at the location. For each reference, call `hover` to get the containing module path. Return the list with module paths and locations.

### `examine`

Call `textDocument/hover` at the given location. Parse the hover result to extract:
- Type signature (from the marked strings)
- Documentation (from markdown content)
- Symbol kind (inferred from the signature or via `textDocument/documentSymbol`)
- Full module path (included in rust-analyzer hover responses)
