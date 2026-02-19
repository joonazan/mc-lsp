# LSP MCP Server Design

## Overview

This MCP server gives AI agents intelligent code navigation through the Language Server Protocol. It uses a hybrid of MCP Resources and Tools to let agents browse, search, and examine code symbols without reading entire files.

## Resources vs Tools

**Resources** provide a filesystem-like interface to browse the symbol hierarchy:

- `lsp://std::collections` → can be used to lists symbols in that module
- `lsp://std::collections::HashMap` → returns the struct definition and docs

**Tools**

- `find_symbol` — search by name. Returns matches with: full module path, symbol kind, location.
- `find_references` — find all references to a symbol. Accepts a location or a URI. Returns a list with: full module path of the containing module, location.
- `examine` — get detailed info (hover) of a location. Returns type signature, documentation, symbol kind and full module path.

## Architecture

### Initialization

- Spawn the language server process
- Send `initialize` request with workspace root to the LSP
- Send `initialized` notification to the agent
- Register MCP tools and resources

The language server takes a long time to get ready. We should start loading it right away and report back even if it isn't ready yet to make sure that we aren't killed via timeout.

## Implementation Notes

### Resources

Resources are resolved by parsing the URI and querying the LSP:

- **Module URI** (`lsp://std::collections`): Use `workspace/symbol` with a query matching the module path prefix, then filter results to symbols whose module path starts with the given path. Alternatively, map the module to its file path and use `textDocument/documentSymbol` on that file.

- **Symbol URI** (`lsp://std::collections::HashMap`): Use `workspace/symbol` with the symbol name, then match by full module path. Call `textDocument/hover` at the resulting location to get type info and docs. Read the file to extract the definition code.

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
