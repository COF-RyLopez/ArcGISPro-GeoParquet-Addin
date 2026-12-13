# GitHub Copilot instructions

Read and follow [`AGENTS.md`](../AGENTS.md) at the repository root. It is the
canonical agent guidance for this repository: build and test splits, the
draft-PR and Windows test workflow, ArcGIS Pro SDK guidance, and project
invariants.

Before writing ArcGIS Pro SDK C#, XAML or DAML, read
[`docs/ai/arcgis-pro-sdk-best-practices.md`](../docs/ai/arcgis-pro-sdk-best-practices.md).
Validate `Config.daml` against `ArcGIS.Desktop.Framework.xsd` from the installed
Pro SDK, and run `dotnet test DuckDBGeoparquet.Tests --filter "FullyQualifiedName~AddinContract"`
after any ribbon, DAML or XAML change.

For API lookups, use the Esri developer documentation MCP server configured in
`.mcp.json` (`https://developers-mcp.arcgis.com/mcp`, focus area `pro-sdk`).
