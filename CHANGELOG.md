# Changelog

All notable changes to this project will be documented in this file.

The format is based on Keep a Changelog and this project follows Semantic Versioning.

## [Unreleased]

### Planned
- **Self-bundling DuckDB extensions**: an MSBuild target that fetches the matching `spatial`/`httpfs` extensions when missing, so local builds bundle them like CI does, with the engine version declared once.
- **SQL console**: a "Query Data (SQL)" dockpane for power users — DuckDB SQL against the live snapshot GeoParquet files through the add-in's existing native engine (DuckDB.NET), results grid with CSV/Parquet export, read-only against snapshots.
- **Cartographer Series map styles**: a new category in the Choose Map Purpose gallery carrying styles from John Nelson's ArcGIS Blog tutorials, applied to Overture data for the downloaded area of interest — starting with **Firefly**, each with a "Read the tutorial" link to the source post so users can learn the technique they just applied. Ships through the existing cartographic-profile architecture with symbols we author ourselves and build in code, never a third-party `.stylx`; licensing and name-use diligence (as done for the OSMF logo) before release.

### Added
- **Selected-feature download area.** A sixth option in Select Area, **Selected Feature(s)**: select one or more polygon features on the map with Pro's normal selection tools — a county, a city limit, a parcel — and click **Use Selected Features** to make their combined boundary the download area. Multiple selections are unioned, projected to WGS84, and very detailed boundaries (a state outline can carry 100k+ vertices) are lightly generalized to a ~4,000-vertex cap before querying — the bbox row-group pushdown uses the envelope for coarse filtering, so generalization barely changes results. Downloads filter with `ST_Intersects` against the exact boundary, and the clip checkbox (now captioned "Clip features to the area", shared with the drawn polygon) cuts geometries at the boundary with `ST_Intersection`. Pairs naturally with the Overture Administrative Divisions and OSM Boundaries datasets already in the tree: download boundaries once, select one, then pull any other dataset clipped to it. A named-boundary search (type "Fresno County" without a layer) is deliberately deferred.
- **Settings property sheet.** Add-in settings (HTTP proxy with username/password, DuckDB `memory_limit` / `max_memory`) moved out of the wizard's Save options expander into a modal **GeoParquet Settings** sheet, opened by a new **Settings** button (gear glyph, light + dark) on the GeoParquet tab. Values now save once, on **OK** — not on every keystroke — then refresh the HTTP client and the live DuckDB session; an engine that hasn't started yet picks the saved values up at initialization. The detected-proxy readout moved with it. Proxy passwords are still never written to logs. The GeoParquet tab now has one ribbon group per provider: **GeoParquet** (Download Data, with a new neutral download glyph — the Overture logo now appears only on Overture entries), **Overture Maps** (its download entry plus Overture Geocoder, GERSify, Create MFC), **OpenStreetMap** and **Source Cooperative** (one button each, opening the GeoParquet Data Loader focused on that provider's selectable datasets — mirroring the Overture Maps button, so each provider is picked on the panel rather than the ribbon), and **Custom Sources** (Custom Sources + Add Data Source). A provider button now also **scopes the panel's theme tree to that provider** — the other providers' groups are hidden, a "Showing … only" banner with a **Show all providers** link restores the full tree, and the main Download Data button always opens unfiltered. Select All is hidden while a filter is active so it can't select unseen themes. The **Choose Map Purpose** section (cartographic profiles tuned to the Overture schema) now shows only when Overture data is in play, following the same rule as the release header. Snapshot folders and the Contents-pane group layer are now named by provider instead of always "Overture": folders read `OSM_20261122043436_ab12cd34` / `Overture_2026-11-18.0_…` (release kept only when Overture data is included; a dated release is no longer required for downloads without Overture data), and group layers read "OSM — 2026-11-22 04:34" / "Overture 2026-11-18.0 — …" ("Mixed" when one download spans providers). Existing pre-rename snapshot folders still display as Overture. Dockpane first-show grouping is unchanged (the wizard anchors, the Overture tools group with it); machines that already moved panes keep their saved layout — Pro's Reset Panes restores the defaults.
- **Ribbon rebrand and per-provider entry points.** The ribbon tab and main group are now captioned **GeoParquet** (the add-in covers Overture Maps, OpenStreetMap, Source Cooperative, and custom sources, not just Overture); the wizard dockpane is the **GeoParquet Data Loader** and its show button is **Download Data**. All DAML ids are unchanged, so existing user configs keep working, and the Overture-specific tools (Overture Geocoder, GERSify, Create MFC) keep their names. The Data Sources group gains one ribbon button per provider — Overture Maps, OpenStreetMap, Source Cooperative, Custom Sources — each opening the wizard focused on that provider, expanding its group in the theme tree without changing any selection. The Overture release header at the top of the wizard now shows only when it applies: it hides while a non-Overture provider has focus or when only preset/custom sources are selected, and returns when an Overture theme is selected or the Overture entry is used. Each provider entry has its own icon in light and dark variants, following ArcGIS Pro's icon style: the Custom Sources entry uses Esri's stock FolderWithGISData artwork (from the Apache-2.0 arcgis-pro-sdk-community-samples), and the others are original glyphs drawn in the same muted Pro palette. The OpenStreetMap logo is intentionally not used — the OSMF trademark policy does not expressly permit embedding it as an icon in distributed software.
- **Built-in preset data sources** in the download wizard's theme tree, matching the QGIS GeoParquet downloader's catalog: an **OpenStreetMap (LayerCake)** group (9 US community extracts from data.openstreetmap.us: addresses, boundaries, buildings, highways, parks, POIs, settlements, waterways, wetlands) and a **Source Cooperative** group (7 curated datasets: VIDA Google/Microsoft/OSM Buildings, Microsoft ML Road Detections, GlobalBuildingAtlas, OpenBuildingMap, Foursquare Open Source Places, US Structures from ORNL, Planet EU Field Boundaries). The upstream catalog's USDA Crop Sequence Boundaries is excluded: that file ships Albers-projected geometry, which the add-in's WGS84 spatial filter cannot match. Presets download through the same pipeline as user-defined custom sources — spatially filtered to the chosen area, with bbox row-group pushdown when the dataset ships a bbox column — and need no probe: geometry metadata is shipped and verified against the live URLs. Reads of the dotted `us-west-2.opendata.source.coop` bucket use a DuckDB secret scoped to that bucket (path-style URLs on the regional endpoint; empty keys so no user AWS credentials are sent), leaving Overture and other S3 reads untouched. Presets are excluded from **Select All** (unchecking it still clears them) and cannot be removed like custom sources.
- **Richer area-of-interest tools** in the download wizard's Select Area section, matching the QGIS GeoParquet downloader: alongside the existing current-map-extent and drawn-rectangle options, the download area can now be a **typed WGS84 bounding box** (four coordinate fields with live validation; a lone decimal comma is accepted, thousands separators are not), a **chosen map layer's extent** (any layer in the active map, projected to WGS84), or a **polygon drawn on the map** with a new polygon sketch tool. Downloads with a drawn polygon filter with `ST_Intersects` against the exact polygon (not just its bounding box), while the fast bbox row-group pushdown keeps using the polygon's envelope. An optional **"Clip features to the polygon"** checkbox clips downloaded geometries to the drawn polygon with `ST_Intersection`; like the attribute filter, clipping applies to the ingest, so the snapshot's `_source` files and display layers both reflect it (point-only types are never clipped — an intersecting point clips to itself). Preview samples use the polygon's envelope.
- Optional **attribute filter** in the download wizard's Select Area section: a SQL WHERE condition (e.g. `subtype = 'road' AND class IN ('motorway', 'primary')`) applied to both downloads and preview samples, matching the QGIS GeoParquet downloader's filter. The filter is validated before any query runs — statement chaining, comments, subqueries, and DuckDB functions that read files, the network, or the environment are rejected with a clear message.
- Optional GeoParquet 2.0 export (`GEOPARQUET_VERSION 'V2'`) in Output Settings. GeoParquet 1.x remains the default; in testing ArcGIS Pro read 2.0 display layers, but 1.x stays the safe default. The 2.0 choice is gated on DuckDB 1.4.1+ rather than silently writing 1.x.
- Optional **Save to file geodatabase** output setting on the download wizard (GeoParquet remains the default). After local GeoParquet files are written, the add-in runs ArcGIS Pro's Export Features tool (`conversion.ExportFeatures`) into a user-chosen `.gdb` or `Overture.gdb` under the data output folder, names feature classes from theme and type, overwrites or suffixes existing names to match current replace/skip behavior, and adds those feature classes to the map instead of Parquet layers. Geoprocessing failures are reported in the log and the GeoParquet files are kept. Attribute domains are applied for file geodatabase layers (they remain skipped only for Parquet).
- DuckDB `httpfs` now applies `http_proxy`, `http_proxy_username`, and `http_proxy_password` so S3 and Overture reads work behind corporate proxies. The Windows system proxy is auto-detected for the Overture S3 URL (`WebRequest.GetSystemWebProxy` / WinHTTP); an optional manual proxy can be set under Add-in Settings. Proxy passwords are never written to logs.
- `memory_limit` and `max_memory` are configurable in Add-in Settings (defaults remain `2GB` / `4GB`).

### Changed (simpler GERSify pane)
- **GERSify Your Data is now three steps and a Run button.** Pick your layer, confirm whether it holds places or address points, and check one sentence that says which fields will be matched. The pane suggests Places or Address points from the layer's fields (it used to always start on Addresses). All field mapping, folders, match strictness and previews are still there, under **Change fields** and **More options**, which start closed. Change fields opens by itself when a needed field can't be found.
- **It says up front whether the Overture data is there.** If the project has no matching download, a button opens the Data Loader; the line updates when you come back to the pane.
- **Shorter results.** Counts and the map review buttons (**Show Unmatched**, **Show Needs Review**, **Show All**) come first; CSV files and source tracing are under **Files and source records**. The log and the Trace Sources bridge settings are collapsed too.
- Generate stable link IDs no longer stays on after switching from a layer that only has OBJECTID to one with a real ID field.

### Changed (ribbon and Data Loader simplification)
- **One ribbon group per provider, no generic Download Data button.** The GeoParquet group and its Download Data button are gone; each provider's own button opens the Data Loader. The Overture Maps group shows Overture Maps large, with Overture Geocoder, GERSify and Create MFC as medium buttons. The Settings button has its own **Settings** group at the end of the tab. DAML ids of the remaining buttons are unchanged.
- **Every ribbon button has its own icon.** New light and dark glyphs for Overture Geocoder, GERSify, Create MFC and NENA File GDB, drawn by `tools/icons/make_tool_icons.py`. The contract test's shared-icon allowlist is now empty.
- **Storage section replaces the Cache tab.** Save options → Storage shows how much space downloads use and offers **Remove old downloads…**, which keeps each folder's current download, the newest download per provider, area, filter and data set, anything a project layer or an `.mfc` made with the add-in uses, and downloads whose filter was not recorded (made before this version), and lists what it will delete before asking. A download with any file still open in ArcGIS Pro is skipped whole, never half deleted. If only its empty folders are still held after the files are deleted, the download counts as removed and the add-in clears those folders later. Pro's Parquet cache (3.6+) can be cleared from the same place. The old tab only showed Pro's cache and could not be reached from the wizard.
- **One add-source form.** The Data Loader's Custom Sources section opens the ribbon's Add Data Source dialog instead of its own inline name and URL fields.
- The Create MFC pane caption is now "Create MFC", matching its ribbon button.

### Changed (simpler panes)
- **Panes open beside Catalog.** The Data Loader, Overture Geocoder, GERSify Your Data and Create MFC now first appear as tabs in the same group as Pro's Catalog pane (`dockWith="esri_core_projectDockPane"`). The Data Loader used to dock on its own at the right edge, and the other three joined it there, which made a second column. Each tab has an icon. DAML ids are unchanged, so Pro keeps the saved position of a pane you have already opened; drag it onto the Catalog tabs once.
- **Clicking a provider's button again keeps your choices.** It brings the Data Loader forward instead of clearing it. A different provider, or a finished download, still starts over.
- **Data Loader: three questions and one button.** What do you want, where, and map style, then **Add to map**. One **Where?** list replaces six radio buttons, and only the chosen option's controls show. The filter, save options and custom sources sit in closed sections below; a filter that is still set shows as "(on)". A problem with the selected features now shows under the button, not only in the log.
- **Map style is a list** starting with ArcGIS Pro default. Clear Selection is gone (pick the default), and so is Repair Symbology, which did the same as **Apply to layers already in the map**.
- **Overture Geocoder** uses Pro's search box, says when the project has nothing to search and opens the Data Loader for you, and shows result buttons only when there are results. The locator controls are in a closed section.
- **Create MFC** shows Add to Project, Open Folder and Copy Path once there is an MFC, and opens the log by itself only when something fails.
- **Explanations moved into Pro's info buttons**, and each pane has Pro's **?** button (and F1), which opens that tool's section in the README.
- Messages that still said "Overture Maps Data Loader" now say GeoParquet Data Loader.

### Changed (works like the rest of ArcGIS Pro)
- **Pro's own browse window for folders and geodatabases.** Every folder Browse button (Data Loader, GERSify, Create MFC) opens ArcGIS Pro's browse window, with the project's folders and databases, instead of the Windows folder picker. The file geodatabase one lists file geodatabases first and folders under its type list. Single files (addresses to geocode, a NENA GeoPackage) still use the Windows window.
- **Command Search.** Clicking Pro's search box while the GeoParquet tab is active suggests the add-in's five main tools. Button tips now say what each one downloads, so searches such as "buildings", "geocode", "multifile" or "911" find them. The two area drawing tools, which only work from the Data Loader, are no longer listed.

### Removed
- **The bundled `NewAmsterdam.stylx` and its hidden `New Amsterdam` style.** We could not confirm the right to redistribute that file, and no Map style option used it. The four Map style choices are unchanged: their symbols are built in code when a layer is styled, so the add-in no longer ships any ArcGIS style file. A test keeps it that way.

### Fixed
- **Local builds no longer package files the project has dropped.** Leftovers from an earlier build in the same folder, such as `NewAmsterdam.stylx`, stayed in the `.esriAddInX`.
- **The proxy in Settings now covers every web request.** Downloads used it, but the check for the newest Overture release and the data catalog went around it, so they failed behind a proxy that Windows doesn't know about.
- **A clipped download is now recorded as clipped.** `snapshot.json` always said `whole_intersecting_features`, even with **Clip features to the area** ticked. It now says `clipped_to_area`, and the log says so too.

### Changed (Geocoder)
- **Geocode a file reads more and keeps everything.** CSV and text files, Excel sheets (`.xlsx`), and geodatabase, GeoPackage and dBASE tables, with no row limit. The result layer has every input row and column plus `geocode_` fields that say what was found and why. Only sure matches get a point; near misses are marked `Review` with a suggestion. This replaces the JSON review report.
- **Addresses with a city, state or ZIP are found.** Downloads now keep Overture's city and state (`address_locality`, `address_region`), and matching understands abbreviations, units, and city, state and ZIP in one or several columns. Addresses without a city get it from Overture's city boundaries.
- **One ArcGIS locator for addresses and places**, built with Esri's documented role fields. **Save locator…** saves a `.loc` copy or a `.gcpk` package. **Rebuild** is gone; **Build locator** always builds from the newest downloads.

### Added (developer tooling)
- **Static ribbon and pane checks** (`AddinContractTests`, any OS): every DAML `className` has a class, every `refID` resolves, every button or tool is reachable, ribbon buttons have distinct captions and icons (current shared Overture icons are listed as known debt), keytips are unique, ribbon images ship in light and dark themes, and every XAML `Command` binding exists on its view model.
- Esri developer documentation MCP server in `.mcp.json`, `.github/copilot-instructions.md`, the `daml-contract-check` and `pro-addin-ui-test` skills, and the full Windows click-through in `docs/testing/windows-ui-test.md`.

### Changed (internal cleanup, no new features)
- **Shared helpers instead of per-pane copies.** One `PaneButton` base for every ribbon button that opens a pane or dialog (a failure to open is logged and shown the same way), `DockPaneHelper` for finding panes, `UiActions` for folder and file pickers, opening folders and links, and copying paths, `Timestamps` for every date stamp (UTC in folder and file names, local time in layer names and log lines), and `AddinLog` for all diagnostic output.
- **Create MFC uses the add-in's shared DuckDB setup** (`DuckDBManager`) instead of its own extension loading, and runs in the background so Pro stays responsive.
- **Trace Sources runs through the DuckDB job queue** like downloads, GERSify and the geocoder, so it stays off the UI thread and can be interrupted.
- **Every "which map?" lookup uses `ActiveMapResolver`** (active view, else the active map pane, else the first open map), so GERSify, the geocoder and Add to map behave the same right after a project opens. Drawing tools still need the map you click in.
- **The Overture Geocoder searches the newest download that has each type**, so Addresses and Places can come from different downloads.
- Removed dead code: the unloaded `OvertureGeocoderModule`, MFC settings left in the Data Loader after MFC moved to its own pane, and commented-out code.

### Fixed
- **GERSify never showed the traced upstream sources or "Open upstream editor" links.** The list sat inside the run-summary panel, so its bindings looked at the wrong object. A contract test now flags view-model bindings inside that panel.
- **ArcGIS Pro froze during GERSify and Trace Sources** (about 80–90 seconds per bridge-file query on the Windows run). DuckDB.NET runs queries synchronously even through its async methods, so these services now run off the UI thread.
- **Re-running GERSify on the same layer** warned "Map relate could not be created automatically (ERROR 000012 … already exists)". The old relate is now replaced so it points at the new output.
- **GERSify Trace Sources failed on DuckDB 1.5** with "Globs for generic HTTP file are not supported". Bridge files are now read from Overture's public S3 copy (`s3://overturemaps-us-west-2/bridgefiles`), which DuckDB can list, and only the chosen theme and type's partitions are listed. The old Azure https:// root is mapped to S3 automatically.
- **Create MFC → Add to Project** did nothing on ArcGIS Pro 3.8, whose Add Multifile Feature Connection button id changed. The .mfc is now added through the SDK (`ItemFactory` + `Project.AddItem`); Pro's dialog stays as a fallback, then a clear manual step.
- **GERSify never reads a download that is still in progress.** With only a staged first download in the project, the data-folder search no longer falls back to the whole data folder, and the Places/Addresses search never enters `.staging` folders.
- The wizard's tab index for Cache Management was off by one after the MFC tab moved to its own pane.
- **Add to map right after a project opens.** The Data Loader no longer requires clicking the map first: when ArcGIS Pro hasn't marked a map view active yet, the download uses the active or first open map pane. Errors found before a download starts (no map, bad area, bad filter) now switch to the Status tab instead of appearing on a hidden status line.
- **Save preferences survive Finish and restarts.** Output folder, compression, GeoParquet version, file geodatabase choice and "Show source and edit links" are stored in the add-in settings file; only the download area and theme selection reset after a run. A browsed output folder is remembered; browsing back to the default folder makes it follow the Overture release again.
- **Group layer names use local time.** Snapshot folders keep their UTC stamp (sortable, readable by older versions); the Contents-pane group label now shows that stamp in the user's time zone.
- **GERSify finds Places (or Addresses) in older downloads.** Instead of only the latest snapshot, it searches every download in the project, newest first, for one that contains the match target, and logs which download it used. Typing or browsing a folder limits the search to that folder.
- **DuckDB tests on locked-down PCs.** Tests load the spatial extension like the add-in does (bundled file first, via `Extensions/` or `GEOPARQUET_EXTENSIONS_DIR`); when an Application Control policy blocks extension DLLs they report Skipped with the reason instead of Failed.

### Documentation and licensing
- The package now includes `LICENSE.txt` and `THIRD_PARTY_NOTICES.txt` (DuckDB and its extensions, GDAL, GEOS, WebView2 and others).
- README: license corrected to Apache 2.0, data credits added, and install and usage steps updated to the current ribbon.

### Removed
- The `esri_framework_configurationManager` registration in `Config.daml`, which pointed at a `ConfigurationManager` class that doesn't exist.

### Changed
- Bumped `Esri.ArcGISPro.Extensions30` from 3.7.0.1901 to 3.8.0.4371 (published 2026-11-19; still `net10.0-windows7.0`). Compiling against the 3.8 ref assemblies stamps `ArcGIS.*` assembly version **13.8.0.0** into the add-in, which Pro 3.7 (13.7.0.0) cannot bind, so `Config.daml` `desktopVersion` is raised from 3.7 to 3.8. Esri's 3.8 API changelog is additive (OCR, VCS, layer-document bulk add, MapControl events); this add-in does not use the new APIs. Pro 3.7 users lose support.
- When bundled `spatial` and `httpfs` extensions are present, DuckDB never attempts a network `INSTALL`.
- Blocked or offline S3/Overture reads show "Can't reach Overture S3. Check the proxy or network." instead of a raw DuckDB error.
- Bumped DuckDB.NET.Data.Full from 1.5.3 to 1.5.6.1 (DuckDB engine v1.5.6; stays on the 1.5 line, not 2.0). CI and `Extensions/README.txt` now fetch bundled `spatial` and `httpfs` from `https://extensions.duckdb.org/v1.5.6/...`. Patch-line notes between 1.5.3 and 1.5.6 report no breaking changes to the add-in's SQL (`ST_*` spatial functions, `read_parquet`, `SET s3_region` / httpfs settings). The test project runs the same engine.
- GERSify Trace Sources no longer falls back to a fixed Overture release, which stopped working once Overture deleted it. It uses the release your data was matched against, or the newest published release when that isn't known or the Release box is blank, and shows which one it used. The Trace Sources tab now shows that summary and the upstream links itself, instead of only the GERSify Your Data tab.
- **Overture Maps Schema v2 Support**: Updated to support Overture Maps schema v2 (releases 2026-09-23 and later)
  - Place `categories` field renamed to `taxonomy` with structured `primary`, `hierarchy`, and `alternates` fields
  - Added support for new `basic_category` field in Places
  - Geocoder, MFC generation, and locator services now detect and use either `taxonomy` (v2) or `categories` (v1) at runtime
  - Maintains backward compatibility with pre-v2 releases through dynamic column detection

### Fixed
- Resolve the newest real Overture release folder at runtime via the official STAC catalog (`https://stac.overturemaps.org/catalog.json`), with anonymous S3 ListObjectsV2 (`prefix=release/`) as fallback. The retired `releases.json` endpoint and the literal `latest` S3 folder are no longer used.
- Production AGOL publishing now defaults to the County of Fresno Marketplace item (`https://cofgisonline.maps.arcgis.com/home/item.html?id=8293d1220b7848848ce316b4fa3263b5`) instead of `www.arcgis.com` when portal/item secrets are unset.
- Cached `latestRelease.txt` values are validated against the discovered list; a removed cache entry is replaced with the newest available release and logged.
- Downloads and preview samples now fail with a clear discovery error instead of building `s3://.../release/latest/...` when no release can be resolved. The "release has been removed" message names the newest available folder.

## [0.3.0] - 2026-03-01

### Added
- Style pack model and catalog grouping (`Official`, `Experimental`) for map style organization.
- New `New Amsterdam` style option backed by bundled `NewAmsterdam.stylx`.
- Style category filtering in the dockpane UI.
- `Repair Symbology` command to re-apply style renderers/labels to existing layers.
- Deterministic, style-aware draw-order ranking with explicit geometry/type fallbacks.
- End-of-load diagnostics summary (layers, style, elapsed time, extent).

### Changed
- Layer ordering now consistently keeps building layers above polygon base/context layers.
- Water polygon layers are consistently ranked at the bottom of polygon layers.
- Map layer ordering is re-enforced after bulk layer creation for stable results.
- Cleanup flow now favors safe best-effort parquet cleanup and cache reset behavior.
- Reduced non-actionable per-layer debug logging noise while keeping error/warning diagnostics.

### Fixed
- Intermittent draw-order drift where bulk-created layers could appear in unintended order.
- Cases where stale output/cache state caused older symbology/metadata behavior to persist.
- Point-layer visibility defaults and feature binning handling for dense map contexts.

## [0.2.3] - Previous Release
- See GitHub Releases for historical notes.

