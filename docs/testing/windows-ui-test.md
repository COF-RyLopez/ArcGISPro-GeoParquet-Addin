# Windows UI test run (ArcGIS Pro)

The full click-through for the add-in, written as a prompt for the Windows test agent. Part B lists every ribbon button and pane control; update it in the same PR whenever a control is added, removed or renamed.

---

You are testing the GeoParquet ArcGIS Pro add-in on this Windows PC. Repo: your local checkout of this repository (GitHub `COF-RyLopez/ArcGISPro-GeoParquet-Addin`). Test the branch or commit named in the PR's Windows test steps (default: latest `main`).

## Tools and how to use them

1. **ArcGIS Pro MCP server (from the ArcGIS Pro Assistant).** First, list its tools and write down what each can do. Use it to **check results** inside the running Pro session: which maps and layers exist, group layer names, layer data sources, row counts, attribute values, the active map, and any geoprocessing messages. Prefer it over reading the screen whenever it can answer a question.
2. **Screen control (computer use).** An MCP server usually can't press add-in ribbon buttons or work inside add-in panes. Use screen control for clicking the **GeoParquet** ribbon tab, the Data Loader, GERSify, Geocoder and MFC panes, and dialogs. Take a screenshot after each step.
3. **Terminal** (Visual Studio "Developer PowerShell" at the repo root) for git and `dotnet test`.

Rules: don't change code, don't commit or push, and don't merge anything. Don't delete user data outside the test project. If a step can't be done, mark it BLOCKED with the reason and keep going.

## Setup

1. `git fetch origin` and check out the branch or commit under test. Note `git log -1`.
2. Build **Debug** in Visual Studio and press F5 to start ArcGIS Pro with the add-in.
3. Create a new project named `GeoParquetTest_<date>` with one map. Zoom the map to downtown Fresno, CA (a small area of about 1 x 1 km keeps downloads fast).
4. List the ArcGIS Pro MCP server's tools and note which of the checks below each one can do.

## Part A: change-specific checks

Run the Windows test steps posted on the PR under test first, then Part B.

## Part B: Full button and control check

Mark each row PASS, FAIL or BLOCKED.

| Area | What to do | Expected |
|---|---|---|
| Ribbon: provider buttons | Click Overture Maps, OpenStreetMap, Source Cooperative, Custom Sources one at a time. | Data Loader opens focused on that provider ("Showing … only" line; More data sources → Show all providers restores all). Clicking the same button again keeps the ticked data and area; a different provider clears them. |
| Ribbon: Add Data Source | Add a valid GeoParquet URL, then a bad one (`https://example.com/x.txt`). | Valid one shows under Custom Sources; bad one gets a clear error. |
| Ribbon: Overture tools | Open Overture Geocoder, GERSify Your Data, Create MFC, Build NENA Data, NENA File GDB. | Each opens as a tab in the Catalog pane's group (or its dialog) with no error. A pane that was moved before keeps its old place until it is dragged back. |
| Browse windows | Click every folder Browse button: Data Loader save folder, GERSify release and output folders, Create MFC data and output folders. Pick a folder once and Cancel once. | ArcGIS Pro's browse window opens (not the Windows one) at the current folder. The picked folder fills the box; Cancel leaves it alone. |
| Save folder | Under Save options, pick another folder, then click **Use the project folder**. Open a second project without closing Pro and download there. | The button shows only while a picked folder is used. The second project's download goes to its own folder, and the Geocoder finds it. |
| Command Search | With the GeoParquet tab active, click Pro's search box. Then type `overture`, `geocode`, `multifile`, `911`, `draw custom extent`. | Five add-in tools are suggested before typing. Typing finds the right tool and picking it opens the tool. The drawing tools are not listed. |
| Pane help | In each of the four panes: rest the pointer on, then click, an info icon; click ? in the pane's title bar; press F1. | The info text is readable in light and dark themes. ? and F1 open that tool's README section. |
| Release | Read the info icon beside "Overture release". Save options → Check for a newer Overture release. Offline (or proxy set wrong): type `bad` as the release date and Apply; then a real release; Try again. | The info text names the release and its source. The date box shows only when the check fails; a bad release is rejected with a message. |
| Select Data | Select All, check/uncheck a theme group and single types. | Parent and child checkboxes stay in sync. Add to map is enabled only with a selection. |
| More data sources | Click Add Data Source…, add a URL; tick it in step 1 and Remove Selected. | Opens the same dialog as the ribbon; the new source appears in the tree when the dialog closes; Remove deletes it. |
| Where? list | Try each: Current map view; Rectangle I draw; Polygon I draw; Selected features (also with nothing selected); Extent of a layer + Refresh; Coordinates I type (also West > East). With a polygon, tick Filter and clip → Clip features to the area. | Only the chosen option's controls show. Each downloads only the chosen area (check extents with MCP). Bad coordinates rejected before download. With nothing selected, a message shows under the button. |
| Attribute filter | Under Filter and clip, enter `basic_category = 'restaurant'` for Places (the 2026-11 Places schema has no `class` column); then `1=1; DROP TABLE x`. | The section title says "(on)". First limits rows (check count with MCP); second rejected with a message before download. |
| Save to file geodatabase | Tick it, Browse to a .gdb, download. Browse again and switch the type list to Folders. | Feature classes land in the .gdb and are added to the map (check data source with MCP). |
| Add-in settings | Click Settings on the ribbon. Set a proxy, user, password and memory limits and click OK; reopen, change one and click Cancel; restart Pro. | OK saves and Cancel discards. Values persist. The password never appears in the Status log. Clear them after. |
| Map style | Rest the pointer on a style; pick it; Apply to layers already in the map; go back to ArcGIS Pro default. | The tip shows a picture and description. Style applies only to the add-in's layers. The Apply button hides for ArcGIS Pro default. |
| Preview tab | Click Preview a sample first; Show Extent, Preview Sample, Clear. | Preview map updates; Clear empties it. |
| Footer | On Preview: Back, Add to map. Cancel during a download. Finish. | The footer is hidden on Select Data. Cancel shows only while something runs; it stops and keeps previous data. |
| Status tab and Storage | Watch the log. Open Save options → Storage; Remove old downloads…; Clear Pro's Parquet cache… (Pro 3.6+). | Log shows progress. Storage shows a size and count. Remove lists only older repeats and asks first; current and in-use downloads stay. Clear asks first. There is no Cache tab. |
| Geocoder | In a project with no download, Download Overture data…. After a download: search a known Fresno address with Enter and with the magnifier; Zoom to selected; Add results to map; Clear results; Geocode a file… with a 10-row CSV, an Excel sheet and a geodatabase table; ArcGIS locator: Build locator, Save locator… as `.loc` and as `.gcpk`, Refresh status, then search once with Use the locator when it is ready checked. | The download message goes away after a download. Results, zoom and map layer agree; result buttons show only with results. The geocoded layer has every input row and column, and only Matched rows have a point. The saved locator opens in a new project. |
| GERSify run | Pick a layer; check the suggested type, the Overture data line and the match summary; open and close Change fields, More options and Log; Run; Show Needs Review; Show Unmatched; Show All; under Files and source records: Open Folder, Bridge CSV, Candidates CSV, GERS Bridge Docs. In a project with no Overture download, Download Overture … opens the Data Loader. | About 359 links on RESTAURANTS (1,308 points), as in the 2026-11-28 run. Review filters work and clear (check definition queries with MCP). |
| GERSify Trace Sources | On the first tab, under Files and source records: Trace Selection; Trace Linked Sources; Open Source Lookup; Open upstream editor. | Trace table fills; links open in the browser. With the Release box (Trace Sources tab, More options) blank, Trace Sources uses the newest published release and the summary on the Trace Sources tab names it, even before any GERSify run. |
| MFC | My newest download; Create MFC; Add to Project; Open Folder; Copy Path. Then A folder I choose with an empty folder. | MFC file is created and adds to the project. The three buttons show only once it exists. The log opens by itself on the failure. |
| Build NENA Data | Pick Vermont, then Grand Isle County; Build. Pick California: only Fresno, Kings, Madera and Tulare are listed. Then start another county and click Cancel. | County list fills after the state is picked, with a licence line per source. The .gdb has address points, roads, A2/A3 and service boundary polygons; ServiceURI is empty, not made up. The final message lists the feature counts and doesn't say the geodatabase is incomplete. Cancel stops within a few seconds and leaves no .gdb. Building a county again while its address table is open says to close it and leaves the old .gdb, `.report.json` and `.load.txt` unchanged, with no `_building_` or `_old_` .gdb beside it. |
| NENA File GDB | Run with a sample NENA GeoPackage if one is on this PC. | .gdb is created; otherwise mark BLOCKED (no sample). |

## Report

When done, post **one comment** on the PR under test with:

1. Commit tested and ArcGIS Pro version.
2. The ArcGIS Pro MCP tools you found and which checks used them.
3. A table: step, PASS/FAIL/BLOCKED, one-line note. For each FAIL, add what you saw and a screenshot.

End the comment with:

---
_Generated by Claude Code_
