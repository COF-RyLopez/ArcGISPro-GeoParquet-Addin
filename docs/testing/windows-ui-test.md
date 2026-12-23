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
| Ribbon: provider buttons | Click Overture Maps, OpenStreetMap, Source Cooperative, Custom Sources one at a time. | Data Loader opens focused on that provider ("Showing … only" banner; "Show all providers" restores all). Clicking again doesn't open a second pane. |
| Ribbon: Add Data Source | Add a valid GeoParquet URL, then a bad one (`https://example.com/x.txt`). | Valid one shows under Custom Sources; bad one gets a clear error. |
| Ribbon: Overture tools | Open Overture Geocoder, GERSify Your Data, Create MFC, Build NENA Data, NENA File GDB. | Each opens docked with the Data Loader (or its dialog) with no error. |
| Release | Refresh releases; type `bad` into manual release and Apply; then a real release. | List refreshes; bad release rejected with a message. |
| Select Data | Select All, check/uncheck a theme group and single types. | Parent and child checkboxes stay in sync. Add to map is enabled only with a selection. |
| Custom Sources in the Data Loader | Expand Custom Sources; click Add Data Source…, add a URL; select it and Remove Selected. | Opens the same dialog as the ribbon; the new source appears in the tree when the dialog closes; Remove deletes it. |
| Area options | Try each: Current Map Extent; Custom Extent + Set Custom Extent (draw a box); Enter Coordinates (also try West > East); Layer Extent + Refresh; Drawn Polygon + Draw Polygon, with and without "Clip features to the polygon". | Each downloads only the chosen area (check extents with MCP). Bad coordinates rejected before download. |
| Attribute filter | Enter `basic_category = 'restaurant'` for Places (the 2026-11 Places schema has no `class` column); then `1=1; DROP TABLE x`. | First limits rows (check count with MCP); second rejected with a message before download. |
| Save to file geodatabase | Tick it, Browse to a .gdb, download. | Feature classes land in the .gdb and are added to the map (check data source with MCP). |
| Add-in settings | Click Settings on the ribbon. Set a proxy, user, password and memory limits and click OK; reopen, change one and click Cancel; restart Pro. | OK saves and Cancel discards. Values persist. The password never appears in the Status log. Clear them after. |
| Map style | Pick a style, Apply to Map, Clear Selection, Repair Symbology. | Style applies only to the add-in's layers. |
| Preview tab | Show Extent, Preview Sample, Clear. | Preview map updates; Clear empties it. |
| Footer | Back, Next, Cancel during a download. | Cancel stops and keeps previous data. |
| Status tab and Storage | Watch the log. Open Save options → Storage; Remove old downloads…; Clear Pro's Parquet cache… (Pro 3.6+). | Log shows progress. Storage shows a size and count. Remove lists only older repeats and asks first; current and in-use downloads stay. Clear asks first. There is no Cache tab. |
| Geocoder | Search a known Fresno address; Zoom To Selected; Add Results to Map; Clear Results; Geocode File with a 10-row CSV; Build or Rebuild Locator; Refresh Status. | Results, zoom and map layer agree. Locator status is correct after a rebuild. |
| GERSify run | Pick layer and fields; Run; Show Weak Links; Show Unmatched; Clear Review; Open Folder; Bridge CSV / Candidates CSV links; GERS Bridge Docs. | About 359 links on RESTAURANTS (1,308 points), as in the 2026-11-28 run. Review filters work and clear (check definition queries with MCP). |
| GERSify Trace Sources | Trace Selection; Trace Linked Sources; Open Source Lookup; Open upstream editor. | Trace table fills; links open in the browser. With the Release box blank, Trace Sources uses the newest published release and the summary names it. |
| MFC | Use previously loaded data; Create MFC; Open Folder; Copy Path; Add to Project. | MFC file is created and adds to the project. |
| Build NENA Data | Pick Vermont, then Grand Isle County; Build. Pick California: only Fresno, Kings, Madera and Tulare are listed. Then start another county and click Cancel. | County list fills after the state is picked, with a licence line per source. The .gdb has address points, roads, A2/A3 and service boundary polygons; ServiceURI is empty, not made up. The final message lists the feature counts and doesn't say the geodatabase is incomplete. Cancel stops within a few seconds and leaves no .gdb. |
| NENA File GDB | Run with a sample NENA GeoPackage if one is on this PC. | .gdb is created; otherwise mark BLOCKED (no sample). |

## Report

When done, post **one comment** on the PR under test with:

1. Commit tested and ArcGIS Pro version.
2. The ArcGIS Pro MCP tools you found and which checks used them.
3. A table: step, PASS/FAIL/BLOCKED, one-line note. For each FAIL, add what you saw and a screenshot.

End the comment with:

---
_Generated by Claude Code_
