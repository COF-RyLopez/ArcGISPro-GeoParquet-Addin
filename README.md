# ArcGIS Pro GeoParquet Add‑in

A powerful ArcGIS Pro add-in that simplifies working with cloud-native geospatial data formats, especially GeoParquet files. This tool uses [DuckDB](https://duckdb.org/) to deliver high-performance data processing directly within ArcGIS Pro, making it ideal for both GIS professionals and newcomers alike.

See [Cloud-native foundation](docs/CLOUD_NATIVE_FOUNDATION.md) for the new snapshot workflow, validation status, and staged contribution, routing, and NG911 work.

## 🎥 See It In Action

Watch the add-in in action loading Overture Maps data with incredible performance:

[![Demo Video](https://img.shields.io/badge/▶️%20Demo%20Video-LinkedIn-blue?style=for-the-badge)](https://www.linkedin.com/posts/ryan-lopez-fresnocounty_now-the-arcgis-pro-35-brings-native-geoparquet-activity-7333914884641890307-sYOY)

📖 **Comprehensive Guide**: Mark Litwintschik wrote an excellent [step-by-step guide](https://tech.marksblogg.com/overture-maps-esri-arcgis-pro.html) covering installation and usage.

## Features

- **Native GeoParquet Support**: Fully leverages ArcGIS Pro's native GeoParquet capabilities for optimal performance
- **High-Performance Processing**: Background DuckDB jobs, catalog file pruning, and explicit empty/failure results
- **Complex Data Preservation**: Maintains original data structure including nested types
- **Cloud-Native Integration**: Direct access to data in S3, Azure, and other cloud storage
- **Wizard-Driven Interface**: Simple step-by-step process with clean, focused progress reporting
- **Several Data Providers**: Overture Maps, OpenStreetMap (LayerCake), Source Cooperative, and your own GeoParquet URLs
- **In-Memory Processing**: Uses DuckDB for high-performance operations
- **Spatial Filtering**: Filter data by map extent before loading
- **Multi-File Feature Connections**: Automatically creates MFCs for efficient multi-dataset workflows
- **Incredible Performance**: Experience blazing-fast map redraws thanks to Parquet's optimized format

## Requirements

- **ArcGIS Pro**: Version 3.5 or later (3.x). Release v0.9.1 needs ArcGIS Pro 3.7 or later.
  - ArcGIS Pro 3.5 can't read ZSTD-compressed Parquet files, so the add-in saves SNAPPY files there. Column names in custom sources can be up to 32 characters long in 3.5 and 128 in later versions.
- **Internet access** to download data
- **Storage**: Minimum 4GB free disk space for temporary data
- **Memory**: Minimum 8GB RAM (16GB recommended for large datasets)

To build from source you also need:
- .NET SDK 10.0 or later
- Visual Studio 2022 or later
- ArcGIS Pro SDK for .NET

## Installation

### Option 1: Quick Installation

1. Download the add-in from [ArcGIS Online](https://cofgisonline.maps.arcgis.com/home/item.html?id=8293d1220b7848848ce316b4fa3263b5) or from [GitHub Releases](https://github.com/COF-RyLopez/ArcGISPro-GeoParquet-Addin/releases)
2. If you downloaded a `.zip`, extract it
3. Close ArcGIS Pro, then double-click the `.esriAddInX` file and follow the prompts
4. Start ArcGIS Pro and open the **GeoParquet** tab

The add-in is not digitally signed. If your organization only allows signed add-ins, ArcGIS Pro won't load it; ask your administrator.

### Option 2: Build from Source

1. **Clone the Repository**
   ```bash
   git clone https://github.com/COF-RyLopez/ArcGISPro-GeoParquet-Addin.git
   cd ArcGISPro-GeoParquet-Addin
   ```

2. **Open in Visual Studio**
   - Launch Visual Studio
   - Go to **File → Open → Project/Solution**
   - Select `DuckDBGeoparquet.sln`

3. **Build the Add-in**
   - Set configuration to Debug or Release
   - Right-click the project in Solution Explorer
   - Select **Build**
   - Find the generated `.esriAddInX` file in the bin folder

4. **Install the Add-in**
   - Double-click the `.esriAddInX` file
   - Or copy it to: `C:\Users\<YourUserName>\Documents\ArcGIS\AddIns\ArcGISPro`
   - Restart ArcGIS Pro if it's already running

## Usage

### Basic Workflow

1. **Start ArcGIS Pro**, open a project and open a map
2. Go to the **GeoParquet** tab on the ribbon
3. Click a provider: **Overture Maps**, **OpenStreetMap**, **Source Cooperative** or **Custom Sources**. The GeoParquet Data Loader opens and shows that provider's data
4. Choose the data and the area, then click **Add to map**

To add your own GeoParquet URL, click **Add Data Source**. For proxy and memory limits, click **Settings**. You can also find every tool by typing its name in Pro's Command Search box.

The tools open as tabs in the same group as Pro's Catalog pane. Pro remembers where you move a pane, so if you used an earlier version, a tool may still open in its old place. Drag its title onto the Catalog pane's tabs once to move it.

In each pane, the info icons explain a setting, and the **?** button (or F1) opens the matching section below.

### GeoParquet Data Loader

#### Step 1: What do you want?
1. Click **Overture Maps** (or another provider) on the GeoParquet tab
2. Check one or more themes or types (addresses, base, buildings, etc.)

#### Step 2: Where?
Choose one from the list:
- **Current map view**: the area the map shows now
- **Rectangle I draw**
- **Polygon I draw**
- **Selected features**: selected polygons, such as a city or county boundary
- **Extent of a layer**: the extent of a layer in the map
- **Coordinates I type**: a WGS84 bounding box

#### Step 3: Style and download
1. For Overture data, pick a **Map style**, or leave it on ArcGIS Pro default. **Apply to layers already in the map** restyles layers you added earlier
2. Click **Add to map**, or **Preview a sample first** to look at a small sample
3. Follow the progress on the Status tab. The add-in:
   - Skips empty datasets for faster processing
   - Preserves complete source attributes and whole geometry in a separate source archive
   - Publishes versioned snapshots while retaining previous data
   - Adds display layers with WGS84 geometry and records the source release

Optional sections below the button, closed until you need them:
- **Filter and clip**: only download features that match a condition, for example `basic_category = 'restaurant'` for Overture Places, or cut features at the edge of a polygon. The filter stays set between downloads; the section title says "(on)" while it applies
- **Save options**: a different folder, compression, a file geodatabase, a newer Overture release, and [storage](#storage)
- **More data sources**: add or remove your own GeoParquet URLs, or list every provider

#### Step 4: Visualization
1. Data is automatically added to your map once processed
2. Layers are named based on the Overture Maps theme and geometry type
3. All attributes are preserved in their original structure

### Overture Geocoder

Search the Overture addresses and places you downloaded.

1. Download Overture **Addresses** and **Places** for your area with the Data Loader
2. Type an address or place name and press Enter. Click a result to zoom to it
3. **Add results to map** saves the selected results, or all of them, as a point layer
4. **Geocode a file…** finds every address in a CSV or text file, an Excel sheet (`.xlsx`) or a geodatabase or GeoPackage table. There is no row limit

A geocoded table becomes a new layer with every row and column you started with. Name the columns `address`, `city`, `state` and `zip`, or put the whole address in one `address` column. These fields are added:

| Field | Meaning |
|---|---|
| `geocode_status` | `Matched` has a point on the map. `Review` has only a suggestion, for example when the unit or the street direction differs. `Unmatched` was not found |
| `geocode_note` | Why, in plain words |
| `geocode_score` | 0 to 100, for sorting. It is not a probability |
| `geocode_address`, `geocode_lon`, `geocode_lat` | The Overture address that was matched or suggested |

Some Overture addresses have no city. The first time you geocode a file or build a locator after a download, the add-in fills those in from Overture's city boundaries, which needs an internet connection.

**ArcGIS locator.** **Build locator** makes an ArcGIS locator from your newest addresses and places, for Pro's Locate pane and geocoding tools. Build it again after you download new data. **Save locator…** saves a copy (`.loc`) for other projects or a package (`.gcpk`) to share. Check the [Overture attribution page](https://docs.overturemaps.org/attribution) before you share one.

### GERSify Your Data

Link your own point layer to Overture GERS IDs. The results go in a new layer; your source layer is not changed.

1. Download Overture **Addresses** or **Places** for the same area with the Data Loader
2. Pick your layer, say whether it holds places or address points, and check which fields will be matched
3. Click **Run GERSify**
4. Review the matches before you use them, and look at the ones that found no link

### Create MFC

A multifile feature connection (MFC) lets ArcGIS Pro treat many GeoParquet files as one set of data.

1. Choose **My newest download**, or a folder of your own with each dataset in its own subfolder
2. Choose where to save the MFC and click **Create MFC**. It can take a while, because every file's columns are read
3. Click **Add to Project** to see the MFC in the Catalog pane

### Build NENA Data

Pick a state and county, and the add-in builds its NENA NG9-1-1 file geodatabase from the agencies' own web services (address points, roads, and PSAP, police, fire and EMS boundaries where they are published). It covers the states and provinces the [open-ng911-addresses](https://github.com/COF-RyLopez/open-ng911-addresses) pipeline has worked out; each one is a recipe file in `Nena/recipes` that holds the services and cleanup rules, not data. Fields only the agency can fill stay empty and are listed in the report beside the geodatabase, and unique IDs use a placeholder domain (`.unclaimed.invalid`) until the agency supplies its own. Check each source's licence, shown in the dialog, before sharing the result.

### NENA File GDB

Load a statewide NENA GeoPackage you already have into NENA's NG9-1-1 file geodatabase template.

### Advanced Features

- **Spatial Filtering**: Reduces data volume by filtering to your area of interest
- **Geometry-Based Layers**: Data is separated by geometry type for optimal display
- **Release Selection**: Choose specific Overture Maps data releases
- **Progress Tracking**: Detailed logging of each processing step

## Project Structure

- **Views/**  
  - `WizardDockpane.xaml` / `WizardDockpane.xaml.cs`: The UI components
  - `WizardDockpaneViewModel.cs`: ViewModel controlling the UI logic
- **Services/**  
  - `DataProcessor.cs`: Core data handling, DuckDB integration, and layer creation
  - `MfcUtility.cs`: Multifile Feature Connection (MFC) generation
  - `ArcGISProVersionHelper.cs`: ArcGIS Pro version detection
  - `CacheManager.cs`: Parquet cache management (Pro 3.6+)
- **DuckDBGeoparquetModule.cs**: Main module class
- **Config.daml**: Add-in manifest defining components

## Troubleshooting

### Common Issues

#### Installation Problems
- **Missing SDK Templates**: Ensure you've installed the [ArcGIS Pro SDK for .NET](https://pro.arcgis.com/en/pro-app/latest/sdk/)
- **Access Denied Errors**: Right-click the .esriAddInX file → Properties → Unblock
- **Add-in Not Appearing**: Verify installation path and restart ArcGIS Pro completely

#### Data Loading Issues
- **Timeout Errors**: Large Overture datasets may require multiple attempts
- **Memory Errors**: Try a smaller area, or raise **Max memory** in **Settings** if your PC has RAM to spare. Trace Sources on Buildings can run out of memory at the default 4GB; it worked in testing at 8GB
- **Cancel Has No Effect**: Cancel stops a download until the add-in starts saving the finished files. After that the layers are still added to the map
- **Missing Data**: Verify internet connectivity and cloud storage permissions

#### Performance Optimization
- **Slow Processing**: 
  - The add-in now automatically skips empty datasets for faster processing
  - Reduce the area of interest for very large regions
  - Close other resource-intensive applications
  - Ensure you have at least 8GB of available RAM
- **Large Files**: 
  - Catalog file pruning reduces unnecessary file reads when metadata is available; measure cold and warm runs for your area
  - Consider using a machine with more RAM for very large areas
  - Process data in smaller geographic chunks
- **Improved Logging**: 
  - Cleaner, more focused progress reporting reduces visual noise
  - Essential debugging information is still preserved

### Debug Logging

The add-in maintains detailed logs that can help diagnose issues:
- Check the log output in the dockpane
- Review system logs for DuckDB-related errors
- Optimized logging reduces noise while preserving essential debugging information

### Storage

Open **Save options → Storage** in the GeoParquet Data Loader to see how much space downloads use.

- **Remove old downloads…** deletes older repeats of the same area, filter and data. It always keeps each folder's current download, the newest download of each area, filter and data set, and anything a layer in the open project or an MFC made with this add-in uses. Downloads made with v0.9.1 or earlier are always kept. It lists what it will delete and asks first. Folders from older add-in versions (without a `snapshot.json`) are never touched.
- **Clear Pro's Parquet cache…** (ArcGIS Pro 3.6+) empties the copy ArcGIS Pro keeps of small Parquet layers (`%LOCALAPPDATA%\ESRI\Local Caches\ParquetCacheV1`). Pro rebuilds it on the next draw. Your downloads are not touched.

## Recent Improvements

📦 **Latest Release**: See [GitHub Releases](https://github.com/COF-RyLopez/ArcGISPro-GeoParquet-Addin/releases) for complete release notes and changelog.

Release notes are automatically generated from git commits, ensuring you always have the most up-to-date information about what's new in each version.

### Key Recent Features
- **ArcGIS Pro 3.6 Support**: Enhanced features for Pro 3.6 including cache management and compression options
- **Compression Selection**: Choose between ZSTD (recommended), SNAPPY, or GZIP compression formats
- **Storage**: See download sizes, remove old repeat downloads, and clear Pro's Parquet cache
- **Automated Releases**: Fully automated CI/CD pipeline for seamless version management
- **ArcGIS Online Publishing**: Automatic publishing to ArcGIS Marketplace with each release
- **Performance Work**: Catalog pruning and background execution; benchmark results depend on area, network, and cache state
- **Smart Dataset Handling**: Automatically skips empty datasets for faster processing
- **Native GeoParquet**: Fully utilizes ArcGIS Pro's built-in GeoParquet support

## Contributing

Contributions to this project are welcome! Here's how to get started:

1. Fork the repository
2. Create a feature branch: `git checkout -b new-feature`
3. Make your changes
4. Submit a pull request

Please adhere to the existing code style and include appropriate tests.

## License

This project is licensed under the Apache License 2.0. See [LICENSE.txt](LICENSE.txt).

The add-in package includes third-party software such as DuckDB, GDAL and GEOS. See [THIRD_PARTY_NOTICES.txt](THIRD_PARTY_NOTICES.txt).

## Data Credits

The add-in downloads data that other organizations publish under their own licenses. If you publish a map or share downloaded data, credit the source:

| Data | License | Credit |
|---|---|---|
| Overture buildings, transportation, divisions, base | ODbL | © OpenStreetMap contributors, Overture Maps Foundation |
| Overture places | Mostly CDLA-Permissive-2.0; Foursquare records are Apache-2.0 | See [Overture attribution](https://docs.overturemaps.org/attribution) |
| Overture addresses | Varies by source | See [Overture attribution](https://docs.overturemaps.org/attribution) |
| OpenStreetMap (LayerCake) | [ODbL](https://www.openstreetmap.org/copyright) | © OpenStreetMap contributors |
| Source Cooperative | Varies by dataset | See the dataset's page on [source.coop](https://source.coop) |

## Media Coverage & Community

- 📺 **Demo Video**: [LinkedIn demonstration](https://www.linkedin.com/posts/ryan-lopez-fresnocounty_now-the-arcgis-pro-35-brings-native-geoparquet-activity-7333914884641890307-sYOY) by Ryan Lopez
- 📖 **Technical Guide**: [Comprehensive walkthrough](https://tech.marksblogg.com/overture-maps-esri-arcgis-pro.html) by Mark Litwintschik
- 🚀 **CI/CD Implementation**: [Automated release pipeline](https://www.linkedin.com/feed/update/urn:li:activity:7338847609953947648/) built by Youssef Harby
- 🏆 **Inspiration**: Built upon the excellent work of [Chris Holmes](https://github.com/cholmes) and his QGIS Overture plugin

## Acknowledgments

- [Overture Maps Foundation](https://overturemaps.org/) for providing open map data
- [DuckDB](https://duckdb.org/) for the powerful embedded database engine
- [ArcGIS Pro SDK](https://pro.arcgis.com/en/pro-app/latest/sdk/) for development tools
- [Chris Holmes](https://github.com/cholmes) for pioneering the DuckDB + Overture approach in QGIS
- [Mark Litwintschik](https://tech.marksblogg.com/) for the excellent technical documentation
- [Youssef Harby](https://www.linkedin.com/in/yharby/) for implementing the professional CI/CD pipeline
- All contributors who have helped improve this add-in
