using System;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;

using System.Threading;
using System.Threading.Tasks;
using ArcGIS.Core.CIM;
using ArcGIS.Core.Data;
using ArcGIS.Desktop.Core;
using ArcGIS.Desktop.Core.Geoprocessing;
using ArcGIS.Desktop.Framework.Threading.Tasks;
using ArcGIS.Desktop.Mapping;
using DuckDB.NET.Data;
using DuckDBGeoparquet.Models;

namespace DuckDBGeoparquet.Services
{
    public class DataProcessor : IDisposable
    {
        private readonly DuckDBManager _duckDb;
        private readonly GeocoderEngine _geocoder;

        public readonly LayerManager LayerManager;
        public readonly ParquetExporter ParquetExporter;

        // Proxies keep the many existing call sites unchanged while the
        // connection lifecycle lives in DuckDBManager (Phase 2c stage 2).
        private DuckDBConnection _connection => _duckDb.Connection;
        private bool _isInitialized => _duckDb.IsInitialized;

        // Constants
        private const string DEFAULT_SRS = "EPSG:4326";
        private const string STRUCT_TYPE = "STRUCT";

// Add fields for state management
        private bool _isDisposed;

        // Add a class-level field to store the current extent
        private ExtentBounds _currentExtent;
        private long _lastRowCount;
        private List<string> _lastSourceColumns;


        private string _outputSessionSuffix = DateTime.UtcNow.ToString("yyyyMMddHHmmssfff", CultureInfo.InvariantCulture);

        /// <summary>
        /// When set, layers added to the map will receive cartographic symbology
        /// matching this style definition instead of default ArcGIS Pro symbology.
        /// </summary>
        public MapStyleDefinition SelectedMapStyle { get; set; }
        public CartographicProfile SelectedCartographicProfile { get; set; }




        public int LastAddedLayerCount => LayerManager.LastAddedLayerCount;
        public string LastAppliedStyleName => LayerManager.LastAppliedStyleName;

        public DataProcessor()
        {
            _duckDb = new DuckDBManager();
            _geocoder = new GeocoderEngine(_duckDb);
            LayerManager = new LayerManager();
            ParquetExporter = new ParquetExporter(_duckDb, LayerManager);
        }

        /// <summary>
        /// Starts a new output session so exported parquet file paths are unique per load.
        /// This prevents ArcGIS from reusing stale cache metadata tied to a previous file path.
        /// </summary>
        public void BeginNewOutputSession()
        {
            _outputSessionSuffix = DateTime.UtcNow.ToString("yyyyMMddHHmmssfff", CultureInfo.InvariantCulture);
        }

        public Task InitializeDuckDBAsync(CancellationToken cancellationToken = default)
            => _duckDb.InitializeAsync(cancellationToken);

        public Task ApplySessionSettingsAsync(CancellationToken cancellationToken = default)
            => _duckDb.ApplySessionSettingsAsync(cancellationToken);

        /// <summary>
        /// Exports a small GeoJSON sample of an Overture S3 dataset for the
        /// preview map — a cheap dry-run of a load. Uses the same bbox
        /// pushdown filter as the real load but skips ST_Intersects and caps
        /// the row count, so it returns in seconds. Only id + geometry are
        /// selected: flat columns keep the GDAL GeoJSON writer happy and the
        /// output small.
        /// </summary>
        /// <param name="s3Path">Overture S3 glob (same format as IngestFileAsync).</param>
        /// <param name="outputGeoJsonPath">Destination .geojson file path.</param>
        /// <param name="extent">Optional WGS84 extent filter.</param>
        /// <param name="maxFeatures">Row cap for the sample.</param>
        public Task ExportPreviewSampleAsync(string s3Path, string outputGeoJsonPath, ExtentBounds extent = null, int maxFeatures = 2000, CancellationToken cancellationToken = default, string attributeFilter = null)
            => _duckDb.RunAsync(() => ParquetExporter.ExportPreviewSampleAsync(s3Path, outputGeoJsonPath, extent, maxFeatures, cancellationToken, attributeFilter), cancellationToken);

        private async Task<bool> IngestFileCoreAsync(
            string s3Path,
            ExtentBounds extent = null,
            string actualS3Type = null,
            IProgress<string> progress = null,
            CancellationToken cancellationToken = default,
            bool includeSourceProvenance = false, bool preserveSource = false, IReadOnlyList<string> files = null,
            string geometryColumn = null, bool geometryIsWkb = false, string attributeFilter = null,
            string aoiPolygonWkt = null, bool clipToAoi = false)
        {
            try
            {
                progress?.Report($"Connecting to S3: {actualS3Type ?? "data"}...");

                // Store the extent for later use in CreateFeatureLayerAsync
                _currentExtent = extent;

                progress?.Report($"Reading schema from S3...");

                string typeLabel = actualS3Type ?? "data";
                string readParquetOptions = ShouldUseFastS3Read(s3Path)
                    ? S3Ingester.S3FastReadParquetOptions
                    : S3Ingester.S3ReadParquetOptions;

                // Create a fresh command for this operation to ensure clean state
                using var command = _connection.CreateCommand();
                var schemaStopwatch = Stopwatch.StartNew();
                List<string> columnNames;
                try
                {
                    columnNames = await LoadS3SchemaAsync(command, s3Path, typeLabel, readParquetOptions, cancellationToken, files, geometryColumn, geometryIsWkb);
                }
                catch (Exception ex) when (!cancellationToken.IsCancellationRequested && !UsesUnionByName(readParquetOptions))
                {
                    System.Diagnostics.Debug.WriteLine($"[{typeLabel}] Fast schema read failed, retrying with union_by_name: {ex.Message}");
                    readParquetOptions = S3Ingester.S3ReadParquetOptions;
                    columnNames = await LoadS3SchemaAsync(command, s3Path, typeLabel, readParquetOptions, cancellationToken, files, geometryColumn, geometryIsWkb);
                }
                schemaStopwatch.Stop();
                System.Diagnostics.Debug.WriteLine(
                    $"[perf][ingest:{typeLabel}] schema columns={columnNames.Count} read={DescribeReadOptions(readParquetOptions)} provenance={includeSourceProvenance} elapsed={FormatElapsed(schemaStopwatch.Elapsed)}");

                progress?.Report($"Loading data from S3 (this may take a moment)...");

                if (extent != null)
                {
                    System.Diagnostics.Debug.WriteLine($"[{typeLabel}] Spatial filter: requested extent=({GeoParquetSql.FormatCoordinate(extent.XMin)}, {GeoParquetSql.FormatCoordinate(extent.YMin)}) to ({GeoParquetSql.FormatCoordinate(extent.XMax)}, {GeoParquetSql.FormatCoordinate(extent.YMax)}), bbox overlap + ST_Intersects");
                    progress?.Report($"Applying spatial filter for current map extent...");
                }
                else
                {
                    System.Diagnostics.Debug.WriteLine("WARNING: No extent provided - loading all data without spatial filter!");
                }

                // Build query with optional column projection and geometry clipping.
                // The pure builder trims heavy structs/arrays when safe and applies
                // the bbox pushdown + ST_Intersects filter and clipping (see S3Ingester).
                string query = S3Ingester.BuildLoadQuery(s3Path, actualS3Type, columnNames, extent, includeSourceProvenance, readParquetOptions, clipGeometry: clipToAoi, preserveSource: preserveSource, files: files, geometryColumn: geometryColumn, geometryIsWkb: geometryIsWkb, attributeFilter: attributeFilter, aoiPolygonWkt: aoiPolygonWkt);

                // Clear command text before setting new query to ensure clean state
                command.CommandText = string.Empty;
                command.CommandText = query;
                
                System.Diagnostics.Debug.WriteLine($"Executing data load query for {typeLabel}...");
                var loadStopwatch = Stopwatch.StartNew();
                try
                {
                    await command.ExecuteNonQueryAsync(cancellationToken);
                }
                catch (Exception ex) when (!cancellationToken.IsCancellationRequested && !UsesUnionByName(readParquetOptions))
                {
                    System.Diagnostics.Debug.WriteLine($"[{typeLabel}] Fast data load failed, retrying with union_by_name: {ex.Message}");
                    readParquetOptions = S3Ingester.S3ReadParquetOptions;
                    columnNames = await LoadS3SchemaAsync(command, s3Path, typeLabel, readParquetOptions, cancellationToken, files, geometryColumn, geometryIsWkb);
                    query = S3Ingester.BuildLoadQuery(s3Path, actualS3Type, columnNames, extent, includeSourceProvenance, readParquetOptions, clipGeometry: clipToAoi, preserveSource: preserveSource, files: files, geometryColumn: geometryColumn, geometryIsWkb: geometryIsWkb, attributeFilter: attributeFilter, aoiPolygonWkt: aoiPolygonWkt);
                    command.CommandText = query;
                    await command.ExecuteNonQueryAsync(cancellationToken);
                }
                loadStopwatch.Stop();
                System.Diagnostics.Debug.WriteLine(
                    $"[perf][ingest:{typeLabel}] s3-load read={DescribeReadOptions(readParquetOptions)} provenance={includeSourceProvenance} elapsed={FormatElapsed(loadStopwatch.Elapsed)}");

                var rowCountStopwatch = Stopwatch.StartNew();
                command.CommandText = "SELECT COUNT(*) FROM current_table";
                var count = await command.ExecuteScalarAsync(cancellationToken);
                _lastRowCount = GeoParquetSql.ToInt64(count);
                _lastSourceColumns = columnNames;
                rowCountStopwatch.Stop();
                progress?.Report($"Successfully loaded {count:N0} rows from S3");
                System.Diagnostics.Debug.WriteLine($"[{typeLabel}] Loaded {count} rows");
                System.Diagnostics.Debug.WriteLine(
                    $"[perf][ingest:{typeLabel}] row-count rows={count} provenance={includeSourceProvenance} elapsed={FormatElapsed(rowCountStopwatch.Elapsed)}");

                // Early exit for empty datasets to avoid unnecessary processing
                if (GeoParquetSql.ToInt64(count) == 0)
                {
                    progress?.Report("Dataset is empty - no features to process");
                    System.Diagnostics.Debug.WriteLine("Early exit: Dataset contains no rows");
                    return false; // Indicate no data to process
                }

                return true;
            }
            catch (Exception ex)
            {
                System.Diagnostics.Debug.WriteLine($"Query error: {ex.Message}");
                string errorDetail = ex.Message;
                if (ReleaseValidator.IsMissingFileError(errorDetail))
                    progress?.Report("ERROR: No files found at S3 path. The release may have been removed from Overture's S3 bucket.");
                else if (DuckDbNetworkErrors.IsNetworkOrProxyFailure(errorDetail))
                    progress?.Report($"ERROR: {DuckDbNetworkErrors.OvertureS3UnreachableMessage}");
                else
                    progress?.Report($"ERROR: {errorDetail}");
                throw;
            }
        }

        public Task<DatasetLoadResult> PrepareDatasetAsync(string sourceUri, string theme, string type,
            string layerName, string stagingPath, ExtentBounds extent, string compression,
            bool displayProvenance, IProgress<string> progress, CancellationToken token, IReadOnlyList<string> files = null,
            string geometryColumn = null, bool geometryIsWkb = false, string geoParquetVersion = null,
            string attributeFilter = null, string aoiPolygonWkt = null, bool clipToAoi = false)
            => _duckDb.RunAsync(async () =>
            {
                bool hasRows = files?.Count == 0 ? false : await IngestFileCoreAsync(sourceUri, extent, type, progress, token, false, true, files, geometryColumn, geometryIsWkb, attributeFilter, aoiPolygonWkt, clipToAoi);
                if (!hasRows)
                    return new DatasetLoadResult { Theme = theme, Type = type, SourceUri = sourceUri, SourceAssets = files?.ToList() ?? new(), Status = DatasetLoadStatus.Empty };

                string archive = Path.Combine(stagingPath, "_source", type + ".geoparquet");
                Directory.CreateDirectory(Path.GetDirectoryName(archive));
                using var command = _connection.CreateCommand();
                progress?.Report($"Preserving original {type} geometry, attributes and provenance...");
                var archiveStopwatch = Stopwatch.StartNew();
                command.CommandText = GeoParquetSql.BuildCopyCommand(
                    $"SELECT * EXCLUDE({GeoParquetSql.InternalGeometryTypeColumn}) FROM current_table", archive, compression, geoParquetVersion);
                await command.ExecuteNonQueryAsync(token);
                archiveStopwatch.Stop();
                System.Diagnostics.Debug.WriteLine(
                    $"[perf][ingest:{type}] source-archive rows={_lastRowCount} elapsed={FormatElapsed(archiveStopwatch.Elapsed)}");
                var displayColumns = _lastSourceColumns.Append(GeoParquetSql.InternalGeometryTypeColumn).ToList();
                var displayStopwatch = Stopwatch.StartNew();
                command.CommandText = S3Ingester.BuildDisplayTableCommand(type, displayColumns, displayProvenance);
                await command.ExecuteNonQueryAsync(token);
                displayStopwatch.Stop();
                System.Diagnostics.Debug.WriteLine(
                    $"[perf][ingest:{type}] display-table provenance={displayProvenance} elapsed={FormatElapsed(displayStopwatch.Elapsed)}");
                await ParquetExporter.CreateFeatureLayersAsync(layerName, progress, theme, type,
                    stagingPath, _outputSessionSuffix, compression, geoParquetVersion, token);
                var displayFiles = LayerManager.GetPendingLayers().Where(l => l.ActualType == type)
                    .Select(l => Path.GetRelativePath(stagingPath, l.FilePath)).ToList();
                if (displayFiles.Count == 0) throw new InvalidOperationException($"No usable geometry was exported for {type}.");
                return new DatasetLoadResult
                {
                    Theme = theme, Type = type, Status = DatasetLoadStatus.Completed,
                    RowCount = _lastRowCount, SourceUri = sourceUri, SourceAssets = files?.ToList() ?? new(),
                    SourceFile = Path.GetRelativePath(stagingPath, archive), DisplayFiles = displayFiles
                };
            }, token);

        private static bool ShouldUseFastS3Read(string s3Path)
        {
            return !string.IsNullOrWhiteSpace(s3Path) &&
                   s3Path.Contains("s3://overturemaps", StringComparison.OrdinalIgnoreCase) &&
                   s3Path.Contains("/release/", StringComparison.OrdinalIgnoreCase);
        }

        private static bool UsesUnionByName(string readParquetOptions)
        {
            return !string.IsNullOrWhiteSpace(readParquetOptions) &&
                   readParquetOptions.Contains("union_by_name", StringComparison.OrdinalIgnoreCase);
        }

        private static string DescribeReadOptions(string readParquetOptions)
        {
            return UsesUnionByName(readParquetOptions) ? "union_by_name" : "fast";
        }

        private static string FormatElapsed(TimeSpan elapsed)
        {
            return elapsed.TotalSeconds >= 1
                ? $"{elapsed.TotalSeconds:F2}s"
                : $"{elapsed.TotalMilliseconds:F0}ms";
        }

        private static async Task<List<string>> LoadS3SchemaAsync(
            DuckDBCommand command,
            string s3Path,
            string typeLabel,
            string readParquetOptions,
            CancellationToken cancellationToken, IReadOnlyList<string> files = null,
            string geometryColumn = null, bool geometryIsWkb = false)
        {
            string readExpression = S3Ingester.WrapGeometryColumn(
                S3Ingester.BuildReadParquetExpression(s3Path, readParquetOptions, files), geometryColumn, geometryIsWkb);
            string schemaQuery = $@"
                    CREATE OR REPLACE TABLE temp AS
                    SELECT * FROM {readExpression} LIMIT 0;
                ";
            command.CommandText = schemaQuery;
            System.Diagnostics.Debug.WriteLine($"Executing schema query for {typeLabel} ({DescribeReadOptions(readParquetOptions)})...");
            try
            {
                await command.ExecuteNonQueryAsync(cancellationToken);
            }
            catch (Exception ex)
            {
                System.Diagnostics.Debug.WriteLine($"Error executing schema query: {ex.Message}");
                System.Diagnostics.Debug.WriteLine($"Query that failed: {schemaQuery.Substring(0, Math.Min(300, schemaQuery.Length))}");
                throw;
            }

            command.CommandText = "DESCRIBE temp";
            var columnNames = new List<string>();
            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync())
            {
                columnNames.Add(reader.GetString(0));
            }
            System.Diagnostics.Debug.WriteLine($"Schema validated: {columnNames.Count} columns found");
            return columnNames;
        }

        /// <summary>
        /// Infer ISO 3166-1 alpha-2 country code from extent center (WGS84) for filtering address data.
        /// Returns null if extent center is not in a known bounding box. Reduces address load from global to one country.
        /// </summary>
        private static string TryGetCountryCodeFromExtent(ExtentBounds extent)
        {
            if (extent == null) return null;
            double midLon = (extent.XMin + extent.XMax) / 2.0;
            double midLat = (extent.YMin + extent.YMax) / 2.0;
            // Rough bounding boxes (lon min, lat min, lon max, lat max) for countries with large Overture address counts
            if (midLon >= -125 && midLon <= -66 && midLat >= 24 && midLat <= 50) return "US";
            if (midLon >= -141 && midLon <= -52 && midLat >= 41 && midLat <= 84) return "CA";
            if (midLon >= -118 && midLon <= -86 && midLat >= 14 && midLat <= 33) return "MX";
            if (midLon >= -75 && midLon <= -34 && midLat >= -34 && midLat <= 5) return "BR";
            if (midLon >= -5 && midLon <= 10 && midLat >= 41 && midLat <= 52) return "FR";
            if (midLon >= -10 && midLon <= 5 && midLat >= 50 && midLat <= 61) return "GB";
            if (midLon >= 6 && midLon <= 15 && midLat >= 47 && midLat <= 55) return "DE";
            if (midLon >= 10 && midLon <= 19 && midLat >= 36 && midLat <= 47) return "IT";
            if (midLon >= -4 && midLon <= 5 && midLat >= 35 && midLat <= 44) return "ES";
            if (midLon >= 124 && midLon <= 154 && midLat >= -44 && midLat <= -10) return "AU";
            if (midLon >= 165 && midLon <= 180 && midLat >= -48 && midLat <= -34) return "NZ";
            if (midLon >= -180 && midLon <= -165 && midLat >= -48 && midLat <= -34) return "NZ";
            return null;
        }

        public Task<DataTable> GetPreviewDataAsync(CancellationToken cancellationToken = default) => _duckDb.RunAsync(() => GetPreviewDataAsyncCore(cancellationToken));

        private async Task<DataTable> GetPreviewDataAsyncCore(CancellationToken cancellationToken = default)
        {
            try
            {
                using var command = _connection.CreateCommand();
                command.CommandText = "SELECT * FROM current_table LIMIT 1000";
                using var reader = await command.ExecuteReaderAsync(cancellationToken);
                var previewTable = new DataTable();
                previewTable.Load(reader);
                return previewTable;
            }
            catch (Exception ex)
            {
                throw new Exception($"Failed to get preview data: {ex.Message}", ex);
            }
        }

        /// <summary>
        /// Validates a user-supplied GeoParquet URL by reading its schema and
        /// detecting the geometry column. Throws with a user-readable message
        /// when the URL is unreadable or has no usable geometry.
        /// </summary>
        public Task<UserDataSource> ProbeUserSourceAsync(string name, string url, CancellationToken token = default)
            => _duckDb.RunAsync(async () =>
            {
                using var command = _connection.CreateCommand();
                command.CommandText = UserSourceStore.BuildProbeQuery(url);
                var columns = new List<(string Name, string Type)>();
                using (var reader = await command.ExecuteReaderAsync(token))
                {
                    while (await reader.ReadAsync())
                        columns.Add((reader.GetString(0), reader.GetString(1)));
                }
                var (geometryColumn, isWkb) = UserSourceStore.PickGeometryColumn(columns);
                if (geometryColumn == null)
                    throw new InvalidOperationException(
                        "No geometry column found. The URL must point at GeoParquet data " +
                        "(a GEOMETRY column, or WKB bytes named geometry/geom/wkb_geometry/shape).");
                return new UserDataSource { Name = name, Url = url, GeometryColumn = geometryColumn, GeometryIsWkb = isWkb };
            }, token);

        /// <summary>
        /// Gets the schema information for a GeoParquet file from S3.
        /// Returns a list of dictionaries with column_name and column_type.
        /// This method follows the Overture Maps schema conventions.
        /// </summary>
        /// <param name="s3Path">S3 path to the GeoParquet file(s)</param>
        /// <returns>List of dictionaries containing column_name and column_type</returns>
        public Task<List<Dictionary<string, object>>> GetSchemaAsync(string s3Path, CancellationToken cancellationToken = default) => _duckDb.RunAsync(() => GetSchemaAsyncCore(s3Path, cancellationToken));

        private async Task<List<Dictionary<string, object>>> GetSchemaAsyncCore(string s3Path, CancellationToken cancellationToken = default)
        {
            try
            {
                // Use the same approach as IngestFileAsync for consistency
                using var command = _connection.CreateCommand();
                command.CommandText = $@"
                    CREATE OR REPLACE TABLE temp_schema AS 
                    SELECT * FROM read_parquet('{s3Path}', {S3Ingester.S3ReadParquetOptions}) LIMIT 0;
                ";
                await command.ExecuteNonQueryAsync(cancellationToken);

                // Use ExecuteQueryAsync to get schema results
                var results = await ExecuteQueryAsyncCore("DESCRIBE temp_schema");
                
                System.Diagnostics.Debug.WriteLine($"Schema discovery: Found {results.Count} columns for {s3Path}");
                return results;
            }
            catch (Exception ex)
            {
                System.Diagnostics.Debug.WriteLine($"Error getting schema for {s3Path}: {ex.Message}");
                throw new Exception($"Failed to get schema: {DuckDbNetworkErrors.ToUserFacingMessage(ex.Message)}", ex);
            }
        }




        /// <summary>
        /// Exports the current_table to GeoParquet file(s) using DuckDB's Parquet export.
        /// All exported files are placed in a single output folder per session.
        /// </summary>
        /// <param name="layerNameBase">Base name for the layer.</param>
        /// <param name="releaseVersion">The release version (used to name the output folder).</param>
        /// <param name="progress">Progress reporter.</param>
        /// <param name="parentS3Theme">The S3 parent theme key (e.g., 'buildings').</param>
        /// <param name="actualS3Type">The specific S3 data type (e.g., 'building', 'building_part').</param>
        /// <param name="dataOutputPathRoot">The root directory where data for the current release is stored (e.g., C:\...\ProjectHome\OvertureProAddinData\Data\{ReleaseVersion})</param>
        public Task CreateFeatureLayerAsync(string layerNameBase, IProgress<string> progress, string parentS3Theme, string actualS3Type, string dataOutputPathRoot, string compression = "ZSTD", string geoParquetVersion = null, CancellationToken cancellationToken = default)
            => _duckDb.RunAsync(() => ParquetExporter.CreateFeatureLayersAsync(layerNameBase, progress, parentS3Theme, actualS3Type, dataOutputPathRoot, _outputSessionSuffix, compression, geoParquetVersion, cancellationToken), cancellationToken);

        /// <summary>
        /// After GeoParquet files are written, optionally export them into a file
        /// geodatabase with conversion.ExportFeatures. Failed exports leave the
        /// pending parquet layers unchanged so they can still be added to the map.
        /// </summary>
        public Task<FileGeodatabaseExportResult> ExportPendingLayersToFileGeodatabaseAsync(
            FileGeodatabaseOutputSettings settings,
            string dataOutputFolder,
            IProgress<string> progress = null,
            CancellationToken cancellationToken = default)
        {
            var exporter = new FileGeodatabaseExporter(new ArcGisGeoprocessingRunner());
            return exporter.ExportPendingLayersAsync(
                LayerManager.GetPendingLayers(),
                settings,
                dataOutputFolder,
                progress,
                cancellationToken);
        }

        /// <summary>
        /// Adds all pending layers to the map in optimal stacking order (polygons → lines → points)
        /// </summary>
        public Task AddAllLayersToMapAsync(IProgress<string> progress = null, Map targetMap = null, string snapshotPath = null)
            => LayerManager.AddAllLayersToMapAsync(SelectedMapStyle, SelectedCartographicProfile, progress, targetMap, snapshotPath);

/// <summary>
        /// Clears any pending layers (useful for cleanup or reset operations)
        /// </summary>
        public void ClearPendingLayers()
        {
            LayerManager.ClearPendingLayers();
        }

        /// <summary>
        /// Executes a SQL query against the current DuckDB connection and returns results
        /// </summary>
        public Task<List<Dictionary<string, object>>> ExecuteQueryAsync(string sqlQuery) => _duckDb.RunAsync(() => ExecuteQueryAsyncCore(sqlQuery));

        private async Task<List<Dictionary<string, object>>> ExecuteQueryAsyncCore(string sqlQuery)
        {
            var results = new List<Dictionary<string, object>>();

            try
            {
                using var command = _connection.CreateCommand();
                command.CommandText = sqlQuery;
                using var reader = await command.ExecuteReaderAsync();

                while (await reader.ReadAsync())
                {
                    var row = new Dictionary<string, object>();
                    for (int i = 0; i < reader.FieldCount; i++)
                    {
                        var fieldName = reader.GetName(i);
                        var value = reader.IsDBNull(i) ? null : reader.GetValue(i);
                        row[fieldName] = value;
                    }
                    results.Add(row);
                }
            }
            catch (Exception ex)
            {
                System.Diagnostics.Debug.WriteLine($"Error executing query: {ex.Message}");
                throw;
            }

            return results;
        }

        // Geocoding moved to GeocoderEngine (Phase 2c stage 2); these
        // wrappers preserve the public API for existing callers.
        public Task<List<GeocodeCandidate>> SearchAddressCandidatesAsync(string parquetGlobPath, string normalizedQuery, ExtentBounds extent = null, int maxResults = 25, CancellationToken cancellationToken = default)
            => _duckDb.RunAsync(() => _geocoder.SearchAddressCandidatesAsync(parquetGlobPath, normalizedQuery, extent, maxResults, cancellationToken), cancellationToken);

        public Task<List<GeocodeCandidate>> SearchPlaceCandidatesAsync(string parquetGlobPath, string normalizedQuery, ExtentBounds extent = null, int maxResults = 25, CancellationToken cancellationToken = default)
            => _duckDb.RunAsync(() => _geocoder.SearchPlaceCandidatesAsync(parquetGlobPath, normalizedQuery, extent, maxResults, cancellationToken), cancellationToken);

        public void Dispose()
        {
            if (_isDisposed) return;

            _duckDb?.Dispose();
            LayerManager?.ClearPendingLayers();
            _isDisposed = true;
            GC.SuppressFinalize(this);
        }

    }
}

