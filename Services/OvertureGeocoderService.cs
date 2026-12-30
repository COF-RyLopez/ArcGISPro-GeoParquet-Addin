using ArcGIS.Core.Geometry;
using ArcGIS.Desktop.Core;
using ArcGIS.Desktop.Mapping;
using DuckDBGeoparquet.Models;
using static DuckDBGeoparquet.Models.AddinConstants;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace DuckDBGeoparquet.Services
{
    public class OvertureGeocoderService : IDisposable
    {
        // Data subfolder constant is now in AddinConstants.DataSubfolder
        private readonly DataProcessor _dataProcessor;
        private readonly OvertureLocatorBuildService _locatorBuildService;
        private bool _isInitialized;
        public bool PreferLocatorSearch { get; set; }

        public OvertureGeocoderService()
        {
            _dataProcessor = new DataProcessor();
            _locatorBuildService = new OvertureLocatorBuildService(_dataProcessor);
        }

        public async Task InitializeAsync()
        {
            if (_isInitialized)
            {
                return;
            }

            await _dataProcessor.InitializeDuckDBAsync();
            _isInitialized = true;
        }

        public async Task<List<GeocodeCandidate>> SearchAsync(string query, Envelope searchExtent = null, int maxResults = 25, CancellationToken cancellationToken = default)
        {
            await InitializeAsync();

            string normalizedQuery = GeocodeTextNormalizer.NormalizeForSearch(query);
            if (string.IsNullOrWhiteSpace(normalizedQuery))
            {
                return [];
            }

            if (PreferLocatorSearch && IsLocatorReady())
            {
                var locatorCandidates = await TryLocatorSearchAsync(query, searchExtent, maxResults);
                if (locatorCandidates.Count > 0)
                {
                    return locatorCandidates;
                }
                // No locator hits — fall through to the local DuckDB search.
            }

            string addressParquetGlob = ResolveParquetGlobPath("address");
            string placeParquetGlob = ResolveParquetGlobPath("place");
            if (string.IsNullOrWhiteSpace(addressParquetGlob) && string.IsNullOrWhiteSpace(placeParquetGlob))
            {
                return [];
            }

            int perSourceLimit = Math.Max(maxResults, 25);
            var merged = new List<GeocodeCandidate>();

            // The text search below needs the words as Overture spells them. The matcher also knows
            // "Avenue" from "Ave" and an address written with its city, state and ZIP.
            var match = await MatchOneAsync(query, cancellationToken);
            if (match != null) merged.Add(match);

            if (!string.IsNullOrWhiteSpace(addressParquetGlob))
            {
                var addressCandidates = await _dataProcessor.SearchAddressCandidatesAsync(addressParquetGlob, normalizedQuery, searchExtent == null ? null : new ExtentBounds(searchExtent.XMin, searchExtent.YMin, searchExtent.XMax, searchExtent.YMax), perSourceLimit, cancellationToken);
                merged.AddRange(addressCandidates);
            }

            if (!string.IsNullOrWhiteSpace(placeParquetGlob))
            {
                var placeCandidates = await _dataProcessor.SearchPlaceCandidatesAsync(placeParquetGlob, normalizedQuery, searchExtent == null ? null : new ExtentBounds(searchExtent.XMin, searchExtent.YMin, searchExtent.XMax, searchExtent.YMax), perSourceLimit, cancellationToken);
                merged.AddRange(placeCandidates);
            }

            return merged
                .OrderByDescending(c => c.Score)
                .ThenBy(c => c.DisplayLabel, StringComparer.OrdinalIgnoreCase)
                .DistinctBy(c => (c.SourceType, c.Longitude, c.Latitude, c.SourceType == "Address" ? "" : c.DisplayLabel))
                .Take(Math.Clamp(maxResults, 1, 100))
                .ToList();
        }

        private async Task<GeocodeCandidate> MatchOneAsync(string query, CancellationToken token)
        {
            string file = FindNewestFile("address");
            if (file == null) return null;
            var matches = await _dataProcessor.RunWithConnectionAsync(async connection =>
            {
                string prepared = PreparedAddressPath(file);
                string sql = File.Exists(prepared)
                    ? OvertureAddressSource.BuildPreparedSelect(prepared)
                    : OvertureAddressSource.BuildSelect(file, await OvertureAddressSource.ReadColumnsAsync(connection, file, token));
                return await AddressMatcher.MatchAsync(connection, sql, [new AddressInput(query)], token);
            }, token);
            var match = matches[0];
            if (match.Address == null) return null;
            bool matched = match.Status == AddressMatchStatus.Matched;
            return new GeocodeCandidate
            {
                DisplayLabel = match.Address.Label,
                Longitude = match.Address.Longitude,
                Latitude = match.Address.Latitude,
                SourceType = "Address",
                MatchTier = matched ? "exact" : "token",
                ConfidenceTier = matched ? "High" : "Low",
                Score = matched ? 400 : 165
            };
        }

        public Task<GeocodeInputTable> ReadInputTableAsync(string path, CancellationToken token = default)
            => _dataProcessor.RunWithConnectionAsync(connection => GeocodeFileReader.ReadAsync(connection, path, token), token);

        /// <summary>Matches every row of a table to the newest downloaded addresses.</summary>
        public async Task<IReadOnlyList<AddressMatch>> MatchTableAsync(GeocodeInputTable table, IProgress<string> progress = null, CancellationToken token = default)
        {
            string prepared = await PrepareAddressesAsync(_dataProcessor, progress, token);
            progress?.Report($"Matching {table.Rows.Count:N0} rows...");
            var inputs = Enumerable.Range(0, table.Rows.Count).Select(table.GetAddress).ToList();
            return await _dataProcessor.RunWithConnectionAsync(connection =>
                AddressMatcher.MatchAsync(connection, OvertureAddressSource.BuildPreparedSelect(prepared), inputs, token), token);
        }

        /// <summary>Writes a geocoded table to a new layer in the project. Returns the layer name.</summary>
        public async Task<string> SaveTableAsync(GeocodeInputTable table, IReadOnlyList<AddressMatch> matches, string layerName)
        {
            string scratch = Path.Combine(Path.GetTempPath(), $"overture_geocode_{Guid.NewGuid():N}");
            Directory.CreateDirectory(scratch);
            try
            {
                string geodatabase = Path.Combine(scratch, "geocode.gdb");
                await _dataProcessor.RunWithConnectionAsync(async connection =>
                {
                    await GeocodeOutput.WriteAsync(connection, table, matches, geodatabase);
                    return true;
                });
                await GeocodeResultWriter.CopyToProjectAsync(geodatabase, layerName, matches.Count);
                return layerName;
            }
            finally
            {
                try { Directory.Delete(scratch, true); }
                catch (Exception ex) { AddinLog.Write($"Leaving {scratch}: {ex.Message}"); }
            }
        }

        // One prepared file per downloaded file; the time stamp covers old folders that were overwritten in place.
        private static string PreparedAddressPath(string addressFile)
        {
            string folder = Path.GetDirectoryName(Path.GetDirectoryName(addressFile));
            string sample = addressFile.Contains('*') ? Path.GetDirectoryName(addressFile) : addressFile;
            return Path.Combine(ProjectDataLocator.GetAddinDataBase(), "Geocoding",
                $"addresses_{Path.GetFileName(folder)}_{File.GetLastWriteTimeUtc(sample).Ticks:x}.parquet");
        }

        /// <summary>
        /// The newest downloaded addresses with missing cities filled in from Overture's city
        /// boundaries. Done once per download, then reused. Without a connection to Overture the
        /// cities stay empty and the next call tries again.
        /// </summary>
        internal static async Task<string> PrepareAddressesAsync(DataProcessor dataProcessor, IProgress<string> progress, CancellationToken token)
        {
            string source = FindNewestFile("address")
                ?? throw new InvalidOperationException("This project has no downloaded addresses. Download Overture Addresses first.");
            string prepared = PreparedAddressPath(source);
            if (File.Exists(prepared)) return prepared;

            string folder = Path.GetDirectoryName(prepared);
            Directory.CreateDirectory(folder);
            string temporary = Path.Combine(folder, $"preparing_{Guid.NewGuid():N}.parquet");
            async Task<string> FindDivisionAreasAsync() =>
                OvertureAddressSource.DivisionAreasPath((await new OvertureReleaseDiscovery().GetLatestAsync(token: token).ConfigureAwait(false)).Release);
            Task Write(Func<Task<string>> boundaries) => dataProcessor.RunWithConnectionAsync(async connection =>
            {
                // The proxy may have changed in Settings since this pane opened.
                if (boundaries != null) await dataProcessor.ApplySessionSettingsAsync(token);
                await OvertureAddressSource.PrepareAsync(connection, source, boundaries, temporary, token);
                return true;
            }, token);

            progress?.Report("Preparing the downloaded addresses. This happens once per download...");
            try
            {
                try
                {
                    await Write(FindDivisionAreasAsync);
                }
                catch (Exception ex) when (!token.IsCancellationRequested)
                {
                    AddinLog.Write($"City boundaries were not available, so missing cities stay empty: {ex.Message}");
                    progress?.Report("Overture's city boundaries can't be reached. Continuing without them...");
                    prepared = Path.Combine(folder, "addresses_without_boundaries.parquet");
                    await Write(null);
                }
                File.Move(temporary, prepared, overwrite: true);
            }
            finally
            {
                if (File.Exists(temporary)) File.Delete(temporary);
            }

            foreach (string old in Directory.EnumerateFiles(folder, "addresses_*.parquet").Where(f => !f.Equals(prepared, StringComparison.OrdinalIgnoreCase)))
            {
                try { File.Delete(old); }
                catch (IOException ex) { AddinLog.Write($"Leaving {old}: {ex.Message}"); }
            }
            return prepared;
        }

        /// <summary>Copies the built locator, or packages it when <paramref name="targetPath"/> ends in .gcpk.</summary>
        public Task<string> SaveLocatorAsync(string targetPath) => _locatorBuildService.SaveLocatorAsync(targetPath);

        public bool IsLocatorReady()
        {
            return _locatorBuildService.IsLocatorReady();
        }

        public LocatorBuildMetadata GetLocatorMetadata()
        {
            return _locatorBuildService.ReadBuildMetadata();
        }

        public async Task<LocatorBuildResult> BuildLocatorAsync(IProgress<string> progress = null)
        {
            await InitializeAsync();
            return await _locatorBuildService.BuildAsync(progress);
        }

        /// <summary>
        /// Searches the map's registered locator providers (including the
        /// built hybrid locator) via LocatorManager.GeocodeAsync. Returns an
        /// empty list on any failure so callers fall back to the local
        /// DuckDB search.
        /// </summary>
        private static async Task<List<GeocodeCandidate>> TryLocatorSearchAsync(string query, Envelope searchExtent, int maxResults)
        {
            var candidates = new List<GeocodeCandidate>();
            try
            {
                var mapView = Views.ActiveMapResolver.GetMapView();
                if (mapView == null)
                {
                    return candidates;
                }

                var results = await mapView.LocatorManager.GeocodeAsync(query.Trim(), false, false);
                if (results == null)
                {
                    return candidates;
                }

                foreach (var result in results)
                {
                    var location = result.DisplayLocation;
                    if (location == null)
                    {
                        continue;
                    }

                    MapPoint wgsPoint = location;
                    if (location.SpatialReference != null && location.SpatialReference.Wkid != 4326)
                    {
                        wgsPoint = GeometryEngine.Instance.Project(location, SpatialReferences.WGS84) as MapPoint ?? location;
                    }

                    if (searchExtent != null &&
                        (wgsPoint.X < searchExtent.XMin || wgsPoint.X > searchExtent.XMax ||
                         wgsPoint.Y < searchExtent.YMin || wgsPoint.Y > searchExtent.YMax))
                    {
                        continue;
                    }

                    int score = (int)Math.Round(result.Score);
                    candidates.Add(new GeocodeCandidate
                    {
                        DisplayLabel = result.Label,
                        Longitude = wgsPoint.X,
                        Latitude = wgsPoint.Y,
                        SourceType = "Locator",
                        MatchTier = "locator",
                        Score = score,
                        ConfidenceTier = score >= 90 ? "High" : score >= 75 ? "Medium" : "Low"
                    });
                }
            }
            catch (Exception ex)
            {
                AddinLog.Write($"Locator search failed; falling back to local search: {ex.Message}");
            }

            return candidates
                .OrderByDescending(c => c.Score)
                .Take(Math.Clamp(maxResults, 1, 100))
                .ToList();
        }

        /// <summary>Whether this project has downloaded addresses or places to search. Reads folders; call it off the UI thread.</summary>
        public static bool HasSearchableData() =>
            ResolveParquetGlobPath("address") != null || ResolveParquetGlobPath("place") != null;

        /// <summary>
        /// Newest download that has this type, so Addresses and Places can come from
        /// different downloads and a later download without one doesn't hide it.
        /// </summary>
        private static string FindNewestFolder(string dataType)
        {
            string dataRoot = ResolveDataRootPath();
            if (string.IsNullOrWhiteSpace(dataRoot)) return null;
            return OvertureDataPaths.FindNewestFolderContaining(dataRoot, folder =>
            {
                string dir = Path.Combine(folder, dataType);
                return Directory.Exists(dir) && Directory.EnumerateFiles(dir, "*.parquet").Any();
            }, allowPlainRoot: false, downloadFolder: ProjectDataLocator.GetCustomDownloadFolder());
        }

        /// <summary>The newest downloaded file of a type, preferring the original over the display copy.</summary>
        internal static string FindNewestFile(string dataType)
        {
            string folder = FindNewestFolder(dataType);
            return folder == null ? null : OvertureAddressSource.FindFile(folder, dataType);
        }

        internal static string FindNewestRelease(string dataType)
        {
            string folder = FindNewestFolder(dataType);
            return folder == null ? null : DownloadSnapshot.ReadRelease(folder);
        }

        private static string ResolveParquetGlobPath(string dataType)
        {
            string folder = FindNewestFolder(dataType);
            return folder == null ? null : Path.Combine(folder, dataType, "*.parquet");
        }

        private static string ResolveDataRootPath()
        {
            // Shared project-root lookup; the geocoder treats "no project" as null
            // (skip geocoding) rather than falling back to MyDocuments.
            string root = ProjectDataLocator.GetProjectRoot();
            return root == null ? null : Path.Combine(root, DataSubfolder, "Data");
        }

        public void Dispose()
        {
            GC.SuppressFinalize(this);
            _dataProcessor.Dispose();
        }
    }
}
