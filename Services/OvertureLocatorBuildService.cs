using ArcGIS.Core.Data;
using ArcGIS.Desktop.Catalog;
using ArcGIS.Desktop.Core;
using ArcGIS.Desktop.Core.Geoprocessing;
using ArcGIS.Desktop.Framework.Threading.Tasks;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDBGeoparquet.Models;
using static DuckDBGeoparquet.Models.AddinConstants;

namespace DuckDBGeoparquet.Services
{
    public class LocatorBuildMetadata
    {
        public string ReleaseFolderName { get; set; }
        public string LocatorPath { get; set; }
        public DateTime LastBuiltUtc { get; set; }
    }

    public class LocatorBuildResult
    {
        public bool Succeeded { get; set; }
        public string Message { get; set; }
        public string LocatorPath { get; set; }
    }

    public class OvertureLocatorBuildService
    {
        // Data subfolder constant is now in AddinConstants.DataSubfolder
        private const string MetadataFileName = "overture_locator_metadata.json";
        private const string DataCredit =
            "Built from Overture Maps Foundation data (https://overturemaps.org).\r\n" +
            "Addresses and places come from many open sources, some of which ask for credit.\r\n" +
            "See https://docs.overturemaps.org/attribution before you share this locator.\r\n";

        private readonly DataProcessor _dataProcessor;

        public OvertureLocatorBuildService(DataProcessor dataProcessor)
        {
            _dataProcessor = dataProcessor ?? throw new ArgumentNullException(nameof(dataProcessor));
        }

        public LocatorBuildMetadata ReadBuildMetadata()
        {
            string metadataPath = GetMetadataPath();
            if (!File.Exists(metadataPath))
            {
                return null;
            }

            try
            {
                string json = File.ReadAllText(metadataPath);
                return JsonSerializer.Deserialize<LocatorBuildMetadata>(json);
            }
            catch (Exception ex)
            {
                AddinLog.Write($"Failed to read locator metadata: {ex.Message}");
                return null;
            }
        }

        public bool IsLocatorReady()
        {
            var metadata = ReadBuildMetadata();
            if (metadata == null || string.IsNullOrWhiteSpace(metadata.LocatorPath))
            {
                return false;
            }

            return File.Exists(metadata.LocatorPath) || Directory.Exists(metadata.LocatorPath);
        }

        /// <summary>
        /// Builds one locator from the newest downloaded addresses and, when there are any,
        /// places. The previous locator is only replaced once the new one exists.
        /// </summary>
        public async Task<LocatorBuildResult> BuildAsync(IProgress<string> progress = null)
        {
            string addressSource = OvertureGeocoderService.FindNewestFile("address");
            if (addressSource == null)
                return new LocatorBuildResult { Message = "A locator needs addresses. Download Overture Addresses first." };
            string placeSource = OvertureGeocoderService.FindNewestFile("place");
            string prepared = await OvertureGeocoderService.PrepareAddressesAsync(_dataProcessor, progress, default);

            string locatorRoot = ResolveLocatorRootPath();
            string buildStamp = Timestamps.UtcStamp();
            string scratch = Path.Combine(locatorRoot, "scratch", buildStamp);
            Directory.CreateDirectory(scratch);
            try
            {
                progress?.Report("Preparing addresses and places for the locator...");
                var input = await _dataProcessor.RunWithConnectionAsync(connection =>
                    LocatorInput.WriteAsync(connection, OvertureAddressSource.BuildPreparedSelect(prepared), placeSource, scratch));

                // Create Locator reads feature classes, not GeoParquet.
                const string scratchGdbName = "locator_input.gdb";
                string scratchGdb = Path.Combine(scratch, scratchGdbName);
                var gdbResult = await RunGpToolAsync("management.CreateFileGDB", [scratch, scratchGdbName]);
                if (gdbResult.IsFailed) return Fail("Could not create a working geodatabase.", gdbResult);
                string addressPoints = Path.Combine(scratchGdb, LocatorInput.AddressTable);
                var addressResult = await RunGpToolAsync("conversion.ExportFeatures", [input.AddressFile, addressPoints]);
                if (addressResult.IsFailed) return Fail("Could not copy the addresses.", addressResult);
                string placePoints = null;
                if (input.PlaceFile != null)
                {
                    placePoints = Path.Combine(scratchGdb, LocatorInput.PlaceTable);
                    var placeResult = await RunGpToolAsync("conversion.ExportFeatures", [input.PlaceFile, placePoints]);
                    if (placeResult.IsFailed) return Fail("Could not copy the places.", placeResult);
                }

                progress?.Report("Building the locator. A county takes a few minutes...");
                string locatorPath = Path.Combine(locatorRoot, $"OvertureLocator_{buildStamp}.loc");
                string note = string.Empty;
                var fields = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                await AddFieldNamesAsync(fields, addressPoints);
                if (placePoints != null) await AddFieldNamesAsync(fields, placePoints);
                LocatorToolArguments Arguments(bool basic, bool quoteTables) => LocatorInput.BuildArguments(
                    addressPoints, basic ? null : placePoints, input.Countries, basic, quoteTables, (table, field) => fields.Contains($"{table}.{field}"));

                // Never fall back to a street-name-only locator: it finds streets, not addresses.
                IGPResult firstFailure = null;
                bool built = false;
                foreach (var (basic, quoteTables) in new[] { (false, false), (false, true), (true, false), (true, true) })
                {
                    var arguments = Arguments(basic, quoteTables);
                    var result = await CreateLocatorAsync(arguments, locatorPath);
                    if (!result.IsFailed)
                    {
                        built = true;
                        if (basic)
                            note = " It has addresses only, without units or places, because ArcGIS did not accept the full set of fields. The log has the details.";
                        break;
                    }
                    firstFailure ??= result;
                    AddinLog.Write($"Create Locator failed with field mapping {arguments.FieldMapping}: {GpMessages(result)}");
                }
                if (!built) return Fail("ArcGIS could not build the locator.", firstFailure);

                await UnregisterProjectLocatorsAsync(locatorRoot);
                CleanupOldLocators(locatorRoot, locatorPath);
                var metadata = new LocatorBuildMetadata
                {
                    ReleaseFolderName = OvertureGeocoderService.FindNewestRelease("address"),
                    LocatorPath = locatorPath,
                    LastBuiltUtc = DateTime.UtcNow
                };
                File.WriteAllText(GetMetadataPath(), JsonSerializer.Serialize(metadata, new JsonSerializerOptions { WriteIndented = true }));

                // Registered locators are the ones Pro's Locate pane and LocatorManager search.
                if (!await RegisterAsync(locatorPath))
                    note += " Add it to the project from the Catalog pane to use it for searches.";
                return new LocatorBuildResult { Succeeded = true, LocatorPath = locatorPath, Message = "Locator built." + note };
            }
            finally
            {
                TryDeleteFolder(scratch);
            }
        }

        private static Task<IGPResult> CreateLocatorAsync(LocatorToolArguments arguments, string locatorPath) =>
            RunGpToolAsync("geocoding.CreateLocator",
                [arguments.Country, arguments.PrimaryTables, arguments.FieldMapping, locatorPath, arguments.Language]);

        private static Task AddFieldNamesAsync(HashSet<string> names, string featureClassPath) => QueuedTask.Run(() =>
        {
            string table = Path.GetFileName(featureClassPath);
            using var geodatabase = new Geodatabase(new FileGeodatabaseConnectionPath(new Uri(Path.GetDirectoryName(featureClassPath))));
            using var definition = geodatabase.GetDefinition<FeatureClassDefinition>(table);
            foreach (var field in definition.GetFields()) names.Add($"{table}.{field.Name}");
        });

        private static async Task<bool> RegisterAsync(string locatorPath)
        {
            try
            {
                return await QueuedTask.Run(() =>
                    ItemFactory.Instance.Create(locatorPath) is IProjectItem item && Project.Current.AddItem(item));
            }
            catch (Exception ex)
            {
                AddinLog.Write($"Could not add the locator to the project: {ex.Message}");
                return false;
            }
        }

        /// <summary>
        /// Saves the built locator where the user wants to keep it: a .loc copy to use in any
        /// project, or a .gcpk package to share. Returns the saved path.
        /// </summary>
        public async Task<string> SaveLocatorAsync(string targetPath)
        {
            var metadata = ReadBuildMetadata();
            if (metadata == null || !IsLocatorReady())
                throw new InvalidOperationException("Build the locator first.");

            // The add-in replaces its own locator folder on every build.
            string root = Path.TrimEndingDirectorySeparator(Path.GetFullPath(ResolveLocatorRootPath())) + Path.DirectorySeparatorChar;
            if (Path.GetFullPath(targetPath).StartsWith(root, StringComparison.OrdinalIgnoreCase))
                throw new InvalidOperationException("Pick another folder. The add-in's own Locators folder is replaced by each build.");

            if (Path.GetExtension(targetPath).Equals(".gcpk", StringComparison.OrdinalIgnoreCase))
            {
                var result = await RunGpToolAsync("management.PackageLocator",
                    [metadata.LocatorPath, targetPath, "", "", DataCredit.ReplaceLineEndings(" ").Trim(), "Overture Maps, addresses, places, locator"]);
                if (result.IsFailed) throw new InvalidOperationException($"ArcGIS could not package the locator. {GpMessages(result)}");
                return targetPath;
            }
            await Task.Run(() => LocatorInput.CopyLocator(metadata.LocatorPath, targetPath, DataCredit));
            return targetPath;
        }

        private static string GpMessages(IGPResult result) =>
            result == null ? string.Empty : string.Join(" | ", result.Messages.Select(m => m.Text));

        private static LocatorBuildResult Fail(string message, IGPResult result)
        {
            string gpMessages = result == null ? string.Empty : string.Join(Environment.NewLine, result.Messages.Select(m => m.Text));
            return new LocatorBuildResult
            {
                Succeeded = false,
                Message = $"{message}{(string.IsNullOrWhiteSpace(gpMessages) ? string.Empty : $"{Environment.NewLine}{gpMessages}")}"
            };
        }

        /// <summary>
        /// Unregisters this add-in's previously built locators (any locator
        /// project item under <paramref name="locatorRoot"/>) so the files
        /// they reference are released and can be cleaned up.
        /// </summary>
        private static async Task UnregisterProjectLocatorsAsync(string locatorRoot)
        {
            try
            {
                string rootFull = Path.GetFullPath(locatorRoot);
                await QueuedTask.Run(() =>
                {
                    foreach (var item in Project.Current.GetItems<LocatorsConnectionProjectItem>().ToList())
                    {
                        if (string.IsNullOrWhiteSpace(item.Path))
                        {
                            continue;
                        }
                        if (Path.GetFullPath(item.Path).StartsWith(rootFull, StringComparison.OrdinalIgnoreCase))
                        {
                            Project.Current.RemoveItem(item as IProjectItem);
                        }
                    }
                });
            }
            catch (Exception ex)
            {
                AddinLog.Write($"Unregister project locators skipped: {ex.Message}");
            }
        }

        /// <summary>
        /// Deletes earlier builds. Files still locked by Pro are left for the next build, and
        /// anything the add-in did not build itself is left alone.
        /// </summary>
        private static void CleanupOldLocators(string locatorRoot, string currentLocator)
        {
            string current = Path.GetFileNameWithoutExtension(currentLocator);
            foreach (string file in Directory.EnumerateFiles(locatorRoot))
            {
                string name = Path.GetFileName(file);
                if (LocatorInput.IsBuildOutput(name) && !name.StartsWith(current, StringComparison.OrdinalIgnoreCase))
                    TryDeleteFile(file);
            }
            string scratchRoot = Path.Combine(locatorRoot, "scratch");
            string currentScratch = Timestamps.StampFormat.Length <= current.Length ? current[^Timestamps.StampFormat.Length..] : current;
            foreach (string folder in Directory.EnumerateDirectories(scratchRoot).Where(f => Path.GetFileName(f) != currentScratch))
                TryDeleteFolder(folder);
        }

        private static void TryDeleteFolder(string path)
        {
            try { if (Directory.Exists(path)) Directory.Delete(path, true); }
            catch (Exception ex) { AddinLog.Write($"Leaving locked folder {path}: {ex.Message}"); }
        }

        private static void TryDeleteFile(string path)
        {
            try { if (File.Exists(path)) File.Delete(path); }
            catch (Exception ex) { AddinLog.Write($"Leaving locked file {path}: {ex.Message}"); }
        }

        private static async Task<IGPResult> RunGpToolAsync(string toolName, IEnumerable<object> values)
        {
            return await QueuedTask.Run(async () =>
            {
                var parameters = Geoprocessing.MakeValueArray(values.ToArray());
                var environment = Geoprocessing.MakeEnvironmentArray(overwriteoutput: true);
                // GPExecuteToolFlags.Default adds tool outputs to the active
                // map: the scratch feature classes would appear as
                // layers AND hold locks on the scratch geodatabase, breaking
                // every subsequent rebuild.
                return await Geoprocessing.ExecuteToolAsync(
                    toolName,
                    parameters,
                    environment,
                    flags: GPExecuteToolFlags.None);
            });
        }

        private static string ResolveLocatorRootPath()
        {
            string root = ProjectDataLocator.GetProjectRoot()
                ?? Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData);
            return Path.Combine(root, DataSubfolder, "Locators");
        }

        private static string GetMetadataPath()
        {
            string locatorRoot = ResolveLocatorRootPath();
            Directory.CreateDirectory(locatorRoot);
            return Path.Combine(locatorRoot, MetadataFileName);
        }
    }
}
