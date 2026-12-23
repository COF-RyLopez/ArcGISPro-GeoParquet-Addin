using ArcGIS.Desktop.Core;
using ArcGIS.Desktop.Framework;
using ArcGIS.Desktop.Framework.Threading.Tasks;
using ArcGIS.Desktop.Mapping;
using DuckDBGeoparquet.Services;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using System.Windows.Input;

namespace DuckDBGeoparquet.Views
{
    /// <summary>
    /// The Storage section under Save options. It replaced the old Cache tab,
    /// which only showed ArcGIS Pro's own Parquet cache and never pruned the
    /// add-in's download snapshots (the part that actually grows).
    /// </summary>
    internal partial class WizardDockpaneViewModel
    {
        private string _downloadsStorageText = "Open this section to measure downloads.";
        public string DownloadsStorageText
        {
            get => _downloadsStorageText;
            set => SetProperty(ref _downloadsStorageText, value);
        }

        private string _proParquetCacheText = "";
        public string ProParquetCacheText
        {
            get => _proParquetCacheText;
            set => SetProperty(ref _proParquetCacheText, value);
        }

        public bool IsProParquetCacheVisible => ArcGISProVersionHelper.IsPro36OrLater;

        private bool _isStorageExpanded;
        /// <summary>Measuring walks the data folders, so it runs when the section opens, not at start-up.</summary>
        public bool IsStorageExpanded
        {
            get => _isStorageExpanded;
            set
            {
                if (SetProperty(ref _isStorageExpanded, value) && value)
                    _ = RefreshStorageAsync();
            }
        }

        private bool _isStorageBusy;
        public bool IsStorageBusy
        {
            get => _isStorageBusy;
            private set
            {
                if (SetProperty(ref _isStorageBusy, value))
                    System.Windows.Input.CommandManager.InvalidateRequerySuggested();
            }
        }

        public ICommand RemoveOldDownloadsCommand { get; private set; }
        public ICommand ClearCacheCommand { get; private set; }

        private void InitializeStorageCommands()
        {
            RemoveOldDownloadsCommand = new RelayCommand(async () => await RemoveOldDownloadsAsync(), () => !IsStorageBusy && !IsWorking);
            ClearCacheCommand = new RelayCommand(async () => await ClearProParquetCacheAsync(),
                () => ArcGISProVersionHelper.IsPro36OrLater && !IsStorageBusy);
        }

        private IReadOnlyList<string> StorageRoots()
        {
            var roots = new List<string> { Path.Combine(DeterminedDefaultMfcBasePath, "Data") };
            if (!string.IsNullOrWhiteSpace(DataOutputPath)) roots.Add(DataOutputPath);
            return roots;
        }

        private async Task RefreshStorageAsync()
        {
            if (IsStorageBusy) return;
            IsStorageBusy = true;
            DownloadsStorageText = "Measuring downloads…";
            try
            {
                var roots = StorageRoots();
                var (snapshots, cacheText) = await Task.Run(() =>
                {
                    DownloadStorage.RemoveEmptyLeftovers(roots);
                    var found = DownloadStorage.FindSnapshots(roots);
                    string cache = ArcGISProVersionHelper.IsPro36OrLater
                        ? $"ArcGIS Pro Parquet cache: {CacheManager.GetCacheSizeString()} in {CacheManager.GetCacheDirectory()}"
                        : "";
                    return (found, cache);
                });
                var plan = await BuildCleanupPlanAsync(snapshots);
                long total = snapshots.Sum(s => s.Bytes);
                string text = snapshots.Count == 0
                    ? "Downloads: none yet."
                    : $"Downloads: {DownloadStorage.FormatBytes(total)} in {snapshots.Count} download{(snapshots.Count == 1 ? "" : "s")}.";
                if (plan.Remove.Count > 0)
                    text += $" {plan.Remove.Count} older repeat{(plan.Remove.Count == 1 ? "" : "s")} ({DownloadStorage.FormatBytes(plan.BytesFreed)}) can be removed.";
                else if (snapshots.Count > 0)
                    text += " Nothing old to remove.";
                DownloadsStorageText = text;
                ProParquetCacheText = cacheText;
            }
            catch (Exception ex)
            {
                AddinLog.Write($"Storage refresh failed: {ex.Message}");
                DownloadsStorageText = $"Could not measure downloads: {ex.Message}";
            }
            finally
            {
                IsStorageBusy = false;
            }
        }

        private async Task<StorageCleanupPlan> BuildCleanupPlanAsync(IReadOnlyList<StoredSnapshot> snapshots)
        {
            var inUse = await QueuedTask.Run(() => CollectProjectDataPaths());
            string connections = Path.Combine(DeterminedDefaultMfcBasePath, "Connections");
            return await Task.Run(() =>
            {
                var texts = new List<string>();
                IReadOnlyList<string> mfcSources;
                try
                {
                    mfcSources = MfcReferenceStore.SourceFoldersInUse(MfcReferenceStore.DefaultPath);
                    if (Directory.Exists(connections))
                        foreach (var mfc in Directory.EnumerateFiles(connections, "*.mfc", SearchOption.AllDirectories))
                            texts.Add(File.ReadAllText(mfc));
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or System.Text.Json.JsonException)
                {
                    // Without knowing what the MFCs read, deleting anything is a guess.
                    AddinLog.Write($"Storage: keeping every download because a saved MFC could not be checked: {ex.Message}");
                    return new StorageCleanupPlan(Array.Empty<StoredSnapshot>(), snapshots);
                }
                return DownloadStorage.PlanCleanup(snapshots, inUse, texts, mfcSources);
            });
        }

        /// <summary>Every file path a layer or table in any map of the open project reads from. Runs on the MCT.</summary>
        private static List<string> CollectProjectDataPaths()
        {
            var paths = new List<string>();
            var project = Project.Current;
            if (project == null) return paths;
            foreach (var map in project.GetItems<MapProjectItem>().Select(i => i.GetMap()).Where(m => m != null))
            {
                foreach (var layer in map.GetLayersAsFlattenedList().OfType<FeatureLayer>())
                {
                    try
                    {
                        using var fc = layer.GetFeatureClass();
                        var uri = fc?.GetPath();
                        if (uri != null && uri.IsFile) paths.Add(uri.LocalPath);
                    }
                    catch (Exception ex) { AddinLog.Write($"Storage: skipped layer {layer.Name}: {ex.Message}"); }
                }
                foreach (var table in map.GetStandaloneTablesAsFlattenedList().OfType<StandaloneTable>())
                {
                    try
                    {
                        using var t = table.GetTable();
                        var uri = t?.GetPath();
                        if (uri != null && uri.IsFile) paths.Add(uri.LocalPath);
                    }
                    catch (Exception ex) { AddinLog.Write($"Storage: skipped table {table.Name}: {ex.Message}"); }
                }
            }
            return paths;
        }

        private async Task RemoveOldDownloadsAsync()
        {
            if (IsStorageBusy) return;
            IsStorageBusy = true;
            try
            {
                var roots = StorageRoots();
                var snapshots = await Task.Run(() => DownloadStorage.FindSnapshots(roots));
                var plan = await BuildCleanupPlanAsync(snapshots);
                if (plan.Remove.Count == 0)
                {
                    ArcGIS.Desktop.Framework.Dialogs.MessageBox.Show(
                        "Nothing to remove. The add-in keeps each folder's current download, the newest download of each area, filter and data set, anything a layer in this project or an MFC made with this add-in uses, and downloads made with older versions of the add-in.",
                        "Remove old downloads", System.Windows.MessageBoxButton.OK, System.Windows.MessageBoxImage.Information);
                    return;
                }

                var message = new StringBuilder();
                message.AppendLine($"Remove {plan.Remove.Count} older download{(plan.Remove.Count == 1 ? "" : "s")} and free {DownloadStorage.FormatBytes(plan.BytesFreed)}?");
                message.AppendLine();
                foreach (var s in plan.Remove.Take(10))
                    message.AppendLine($"• {DownloadSnapshot.DescribeFolder(Path.GetFileName(s.Path))} ({DownloadStorage.FormatBytes(s.Bytes)})");
                if (plan.Remove.Count > 10) message.AppendLine($"• and {plan.Remove.Count - 10} more");
                message.AppendLine();
                message.Append("Each one has a newer download of the same area, filter and data. Current downloads, and anything this project's layers or an MFC made with this add-in use, are kept. This cannot be undone.");

                var answer = ArcGIS.Desktop.Framework.Dialogs.MessageBox.Show(message.ToString(), "Remove old downloads",
                    System.Windows.MessageBoxButton.YesNo, System.Windows.MessageBoxImage.Warning);
                if (answer != System.Windows.MessageBoxResult.Yes) return;

                var failed = await Task.Run(() => DownloadStorage.Remove(plan));
                int removed = plan.Remove.Count - failed.Count;
                AddToLog($"Removed {removed} old download{(removed == 1 ? "" : "s")}.");
                if (plan.Remove.Any(s => !failed.Contains(s.Path) && Directory.Exists(s.Path)))
                    AddToLog("Some empty folders are still in use. The add-in removes them the next time Storage refreshes after they are released.");
                if (failed.Count > 0)
                    ArcGIS.Desktop.Framework.Dialogs.MessageBox.Show(
                        $"{failed.Count} download{(failed.Count == 1 ? "" : "s")} could not be removed, usually because ArcGIS Pro has a file open. Close the layer or restart Pro and try again.",
                        "Remove old downloads", System.Windows.MessageBoxButton.OK, System.Windows.MessageBoxImage.Warning);
            }
            catch (Exception ex)
            {
                UiErrors.Show("Remove old downloads", "Could not remove old downloads.", ex);
            }
            finally
            {
                IsStorageBusy = false;
            }
            await RefreshStorageAsync();
        }

        private async Task ClearProParquetCacheAsync()
        {
            var answer = ArcGIS.Desktop.Framework.Dialogs.MessageBox.Show(
                $"Delete ArcGIS Pro's cached Parquet files ({CacheManager.GetCacheSizeString()})?\n\nPro rebuilds this cache the next time it reads a Parquet layer, so the first draw may be slower. Your downloads are not touched.",
                "Clear ArcGIS Pro Parquet cache", System.Windows.MessageBoxButton.YesNo, System.Windows.MessageBoxImage.Warning);
            if (answer != System.Windows.MessageBoxResult.Yes) return;

            bool ok = await Task.Run(() => CacheManager.ClearCache());
            if (!ok)
                ArcGIS.Desktop.Framework.Dialogs.MessageBox.Show(
                    "Some cached files could not be deleted because ArcGIS Pro is using them. Restart Pro and try again.",
                    "Clear ArcGIS Pro Parquet cache", System.Windows.MessageBoxButton.OK, System.Windows.MessageBoxImage.Warning);
            await RefreshStorageAsync();
        }
    }
}
