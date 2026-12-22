using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;

namespace DuckDBGeoparquet.Services
{
    /// <summary>One committed download folder (it holds a snapshot.json manifest).</summary>
    public sealed record StoredSnapshot(string Path, string ParentFolder, DateTime CreatedUtc, long Bytes, string GroupKey);

    /// <summary>What "Remove old downloads" would delete and keep.</summary>
    public sealed record StorageCleanupPlan(IReadOnlyList<StoredSnapshot> Remove, IReadOnlyList<StoredSnapshot> Keep)
    {
        public long BytesFreed => Remove.Sum(s => s.Bytes);
    }

    /// <summary>
    /// Finds and prunes old download snapshots. ArcGIS-free so the keep rules
    /// are unit-tested. A snapshot is kept when any of these hold:
    /// it is the folder's current snapshot (current-snapshot.json), it is the
    /// newest download of the same provider, area, filter and datasets, a path in
    /// use by the open project points inside it, or an MFC was built from it.
    /// Downloads that did not record their filter and polygon are always kept.
    /// A folder whose pointer cannot be read keeps everything. Folders without snapshot.json (older add-in
    /// versions, user files) are never touched.
    /// </summary>
    public static class DownloadStorage
    {
        private const int MaxDepth = 4;

        public static IReadOnlyList<StoredSnapshot> FindSnapshots(IEnumerable<string> roots)
        {
            var found = new Dictionary<string, StoredSnapshot>(StringComparer.OrdinalIgnoreCase);
            foreach (var root in (roots ?? Enumerable.Empty<string>()).Where(r => !string.IsNullOrWhiteSpace(r)))
            {
                string full;
                try { full = System.IO.Path.GetFullPath(root); } catch { continue; }
                if (Directory.Exists(full)) Walk(full, 0, found);
            }
            return found.Values.OrderBy(s => s.Path, StringComparer.OrdinalIgnoreCase).ToList();
        }

        private static void Walk(string dir, int depth, Dictionary<string, StoredSnapshot> found)
        {
            if (File.Exists(System.IO.Path.Combine(dir, DownloadSnapshot.ManifestName)))
            {
                if (!found.ContainsKey(dir)) found[dir] = Describe(dir);
                return; // never look inside a snapshot
            }
            if (depth >= MaxDepth) return;
            IEnumerable<string> children;
            try { children = Directory.EnumerateDirectories(dir).ToList(); }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { return; }
            foreach (var child in children)
            {
                if (System.IO.Path.GetFileName(child).StartsWith(".", StringComparison.Ordinal)) continue;
                Walk(child, depth + 1, found);
            }
        }

        private static StoredSnapshot Describe(string dir)
        {
            string parent = System.IO.Path.GetDirectoryName(dir);
            DateTime created = Directory.GetLastWriteTimeUtc(dir);
            string key = dir; // unknown content: a group of its own, so it is always kept
            try
            {
                var manifest = JsonSerializer.Deserialize<SnapshotManifest>(
                    File.ReadAllText(System.IO.Path.Combine(dir, DownloadSnapshot.ManifestName)));
                if (manifest != null)
                {
                    created = manifest.CreatedUtc;
                }
                if (manifest?.ClipToArea != null)
                {
                    string provider = System.IO.Path.GetFileName(dir).Split('_')[0];
                    string area = manifest.Area == null ? "none"
                        : FormattableString.Invariant($"{manifest.Area.XMin:F5},{manifest.Area.YMin:F5},{manifest.Area.XMax:F5},{manifest.Area.YMax:F5}");
                    string datasets = string.Join(",", (manifest.Datasets ?? new())
                        .Select(d => $"{d.Type}@{d.SourceUri}").OrderBy(t => t, StringComparer.Ordinal));
                    // Case matters in filters and URLs, so the key is not lowercased.
                    key = JsonSerializer.Serialize(new[] { parent, provider, area, datasets, manifest.AttributeFilter,
                        manifest.AreaPolygonSha256, manifest.ClipToArea.ToString() });
                }
            }
            catch (Exception ex) when (ex is IOException or JsonException or UnauthorizedAccessException) { }
            return new StoredSnapshot(dir, parent, created, DirectorySize(dir), key);
        }

        public static long DirectorySize(string dir)
        {
            long total = 0;
            try
            {
                foreach (var file in Directory.EnumerateFiles(dir, "*", SearchOption.AllDirectories))
                {
                    try { total += new FileInfo(file).Length; }
                    catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { }
                }
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { }
            return total;
        }

        /// <param name="pathsInUse">Data source paths of layers and tables in the open project.</param>
        /// <param name="referencingTexts">Contents of files that may point at a snapshot, such as .mfc
        /// connection files. Snapshot folder names are unique, so a name match keeps the folder.</param>
        /// <param name="mfcSourceFolders">Folders MFCs were built from: a snapshot, or a folder above or below one.</param>
        public static StorageCleanupPlan PlanCleanup(IReadOnlyList<StoredSnapshot> snapshots, IEnumerable<string> pathsInUse,
            IEnumerable<string> referencingTexts = null, IEnumerable<string> mfcSourceFolders = null)
        {
            snapshots ??= Array.Empty<StoredSnapshot>();
            var inUse = (pathsInUse ?? Enumerable.Empty<string>())
                .Where(p => !string.IsNullOrWhiteSpace(p))
                .Select(SafeFullPath).Where(p => p != null).ToList();
            var keep = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

            foreach (var folder in snapshots.GroupBy(s => s.ParentFolder, StringComparer.OrdinalIgnoreCase))
            {
                try
                {
                    string current = DownloadSnapshot.ResolveCurrent(folder.Key);
                    if (current != null) keep.Add(System.IO.Path.GetFullPath(current));
                }
                catch (Exception ex) when (ex is IOException or InvalidDataException or JsonException or UnauthorizedAccessException)
                {
                    foreach (var s in folder) keep.Add(s.Path); // unreadable pointer: delete nothing here
                }
            }
            foreach (var group in snapshots.GroupBy(s => s.GroupKey))
                keep.Add(group.OrderByDescending(s => s.CreatedUtc).First().Path);
            foreach (var s in snapshots)
            {
                string prefix = s.Path.TrimEnd('\\', '/') + System.IO.Path.DirectorySeparatorChar;
                if (inUse.Any(p => p.StartsWith(prefix, StringComparison.OrdinalIgnoreCase)
                                   || string.Equals(p, s.Path, StringComparison.OrdinalIgnoreCase)))
                    keep.Add(s.Path);
            }
            var sources = (mfcSourceFolders ?? Enumerable.Empty<string>())
                .Where(p => !string.IsNullOrWhiteSpace(p)).Select(SafeFullPath).Where(p => p != null).ToList();
            foreach (var s in snapshots)
                if (sources.Any(p => IsSameOrInside(p, s.Path) || IsSameOrInside(s.Path, p))) keep.Add(s.Path);
            var texts = (referencingTexts ?? Enumerable.Empty<string>()).Where(t => !string.IsNullOrEmpty(t)).ToList();
            foreach (var s in snapshots)
            {
                string name = System.IO.Path.GetFileName(s.Path.TrimEnd('\\', '/'));
                if (texts.Any(t => t.Contains(name, StringComparison.OrdinalIgnoreCase))) keep.Add(s.Path);
            }

            return new StorageCleanupPlan(
                snapshots.Where(s => !keep.Contains(s.Path)).OrderBy(s => s.CreatedUtc).ToList(),
                snapshots.Where(s => keep.Contains(s.Path)).ToList());
        }

        /// <summary>
        /// Deletes the planned folders; returns the ones that could not be removed.
        /// A folder with any file still open (ArcGIS Pro keeps Parquet files open
        /// after their layer is removed) is skipped whole, so nothing is half
        /// deleted. snapshot.json goes last: if a delete still fails partway, the
        /// folder stays listed and the next Remove retries it.
        /// </summary>
        public static IReadOnlyList<string> Remove(StorageCleanupPlan plan)
        {
            var failed = new List<string>();
            foreach (var s in plan?.Remove ?? Array.Empty<StoredSnapshot>())
            {
                try
                {
                    var files = Directory.GetFiles(s.Path, "*", SearchOption.AllDirectories);
                    string locked = files.FirstOrDefault(IsLocked);
                    if (locked != null)
                    {
                        AddinLog.Write($"Remove old download skipped {s.Path}: {locked} is open in another program.");
                        failed.Add(s.Path);
                        continue;
                    }
                    string manifest = System.IO.Path.Combine(s.Path, DownloadSnapshot.ManifestName);
                    foreach (var file in files.Where(f => !string.Equals(f, manifest, StringComparison.OrdinalIgnoreCase)))
                    {
                        File.SetAttributes(file, FileAttributes.Normal);
                        File.Delete(file);
                    }
                    File.Delete(manifest);
                    Directory.Delete(s.Path, true);
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                    AddinLog.Write($"Remove old download failed for {s.Path}: {ex.Message}");
                    failed.Add(s.Path);
                }
            }
            return failed;
        }

        /// <summary>True when another handle has the file open, so it cannot be deleted now.</summary>
        public static bool IsLocked(string file)
        {
            try
            {
                using var stream = new FileStream(file, FileMode.Open, FileAccess.Read, FileShare.None);
                return false;
            }
            catch (FileNotFoundException) { return false; }
            catch (DirectoryNotFoundException) { return false; }
            catch (IOException) { return true; }
            catch (UnauthorizedAccessException) { return true; }
        }

        public static string FormatBytes(long bytes)
        {
            string[] units = { "B", "KB", "MB", "GB", "TB" };
            double size = bytes;
            int unit = 0;
            while (size >= 1024 && unit < units.Length - 1) { size /= 1024; unit++; }
            return unit == 0 ? $"{bytes} B" : FormattableString.Invariant($"{size:0.#} {units[unit]}");
        }

        private static bool IsSameOrInside(string path, string folder)
        {
            char slash = System.IO.Path.DirectorySeparatorChar;
            return (path.TrimEnd('\\', '/') + slash).StartsWith(folder.TrimEnd('\\', '/') + slash, StringComparison.OrdinalIgnoreCase);
        }

        private static string SafeFullPath(string p)
        {
            try { return System.IO.Path.GetFullPath(p); } catch { return null; }
        }
    }
}
