using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;

namespace DuckDBGeoparquet.Services
{
    /// <summary>
    /// Pure filesystem helpers for locating the add-in's loaded data on disk.
    /// No ArcGIS dependencies (the project-root lookup lives in
    /// <see cref="ProjectDataLocator"/>), so this is unit-testable.
    /// </summary>
    public static class OvertureDataPaths
    {
        /// <summary>
        /// Returns the most recently modified immediate subfolder of
        /// <paramref name="dataDirectory"/> — i.e. the newest loaded Overture
        /// release folder, which is the one holding the per-type subfolders
        /// that MFC generation consumes. Returns null when the directory is
        /// missing or has no subfolders.
        /// </summary>
        /// <param name="downloadFolder">The folder picked under Save options, or null. Its current
        /// download is used when it is newer than the one in <paramref name="dataDirectory"/>.</param>
        public static string ResolveNewestReleaseFolder(string dataDirectory, string downloadFolder = null)
        {
            string inProject = ResolveNewestIn(dataDirectory);
            if (string.IsNullOrWhiteSpace(downloadFolder) || !Directory.Exists(downloadFolder)) return inProject;
            string inDownloadFolder = DownloadSnapshot.ResolveCurrent(downloadFolder);
            if (inDownloadFolder == null) return inProject;
            return inProject == null || Stamp(inDownloadFolder) > Stamp(inProject) ? inDownloadFolder : inProject;
        }

        private static DateTime Stamp(string folder)
        {
            string manifest = Path.Combine(folder, DownloadSnapshot.ManifestName);
            return File.Exists(manifest) ? File.GetLastWriteTimeUtc(manifest) : Directory.GetLastWriteTimeUtc(folder);
        }

        private static string ResolveNewestIn(string dataDirectory)
        {
            if (string.IsNullOrWhiteSpace(dataDirectory) || !Directory.Exists(dataDirectory))
                return null;

            string current = DownloadSnapshot.ResolveCurrent(dataDirectory);
            if (current != null) return current;

            // Select only committed snapshots or usable legacy data. Creating a staging
            // directory for a newer release must not change discovery after a failed job.
            return new DirectoryInfo(dataDirectory).GetDirectories()
                .Where(d => !d.Name.StartsWith(".") && !File.Exists(Path.Combine(d.FullName, DownloadSnapshot.ManifestName)))
                .Select(d => new { Directory = d, Current = DownloadSnapshot.ResolveCurrent(d.FullName) })
                .Where(d => d.Current != null || HasLegacyData(d.Directory.FullName))
                .OrderByDescending(d => d.Current == null ? d.Directory.LastWriteTimeUtc
                    : File.GetLastWriteTimeUtc(Path.Combine(d.Current, DownloadSnapshot.ManifestName)))
                .Select(d => d.Current ?? d.Directory.FullName)
                .FirstOrDefault();
        }
        /// <summary>
        /// Newest download under <paramref name="root"/> for which <paramref name="hasData"/>
        /// is true. Unlike <see cref="ResolveNewestReleaseFolder"/>, this looks past the
        /// current snapshot: a later download without Places must not hide an earlier one
        /// that has them. Considers <paramref name="root"/> itself, committed snapshots
        /// directly under it or one release folder down, and legacy (pre-snapshot) release
        /// folders. Staging folders (".staging") are never returned. When nothing else is
        /// found and <paramref name="allowPlainRoot"/> is true (a folder the user picked),
        /// <paramref name="root"/> itself is tried; the project data folder passes false so a
        /// first download still in staging is never read. Null when none match.
        /// </summary>
        /// <param name="downloadFolder">The folder picked under Save options, or null. Downloads are
        /// saved directly in it, so only snapshots directly under it count: the rest of the
        /// folder is the user's own.</param>
        public static string FindNewestFolderContaining(string root, Func<string, bool> hasData, bool allowPlainRoot = true,
            string downloadFolder = null)
        {
            if (hasData == null) throw new ArgumentNullException(nameof(hasData));

            var candidates = new List<(string Path, DateTime Stamp)>();
            void AddSnapshotsAndLegacy(DirectoryInfo parent)
            {
                foreach (var dir in parent.EnumerateDirectories().Where(d => !d.Name.StartsWith(".")))
                {
                    string manifest = Path.Combine(dir.FullName, DownloadSnapshot.ManifestName);
                    if (File.Exists(manifest)) candidates.Add((dir.FullName, File.GetLastWriteTimeUtc(manifest)));
                    else if (HasLegacyData(dir.FullName)) candidates.Add((dir.FullName, dir.LastWriteTimeUtc));
                }
            }

            if (!string.IsNullOrWhiteSpace(root) && Directory.Exists(root))
            {
                var rootInfo = new DirectoryInfo(root);
                string rootManifest = Path.Combine(root, DownloadSnapshot.ManifestName);
                if (File.Exists(rootManifest)) candidates.Add((rootInfo.FullName, File.GetLastWriteTimeUtc(rootManifest)));
                AddSnapshotsAndLegacy(rootInfo);
                foreach (var release in rootInfo.EnumerateDirectories().Where(d => !d.Name.StartsWith(".") &&
                             !File.Exists(Path.Combine(d.FullName, DownloadSnapshot.ManifestName))))
                    AddSnapshotsAndLegacy(release);
                if (candidates.Count == 0 && allowPlainRoot) candidates.Add((rootInfo.FullName, rootInfo.LastWriteTimeUtc)); // a plain folder the user picked
            }

            if (!string.IsNullOrWhiteSpace(downloadFolder) && Directory.Exists(downloadFolder))
                foreach (var dir in new DirectoryInfo(downloadFolder).EnumerateDirectories().Where(d => !d.Name.StartsWith(".")))
                {
                    string manifest = Path.Combine(dir.FullName, DownloadSnapshot.ManifestName);
                    if (File.Exists(manifest)) candidates.Add((dir.FullName, File.GetLastWriteTimeUtc(manifest)));
                }

            return candidates
                .GroupBy(c => c.Path, StringComparer.OrdinalIgnoreCase).Select(g => g.First())
                .OrderByDescending(c => c.Stamp)
                .Select(c => c.Path)
                .FirstOrDefault(hasData);
        }

        private static bool HasLegacyData(string folder) => Directory.EnumerateDirectories(folder)
            .Where(d => !Path.GetFileName(d).StartsWith("."))
            .Any(d => Directory.EnumerateFiles(d, "*.parquet", SearchOption.TopDirectoryOnly).Any());

    }
}
