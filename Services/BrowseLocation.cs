using System.IO;
using System.Linq;

namespace DuckDBGeoparquet.Services
{
    /// <summary>
    /// ArcGIS-free helper that decides where a browse window opens.
    /// </summary>
    public static class BrowseLocation
    {
        /// <summary>
        /// The first start folder that exists, else the nearest existing parent of one
        /// (a default folder is only created by the first download). A file geodatabase
        /// opens at the folder that holds it, so it can be picked again. Null when
        /// nothing on the list leads to a folder.
        /// </summary>
        public static string FindStart(params string[] startFolders)
        {
            var candidates = (startFolders ?? [])
                .Where(f => !string.IsNullOrWhiteSpace(f))
                .Select(f => f.Trim())
                .ToList();
            string start = candidates.FirstOrDefault(Directory.Exists)
                ?? candidates.Select(NearestExistingParent).FirstOrDefault(f => f != null);
            return start != null && FileGeodatabaseOutput.IsGeodatabasePath(start)
                ? Path.GetDirectoryName(Path.TrimEndingDirectorySeparator(start))
                : start;
        }

        private static string NearestExistingParent(string folder)
        {
            // A relative path would resolve against ArcGIS Pro's own program folder.
            if (!Path.IsPathFullyQualified(folder))
                return null;
            string parent = Path.GetDirectoryName(folder);
            while (parent != null && !Directory.Exists(parent))
                parent = Path.GetDirectoryName(parent);
            return parent;
        }
    }
}
