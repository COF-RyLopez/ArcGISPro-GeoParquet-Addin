using System;
using System.IO;
using System.Text.RegularExpressions;

namespace DuckDBGeoparquet.Models
{
    /// <summary>
    /// Persisted add-in settings: DuckDB httpfs proxy and memory limits, plus the
    /// Data Loader's save preferences, which survive Finish and restarts (the
    /// download area and theme selection are per-run and are not stored).
    /// Defaults match the historical hard-coded values.
    /// </summary>
    public sealed class AddinSettings
    {
        public const string DefaultMemoryLimit = "2GB";
        public const string DefaultMaxMemory = "4GB";

        /// <summary>
        /// Optional manual HTTP proxy URL (host:port or http://host:port).
        /// When empty, the add-in auto-detects the Windows system proxy.
        /// </summary>
        public string HttpProxy { get; set; }

        public string HttpProxyUsername { get; set; }

        /// <summary>
        /// Stored locally for corporate authenticated proxies. Never log this value.
        /// </summary>
        public string HttpProxyPassword { get; set; }

        public string MemoryLimit { get; set; } = DefaultMemoryLimit;

        public string MaxMemory { get; set; } = DefaultMaxMemory;

        // ---- Data Loader save preferences ----

        public const string DefaultCompression = "ZSTD";
        public static readonly string[] CompressionOptions = { "ZSTD", "SNAPPY", "GZIP" };

        /// <summary>The options this version of ArcGIS Pro can read: Pro 3.5 can't read ZSTD, 3.6 and later can.</summary>
        public static string[] CompressionOptionsFor(bool proReadsZstd) =>
            proReadsZstd ? CompressionOptions : Array.FindAll(CompressionOptions, o => o != "ZSTD");

        /// <summary>
        /// Folder the user picked for downloads. Null means the default
        /// per-release folder under the project's add-in data folder.
        /// </summary>
        public string CustomDataOutputPath { get; set; }

        public string Compression { get; set; } = DefaultCompression;

        /// <summary>The GeoParquet version option as shown in the Data Loader.</summary>
        public string GeoParquetVersion { get; set; }

        public bool AddSourceProvenanceFields { get; set; }

        public bool SaveToFileGeodatabase { get; set; }

        public string FileGeodatabasePath { get; set; }

        /// <summary>The saved compression, or the first one offered when it isn't available.</summary>
        public string EffectiveCompression(bool proReadsZstd)
        {
            string[] options = CompressionOptionsFor(proReadsZstd);
            return Array.Find(options, o => string.Equals(o, Compression?.Trim(), StringComparison.OrdinalIgnoreCase)) ?? options[0];
        }

        /// <summary>
        /// Where downloads go: the user's chosen folder, else {basePath}/Data/{release}.
        /// </summary>
        public static string ResolveDataOutputPath(string customPath, string basePath, string release) =>
            string.IsNullOrWhiteSpace(customPath)
                ? Path.Combine(basePath ?? string.Empty, "Data", string.IsNullOrWhiteSpace(release) ? "latest" : release)
                : customPath;

        /// <summary>
        /// Value to store after the user browses to <paramref name="selectedPath"/>:
        /// picking the default folder again clears the custom choice so the folder
        /// keeps following the Overture release.
        /// </summary>
        public static string ToCustomDataOutputPath(string selectedPath, string basePath, string release)
        {
            if (string.IsNullOrWhiteSpace(selectedPath)) return null;
            string defaultPath = ResolveDataOutputPath(null, basePath, release);
            return string.Equals(Path.GetFullPath(selectedPath).TrimEnd('\\', '/'),
                                 Path.GetFullPath(defaultPath).TrimEnd('\\', '/'),
                                 StringComparison.OrdinalIgnoreCase)
                ? null : selectedPath;
        }

        /// <summary>
        /// Accepts DuckDB-style sizes such as 2GB, 512MB, 1.5GB. Falls back when empty or invalid.
        /// </summary>
        public static string NormalizeMemorySize(string value, string fallback)
        {
            if (string.IsNullOrWhiteSpace(fallback))
                fallback = DefaultMemoryLimit;

            if (string.IsNullOrWhiteSpace(value))
                return fallback;

            string trimmed = Regex.Replace(value.Trim(), @"\s+", "");
            if (!Regex.IsMatch(trimmed, @"^\d+(\.\d+)?(K|M|G|T)B$", RegexOptions.IgnoreCase))
                return fallback;

            // DuckDB accepts 2GB / 512MB; keep the unit letters upper-case.
            return Regex.Replace(trimmed, @"[A-Za-z]+", m => m.Value.ToUpperInvariant());
        }

        public string EffectiveMemoryLimit => NormalizeMemorySize(MemoryLimit, DefaultMemoryLimit);

        public string EffectiveMaxMemory => NormalizeMemorySize(MaxMemory, DefaultMaxMemory);
    }
}
