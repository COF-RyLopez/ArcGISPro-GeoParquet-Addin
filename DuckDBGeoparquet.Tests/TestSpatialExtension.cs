using DuckDB.NET.Data;
using DuckDBGeoparquet.Services;
using System;
using System.IO;
using Xunit;

namespace DuckDBGeoparquet.Tests
{
    /// <summary>
    /// Loads DuckDB's spatial extension for tests the way the add-in does:
    /// the bundled file first (repo Extensions folder, or GEOPARQUET_EXTENSIONS_DIR),
    /// then DuckDB's own install under %USERPROFILE%\.duckdb. On machines where an
    /// Application Control (WDAC/AppLocker) policy blocks extension DLLs, the test
    /// is reported as Skipped with the reason instead of Failed, because that is an
    /// environment limit, not a code regression.
    /// </summary>
    internal static class TestSpatialExtension
    {
        public static void Load(DuckDBConnection connection)
        {
            DuckDBException lastError = null;
            string bundled = FindBundledSpatial();
            if (bundled != null)
            {
                try { Run(connection, $"LOAD '{GeoParquetSql.EscapeSqlLiteral(bundled.Replace('\\', '/'))}'"); ApplySpatialSessionSettings(connection); return; }
                catch (DuckDBException ex) { lastError = ex; } // e.g. bundled file built for another engine version
            }
            try { Run(connection, "LOAD spatial"); ApplySpatialSessionSettings(connection); return; }
            catch (DuckDBException ex) { lastError = ex; }
            try { Run(connection, "INSTALL spatial; LOAD spatial"); ApplySpatialSessionSettings(connection); return; }
            catch (DuckDBException ex) { lastError = ex; }

            if (IsBlockedByPolicy(lastError?.Message))
                throw new SkipException($"DuckDB spatial extension is blocked on this machine by an Application Control policy: {lastError.Message}");
            throw lastError;
        }

        /// <summary>
        /// DuckDB 2.0 errors on spheroid functions unless this is set. True is
        /// the GIS convention (x = longitude, y = latitude) and matches the
        /// add-in session settings.
        /// </summary>
        internal static void ApplySpatialSessionSettings(DuckDBConnection connection) =>
            Run(connection, "SET geometry_always_xy = true");

        internal static void LoadHttpfs(DuckDBConnection connection)
        {
            DuckDBException lastError = null;
            try { Run(connection, "LOAD httpfs"); return; }
            catch (DuckDBException ex) { lastError = ex; }
            try { Run(connection, "INSTALL httpfs; LOAD httpfs"); return; }
            catch (DuckDBException ex) { lastError = ex; }
            if (IsBlockedByPolicy(lastError?.Message))
                throw new SkipException($"DuckDB httpfs extension is blocked on this machine by an Application Control policy: {lastError.Message}");
            throw lastError;
        }

        internal static bool IsBlockedByPolicy(string message) =>
            !string.IsNullOrEmpty(message) &&
            (message.Contains("Application Control", StringComparison.OrdinalIgnoreCase) ||
             message.Contains("AppLocker", StringComparison.OrdinalIgnoreCase) ||
             message.Contains("has blocked this file", StringComparison.OrdinalIgnoreCase));

        private static string FindBundledSpatial()
        {
            string fromEnv = Environment.GetEnvironmentVariable("GEOPARQUET_EXTENSIONS_DIR");
            if (!string.IsNullOrWhiteSpace(fromEnv) && File.Exists(DuckDbExtensionPolicy.SpatialPath(fromEnv)))
                return DuckDbExtensionPolicy.SpatialPath(fromEnv);
            for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir != null; dir = dir.Parent)
            {
                if (!File.Exists(Path.Combine(dir.FullName, "DuckDBGeoparquet.csproj"))) continue;
                string path = DuckDbExtensionPolicy.SpatialPath(Path.Combine(dir.FullName, "Extensions"));
                return File.Exists(path) ? path : null;
            }
            return null;
        }

        private static void Run(DuckDBConnection connection, string sql)
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            command.ExecuteNonQuery();
        }
    }
}
