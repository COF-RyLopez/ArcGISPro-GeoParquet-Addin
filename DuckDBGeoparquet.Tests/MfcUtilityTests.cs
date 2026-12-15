using DuckDBGeoparquet.Services;
using System;
using System.IO;
using System.Threading.Tasks;
using Xunit;

namespace DuckDBGeoparquet.Tests
{
    public sealed class MfcUtilityTests : IDisposable
    {
        private readonly string _root = Path.Combine(Path.GetTempPath(), "mfc-" + Guid.NewGuid().ToString("N"));

        public void Dispose()
        {
            try { Directory.Delete(_root, true); } catch (IOException) { }
        }

        [SkippableFact]
        public async Task GenerateMfcFile_UsesTheSharedDuckDbSetup()
        {
            // MfcUtility now opens DuckDB through DuckDBManager (one extension-loading path).
            string placeDir = Path.Combine(_root, "data", "place");
            Directory.CreateDirectory(placeDir);
            using (var manager = new DuckDBManager())
            {
                manager.Connection.Open();
                TestSpatialExtension.Load(manager.Connection);
                using var command = manager.Connection.CreateCommand();
                command.CommandText = GeoParquetSql.BuildCopyCommand(
                    "SELECT 'p1' AS id, 'Cafe' AS name, ST_Point(-119.8, 36.7) AS geometry",
                    Path.Combine(placeDir, "place.parquet"));
                command.ExecuteNonQuery();
            }

            string mfc = Path.Combine(_root, "Connections", "test.mfc");
            Directory.CreateDirectory(Path.GetDirectoryName(mfc));
            string log = string.Empty;
            bool created = await MfcUtility.GenerateMfcFileAsync(Path.Combine(_root, "data"), mfc, line => log += line + "\n");

            Skip.If(!created && TestSpatialExtension.IsBlockedByPolicy(log), "DuckDB extensions are blocked on this machine.");
            Assert.True(created, log);
            string json = File.ReadAllText(mfc);
            Assert.Contains("\"place\"", json);
            Assert.Contains("esriGeometryPoint", json);
        }
    }
}
