using DuckDB.NET.Data;
using DuckDBGeoparquet.Models;
using DuckDBGeoparquet.Services;
using System;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Xunit;

namespace DuckDBGeoparquet.Tests
{
    public sealed class BridgeFileServiceTests : IDisposable
    {
        private readonly string _root = Path.Combine(Path.GetTempPath(), "bridge-" + Guid.NewGuid().ToString("N"));

        public void Dispose()
        {
            try { Directory.Delete(_root, true); } catch (IOException) { }
        }

        [Theory]
        [InlineData("2026-11-18.0", "2026-12-16.0", "2026-11-18.0")]
        [InlineData("My Overture folder", "2026-12-16.0", "2026-12-16.0")]
        [InlineData("My Overture folder", "", "")]
        [InlineData(null, null, null)]
        public void ChooseRelease_PrefersTheReleaseTheDataCameFrom(string matched, string typed, string expected)
        {
            Assert.Equal(expected, BridgeFileService.ChooseRelease(matched, typed));
        }

        [SkippableTheory]
        [InlineData("2026-11-18.0", 0)]
        [InlineData(null, 1)]
        [InlineData(" ", 1)]
        public async Task TraceSources_LooksUpTheNewestReleaseOnlyWhenNoneIsGiven(string release, int expectedLookups)
        {
            // Same layout as Overture's bridge files: release/dataset=*/theme=*/type=*/*.parquet.
            string bridgeRoot = Path.Combine(_root, "bridgefiles");
            string placeDir = Path.Combine(bridgeRoot, "2026-11-18.0", "dataset=meta", "theme=places", "type=place");
            string buildingDir = Path.Combine(bridgeRoot, "2026-11-18.0", "dataset=meta", "theme=buildings", "type=building");
            Directory.CreateDirectory(placeDir);
            Directory.CreateDirectory(buildingDir);
            using (var connection = new DuckDBConnection("DataSource=:memory:"))
            {
                connection.Open();
                using var command = connection.CreateCommand();
                command.CommandText =
                    $"COPY (SELECT 'g1' AS id, 'r1' AS record_id, '2026-01-01' AS update_time) TO '{Path.Combine(placeDir, "a.parquet").Replace('\\', '/')}' (FORMAT PARQUET);" +
                    $"COPY (SELECT 'g1' AS id, 'b1' AS record_id, '2026-01-01' AS update_time) TO '{Path.Combine(buildingDir, "a.parquet").Replace('\\', '/')}' (FORMAT PARQUET);";
                command.ExecuteNonQuery();
            }
            string input = Path.Combine(_root, "ids.csv");
            File.WriteAllText(input, "gers_id\ng1\ng2\n");

            int lookups = 0;
            using var service = new BridgeFileService(new OvertureReleaseDiscovery((_, _) =>
            {
                lookups++;
                return Task.FromResult("{\"latest\":\"2026-11-18.0\"}");
            }));
            TraceSourcesResult result;
            try
            {
                result = await service.TraceSourcesAsync(new TraceSourcesOptions
                {
                    InputCsvPath = input,
                    OutputFolder = Path.Combine(_root, "out"),
                    BridgeRoot = bridgeRoot.Replace('\\', '/'),
                    Release = release,
                    Theme = "places",
                    Type = "place"
                });
            }
            catch (Exception ex) when (TestSpatialExtension.IsBlockedByPolicy(ex.ToString()))
            {
                throw new SkipException($"DuckDB extensions are blocked on this machine: {ex.Message}");
            }

            Assert.Equal(expectedLookups, lookups);
            Assert.Equal("2026-11-18.0", result.Release);
            Assert.Equal(2, result.InputCount);
            Assert.Equal(1, result.OutputCount); // only the places partition is read
            Assert.True(File.Exists(result.OutputCsvPath));
            Assert.Contains("r1", File.ReadAllText(result.OutputCsvPath));
            Assert.DoesNotContain("b1", File.ReadAllText(result.OutputCsvPath));
        }
    }
}
