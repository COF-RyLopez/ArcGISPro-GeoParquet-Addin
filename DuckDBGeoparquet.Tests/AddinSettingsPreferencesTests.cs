using DuckDBGeoparquet.Models;
using System.IO;
using System.Linq;
using System.Text.Json;
using Xunit;

namespace DuckDBGeoparquet.Tests
{
    public class AddinSettingsPreferencesTests
    {
        private static readonly string Base = Path.Combine(Path.GetTempPath(), "OvertureProAddinData");

        [Fact]
        public void DataOutputPath_FollowsReleaseUntilUserPicksAFolder()
        {
            Assert.Equal(Path.Combine(Base, "Data", "2026-11-18.0"),
                AddinSettings.ResolveDataOutputPath(null, Base, "2026-11-18.0"));
            Assert.Equal(Path.Combine(Base, "Data", "latest"), AddinSettings.ResolveDataOutputPath("", Base, null));
            string custom = Path.Combine(Path.GetTempPath(), "MyDownloads");
            Assert.Equal(custom, AddinSettings.ResolveDataOutputPath(custom, Base, "2026-11-18.0"));
        }

        [Fact]
        public void BrowsingBackToTheDefaultFolder_ClearsTheCustomChoice()
        {
            string defaultFolder = Path.Combine(Base, "Data", "2026-11-18.0");
            Assert.Null(AddinSettings.ToCustomDataOutputPath(defaultFolder + Path.DirectorySeparatorChar, Base, "2026-11-18.0"));
            string custom = Path.Combine(Path.GetTempPath(), "MyDownloads");
            Assert.Equal(custom, AddinSettings.ToCustomDataOutputPath(custom, Base, "2026-11-18.0"));
            Assert.Null(AddinSettings.ToCustomDataOutputPath("  ", Base, "2026-11-18.0"));
        }

        [Theory]
        [InlineData("snappy", true, "SNAPPY")]
        [InlineData("GZIP", true, "GZIP")]
        [InlineData("lz4", true, "ZSTD")]
        [InlineData(null, true, "ZSTD")]
        [InlineData("ZSTD", false, "SNAPPY")] // Pro 3.5
        [InlineData("GZIP", false, "GZIP")]
        [InlineData(null, false, "SNAPPY")]
        public void Compression_AcceptsOnlyWhatThisProReads(string stored, bool proReadsZstd, string expected)
        {
            Assert.Equal(expected, new AddinSettings { Compression = stored }.EffectiveCompression(proReadsZstd));
            Assert.Equal(proReadsZstd, AddinSettings.CompressionOptionsFor(proReadsZstd).Contains("ZSTD"));
        }

        [Fact]
        public void SavePreferences_RoundTripThroughJson()
        {
            var saved = new AddinSettings
            {
                CustomDataOutputPath = @"D:\GIS\Downloads",
                Compression = "SNAPPY",
                GeoParquetVersion = "2.0",
                AddSourceProvenanceFields = true,
                SaveToFileGeodatabase = true,
                FileGeodatabasePath = @"D:\GIS\overture.gdb"
            };
            var loaded = JsonSerializer.Deserialize<AddinSettings>(JsonSerializer.Serialize(saved));
            Assert.Equal(saved.CustomDataOutputPath, loaded.CustomDataOutputPath);
            Assert.Equal("SNAPPY", loaded.EffectiveCompression(proReadsZstd: true));
            Assert.Equal("2.0", loaded.GeoParquetVersion);
            Assert.True(loaded.AddSourceProvenanceFields);
            Assert.True(loaded.SaveToFileGeodatabase);
            Assert.Equal(saved.FileGeodatabasePath, loaded.FileGeodatabasePath);
        }

        [Fact]
        public void OlderSettingsFile_LoadsWithDefaultPreferences()
        {
            var loaded = JsonSerializer.Deserialize<AddinSettings>("{\"HttpProxy\":\"proxy:8080\",\"MemoryLimit\":\"2GB\"}");
            Assert.Null(loaded.CustomDataOutputPath);
            Assert.Equal("ZSTD", loaded.EffectiveCompression(proReadsZstd: true));
            Assert.False(loaded.AddSourceProvenanceFields);
            Assert.False(loaded.SaveToFileGeodatabase);
        }
    }
}
