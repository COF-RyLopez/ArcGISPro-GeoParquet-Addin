using Xunit;

namespace DuckDBGeoparquet.Tests
{
    public class TestSpatialExtensionTests
    {
        [Theory]
        [InlineData("IO Error: Extension \"C:/Users/x/.duckdb/extensions/v1.5.6/windows_amd64/spatial.duckdb_extension\" could not be loaded: An Application Control policy has blocked this file.", true)]
        [InlineData("This program is blocked by group policy (AppLocker).", true)]
        [InlineData("IO Error: Failed to download extension \"spatial\"", false)]
        [InlineData(null, false)]
        public void IsBlockedByPolicy_OnlyMatchesApplicationControlErrors(string message, bool expected)
        {
            Assert.Equal(expected, TestSpatialExtension.IsBlockedByPolicy(message));
        }
    }
}
