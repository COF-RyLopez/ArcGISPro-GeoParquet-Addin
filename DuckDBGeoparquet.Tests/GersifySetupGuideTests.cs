using DuckDBGeoparquet.Models;
using DuckDBGeoparquet.Services;
using Xunit;

namespace DuckDBGeoparquet.Tests
{
    public class GersifySetupGuideTests
    {
        [Theory]
        [InlineData("NAME", "ADDRESS", null, GersifyTargetType.Places)]
        [InlineData("NAME", null, null, GersifyTargetType.Places)]
        [InlineData(null, "FULL_ADDRESS", null, GersifyTargetType.Addresses)]
        [InlineData(null, null, "STREET_NAME", GersifyTargetType.Addresses)]
        [InlineData("Label", "FULL_ADDRESS", null, GersifyTargetType.Addresses)] // address points often label with the address
        [InlineData("Label", null, null, GersifyTargetType.Places)]
        [InlineData(null, null, null, GersifyTargetType.Places)]
        public void SuggestTarget_FollowsTheLayersFields(string name, string address, string street, GersifyTargetType expected) =>
            Assert.Equal(expected, GersifySetupGuide.SuggestTarget(name, address, street));

        [Fact]
        public void FindMissingFields_NamesWhatToPick()
        {
            Assert.Contains("Unique ID", GersifySetupGuide.FindMissingFields(GersifyTargetType.Places, "", "NAME", null, null));
            Assert.Contains("name or address", GersifySetupGuide.FindMissingFields(GersifyTargetType.Places, "ID", null, null, null));
            // A name can't match an Overture address.
            Assert.Contains("address field", GersifySetupGuide.FindMissingFields(GersifyTargetType.Addresses, "ID", "NAME", null, null));
            Assert.Null(GersifySetupGuide.FindMissingFields(GersifyTargetType.Places, "ID", "NAME", null, null));
            Assert.Null(GersifySetupGuide.FindMissingFields(GersifyTargetType.Addresses, "ID", null, null, "STREET"));
        }

        [Theory]
        [InlineData(GersifyTargetType.Places, "POI_ID", "NAME", "ADDRESS", "NUM", "STREET",
            "Matching on name (NAME) and address (ADDRESS). Each feature is identified by POI_ID.")]
        [InlineData(GersifyTargetType.Places, "POI_ID", "NAME", null, null, null,
            "Matching on name (NAME). Each feature is identified by POI_ID.")]
        [InlineData(GersifyTargetType.Places, "POI_ID", "NAME", null, "NUM", null,
            "Matching on name (NAME). Each feature is identified by POI_ID.")]
        [InlineData(GersifyTargetType.Addresses, "OBJECTID", "NAME", null, "NUM", "STREET",
            "Matching on address (NUM + STREET). Each feature gets a new ID.")]
        public void DescribeMatch_NamesTheFieldsARunUses(
            GersifyTargetType target, string id, string name, string address, string number, string street, string expected) =>
            Assert.Equal(expected, GersifySetupGuide.DescribeMatch(target, id, false, name, address, number, street));

        [Fact]
        public void DescribeMatch_SaysWhatIsMissingInstead() =>
            Assert.StartsWith("Couldn't find", GersifySetupGuide.DescribeMatch(GersifyTargetType.Addresses, "ID", false, "NAME", null, null, null));
    }
}
