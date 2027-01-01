using System;
using System.IO;
using System.Linq;
using System.Xml.Linq;
using DuckDBGeoparquet.Services;
using Xunit;

namespace DuckDBGeoparquet.Tests
{
    /// <summary>Checks what ArcGIS Pro's Command Search suggests and finds against Config.daml.</summary>
    public class CommandSearchTests
    {
        private static readonly XNamespace Daml = "http://schemas.esri.com/DADF/Registry";
        private static readonly XDocument Config = LoadConfig();

        private static XDocument LoadConfig()
        {
            for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir != null; dir = dir.Parent)
                if (File.Exists(Path.Combine(dir.FullName, "Config.daml")))
                    return XDocument.Load(Path.Combine(dir.FullName, "Config.daml"));
            throw new DirectoryNotFoundException("Could not find Config.daml above the test output folder.");
        }

        private static bool IsHidden(XElement control) => (string)control.Attribute("hidden") == "true";

        [Fact]
        public void SuggestionsAreVisibleButtonsOnTheAddinTab()
        {
            var groups = Config.Descendants(Daml + "tab")
                .Single(t => (string)t.Attribute("id") == CommandSearchSuggestions.TabId)
                .Elements(Daml + "group").Select(g => (string)g.Attribute("refID")).ToHashSet();
            var onTab = Config.Descendants(Daml + "groups").Elements(Daml + "group")
                .Where(g => groups.Contains((string)g.Attribute("id")))
                .Elements(Daml + "button").Select(b => (string)b.Attribute("refID")).ToHashSet();
            var hidden = Config.Descendants(Daml + "controls").Elements()
                .Where(IsHidden).Select(c => (string)c.Attribute("id")).ToHashSet();

            string[] suggested = CommandSearchSuggestions.ForTab(CommandSearchSuggestions.TabId);

            Assert.InRange(suggested.Length, 1, 5); // Pro shows no more than five
            Assert.Equal(suggested.Length, suggested.Distinct().Count());
            Assert.All(suggested, id =>
            {
                Assert.Contains(id, onTab);
                Assert.DoesNotContain(id, hidden);
            });
        }

        [Theory]
        [InlineData("esri_mapping_homeTab")]
        [InlineData(null)]
        public void OtherTabsKeepProsSuggestions(string tabId) =>
            Assert.Null(CommandSearchSuggestions.ForTab(tabId));

        [Theory]
        [InlineData("DuckDBGeoparquet_DownloadOvertureButton", "buildings")]
        [InlineData("DuckDBGeoparquet_Views_OvertureGeocoderDockpane_ShowButton", "geocode")]
        [InlineData("DuckDBGeoparquet_Views_MfcDockpane_ShowButton", "multifile")]
        [InlineData("DuckDBGeoparquet_NenaBuildButton", "911")]
        public void TipsContainTheWordsPeopleSearchFor(string id, string word) =>
            Assert.Contains(word, Config.Descendants(Daml + "button").Single(b => (string)b.Attribute("id") == id)
                .Element(Daml + "tooltip").Value, StringComparison.OrdinalIgnoreCase);

        [Fact]
        public void OnlyTheDrawingToolsAreHiddenFromSearch() =>
            Assert.All(Config.Descendants(Daml + "controls").Elements(),
                control => Assert.Equal(control.Name.LocalName == "tool", IsHidden(control)));
    }
}
