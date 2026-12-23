using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Xml.Linq;
using DuckDBGeoparquet.Services;
using Xunit;

namespace DuckDBGeoparquet.Tests
{
    /// <summary>
    /// Keeps the panes simple and Pro-like: essential inputs up front, the rest in
    /// closed sections, every pane docked with Catalog, and a working ? button.
    /// </summary>
    public class SimplePaneContractTests
    {
        private static readonly XNamespace Daml = "http://schemas.esri.com/DADF/Registry";
        private static readonly XNamespace Wpf = "http://schemas.microsoft.com/winfx/2006/xaml/presentation";
        private static readonly string[] InputElements = ["TextBox", "ComboBox", "CheckBox", "RadioButton", "ListBox", "SearchTextBox"];
        private static readonly string Root = FindRepoRoot();

        private static string FindRepoRoot()
        {
            for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir != null; dir = dir.Parent)
                if (File.Exists(Path.Combine(dir.FullName, "Config.daml")))
                    return dir.FullName;
            throw new DirectoryNotFoundException("Could not find the repository root (Config.daml) above the test output folder.");
        }

        private static List<XElement> DockPanes() =>
            XDocument.Load(Path.Combine(Root, "Config.daml")).Descendants(Daml + "dockPane").ToList();

        /// <summary>Bindings of the inputs a user sees before opening any section.</summary>
        private static string[] UpFrontInputs(XElement scope) =>
            scope.Descendants()
                .Where(e => InputElements.Contains(e.Name.LocalName))
                .Where(e => !e.Ancestors(Wpf + "Expander").Any())
                .Select(e => new[] { "Text", "SelectedItem", "SelectedIndex", "IsChecked", "ItemsSource" }
                    .Select(a => (string)e.Attribute(a)).First(v => v != null))
                .Select(v => Regex.Match(v, @"\{Binding\s+(\w+)").Groups[1].Value)
                .ToArray();

        [Fact]
        public void EveryPane_OpensAsATabBesideCatalog()
        {
            var panes = DockPanes();
            Assert.Equal(4, panes.Count);
            Assert.All(panes, pane =>
            {
                Assert.Equal("group", (string)pane.Attribute("dock"));
                Assert.Equal("esri_core_projectDockPane", (string)pane.Attribute("dockWith"));
                string icon = ((string)pane.Attribute("smallImage")).Replace('\\', '/');
                Assert.True(File.Exists(Path.Combine(Root, icon)), $"{icon} is missing");
                Assert.True(File.Exists(Path.Combine(Root, "Dark" + icon)), $"Dark{icon} is missing");
            });
        }

        [Fact]
        public void EveryPane_HasHelpThatOpensAReadmeSection()
        {
            string help = File.ReadAllText(Path.Combine(Root, "Views/PaneHelp.cs"));
            var headings = File.ReadLines(Path.Combine(Root, "README.md"))
                .Where(l => l.StartsWith('#'))
                .Select(l => l.TrimStart('#').Trim().ToLowerInvariant().Replace(' ', '-'))
                .ToList();
            foreach (var pane in DockPanes())
            {
                Assert.Equal("true", (string)pane.Attribute("hasHelp"));
                string viewModel = ((string)pane.Attribute("className")).Split('.').Last();
                string source = string.Join("\n", Directory.EnumerateFiles(Path.Combine(Root, "Views"), viewModel + "*.cs").Select(File.ReadAllText));
                var topic = Regex.Match(source, @"override void OnHelpRequested\(\) => PaneHelp\.Open\(PaneHelp\.(\w+)\)");
                Assert.True(topic.Success, $"{viewModel} has no OnHelpRequested");
                string anchor = Regex.Match(help, $"string {topic.Groups[1].Value} = \"([^\"]+)\"").Groups[1].Value;
                Assert.Single(headings, anchor);
            }
        }

        [Fact]
        public void DataLoader_ShowsOnlyTheEssentialInputs()
        {
            var tab = XDocument.Load(Path.Combine(Root, "Views/WizardDockpane.xaml"))
                .Descendants(Wpf + "TabItem").First(t => (string)t.Attribute("Header") == "Select Data");
            Assert.Equal(
                new[]
                {
                    "IsSelectAllChecked",
                    "SelectedAreaOption",
                    "TypedExtentWest", "TypedExtentEast", "TypedExtentSouth", "TypedExtentNorth",
                    "SelectedExtentLayer",
                    "SelectedMapStyleOption"
                },
                UpFrontInputs(tab));
        }

        [Fact]
        public void GeocoderAndMfc_ShowOnlyTheEssentialInputs()
        {
            Assert.Equal(new[] { "SearchQuery", "SelectedCandidate" },
                UpFrontInputs(XDocument.Load(Path.Combine(Root, "Views/OvertureGeocoderDockpane.xaml")).Root));
            Assert.Equal(new[] { "DataSourceIndex", "CustomDataFolderPath", "MfcOutputPath" },
                UpFrontInputs(XDocument.Load(Path.Combine(Root, "Views/MfcDockpane.xaml")).Root));
        }

        [Fact]
        public void NothingUsesTheDataLoadersOldName()
        {
            var stale = new[] { "*.cs", "*.xaml" }
                .SelectMany(p => Directory.EnumerateFiles(Path.Combine(Root, "Views"), p))
                .Append(Path.Combine(Root, "Config.daml"))
                .Where(f => File.ReadAllText(f).Contains("Overture Maps Data Loader", StringComparison.Ordinal))
                .Select(Path.GetFileName);
            Assert.Empty(stale);
        }

        [Fact]
        public void AreaOptions_OfferEverySourceOnce()
        {
            var sources = Enum.GetValues<ExtentSource>().Where(s => s != ExtentSource.None).OrderBy(s => s);
            Assert.Equal(sources, AreaOption.All.Select(o => o.Source).OrderBy(s => s));
            Assert.Equal(ExtentSource.Map, AreaOption.All[0].Source);
            Assert.All(AreaOption.All, o => Assert.Same(o, AreaOption.For(o.Source)));
            Assert.Equal(AreaOption.All.Count, AreaOption.All.Select(o => o.Label).Distinct().Count());
        }
    }
}
