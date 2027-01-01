using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Xml.Linq;
using Xunit;

namespace DuckDBGeoparquet.Tests
{
    /// <summary>
    /// Static "wiring" checks for the ribbon (Config.daml) and the panes (XAML),
    /// run on any OS by reading the source files as text. They catch the mistakes
    /// that otherwise only show up when someone clicks a button in ArcGIS Pro:
    /// a DAML className with no class behind it, a refID that points nowhere,
    /// two ribbon buttons that look alike, an image that isn't shipped, or a
    /// XAML Command binding to a property the view model doesn't have.
    /// </summary>
    public class AddinContractTests
    {
        private static readonly XNamespace Daml = "http://schemas.esri.com/DADF/Registry";
        private static readonly string Root = FindRepoRoot();
        private static readonly XDocument Config = XDocument.Load(Path.Combine(Root, "Config.daml"));

        /// <summary>
        /// Ribbon icons still shared by several buttons. PR 4 of the cleanup plan
        /// gives each tool its own icon and empties this list; never add to it.
        /// </summary>
        // Every ribbon button now has its own icon. Add an entry only for a deliberate, temporary share.
        private static readonly Dictionary<string, string[]> KnownSharedIcons = new();

        private static string FindRepoRoot()
        {
            for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir != null; dir = dir.Parent)
                if (File.Exists(Path.Combine(dir.FullName, "DuckDBGeoparquet.csproj")) && File.Exists(Path.Combine(dir.FullName, "Config.daml")))
                    return dir.FullName;
            throw new DirectoryNotFoundException("Could not find the repository root (Config.daml) above the test output folder.");
        }

        private static IEnumerable<string> ProductSourceFiles() =>
            Directory.EnumerateFiles(Root, "*.cs", SearchOption.AllDirectories)
                .Where(f => !f.Contains($"{Path.DirectorySeparatorChar}DuckDBGeoparquet.Tests{Path.DirectorySeparatorChar}") &&
                            !f.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}") &&
                            !f.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}"));

        /// <summary>Fully qualified names of every class declared in product code.</summary>
        private static HashSet<string> DeclaredClasses()
        {
            var names = new HashSet<string>(StringComparer.Ordinal);
            foreach (string file in ProductSourceFiles())
            {
                string text = File.ReadAllText(file);
                string ns = Regex.Match(text, @"^\s*namespace\s+([\w.]+)", RegexOptions.Multiline).Groups[1].Value;
                foreach (Match m in Regex.Matches(text, @"\bclass\s+(\w+)"))
                    names.Add(string.IsNullOrEmpty(ns) ? m.Groups[1].Value : $"{ns}.{m.Groups[1].Value}");
            }
            return names;
        }

        private static IEnumerable<XElement> Controls() =>
            Config.Descendants(Daml + "controls").Elements().Where(e => e.Attribute("id") != null);

        private static HashSet<string> PlacedRefIds() =>
            Config.Descendants(Daml + "groups").Descendants().Concat(Config.Descendants(Daml + "menus").Descendants())
                .Select(e => (string)e.Attribute("refID")).Where(id => id != null).ToHashSet();

        [Fact]
        public void EveryDamlClassName_HasAClass()
        {
            string defaultNamespace = (string)Config.Root.Attribute("defaultNamespace");
            var classes = DeclaredClasses();
            var missing = Config.Descendants()
                .Select(e => (string)e.Attribute("className"))
                .Where(name => name != null)
                .Select(name => name.Contains('.') ? name : $"{defaultNamespace}.{name}")
                .Where(name => !classes.Contains(name))
                .ToList();
            Assert.True(missing.Count == 0, "Config.daml names classes that don't exist: " + string.Join(", ", missing));
        }

        [Fact]
        public void OldestSupportedPro_IsTheOneTheAddinIsBuiltFor()
        {
            // Pro can't load an add-in built with a newer SDK or .NET than its own, whatever desktopVersion says.
            var project = XDocument.Load(Path.Combine(Root, "DuckDBGeoparquet.csproj"));
            string sdk = (string)project.Descendants("PackageReference").Single(e => (string)e.Attribute("Include") == "Esri.ArcGISPro.Extensions30").Attribute("Version");
            Assert.Equal("3.5", (string)Config.Descendants(Daml + "AddInInfo").Single().Attribute("desktopVersion"));
            Assert.StartsWith("3.5.", sdk);
            Assert.Equal("net8.0-windows", project.Descendants("TargetFramework").Single().Value);
        }

        [Fact]
        public void EveryRefId_PointsAtSomethingDefined()
        {
            var defined = Config.Descendants().Select(e => (string)e.Attribute("id")).Where(id => id != null).ToHashSet();
            var dangling = Config.Descendants()
                .Select(e => (string)e.Attribute("refID"))
                .Where(id => id != null && !id.StartsWith("esri_", StringComparison.Ordinal) && !defined.Contains(id))
                .ToList();
            Assert.True(dangling.Count == 0, "refIDs with no matching id: " + string.Join(", ", dangling));
        }

        [Fact]
        public void EveryButtonAndTool_IsReachable()
        {
            // A control must sit on a ribbon group or menu, or be started from code by its id
            // (the map tools the Data Loader activates with SetCurrentToolAsync).
            var placed = PlacedRefIds();
            string code = string.Join("\n", ProductSourceFiles().Select(File.ReadAllText));
            var unreachable = Controls()
                .Where(c => c.Name.LocalName is "button" or "tool")
                .Select(c => (string)c.Attribute("id"))
                .Where(id => !placed.Contains(id) && !code.Contains($"\"{id}\"", StringComparison.Ordinal))
                .ToList();
            Assert.True(unreachable.Count == 0, "Buttons/tools nobody can reach: " + string.Join(", ", unreachable));
        }

        [Fact]
        public void RibbonButtons_HaveDistinctCaptions()
        {
            var placed = PlacedRefIds();
            var duplicates = Controls()
                .Where(c => c.Name.LocalName == "button" && placed.Contains((string)c.Attribute("id")))
                .GroupBy(c => ((string)c.Attribute("caption") ?? "").Trim(), StringComparer.OrdinalIgnoreCase)
                .Where(g => g.Count() > 1)
                .Select(g => $"'{g.Key}' ({string.Join(", ", g.Select(c => (string)c.Attribute("id")))})")
                .ToList();
            Assert.True(duplicates.Count == 0, "Ribbon buttons share a caption: " + string.Join("; ", duplicates));
        }

        [Fact]
        public void RibbonButtons_HaveDistinctIcons_ExceptKnownDebt()
        {
            var placed = PlacedRefIds();
            var problems = new List<string>();
            foreach (var group in Controls()
                         .Where(c => c.Name.LocalName == "button" && placed.Contains((string)c.Attribute("id")))
                         .GroupBy(c => (string)c.Attribute("largeImage") ?? "", StringComparer.OrdinalIgnoreCase)
                         .Where(g => g.Count() > 1))
            {
                var ids = group.Select(c => (string)c.Attribute("id")).OrderBy(id => id).ToArray();
                bool known = KnownSharedIcons.TryGetValue(group.Key, out var allowed) && ids.All(allowed.Contains);
                if (!known) problems.Add($"{group.Key}: {string.Join(", ", ids)}");
            }
            Assert.True(problems.Count == 0, "New ribbon buttons reuse an icon (give each tool its own): " + string.Join("; ", problems));
        }

        [Fact]
        public void KnownSharedIcons_IsStillAccurate()
        {
            // Fails once an icon is fixed, so the allowlist shrinks with the debt.
            foreach (var (image, ids) in KnownSharedIcons)
            {
                var users = Controls().Where(c => string.Equals((string)c.Attribute("largeImage"), image, StringComparison.OrdinalIgnoreCase))
                    .Select(c => (string)c.Attribute("id")).ToHashSet();
                Assert.True(ids.All(users.Contains) && ids.Length > 1,
                    $"KnownSharedIcons entry for {image} is out of date; remove the ids that no longer share it.");
            }
        }

        [Fact]
        public void RibbonImages_AreShippedInLightAndDarkThemes()
        {
            var problems = new List<string>();
            foreach (var control in Controls())
            {
                foreach (string attr in new[] { "smallImage", "largeImage" })
                {
                    string image = (string)control.Attribute(attr);
                    if (image == null || image.StartsWith("pack://", StringComparison.OrdinalIgnoreCase)) continue;
                    string relative = image.Replace('\\', Path.DirectorySeparatorChar);
                    if (!ExistsIgnoreCase(Path.Combine(Root, relative)))
                        problems.Add($"{control.Attribute("id")}: {image} is missing");
                    string dark = Regex.Replace(relative, @"^Images", "DarkImages");
                    if (!ExistsIgnoreCase(Path.Combine(Root, dark)))
                        problems.Add($"{control.Attribute("id")}: {dark} (dark theme) is missing");
                }
            }
            Assert.True(problems.Count == 0, string.Join("; ", problems));
        }

        [Fact]
        public void Keytips_AreUniqueOnTheTab()
        {
            var placed = PlacedRefIds();
            var groupIds = Config.Descendants(Daml + "tab").Elements(Daml + "group").Select(g => (string)g.Attribute("refID")).ToHashSet();
            var keyed = Config.Descendants(Daml + "groups").Elements(Daml + "group").Where(g => groupIds.Contains((string)g.Attribute("id")))
                .Concat(Controls().Where(c => placed.Contains((string)c.Attribute("id"))))
                .Where(e => e.Attribute("keytip") != null);
            var duplicates = keyed.GroupBy(e => ((string)e.Attribute("keytip")).ToUpperInvariant())
                .Where(g => g.Count() > 1)
                .Select(g => $"{g.Key}: {string.Join(", ", g.Select(e => (string)e.Attribute("id")))}")
                .ToList();
            Assert.True(duplicates.Count == 0, "Duplicate keytips: " + string.Join("; ", duplicates));
        }

        [Theory]
        [InlineData("Views/WizardDockpane.xaml", "WizardDockpaneViewModel")]
        [InlineData("Views/GersifyDockpane.xaml", "GersifyDockpaneViewModel")]
        [InlineData("Views/OvertureGeocoderDockpane.xaml", "OvertureGeocoderDockpaneViewModel")]
        [InlineData("Views/MfcDockpane.xaml", "MfcDockpaneViewModel")]
        public void XamlCommandBindings_ExistOnTheViewModel(string xaml, string viewModel)
        {
            string viewModelSource = string.Join("\n", Directory.EnumerateFiles(Path.Combine(Root, "Views"), viewModel + "*.cs").Select(File.ReadAllText));
            Assert.False(string.IsNullOrEmpty(viewModelSource), $"No source found for {viewModel}");
            var missing = Regex.Matches(File.ReadAllText(Path.Combine(Root, xaml)), @"Command=""\{Binding\s+(?:Path=)?(?:DataContext\.)?(\w+)")
                .Select(m => m.Groups[1].Value)
                .Distinct()
                .Where(name => !Regex.IsMatch(viewModelSource, $@"\b(ICommand|RelayCommand)\s+{name}\b"))
                .ToList();
            Assert.True(missing.Count == 0, $"{xaml} binds commands that {viewModel} doesn't define: {string.Join(", ", missing)}");
        }

        [Fact]
        public void GersifySummaryPanel_BindsOnlyToSummaryProperties()
        {
            // Windows run on PR 50: the source-trace summary and "Open upstream editor" list sat
            // inside the panel whose DataContext is LastRunLinkageSummary, so their view-model
            // bindings found nothing and never showed. Inside that panel, any plain binding must
            // name a GersifyLinkageSummary property; view-model content needs its own DataContext.
            XNamespace wpf = "http://schemas.microsoft.com/winfx/2006/xaml/presentation";
            var doc = XDocument.Load(Path.Combine(Root, "Views/GersifyDockpane.xaml"));
            string modelSource = File.ReadAllText(Path.Combine(Root, "Models/GersifyLinkageSummary.cs"));
            var bad = new List<string>();
            foreach (var element in doc.Descendants())
            {
                var context = element.AncestorsAndSelf().Select(e => (string)e.Attribute("DataContext")).FirstOrDefault(v => v != null);
                if (context != "{Binding LastRunLinkageSummary}" || element.Ancestors(wpf + "DataTemplate").Any())
                    continue;
                foreach (var attribute in element.Attributes().Where(a => a.Name.LocalName != "DataContext"))
                {
                    var match = Regex.Match(attribute.Value, @"^\{Binding\s+(?:Path=)?(\w+)\s*(,|\})");
                    if (match.Success && !attribute.Value.Contains("RelativeSource", StringComparison.Ordinal) &&
                        !Regex.IsMatch(modelSource, $@"\bpublic\s+[\w<>?]+\s+{match.Groups[1].Value}\b"))
                        bad.Add($"{element.Name.LocalName}.{attribute.Name.LocalName} -> {match.Groups[1].Value}");
                }
            }
            Assert.True(bad.Count == 0, "Bindings inside the linkage-summary panel that the summary doesn't have: " + string.Join("; ", bad));
        }

        [Theory]
        [InlineData("GERSify Your Data", new[] { "SelectedInputLayer", "SelectedGersifyTarget" })]
        [InlineData("Trace Sources", new[] { "SelectedTraceLayer", "SelectedTraceGersIdField" })]
        public void GersifyTabs_ShowOnlyTheEssentialInputsUpFront(string tab, string[] essential)
        {
            // Everything else belongs in a collapsed expander, so a first-time user sees a short form.
            XNamespace wpf = "http://schemas.microsoft.com/winfx/2006/xaml/presentation";
            var doc = XDocument.Load(Path.Combine(Root, "Views/GersifyDockpane.xaml"));
            var tabItem = doc.Descendants(wpf + "TabItem").Single(t => (string)t.Attribute("Header") == tab);
            var upFront = tabItem.Descendants()
                .Where(e => e.Name == wpf + "ComboBox" || e.Name == wpf + "TextBox" || e.Name == wpf + "CheckBox")
                .Where(e => !e.Ancestors(wpf + "Expander").Any())
                .Select(e => Regex.Match((string)e.Attribute("SelectedItem") ?? (string)e.Attribute("Text") ?? (string)e.Attribute("IsChecked") ?? "", @"\{Binding\s+(\w+)").Groups[1].Value);
            Assert.Equal(essential, upFront);
            Assert.DoesNotContain(tabItem.Descendants(wpf + "Expander"), e => (string)e.Attribute("IsExpanded") == "True");
        }

        [Theory]
        [InlineData("GERSify Your Data")]
        [InlineData("Trace Sources")]
        public void GersifyTabs_ShowSourceTraceResults(string tab)
        {
            XNamespace wpf = "http://schemas.microsoft.com/winfx/2006/xaml/presentation";
            var doc = XDocument.Load(Path.Combine(Root, "Views/GersifyDockpane.xaml"));
            var tabItem = doc.Descendants(wpf + "TabItem").Single(t => (string)t.Attribute("Header") == tab);
            Assert.Single(tabItem.Descendants(wpf + "ContentControl"),
                e => (string)e.Attribute("ContentTemplate") == "{StaticResource SourceTraceResultsTemplate}");
        }

        [Fact]
        public void EveryPaneXaml_IsCoveredByTheBindingCheck()
        {
            var covered = new[] { "WizardDockpane.xaml", "GersifyDockpane.xaml", "OvertureGeocoderDockpane.xaml", "MfcDockpane.xaml" };
            var withCommands = Directory.EnumerateFiles(Path.Combine(Root, "Views"), "*.xaml")
                .Where(f => File.ReadAllText(f).Contains("Command=\"{Binding", StringComparison.Ordinal))
                .Select(Path.GetFileName);
            Assert.Empty(withCommands.Except(covered));
        }

        /// <summary>
        /// Map styles are built in code. A bundled .stylx is a binary whose origin and
        /// redistribution rights can't be reviewed in a diff, so none may ship.
        /// </summary>
        [Fact]
        public void NoArcGisStyleFile_IsShipped()
        {
            Assert.DoesNotContain(".stylx", File.ReadAllText(Path.Combine(Root, "DuckDBGeoparquet.csproj")), StringComparison.OrdinalIgnoreCase);
            Assert.Empty(Directory.EnumerateFiles(Root, "*.stylx"));
        }

        private static bool ExistsIgnoreCase(string path)
        {
            if (File.Exists(path)) return true;
            string dir = Path.GetDirectoryName(path);
            return Directory.Exists(dir) && Directory.EnumerateFiles(dir)
                .Any(f => string.Equals(Path.GetFileName(f), Path.GetFileName(path), StringComparison.OrdinalIgnoreCase));
        }
    }
}
