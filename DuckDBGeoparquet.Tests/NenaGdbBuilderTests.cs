using DuckDBGeoparquet.Services;
using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Compression;
using System.Linq;
using System.Text.Json;
using System.Xml.Linq;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace DuckDBGeoparquet.Tests
{
    public class NenaGdbBuilderTests
    {
        // The shape open-ng911-addresses' export writes next to the GeoPackage (<gpkg>.report.json)
        private const string Report = @"{
          ""template"": ""NG911_GISDataModelTemplate_v3.0.gpkg"",
          ""layers"": {""SiteStructureAddressPoint"": 10, ""RoadCenterLine"": 4, ""FirePolygon"": 2, ""DistanceMarkerPoint"": 0},
          ""agency_owed"": {""FirePolygon"": {""Agency_ID"": 2, ""ServiceURI"": 2, ""AVcard_URI"": 2}},
          ""problems"": {
            ""RoadCenterLine"": {""St_Name"": {""missing_required"": 1}, ""St_PosTyp"": {""outside_domain"": 3, ""examples"": [""Private""]}}
          }
        }";

        [Fact]
        public void Plan_NullsTheFieldsTheReportFlags_AndLoadsLayersWithFeatures()
        {
            var plan = NenaGdbPlan.FromReport(Report);

            Assert.Equal(new[] { "SiteStructureAddressPoint", "RoadCenterLine", "FirePolygon" }, plan.Layers);
            Assert.Equal(
                new[] { ("FirePolygon", "Agency_ID"), ("FirePolygon", "ServiceURI"), ("FirePolygon", "AVcard_URI"), ("RoadCenterLine", "St_Name") },
                plan.NullableFields);
            Assert.Empty(plan.SkippedLayers);
        }

        [Fact]
        public void Plan_SkipsALayerTheExportDidNotWrite()
        {
            var plan = NenaGdbPlan.FromReport(@"{""layers"": {""RoadCenterLine"": 4},
                ""problems"": {""RoadCenterLine"": {""St_Name"": {""too_long"": 1, ""missing_required"": 2}}}}");

            Assert.Empty(plan.Layers);
            Assert.Empty(plan.NullableFields);
            Assert.Equal(new[] { "RoadCenterLine" }, plan.SkippedLayers);
        }

        [Fact]
        public async Task Build_LetsFlaggedFieldsBeEmpty_ThenAppendsEachLayer()
        {
            using var dir = new TempDir();
            string gpkg = dir.File("us-vt.gpkg", "gpkg");
            File.WriteAllText(NenaGdbBuilder.ReportPath(gpkg), Report);
            string template = dir.Template();
            string gdb = NenaGdbBuilder.DefaultGeodatabasePath(gpkg);
            var runner = new FakeGeoprocessingRunner();

            var result = await new NenaGdbBuilder(runner).BuildAsync(gpkg, gdb, template, overwriteExisting: false);

            Assert.True(result.Succeeded, string.Join("\n", result.Messages));
            Assert.Equal(Path.Combine(dir.Path, "us-vt.gdb"), gdb);
            Assert.Equal(3, result.LoadedLayers);

            Assert.Equal(new[] { NenaGdbBuilder.ExportXmlTool, NenaGdbBuilder.CreateFileGdbTool, NenaGdbBuilder.ImportXmlTool },
                runner.Calls.Take(3).Select(c => c.Tool));
            Assert.Equal(dir.Path, runner.Calls[1].Values[0]);
            string building = (string)runner.Calls[1].Values[1];
            Assert.StartsWith("us-vt_building_", building);
            Assert.Equal(new[] { "Agency_ID", "ServiceURI", "AVcard_URI" }, FakeGeoprocessingRunner.Nullable(runner.ImportedXml, "FirePolygon"));
            Assert.Equal(new[] { "St_Name" }, FakeGeoprocessingRunner.Nullable(runner.ImportedXml, "RoadCenterLine"));

            var appends = runner.Calls.Where(c => c.Tool == NenaGdbBuilder.AppendTool).ToList();
            Assert.Equal(new object[] { Path.Combine(gpkg, "main.FirePolygon"), Path.Combine(dir.Path, building, "FirePolygon"), "NO_TEST" }, appends[2].Values);
            Assert.Equal(new[] { gdb }, Directory.GetDirectories(dir.Path));
        }

        [Fact]
        public async Task Build_StopsWithoutTheReport()
        {
            using var dir = new TempDir();
            string gpkg = dir.File("us-vt.gpkg", "gpkg");
            var runner = new FakeGeoprocessingRunner();

            var result = await new NenaGdbBuilder(runner).BuildAsync(gpkg, dir.Path + "/x.gdb", dir.Template(), false);

            Assert.False(result.Succeeded);
            Assert.Contains("report", result.Messages.Last());
            Assert.Empty(runner.Calls);
        }

        [Fact]
        public async Task Build_KeepsAnExistingGeodatabaseUnlessOverwriting()
        {
            using var dir = new TempDir();
            string gpkg = dir.File("us-vt.gpkg", "gpkg");
            File.WriteAllText(NenaGdbBuilder.ReportPath(gpkg), Report);
            string gdb = NenaGdbBuilder.DefaultGeodatabasePath(gpkg);
            Directory.CreateDirectory(gdb);
            File.WriteAllText(Path.Combine(gdb, "keep"), "x");
            var runner = new FakeGeoprocessingRunner();

            var kept = await new NenaGdbBuilder(runner).BuildAsync(gpkg, gdb, dir.Template(), overwriteExisting: false);
            Assert.False(kept.Succeeded);
            Assert.True(File.Exists(Path.Combine(gdb, "keep")));
            Assert.Empty(runner.Calls);

            var replaced = await new NenaGdbBuilder(runner).BuildAsync(gpkg, gdb, dir.Template(), overwriteExisting: true);
            Assert.True(replaced.Succeeded);
            Assert.False(File.Exists(Path.Combine(gdb, "keep")));
            Assert.Equal(new[] { gdb }, Directory.GetDirectories(dir.Path));
        }

        /// <summary>Open before the build starts, or opened while it runs: the old one keeps every file.</summary>
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Build_LeavesAnOpenGeodatabaseAlone(bool openedDuringTheBuild)
        {
            using var dir = new TempDir();
            string gpkg = dir.File("us-vt.gpkg", "gpkg");
            File.WriteAllText(NenaGdbBuilder.ReportPath(gpkg), Report);
            string gdb = NenaGdbBuilder.DefaultGeodatabasePath(gpkg);
            Directory.CreateDirectory(gdb);
            File.WriteAllText(Path.Combine(gdb, "a00000001.gdbtable"), "old");
            File.WriteAllText(Path.Combine(gdb, "a0000000c.gdbtable"), "old");
            FileStream open = null;
            void Open() => open ??= new FileStream(Path.Combine(gdb, "a0000000c.gdbtable"), FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
            var runner = new FakeGeoprocessingRunner { Handler = (tool, _) => { if (tool == NenaGdbBuilder.AppendTool) Open(); return null; } };
            if (!openedDuringTheBuild)
                Open();

            NenaGdbResult result;
            try
            {
                result = await new NenaGdbBuilder(runner).BuildAsync(gpkg, gdb, dir.Template(), overwriteExisting: true);
            }
            finally
            {
                open?.Dispose();
            }

            Assert.False(result.Succeeded);
            Assert.Contains("us-vt.gdb is open", result.Messages.Last());
            Assert.Equal(openedDuringTheBuild, runner.Calls.Count > 0);
            Assert.Equal(new[] { gdb }, Directory.GetDirectories(dir.Path));
            Assert.Equal(new[] { "old", "old" }, Directory.GetFiles(gdb).Select(File.ReadAllText));

            var again = await new NenaGdbBuilder(runner).BuildAsync(gpkg, gdb, dir.Template(), overwriteExisting: true);
            Assert.True(again.Succeeded, string.Join("\n", again.Messages));
        }

        [Fact]
        public async Task Build_KeepsTheOldGeodatabase_WhenTheNewOneFailsOrIsCancelled()
        {
            using var dir = new TempDir();
            string gpkg = dir.File("us-vt.gpkg", "gpkg");
            File.WriteAllText(NenaGdbBuilder.ReportPath(gpkg), Report);
            string gdb = NenaGdbBuilder.DefaultGeodatabasePath(gpkg);
            Directory.CreateDirectory(gdb);
            File.WriteAllText(Path.Combine(gdb, "keep"), "x");

            var failed = await new NenaGdbBuilder(new FakeGeoprocessingRunner { Count = _ => 0 }).BuildAsync(gpkg, gdb, dir.Template(), true);
            Assert.False(failed.Succeeded);
            Assert.EndsWith("The geodatabase you had is unchanged.", failed.Messages.Last());

            using var cancel = new CancellationTokenSource();
            var runner = new FakeGeoprocessingRunner { Handler = (tool, _) => { if (tool == NenaGdbBuilder.GetCountTool) return null; cancel.Cancel(); return null; } };
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                new NenaGdbBuilder(runner).BuildAsync(gpkg, gdb, dir.Template(), true, null, cancel.Token));

            Assert.Equal(new[] { gdb }, Directory.GetDirectories(dir.Path));
            Assert.True(File.Exists(Path.Combine(gdb, "keep")));
        }

        [Fact]
        public async Task Build_FailsWhenRowsCannotBeCounted()
        {
            using var dir = new TempDir();
            string gpkg = dir.File("us-vt.gpkg", "gpkg");
            File.WriteAllText(NenaGdbBuilder.ReportPath(gpkg), Report);
            var runner = new FakeGeoprocessingRunner { CountFailure = GeoprocessingToolResult.Failure("ERROR 000732") };

            var result = await new NenaGdbBuilder(runner).BuildAsync(gpkg, NenaGdbBuilder.DefaultGeodatabasePath(gpkg), dir.Template(), false);

            Assert.False(result.Succeeded);
            Assert.Contains("FirePolygon could not be counted", result.Messages.Last());
            Assert.Empty(Directory.GetDirectories(dir.Path));
        }

        [Fact]
        public async Task Build_CopiesTheTemplateAsItIs_WhenNothingIsEmpty()
        {
            using var dir = new TempDir();
            string gpkg = dir.File("x.gpkg", "gpkg");
            File.WriteAllText(NenaGdbBuilder.ReportPath(gpkg), @"{""layers"": {""RoadCenterLine"": 4}}");
            string gdb = NenaGdbBuilder.DefaultGeodatabasePath(gpkg);
            var runner = new FakeGeoprocessingRunner();

            var result = await new NenaGdbBuilder(runner).BuildAsync(gpkg, gdb, dir.Template(), false);

            Assert.True(result.Succeeded, string.Join("\n", result.Messages));
            Assert.True(File.Exists(Path.Combine(gdb, "gdb")), "the template's own files");
            Assert.Equal(new[] { NenaGdbBuilder.AppendTool, NenaGdbBuilder.GetCountTool }, runner.Calls.Select(c => c.Tool));
        }

        /// <summary>Append reports success when it leaves out rows, so a short layer has to be found by counting.</summary>
        [Fact]
        public async Task Build_FailsWhenAppendLeftRowsOut()
        {
            using var dir = new TempDir();
            string gpkg = dir.File("us-vt.gpkg", "gpkg");
            File.WriteAllText(NenaGdbBuilder.ReportPath(gpkg), Report);
            var runner = new FakeGeoprocessingRunner { Count = layer => layer == "FirePolygon" ? 0 : null };

            var result = await new NenaGdbBuilder(runner).BuildAsync(gpkg, NenaGdbBuilder.DefaultGeodatabasePath(gpkg), dir.Template(), false);

            Assert.False(result.Succeeded);
            Assert.Equal(3, result.LoadedLayers);
            Assert.Contains("FirePolygon has 0 of ", result.Messages.Last());
        }

        [Fact]
        public void Plan_KeepsALayerWithEmptiedValues()
        {
            var plan = NenaGdbPlan.FromReport(@"{""layers"": {""SiteStructureAddressPoint"": 9},
                ""problems"": {""SiteStructureAddressPoint"": {""Post_Code"": {""too_long_emptied"": 2}}}}");

            Assert.Equal(new[] { "SiteStructureAddressPoint" }, plan.Layers);
            Assert.Equal(("SiteStructureAddressPoint", "Post_Code", 2L), Assert.Single(plan.EmptiedValues));
            Assert.Empty(plan.SkippedLayers);
        }

        [Fact]
        public void AllowEmpty_RejectsAFieldTheTemplateLacks()
        {
            using var dir = new TempDir();
            string xml = dir.File("schema.xml", FakeGeoprocessingRunner.Schema);
            Assert.Throws<InvalidDataException>(() => NenaGdbBuilder.AllowEmpty(xml, new[] { ("FirePolygon", "St_Name") }));
        }

        [Fact]
        public async Task Build_ReportsAFailedAppend()
        {
            using var dir = new TempDir();
            string gpkg = dir.File("us-vt.gpkg", "gpkg");
            File.WriteAllText(NenaGdbBuilder.ReportPath(gpkg), Report);
            var runner = new FakeGeoprocessingRunner
            {
                Handler = (tool, values) => tool == NenaGdbBuilder.AppendTool && ((string)values[1]).EndsWith("RoadCenterLine")
                    ? GeoprocessingToolResult.Failure("ERROR 000224")
                    : null
            };

            var result = await new NenaGdbBuilder(runner).BuildAsync(gpkg, NenaGdbBuilder.DefaultGeodatabasePath(gpkg), dir.Template(), false);

            Assert.False(result.Succeeded);
            Assert.Equal(1, result.LoadedLayers);
            Assert.Contains("RoadCenterLine", result.Messages.Last());
            Assert.Contains("ERROR 000224", result.Messages.Last());
        }

        [Fact]
        public void BundledTemplate_IsInTheRepository()
        {
            string repo = AppContext.BaseDirectory;
            while (repo != null && !File.Exists(Path.Combine(repo, "Config.daml")))
                repo = Path.GetDirectoryName(repo);
            Assert.NotNull(repo);
            string zip = NenaGdbBuilder.BundledTemplatePath(repo);
            using var archive = ZipFile.OpenRead(zip);
            Assert.Contains(archive.Entries, e => e.FullName.StartsWith("NG911_GISDataModelTemplate_v3.0.gdb/"));
        }

        private sealed class TempDir : IDisposable
        {
            public string Path { get; } = System.IO.Path.Combine(System.IO.Path.GetTempPath(), "nena_gdb_" + Guid.NewGuid().ToString("N"));
            public TempDir() => Directory.CreateDirectory(Path);

            public string File(string name, string content)
            {
                string p = System.IO.Path.Combine(Path, name);
                System.IO.File.WriteAllText(p, content);
                return p;
            }

            /// <summary>A stand-in template: a zip holding one .gdb folder.</summary>
            public string Template()
            {
                string zip = System.IO.Path.Combine(Path, "template.zip");
                if (System.IO.File.Exists(zip))
                    return zip;
                using var archive = ZipFile.Open(zip, ZipArchiveMode.Create);
                var entry = archive.CreateEntry("NG911_GISDataModelTemplate_v3.0.gdb/gdb");
                using var w = new StreamWriter(entry.Open());
                w.Write("template");
                return zip;
            }

            public void Dispose()
            {
                if (Directory.Exists(Path))
                    Directory.Delete(Path, recursive: true);
            }
        }

        private sealed class FakeGeoprocessingRunner : IGeoprocessingRunner
        {
            public List<(string Tool, object[] Values)> Calls { get; } = new();
            public Func<string, object[], GeoprocessingToolResult> Handler { get; set; }
            /// <summary>The rows a layer ends up with; null: as many as the report says.</summary>
            public Func<string, long?> Count { get; set; } = _ => null;
            public GeoprocessingToolResult CountFailure { get; set; }
            public string ImportedXml { get; private set; }

            private static string Table(string name, params string[] fields)
                => $"<DataElement xsi:type='esri:DEFeatureClass'><Name>{name}</Name><Fields><FieldArray>"
                   + string.Concat(fields.Select(f => $"<Field><Name>{f}</Name><IsNullable>false</IsNullable><Required>true</Required></Field>"))
                   + "</FieldArray></Fields></DataElement>";

            /// <summary>The parts of an XML workspace document the builder changes: every field starts required.</summary>
            public static readonly string Schema =
                "<esri:Workspace xmlns:esri='http://www.esri.com/schemas/ArcGIS/3.8' xmlns:xsi='http://www.w3.org/2001/XMLSchema-instance'><WorkspaceDefinition><DatasetDefinitions>"
                + Table("RoadCenterLine", "NGUID", "St_Name") + Table("FirePolygon", "NGUID", "Agency_ID", "ServiceURI", "AVcard_URI")
                + "</DatasetDefinitions></WorkspaceDefinition></esri:Workspace>";

            public static string[] Nullable(string xml, string layer)
                => XDocument.Parse(xml).Descendants("DataElement").Single(e => e.Element("Name").Value == layer).Descendants("Field")
                    .Where(f => f.Element("IsNullable").Value == "true" && f.Element("Required").Value == "false")
                    .Select(f => f.Element("Name").Value).ToArray();

            public Task<GeoprocessingToolResult> ExecuteAsync(
                string toolName, IReadOnlyList<object> values, bool overwriteOutput, CancellationToken cancellationToken = default)
            {
                var v = values.ToArray();
                Calls.Add((toolName, v));
                if (toolName == NenaGdbBuilder.ExportXmlTool)
                    File.WriteAllText((string)v[1], Schema);
                else if (toolName == NenaGdbBuilder.CreateFileGdbTool)
                    Directory.CreateDirectory(Path.Combine((string)v[0], (string)v[1]));
                else if (toolName == NenaGdbBuilder.ImportXmlTool)
                    ImportedXml = File.ReadAllText((string)v[1]);
                else if (toolName == NenaGdbBuilder.GetCountTool && CountFailure != null)
                    return Task.FromResult(CountFailure);
                else if (toolName == NenaGdbBuilder.GetCountTool)
                {
                    string layer = Path.GetFileName((string)v[0]);
                    using var report = JsonDocument.Parse(File.ReadAllText(Directory.GetFiles(Path.GetDirectoryName(Path.GetDirectoryName((string)v[0])), "*.report.json").Single()));
                    long n = Count(layer) ?? report.RootElement.GetProperty("layers").GetProperty(layer).GetInt64();
                    return Task.FromResult(GeoprocessingToolResult.Success("ok", n.ToString()));
                }
                return Task.FromResult(Handler?.Invoke(toolName, v) ?? GeoprocessingToolResult.Success("ok"));
            }
        }
    }
}
