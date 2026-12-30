using DuckDB.NET.Data;
using DuckDBGeoparquet.Services;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.RegularExpressions;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using System.Web;
using Xunit;

namespace DuckDBGeoparquet.Tests
{
    public class NenaRecipeTests
    {
        private const string Layer = "https://example.test/arcgis/rest/services/Points/FeatureServer/0";

        // A recipe with every kind of step and no spatial SQL, so it runs without the extension
        private const string Recipe = @"{
          ""recipe_version"": 1, ""job"": ""us-xx"", ""name"": ""Testland"", ""country"": ""US"",
          ""areas"": {""url"": ""https://example.test/counties/MapServer/1"", ""where"": ""STATE='00'"", ""geoid"": ""GEOID"", ""name"": ""NAME""},
          ""sources"": [
            {""key"": ""pts"", ""agency"": ""State 911"", ""layer"": ""SiteStructureAddressPoint"", ""covers"": ""*"", ""license_status"": ""unknown"", ""license_url"": """"},
            {""key"": ""psap"", ""agency"": ""State 911"", ""layer"": ""PsapPolygon"", ""covers"": [""00003""], ""license_status"": ""open"", ""license_url"": ""https://example.test/l""}],
          ""steps"": [
            {""sql"": ""CREATE TABLE seen (what VARCHAR)""},
            {""extent"": ""SELECT -73.5, 44.0, -73.0, 44.5""},
            {""fetch"": {""url"": ""https://example.test/arcgis/rest/services/Points/FeatureServer/{layer:Site Points}"", ""path"": ""@@WORK@@/pts.ndjson"", ""where"": ""1=1"", ""out_fields"": ""*"", ""query"": {}, ""page"": null, ""clip"": true, ""optional"": false, ""source"": ""pts""}},
            {""fetch"": {""url"": ""https://example.test/down/FeatureServer/0"", ""path"": ""@@WORK@@/psap.ndjson"", ""where"": ""1=1"", ""out_fields"": ""*"", ""query"": {}, ""page"": null, ""clip"": true, ""optional"": true, ""source"": ""psap""}},
            {""sql"": ""INSERT INTO seen SELECT p->>'NAME' FROM read_json('@@WORK@@/pts.ndjson', columns = {p: 'JSON', g: 'VARCHAR'})""},
            {""sql"": ""INSERT INTO seen SELECT 'psap' FROM read_json('@@WORK@@/psap.ndjson', columns = {p: 'JSON', g: 'VARCHAR'})""},
            {""when"": ""SELECT count(*) > 0 FROM seen"", ""steps"": [
              {""each"": ""SELECT unnest(['@@GEOID@@', '00002'])"", ""steps"": [
                {""download"": {""url"": ""https://example.test/zip/@@YEAR@@/@@EACH@@.zip"", ""path"": ""@@WORK@@/@@YEAR@@_@@EACH@@.zip"", ""years"": 3, ""note"": ""Census roads used.""}},
                {""sql"": ""INSERT INTO seen VALUES ('zip @@YEAR@@ @@EACH@@')""}]}]},
            {""when"": ""SELECT false"", ""steps"": [{""sql"": ""not sql""}]}],
          ""dropped"": ""SELECT 'SiteStructureAddressPoint', 'no_street', 2::BIGINT"",
          ""layers"": [{""layer"": ""SiteStructureAddressPoint"", ""table"": ""ssap"", ""geometry"": ""Point Z"", ""select"": ""SELECT 1 AS x WHERE false"", ""checks"": ""SELECT 1"", ""agency_fields"": []}]
        }";

        [Fact]
        public void Recipe_SaysWhoseDataItIs_AndNamesTheGeodatabase()
        {
            var recipe = NenaRecipe.Parse(Recipe);
            var note = Assert.Single(recipe.SourceNotes("00001"));
            Assert.Contains("State 911", note);
            Assert.Contains("Licence not confirmed", note);
            Assert.Equal(2, recipe.SourceNotes("00003").Count);
            Assert.Equal("NENA_us-xx_00001_St_John_s_County.gdb", recipe.GeodatabaseName(new NenaArea("00001", "St. John's County")));
            Assert.Throws<InvalidDataException>(() => NenaRecipe.Parse(Recipe.Replace("\"recipe_version\": 1", "\"recipe_version\": 2")));
        }

        [Fact]
        public async Task Reader_PagesByObjectId_ClipsTheCountToo_AndRetriesAnArcGisError()
        {
            using var dir = new TempFolder();
            var server = new FakeArcGis { Features = 5, MaxRecordCount = 2, FailFirst = 1 };
            string path = Path.Combine(dir.Path, "x.ndjson");

            var n = await Reader(server).FetchAsync(Layer, path, "1=1", "*",
                new Dictionary<string, string> { ["geometry"] = "1,2,3,4" }, null, CancellationToken.None);

            Assert.Equal(new NenaFetchCounts(5, 4), n); // the fifth has no geometry
            Assert.Equal(1, n.WithoutGeometry);
            var lines = File.ReadAllLines(path).Select(l => JsonDocument.Parse(l).RootElement).ToList();
            Assert.Equal(new[] { "Pt 0", "Pt 1", "Pt 2", "Pt 3" }, lines.Select(l => l.GetProperty("p").GetProperty("NAME").GetString()));
            Assert.Equal("Point", JsonDocument.Parse(lines[0].GetProperty("g").GetString()).RootElement.GetProperty("type").GetString());
            var queries = server.Requests.Where(u => u.AbsolutePath.EndsWith("/query")).Select(u => HttpUtility.ParseQueryString(u.Query)).ToList();
            Assert.All(queries, q => Assert.Equal("1,2,3,4", q["geometry"]));
            Assert.All(queries.Where(q => q["resultOffset"] != null), q => Assert.Equal("OBJECTID", q["orderByFields"]));
        }

        [Theory]
        [InlineData(0, false, 1)] // an empty page, once
        [InlineData(1, false, 1)] // a short page, once
        [InlineData(1, true, 99)] // the server always stops early and says so
        [InlineData(1, false, 99)] // and doesn't say so
        public async Task Reader_AsksAgainForWhatAPageLeftOut(int sent, bool saysSo, int times)
        {
            using var dir = new TempFolder();
            var server = new FakeArcGis { Features = 4, MaxRecordCount = 3, ShortPage = sent, SaysLimitExceeded = saysSo, ShortTimes = times };
            string path = Path.Combine(dir.Path, "x.ndjson");

            var n = await Reader(server).FetchAsync(Layer, path, "1=1", "*", new Dictionary<string, string>(), null, CancellationToken.None);

            Assert.Equal(new NenaFetchCounts(4, 4), n);
            Assert.Equal(new[] { "Pt 0", "Pt 1", "Pt 2", "Pt 3" },
                File.ReadAllLines(path).Select(l => JsonDocument.Parse(l).RootElement.GetProperty("p").GetProperty("NAME").GetString()));
        }

        [Fact]
        public async Task Reader_StopsWhenTheServerSendsLessOrMoreThanItCounts()
        {
            using var dir = new TempFolder();
            string path = Path.Combine(dir.Path, "x.ndjson");
            Task Read(FakeArcGis server) => Reader(server).FetchAsync(Layer, path, "1=1", "*", new Dictionary<string, string>(), null, CancellationToken.None);

            var less = await Assert.ThrowsAsync<IOException>(() => Read(new FakeArcGis { Features = 4, ShortPage = 0, ShortTimes = 99 }));
            Assert.Contains("0 of the 4 features", less.Message);
            var more = await Assert.ThrowsAsync<IOException>(() => Read(new FakeArcGis { Features = 4, MaxRecordCount = 2, IgnoresPaging = true }));
            Assert.Contains("sent 8 features, but its own count is 4", more.Message);
        }

        [Fact]
        public async Task Runner_StopsOnARequiredLayerWithAGap_AndLeavesAnOptionalOneEmpty()
        {
            using var dir = new TempFolder();
            using var connection = new DuckDBConnection("DataSource=:memory:");
            connection.Open();
            FakeArcGis Server() => new() { Features = 4, ShortPage = 0, ShortTimes = 99 };
            await Assert.ThrowsAsync<IOException>(() =>
                new NenaRecipeRunner(connection, Reader(Server())).RunAsync(NenaRecipe.Parse(Recipe), "00001", dir.Path));

            var result = await new NenaRecipeRunner(connection, Reader(Server()), thisYear: 2026)
                .RunAsync(NenaRecipe.Parse(Recipe.Replace("\"optional\": false", "\"optional\": true").Replace("CREATE TABLE", "CREATE OR REPLACE TABLE")), "00001", dir.Path);
            Assert.Contains(result.Warnings, w => w.StartsWith("SiteStructureAddressPoint") && w.Contains("0 of the 4 features"));
            Assert.Empty(result.Reads);
        }

        [Fact]
        public async Task Runner_ReportsWhatItReceived_AndFeaturesWithoutALocation()
        {
            using var dir = new TempFolder();
            using var connection = new DuckDBConnection("DataSource=:memory:");
            connection.Open();

            var result = await new NenaRecipeRunner(connection, Reader(new FakeArcGis { Features = 5 }), thisYear: 2026)
                .RunAsync(NenaRecipe.Parse(Recipe), "00001", dir.Path);

            Assert.StartsWith("Received all 5 features", Assert.Single(result.Reads));
            Assert.StartsWith("1 of 5 features have no location", result.Warnings[0]);
            using var report = JsonDocument.Parse(File.ReadAllText(result.ReportPath));
            Assert.Equal(1, report.RootElement.GetProperty("reads").GetArrayLength());
        }

        [Fact]
        public async Task Reader_ListsCountiesByName()
        {
            var areas = await Reader(new FakeArcGis()).ListAreasAsync(NenaRecipe.Parse(Recipe).Areas, CancellationToken.None);
            Assert.Equal(new[] { new NenaArea("00003", "Alpha County"), new NenaArea("00001", "Beta County") }, areas);
        }

        [Fact]
        public async Task Runner_RunsEachKindOfStep_AndLeavesAnUnreachableServiceLayerEmpty()
        {
            using var dir = new TempFolder("it's");
            using var connection = new DuckDBConnection("DataSource=:memory:");
            connection.Open();
            var server = new FakeArcGis { Features = 3 };

            var result = await new NenaRecipeRunner(connection, Reader(server), thisYear: 2026)
                .RunAsync(NenaRecipe.Parse(Recipe), "00001", dir.Path);

            using var command = connection.CreateCommand();
            command.CommandText = "SELECT string_agg(what, ',') FROM seen";
            Assert.Equal("Pt 0,Pt 1,Pt 2,zip 2025 00001,zip 2025 00002", command.ExecuteScalar()); // 2026 is a 404
            Assert.Equal(2, result.Warnings.Count);
            Assert.Contains("PsapPolygon", result.Warnings[0]);
            Assert.Equal("Census roads used.", result.Warnings[1]);
            Assert.Empty(result.GeoPackages);
            var clip = server.Requests.Where(u => u.AbsolutePath.EndsWith("FeatureServer/7/query")).Select(u => HttpUtility.ParseQueryString(u.Query)["geometry"]);
            Assert.All(clip, g => Assert.Equal("-73.5,44,-73,44.5", g));
            using var report = JsonDocument.Parse(File.ReadAllText(result.ReportPath));
            Assert.Equal(2, report.RootElement.GetProperty("dropped")[0].GetProperty("n").GetInt64());
            Assert.Empty(NenaGdbPlan.FromReport(File.ReadAllText(result.ReportPath)).Layers);
        }

        [Fact]
        public async Task Runner_StopsWhenARequiredLayerIsDown_OrCancelled()
        {
            using var dir = new TempFolder();
            using var connection = new DuckDBConnection("DataSource=:memory:");
            connection.Open();
            var recipe = NenaRecipe.Parse(Recipe.Replace("\"optional\": true", "\"optional\": false"));
            await Assert.ThrowsAsync<HttpRequestException>(() =>
                new NenaRecipeRunner(connection, Reader(new FakeArcGis())).RunAsync(recipe, "00001", dir.Path));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                new NenaRecipeRunner(connection, Reader(new FakeArcGis())).RunAsync(recipe, "00001", dir.Path, null, new CancellationToken(true)));
            await Assert.ThrowsAsync<ArgumentException>(() =>
                new NenaRecipeRunner(connection, Reader(new FakeArcGis())).RunAsync(recipe, "1' OR '1", dir.Path));
        }

        [Fact]
        public async Task Builder_AppendsFromOneGeoPackagePerLayer()
        {
            using var dir = new TempFolder();
            string report = Path.Combine(dir.Path, "report.json");
            File.WriteAllText(report, @"{""layers"": {""A2Polygon"": 1, ""FirePolygon"": 0}, ""agency_owed"": {}, ""problems"": {}}");
            var gp = new RecordingGeoprocessing();

            var result = await new NenaGdbBuilder(gp).BuildAsync(report, layer => NenaGdbBuilder.GeoPackageTable($"{layer}.gpkg", layer),
                Path.Combine(dir.Path, "x.gdb"), Path.Combine(RepoRoot, "Nena", NenaGdbBuilder.TemplateZipName), overwriteExisting: false);

            Assert.True(result.Succeeded, string.Join("\n", result.Messages));
            Assert.Equal(Path.Combine("A2Polygon.gpkg", "main.A2Polygon"), Assert.Single(gp.Appended));
        }

        public static TheoryData<string> Bundled()
        {
            var data = new TheoryData<string>();
            foreach (string file in Directory.GetFiles(Path.Combine(RepoRoot, "Nena", "recipes"), "*.json").OrderBy(f => f, StringComparer.Ordinal))
                data.Add(Path.GetFileNameWithoutExtension(file));
            return data;
        }

        /// <summary>
        /// Every statement of every shipped recipe, on the add-in's own DuckDB: one square county and services with no
        /// features. The county itself must come out as an A2Polygon, in a GeoPackage ArcGIS can open.
        /// </summary>
        [SkippableTheory]
        [MemberData(nameof(Bundled))]
        public async Task BundledRecipe_RunsOnThisDuckDb(string job)
        {
            var recipe = NenaRecipe.Parse(File.ReadAllText(Path.Combine(RepoRoot, "Nena", "recipes", job + ".json")));
            Assert.Equal(job, recipe.Job);
            Assert.All(recipe.Sources, s => Assert.Contains(s.LicenseStatus, new[] { "open", "share-alike", "unknown" }));
            using var dir = new TempFolder();
            using var connection = new DuckDBConnection("DataSource=:memory:");
            connection.Open();
            TestSpatialExtension.Load(connection);

            // a state with only some of its counties worked out (California) names them in the list the user picks from
            string county = Regex.Match(recipe.Areas.Where, @"IN \('(\d+)'") is { Success: true } m ? m.Groups[1].Value : "00001";

            var result = await new NenaRecipeRunner(connection, Reader(new FakeArcGis { County = county })).RunAsync(recipe, county, dir.Path);

            Assert.Equal(1, result.LayerCounts["A2Polygon"]);
            Assert.Equal(0, result.LayerCounts["SiteStructureAddressPoint"]);
            using var command = connection.CreateCommand();
            command.CommandText = $"SELECT layers[1].geometry_fields[1].type FROM ST_Read_Meta('{GeoParquetSql.EscapeSqlLiteral(result.GeoPackages["A2Polygon"].Replace('\\', '/'))}')";
            Assert.Equal("Multi Polygon", command.ExecuteScalar());
            Assert.Contains("A2Polygon", NenaGdbPlan.FromReport(File.ReadAllText(result.ReportPath)).Layers);
        }

        private static ArcGisFeatureReader Reader(HttpMessageHandler server) => new(new HttpClient(server), TimeSpan.FromMilliseconds(1));

        private static string RepoRoot
        {
            get
            {
                for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir != null; dir = dir.Parent)
                    if (File.Exists(Path.Combine(dir.FullName, "DuckDBGeoparquet.csproj")))
                        return dir.FullName;
                throw new DirectoryNotFoundException("repository root");
            }
        }

        private sealed class RecordingGeoprocessing : IGeoprocessingRunner
        {
            public List<string> Appended { get; } = new();
            public Task<GeoprocessingToolResult> ExecuteAsync(string toolName, IReadOnlyList<object> values, bool overwriteOutput, CancellationToken cancellationToken = default)
            {
                if (toolName == NenaGdbBuilder.AppendTool)
                    Appended.Add((string)values[0]);
                else if (toolName == NenaGdbBuilder.CreateFileGdbTool)
                    Directory.CreateDirectory(Path.Combine((string)values[0], (string)values[1]));
                return Task.FromResult(GeoprocessingToolResult.Success(returnValue: "1"));
            }
        }

        private sealed class TempFolder : IDisposable
        {
            public string Path { get; }
            public TempFolder(string name = "t") =>
                Directory.CreateDirectory(Path = System.IO.Path.Combine(System.IO.Path.GetTempPath(), "nena_" + Guid.NewGuid().ToString("N"), name));
            public void Dispose() => Directory.Delete(System.IO.Path.GetDirectoryName(Path), recursive: true);
        }

        /// <summary>ArcGIS services: points on the point service, one square county on every boundary service, a server
        /// that is always down, zips for 2025 only, and nothing anywhere else.</summary>
        private sealed class FakeArcGis : HttpMessageHandler
        {
            public int Features { get; init; }
            public int MaxRecordCount { get; init; } = 1000;
            public int FailFirst { get; init; }
            /// <summary>The first <see cref="ShortTimes"/> pages hold at most this many features.</summary>
            public int ShortPage { get; init; }
            public int ShortTimes { get; init; }
            public bool SaysLimitExceeded { get; init; }
            /// <summary>A server without paging: every page is the first one.</summary>
            public bool IgnoresPaging { get; init; }
            private int _pages;
            public string County { get; init; } = "00001";
            public ConcurrentQueue<Uri> Requests { get; } = new();
            private int _failed;

            protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken token)
            {
                token.ThrowIfCancellationRequested();
                Uri uri = request.RequestUri;
                Requests.Enqueue(uri);
                if (uri.AbsolutePath.StartsWith("/down/"))
                    return Answer("busy", HttpStatusCode.ServiceUnavailable);
                if (uri.AbsolutePath.EndsWith(".zip"))
                    return uri.AbsolutePath.Contains("/2025/") && uri.Host == "example.test" ? Answer("PK zip") : Answer("", HttpStatusCode.NotFound);
                if (Interlocked.Increment(ref _failed) <= FailFirst)
                    return Answer(@"{""error"": {""code"": 500}}");
                if (!uri.AbsolutePath.EndsWith("/query"))
                    return Answer($@"{{""maxRecordCount"": {MaxRecordCount}, ""objectIdField"": ""OBJECTID"", ""layers"": [
                        {{""id"": 7, ""name"": ""Site Points""}}, {{""id"": 1, ""name"": ""County Subdivisions""}}, {{""id"": 4, ""name"": ""Incorporated Places""}}]}}");

                var q = HttpUtility.ParseQueryString(uri.Query);
                if (q["returnDistinctValues"] == "true")
                    return Answer(@"{""features"": [{""attributes"": {""GEOID"": ""00001"", ""NAME"": ""Beta County""}}, {""attributes"": {""GEOID"": ""00003"", ""NAME"": ""Alpha County""}}]}");
                bool points = uri.Host == "example.test", boundary = uri.Host is "tigerweb.geo.census.gov" or "geo.statcan.gc.ca";
                int total = points ? Features : boundary ? 1 : 0;
                if (q["returnCountOnly"] == "true")
                    return Answer($@"{{""count"": {total}}}");
                int start = IgnoresPaging ? 0 : int.Parse(q["resultOffset"]), size = IgnoresPaging ? total : int.Parse(q["resultRecordCount"]);
                bool cut = points && Interlocked.Increment(ref _pages) <= ShortTimes && size > ShortPage;
                var features = Enumerable.Range(start, cut ? ShortPage : size).Where(i => i < total)
                    .Select(i => points
                        ? $@"{{""properties"": {{""NAME"": ""Pt {i}""}}, ""geometry"": {(i == 4 ? "null" : @"{""type"": ""Point"", ""coordinates"": [1, 2]}")}}}"
                        : @"{""properties"": {""GEOID"": ""00001"", ""NAME"": ""Beta County"", ""BASENAME"": ""Beta"", ""FUNCSTAT"": ""A"", ""CDUID"": ""00001"", ""CDNAME"": ""Beta"", ""CSDUID"": ""0000101"", ""CSDNAME"": ""Beta"", ""CSDTYPE"": ""CY""},
                             ""geometry"": {""type"": ""Polygon"", ""coordinates"": [[[-73.2, 44.0], [-73.0, 44.0], [-73.0, 44.2], [-73.2, 44.2], [-73.2, 44.0]]]}}".Replace("00001", County));
                string flag = cut && SaysLimitExceeded ? @"""properties"": {""exceededTransferLimit"": true}, " : "";
                return Answer($@"{{{flag}""features"": [{string.Join(",", features)}]}}");
            }

            private static Task<HttpResponseMessage> Answer(string body, HttpStatusCode status = HttpStatusCode.OK)
                => Task.FromResult(new HttpResponseMessage(status) { Content = new StringContent(body, Encoding.UTF8, "application/json") });
        }
    }
}
