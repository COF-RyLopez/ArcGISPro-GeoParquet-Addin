using DuckDB.NET.Data;
using DuckDBGeoparquet.Models;
using DuckDBGeoparquet.Services;
using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace DuckDBGeoparquet.Tests
{
    public sealed class DuckDBExecutionTests : IDisposable
    {
        private readonly DuckDBConnection _connection = new("DataSource=:memory:");
        private readonly string _folder = Path.Combine(Path.GetTempPath(), "overture-tests-" + Guid.NewGuid().ToString("N"));
        public DuckDBExecutionTests()
        {
            Directory.CreateDirectory(_folder);
            _connection.Open();
        }
        private void Sql(string sql) { using var command = _connection.CreateCommand(); command.CommandText = sql; command.ExecuteNonQuery(); }
        private object Scalar(string sql) { using var command = _connection.CreateCommand(); command.CommandText = sql; return command.ExecuteScalar(); }
        private void Spatial() => TestSpatialExtension.Load(_connection);

        [SkippableFact]
        public void ExportRoundTrip_PreservesRoadSourceAndQuotedPath()
        {
            Spatial();
            string file = Path.Combine(_folder, "O'Brien.parquet");
            Sql(GeoParquetSql.BuildCopyCommand("SELECT 'road1' id, ST_GeomFromText('LINESTRING(-2 0, 2 0)') geometry, ['connector1','connector2'] connectors, ['source1'] sources", file));
            Sql(S3Ingester.BuildLoadQuery(file, "segment", new[] { "id", "geometry", "connectors", "sources" },
                new ExtentBounds(-1, -1, 1, 1), preserveSource: true));
            Assert.Equal("LINESTRING (-2 0, 2 0)", Scalar("SELECT ST_AsText(geometry) FROM current_table"));
            Assert.Equal("connector2", Scalar("SELECT connectors[2] FROM current_table"));
            Assert.Equal("source1", Scalar("SELECT sources[1] FROM current_table"));
            string archive = Path.Combine(_folder, "source.geoparquet");
            Sql(GeoParquetSql.BuildCopyCommand($"SELECT * EXCLUDE({GeoParquetSql.InternalGeometryTypeColumn}) FROM current_table", archive));
            Sql(S3Ingester.BuildDisplayTableCommand("segment", new[] { "id", "geometry", "connectors", "sources", GeoParquetSql.InternalGeometryTypeColumn }, false));
            Assert.Equal("LINESTRING (-2 0, 2 0)", Scalar("SELECT ST_AsText(geometry) FROM current_table"));
            Assert.Equal(0, GeoParquetSql.ToInt32(Scalar("SELECT count(*) FROM pragma_table_info('current_table') WHERE name='connectors'")));
            Assert.Equal("connector2", Scalar($"SELECT connectors[2] FROM read_parquet('{GeoParquetSql.EscapeSqlLiteral(archive)}')"));

        }

        [SkippableFact]
        public void CustomSource_RenamedGeometryColumn_ProbesAndLoads()
        {
            Spatial();
            string file = Path.Combine(_folder, "custom.parquet");
            Sql($"COPY (SELECT 'a' id, ST_Point(-119, 36) geom) TO '{GeoParquetSql.EscapeSqlLiteral(file)}' (FORMAT 'PARQUET')");

            // Probe: DESCRIBE finds the GEOMETRY-typed column under its own name.
            var columns = new System.Collections.Generic.List<(string, string)>();
            using (var command = _connection.CreateCommand())
            {
                command.CommandText = UserSourceStore.BuildProbeQuery(file);
                using var reader = command.ExecuteReader();
                while (reader.Read()) columns.Add((reader.GetString(0), reader.GetString(1)));
            }
            var (geometryColumn, isWkb) = UserSourceStore.PickGeometryColumn(columns);
            Assert.Equal("geom", geometryColumn);
            Assert.False(isWkb);

            // Load: the wrapped query surfaces it as "geometry" and spatially filters.
            Sql(S3Ingester.BuildLoadQuery(file, "my_source", new[] { "id", "geometry" },
                new ExtentBounds(-120, 35, -118, 37), preserveSource: true, geometryColumn: geometryColumn, geometryIsWkb: isWkb));
            Assert.Equal("POINT (-119 36)", Scalar("SELECT ST_AsText(geometry) FROM current_table"));

            // Outside the extent nothing loads.
            Sql(S3Ingester.BuildLoadQuery(file, "my_source", new[] { "id", "geometry" },
                new ExtentBounds(0, 0, 1, 1), preserveSource: true, geometryColumn: geometryColumn, geometryIsWkb: isWkb));
            Assert.Equal(0L, GeoParquetSql.ToInt64(Scalar("SELECT count(*) FROM current_table")));
        }

        [SkippableFact]
        public void CustomSource_WkbGeometryColumn_ProbesAndLoads()
        {
            Spatial();
            string file = Path.Combine(_folder, "wkb.parquet");
            Sql($"COPY (SELECT 'a' id, ST_AsWKB(ST_Point(-119, 36))::BLOB wkb_geometry) TO '{GeoParquetSql.EscapeSqlLiteral(file)}' (FORMAT 'PARQUET')");

            var columns = new System.Collections.Generic.List<(string, string)>();
            using (var command = _connection.CreateCommand())
            {
                command.CommandText = UserSourceStore.BuildProbeQuery(file);
                using var reader = command.ExecuteReader();
                while (reader.Read()) columns.Add((reader.GetString(0), reader.GetString(1)));
            }
            var (geometryColumn, isWkb) = UserSourceStore.PickGeometryColumn(columns);
            Assert.Equal("wkb_geometry", geometryColumn);
            Assert.True(isWkb);

            Sql(S3Ingester.BuildLoadQuery(file, "my_source", new[] { "id", "geometry" },
                new ExtentBounds(-120, 35, -118, 37), preserveSource: true, geometryColumn: geometryColumn, geometryIsWkb: isWkb));
            Assert.Equal("POINT (-119 36)", Scalar("SELECT ST_AsText(geometry) FROM current_table"));
        }

        [Theory]
        [InlineData("'1','2','3'", 0L, "1", 1L)]
        [InlineData("'0','0','0'", 2L, "0", 3L)]
        [InlineData("'a','b','b','c','c','c'", 3L, "c", 3L)]
        public void DuplicateRecordIdSummary_CountsRepeatedIds(string ids, long duplicateRows, string topValue, long topCount)
        {
            Sql($"CREATE TABLE gers_user_input AS SELECT unnest([{ids}]) AS record_id");
            using var command = _connection.CreateCommand();
            command.CommandText = GersSql.BuildDuplicateRecordIdSummaryQuery();
            using var reader = command.ExecuteReader();
            Assert.True(reader.Read());
            Assert.Equal(duplicateRows, Convert.ToInt64(reader.GetValue(0)));
            Assert.Equal(topValue, Convert.ToString(reader.GetValue(1)));
            Assert.Equal(topCount, Convert.ToInt64(reader.GetValue(2)));
        }

        // Fresno retest on PR 52: PHO RESTAURANT at 3141 E McKinley ranked Pho 75 (3127) above
        // Pho 99 (3141) on name similarity. The house numbers conflict and an exact-address
        // candidate clears the score threshold, so the link is held for review instead.
        private void CreateMcKinleyPlaces(string file, bool includeExactAlternative)
        {
            string pho99 = includeExactAlternative
                ? " UNION ALL SELECT 'gers-pho99', 'Pho 99', '3141 E McKinley Ave', ST_Point(-119.75038, 36.7535)"
                : string.Empty;
            Sql(GeoParquetSql.BuildCopyCommand(
                "SELECT 'gers-pho75' AS id, 'Pho 75 Oriental Restaurant' AS name, '3127 E McKinley Ave' AS address_freeform, ST_Point(-119.74962, 36.7535) AS geometry" + pho99,
                file));
        }

        private void CreateMcKinleyInput(params (string Id, string Name, string Address)[] rows)
        {
            var selects = new System.Collections.Generic.List<string>();
            foreach (var row in rows)
            {
                selects.Add($"SELECT '{row.Id}' AS record_id, '{row.Id}' AS source_record_key, '{row.Name}' AS name, '{row.Address}' AS address, 'FRESNO' AS city, 'CA' AS state, '' AS postcode, -119.75::DOUBLE AS longitude, 36.7535::DOUBLE AS latitude");
            }
            Sql($"CREATE TABLE gers_user_input AS {string.Join(" UNION ALL ", selects)}");
        }

        private static readonly string[] McKinleyColumns = ["id", "name", "address_freeform", "geometry"];

        [SkippableFact]
        public void PlacesMatching_HoldsConflictingHouseNumberWhenExactAddressCandidateExists()
        {
            Spatial(); Sql(GersSql.BuildUtilityFunctionsCommand());
            string file = Path.Combine(_folder, "mckinley.parquet");
            CreateMcKinleyPlaces(file, includeExactAlternative: true);
            CreateMcKinleyInput(("19410175", "PHO RESTAURANT", "3141 E MCKINLEY AVE"));

            Sql(GersSql.BuildPlacesCandidateTablesCommand(file, new GersifyOptions(), McKinleyColumns));

            Assert.Equal("gers-pho75", Scalar("SELECT overture_id FROM gers_candidates WHERE candidate_rank = 1"));
            Assert.Equal(0L, Convert.ToInt64(Scalar("SELECT count(*) FROM gers_accepted")));
            Assert.Equal(1L, Convert.ToInt64(Scalar("SELECT count(*) FROM gers_held_for_review")));
            Assert.Equal("review", Scalar("SELECT gers_link_review FROM gers_output"));
            Assert.True(Scalar("SELECT gers_id FROM gers_output") is DBNull);
            Assert.Equal("gers-pho75", Scalar("SELECT gers_review_top_id FROM gers_output"));
            Assert.Equal("gers-pho99", Scalar("SELECT gers_review_exact_id FROM gers_output"));
            string reason = Convert.ToString(Scalar("SELECT gers_review_reason FROM gers_output"));
            Assert.StartsWith("House number 3141 differs from top candidate Pho 75 Oriental Restaurant at 3127 E McKinley Ave", reason);
            Assert.Contains("Pho 99 at 3141 E McKinley Ave matches the address exactly", reason);
        }

        [SkippableFact]
        public void PlacesMatching_KeepsConflictingLinkWithoutExactAddressCandidate()
        {
            Spatial(); Sql(GersSql.BuildUtilityFunctionsCommand());
            string file = Path.Combine(_folder, "mckinley-no-alt.parquet");
            CreateMcKinleyPlaces(file, includeExactAlternative: false);
            CreateMcKinleyInput(("19410175", "PHO RESTAURANT", "3141 E MCKINLEY AVE"));

            Sql(GersSql.BuildPlacesCandidateTablesCommand(file, new GersifyOptions(), McKinleyColumns));

            Assert.Equal("gers-pho75", Scalar("SELECT gers_id FROM gers_output"));
            Assert.Equal(0L, Convert.ToInt64(Scalar("SELECT count(*) FROM gers_held_for_review")));
            Assert.True(Scalar("SELECT gers_review_reason FROM gers_output") is DBNull);
        }

        [SkippableFact]
        public void PlacesMatching_ExactAddressTopCandidateIsNotHeld()
        {
            Spatial(); Sql(GersSql.BuildUtilityFunctionsCommand());
            string file = Path.Combine(_folder, "mckinley-3127.parquet");
            CreateMcKinleyPlaces(file, includeExactAlternative: true);
            CreateMcKinleyInput(("34325075", "PHO 75 ORIENTAL RESTAURANT", "3127 E MCKINLEY AVE"));

            Sql(GersSql.BuildPlacesCandidateTablesCommand(file, new GersifyOptions(), McKinleyColumns));

            Assert.Equal("gers-pho75", Scalar("SELECT gers_id FROM gers_output"));
            Assert.Equal("linked", Scalar("SELECT gers_link_review FROM gers_output"));
            Assert.Equal(0L, Convert.ToInt64(Scalar("SELECT count(*) FROM gers_held_for_review")));
        }

        [SkippableFact]
        public void AddressesMatching_CreatesEmptyHeldForReviewTable()
        {
            Spatial(); Sql(GersSql.BuildUtilityFunctionsCommand());
            string file = Path.Combine(_folder, "addresses-held.parquet");
            Sql(GeoParquetSql.BuildCopyCommand("SELECT 'gers1' id, '12' number, 'Main St' street, ST_Point(-119,36) geometry", file));
            Sql("CREATE TABLE gers_user_input AS SELECT '1' record_id, 'local1' source_record_key, '' AS name, '12 Main St' address, '' city, '' state, '' postcode, -119::DOUBLE longitude, 36::DOUBLE latitude");
            Sql(GersSql.BuildAddressesCandidateTablesCommand(file, new GersifyOptions(), new[] { "id", "number", "street", "geometry" }));
            Assert.Equal(0L, Convert.ToInt64(Scalar("SELECT count(*) FROM gers_held_for_review")));
            Assert.Equal(1L, Convert.ToInt64(Scalar("SELECT count(*) FROM gers_accepted")));
        }

        [SkippableTheory]
        [InlineData("12 Main St", 0.0001, 1)]
        [InlineData("12 1/2 Main St", 0, 0)]
        [InlineData("123 Main St", 0, 0)]
        [InlineData("12 Main St Apt 2", 0, 0)]
        public void AddressMatching_UsesRadiusAndFullHouseNumber(string address, double offset, long expected)
        {
            Spatial();
            Sql(GersSql.BuildUtilityFunctionsCommand());
            string file = Path.Combine(_folder, "addresses.parquet");
            Sql(GeoParquetSql.BuildCopyCommand("SELECT 'gers1' id, '12' number, 'Main St' street, ST_Point(-119,36) geometry, struct_pack(xmin := -119, xmax := -119, ymin := 36, ymax := 36) bbox", file));
            Sql($"CREATE TABLE gers_user_input AS SELECT '1' record_id, 'local1' source_record_key, '' AS name, '{address}' address, '' city, '' state, '' postcode, {-119 + offset:R}::DOUBLE longitude, 36::DOUBLE latitude");
            var options = new GersifyOptions { InputExtent = new ExtentBounds(-119 + offset, 36, -119 + offset, 36) };
            Sql(GersSql.BuildAddressesCandidateTablesCommand(file, options, new[] { "id", "number", "street", "geometry", "bbox" }));
            Assert.Equal(expected, GeoParquetSql.ToInt64(Scalar("SELECT count(*) FROM gers_accepted")));
        }

        [SkippableTheory]
        [InlineData("12 Main St Apt 2", 0)]
        [InlineData("12 Main St Apt 3", 1)]
        public void AddressMatching_RequiresMatchingUnit(string address, long expected)
        {
            Spatial(); Sql(GersSql.BuildUtilityFunctionsCommand());
            string file = Path.Combine(_folder, "units.parquet");
            Sql(GeoParquetSql.BuildCopyCommand("SELECT 'gers1' id, '12' number, 'Main St' street, 'Apt 3' unit, ST_Point(-119,36) geometry", file));
            Sql($"CREATE TABLE gers_user_input AS SELECT '1' record_id, 'local1' source_record_key, '' AS name, '{address}' address, '' city, '' state, '' postcode, -119::DOUBLE longitude, 36::DOUBLE latitude");
            Sql(GersSql.BuildAddressesCandidateTablesCommand(file, new GersifyOptions(), new[] { "id", "number", "street", "unit", "geometry" }));
            Assert.Equal(expected, GeoParquetSql.ToInt64(Scalar("SELECT count(*) FROM gers_accepted")));
        }

        [SkippableTheory]
        [InlineData(179.9999, 0, -179.9999, 0)]
        [InlineData(0, 89.9999, 180, 89.9999)]
        public void AddressMatching_HandlesDatelineAndPolarDistances(double x, double y, double candidateX, double candidateY)
        {
            Spatial(); Sql(GersSql.BuildUtilityFunctionsCommand());
            string file = Path.Combine(_folder, "edge.parquet");
            Sql(GeoParquetSql.BuildCopyCommand(FormattableString.Invariant($"SELECT 'gers1' id, '12' number, 'Main St' street, ST_Point({candidateX:R},{candidateY:R}) geometry, struct_pack(xmin := {candidateX:R}, xmax := {candidateX:R}, ymin := {candidateY:R}, ymax := {candidateY:R}) bbox"), file));
            Sql(FormattableString.Invariant($"CREATE TABLE gers_user_input AS SELECT '1' record_id, 'local1' source_record_key, '' AS name, '12 Main St' address, '' city, '' state, '' postcode, {x:R}::DOUBLE longitude, {y:R}::DOUBLE latitude"));
            Sql(GersSql.BuildAddressesCandidateTablesCommand(file, new GersifyOptions { InputExtent = new ExtentBounds(x,y,x,y) }, new[] { "id", "number", "street", "geometry", "bbox" }));
            Assert.Equal(1, GeoParquetSql.ToInt64(Scalar("SELECT count(*) FROM gers_accepted")));
            Assert.InRange(Convert.ToDouble(Scalar("SELECT distance_m FROM gers_accepted")), 20, 25);
        }

        [SkippableFact]
        public async Task LocalSearch_FindsFullAddressWithPostalCity()
        {
            Spatial();
            string file = Path.Combine(_folder, "city.parquet");
            Sql(GeoParquetSql.BuildCopyCommand("SELECT '12' number, 'Main St' street, 'Fresno' postal_city, 'CA' region, '93721' postcode, ST_Point(-119,36) geometry", file));
            using var manager = new DuckDBManager();
            manager.Connection.Open();
            TestSpatialExtension.Load(manager.Connection);
            var candidates = await manager.RunAsync(() => new GeocoderEngine(manager).SearchAddressCandidatesAsync(file, "12 main st fresno ca 93721"));
            Assert.Single(candidates);
            Assert.Equal("12 Main St, Fresno, CA, 93721", candidates[0].DisplayLabel);
        }

        [SkippableFact]
        public void ExplicitCatalogFiles_ReadOnlySelectedAssets()
        {
            Spatial();
            string selected = Path.Combine(_folder, "selected.parquet");
            string excluded = Path.Combine(_folder, "excluded.parquet");
            Sql(GeoParquetSql.BuildCopyCommand("SELECT 'selected' id, ST_Point(0,0) geometry", selected));
            Sql(GeoParquetSql.BuildCopyCommand("SELECT 'excluded' id, ST_Point(0,0) geometry", excluded));
            Sql(S3Ingester.BuildLoadQuery(Path.Combine(_folder, "*.parquet"), "address", new[] { "id", "geometry" },
                new ExtentBounds(-1, -1, 1, 1), preserveSource: true, files: new[] { selected }));
            Assert.Equal(1, GeoParquetSql.ToInt32(Scalar("SELECT count(*) FROM current_table")));
            Assert.Equal("selected", Scalar("SELECT id FROM current_table"));
        }

        [Fact]
        public async Task Worker_InterruptsNativeQueryAndAllowsNextJob()
        {
            using var queue = new DuckDBJobQueue();
            using var cancellation = new CancellationTokenSource();
            using var command = _connection.CreateCommand();
            command.CommandText = "SELECT sum(sin(i)) FROM range(10000000000) t(i)";
            var started = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var running = queue.RunAsync(async () =>
            {
                started.SetResult(true);
                return await command.ExecuteScalarAsync();
            }, command.Cancel, cancellation.Token);
            await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            // Let the native query start; test has a bounded wall-clock failure signal.
            await Task.Delay(100);
            Assert.False(running.IsCompleted);
            cancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => running.WaitAsync(TimeSpan.FromSeconds(5)));
            var value = await queue.RunAsync(() => Task.FromResult(Scalar("SELECT 42")), command.Cancel);
            Assert.Equal(42, Convert.ToInt32(value));
        }

        [Fact]
        public async Task Worker_QueuedCancellationCannotInterruptActiveJob()
        {
            using var queue = new DuckDBJobQueue();
            var entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            int interrupted = 0;
            var first = queue.RunAsync(async () => { entered.SetResult(true); return await release.Task; }, () => Interlocked.Increment(ref interrupted));
            await entered.Task;
            using var cancelled = new CancellationTokenSource();
            var second = queue.RunAsync(() => Task.FromResult(true), () => Interlocked.Increment(ref interrupted), cancelled.Token);
            cancelled.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => second);
            Assert.Equal(0, interrupted);
            release.SetResult(true);
            Assert.True(await first);
        }

        [Fact]
        public void DisplayTable_DerivedPlaceAndProvenanceColumns_MatchCorrelatedSubquerySemantics()
        {
            // Rows cover NULL lists, empty lists, blank/NULL members, duplicates and
            // first-seen order. Expected values are what the previous correlated
            // "(SELECT string_agg(...) FROM unnest(...))" expressions returned, except
            // that DISTINCT lists are now in first-seen order (string_agg DISTINCT
            // used hash order, e.g. "Fresno | Clovis").
            Sql(@"CREATE OR REPLACE TABLE current_table AS SELECT * FROM (VALUES
                (1, [{'freeform': '1 Main St', 'locality': 'Fresno', 'region': 'CA', 'postcode': '93721-1234', 'country': 'US'}],
                    [{'dataset': 'OpenStreetMap', 'record_id': 'w123@4', 'update_time': '2026-01-01'}, {'dataset': 'meta', 'record_id': NULL, 'update_time': NULL}]),
                (2, [{'freeform': ' ', 'locality': 'Clovis', 'region': NULL, 'postcode': '', 'country': 'US'},
                     {'freeform': '2 Elm', 'locality': 'Fresno', 'region': 'CA', 'postcode': '93612', 'country': 'US'},
                     {'freeform': '3 Oak', 'locality': 'Clovis', 'region': 'CA', 'postcode': '93612', 'country': 'US'}],
                    [{'dataset': '', 'record_id': NULL, 'update_time': NULL}, {'dataset': 'Microsoft', 'record_id': 'm1', 'update_time': '2025-05-05'},
                     {'dataset': 'meta', 'record_id': 'x', 'update_time': NULL}, {'dataset': 'Microsoft', 'record_id': 'm2', 'update_time': NULL}]),
                (3, [], []),
                (4, NULL, NULL)
            ) AS t(id, addresses, sources)");
            var columns = new[] { "id", "addresses", "sources" };
            Sql(S3Ingester.BuildDisplayTableCommand("place", columns, provenance: true));

            string Row(int id) => Convert.ToString(Scalar($@"SELECT concat_ws(' ; ',
                coalesce(address_freeform, '∅'), coalesce(address_locality, '∅'), coalesce(address_region, '∅'),
                coalesce(address_postcode, '∅'), coalesce(address_country, '∅'), source_count::VARCHAR,
                coalesce(source_datasets, '∅'), coalesce(source_primary_dataset, '∅'), coalesce(source_primary_record_id, '∅'),
                coalesce(source_primary_update_time, '∅'), coalesce(source_edit_url, '∅'), source_edit_platform)
                FROM current_table WHERE id = {id}"));

            Assert.Equal("1 Main St ; Fresno ; CA ; 93721 ; US ; 2 ; OpenStreetMap | meta ; OpenStreetMap ; w123@4 ; 2026-01-01 ; https://www.openstreetmap.org/edit?way=123 ; OpenStreetMap", Row(1));
            Assert.Equal("2 Elm | 3 Oak ; Clovis | Fresno ; CA ; 93612 ; US ; 4 ; Microsoft | meta ; Microsoft ; m1 ; 2025-05-05 ; ∅ ; Microsoft", Row(2));
            Assert.Equal("∅ ; ∅ ; ∅ ; ∅ ; ∅ ; 0 ; ∅ ; ∅ ; ∅ ; ∅ ; ∅ ; Unknown source", Row(3));
            Assert.Equal("∅ ; ∅ ; ∅ ; ∅ ; ∅ ; 0 ; ∅ ; ∅ ; ∅ ; ∅ ; ∅ ; Unknown source", Row(4));
        }

        // Overture reordered the bbox struct in 2026-12-16.0: xmin, xmax, ymin, ymax became
        // xmin, ymin, xmax, ymax (GeoParquet 1.1). Users keep snapshots from both sides of the change.
        private const string BboxBeforeDecember2026 = "xmin := ST_XMin(g), xmax := ST_XMax(g), ymin := ST_YMin(g), ymax := ST_YMax(g)";
        private const string BboxSinceDecember2026 = "xmin := ST_XMin(g), ymin := ST_YMin(g), xmax := ST_XMax(g), ymax := ST_YMax(g)";
        private const string BboxMatchesGeometry = "bbox.xmin = ST_XMin(geometry) AND bbox.xmax = ST_XMax(geometry) AND bbox.ymin = ST_YMin(geometry) AND bbox.ymax = ST_YMax(geometry)";

        private void WriteBboxFixture(string file, string bboxFields, string idPrefix) =>
            Sql(GeoParquetSql.BuildCopyCommand($@"SELECT '{idPrefix}' || id AS id, g AS geometry, struct_pack({bboxFields}) AS bbox FROM (VALUES
                ('inside', ST_GeomFromText('POLYGON((-119.8 36.7, -119.7 36.7, -119.7 36.75, -119.8 36.75, -119.8 36.7))')),
                ('straddles', ST_GeomFromText('POLYGON((-120.0 36.7, -119.85 36.7, -119.85 36.8, -120.0 36.8, -120.0 36.7))')),
                ('outside', ST_GeomFromText('POLYGON((-118.0 35.0, -117.9 35.0, -117.9 35.1, -118.0 35.1, -118.0 35.0))'))) AS t(id, g)", file));

        [SkippableTheory]
        [InlineData(BboxBeforeDecember2026, false)]
        [InlineData(BboxBeforeDecember2026, true)]
        [InlineData(BboxSinceDecember2026, false)]
        [InlineData(BboxSinceDecember2026, true)]
        public void Load_ReadsBboxByNameInEitherFieldOrder(string bboxFields, bool clip)
        {
            Spatial();
            string file = Path.Combine(_folder, "building.parquet");
            WriteBboxFixture(file, bboxFields, "");

            Sql(S3Ingester.BuildLoadQuery(file, "building", new[] { "id", "geometry", "bbox" },
                new ExtentBounds(-119.9, 36.6, -119.6, 36.9), clipGeometry: clip));

            Assert.Equal("inside,straddles", Scalar("SELECT string_agg(id, ',' ORDER BY id) FROM current_table"));
            Assert.Equal(2L, Convert.ToInt64(Scalar($"SELECT count(*) FROM current_table WHERE {BboxMatchesGeometry}")));

            string export = Path.Combine(_folder, "export.parquet");
            Sql(GeoParquetSql.BuildCopyCommand(GeoParquetSql.BuildGeometryExportSelect("POLYGON", true, true), export));
            Assert.Equal(2L, Convert.ToInt64(Scalar($"SELECT count(*) FROM read_parquet('{GeoParquetSql.EscapeSqlLiteral(export)}') WHERE {BboxMatchesGeometry}")));
        }

        [SkippableTheory]
        [InlineData(false, 3.0)]
        [InlineData(true, 1.0)]
        public void Load_CutsLinesAtTheDrawnPolygonOnlyWhenAsked(bool clip, double expectedLength)
        {
            Spatial();
            string file = Path.Combine(_folder, "segment.parquet");
            Sql(GeoParquetSql.BuildCopyCommand($@"SELECT id, g AS geometry, struct_pack({BboxSinceDecember2026}) AS bbox
                FROM (VALUES ('crosses', ST_GeomFromText('LINESTRING(-1 0.5, 2 0.5)'))) AS t(id, g)", file));
            string[] columns = ["id", "geometry", "bbox"];

            Sql(S3Ingester.BuildLoadQuery(file, "segment", columns, new ExtentBounds(0, 0, 1, 1), clipGeometry: clip,
                preserveSource: true, aoiPolygonWkt: "POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))"));
            Sql(S3Ingester.BuildDisplayTableCommand("segment", [.. columns, GeoParquetSql.InternalGeometryTypeColumn], provenance: false));

            Assert.Equal(expectedLength, Convert.ToDouble(Scalar("SELECT ST_Length(geometry) FROM current_table")), 9);
        }

        [SkippableTheory]
        [InlineData(S3Ingester.S3FastReadParquetOptions)]
        [InlineData(S3Ingester.S3ReadParquetOptions)]
        public void Load_MixesReleasesWithDifferentBboxFieldOrder(string readOptions)
        {
            Spatial();
            WriteBboxFixture(Path.Combine(_folder, "2026-11.parquet"), BboxBeforeDecember2026, "nov-");
            WriteBboxFixture(Path.Combine(_folder, "2026-12.parquet"), BboxSinceDecember2026, "dec-");

            Sql(S3Ingester.BuildLoadQuery(Path.Combine(_folder, "2026-*.parquet"), "building", new[] { "id", "geometry", "bbox" },
                new ExtentBounds(-119.9, 36.6, -119.6, 36.9), readParquetOptions: readOptions));

            Assert.Equal("dec-inside,dec-straddles,nov-inside,nov-straddles", Scalar("SELECT string_agg(id, ',' ORDER BY id) FROM current_table"));
            Assert.Equal(4L, Convert.ToInt64(Scalar($"SELECT count(*) FROM current_table WHERE {BboxMatchesGeometry}")));
        }

        public void Dispose() { _connection.Dispose(); Directory.Delete(_folder, true); }
    }
}
