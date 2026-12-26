using DuckDB.NET.Data;
using DuckDBGeoparquet.Models;
using DuckDBGeoparquet.Services;
using System;
using System.IO;
using System.Text;
using Xunit;

namespace DuckDBGeoparquet.Tests
{
    /// <summary>
    /// Real-engine smoke tests for DuckDB 2.0.1: version, GeoParquet 1.x/2.0
    /// round-trip, local WKB/GEOMETRY read-back, and a small remote Overture
    /// slice from s3://overturemaps-us-west-2/release/2026-11-18.0/.
    /// </summary>
    public sealed class DuckDB20SmokeTests : IDisposable
    {
        private const string OvertureRelease = "2026-11-18.0";
        private const string OverturePlacesGlob =
            "s3://overturemaps-us-west-2/release/2026-11-18.0/theme=places/type=place/*.parquet";

        // Downtown Fresno, ~1 km box — enough places to prove a remote scan
        // without pulling a city-scale extract.
        private static readonly ExtentBounds FresnoBbox = new(-119.79, 36.735, -119.78, 36.745);

        private readonly DuckDBConnection _connection = new("DataSource=:memory:");
        private readonly string _folder = Path.Combine(Path.GetTempPath(), "duckdb20-smoke-" + Guid.NewGuid().ToString("N"));

        public DuckDB20SmokeTests()
        {
            Directory.CreateDirectory(_folder);
            _connection.Open();
        }

        private void Sql(string sql)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = sql;
            command.ExecuteNonQuery();
        }

        private object Scalar(string sql)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = sql;
            return command.ExecuteScalar();
        }

        private string ScalarText(string sql) => Convert.ToString(Scalar(sql)) ?? string.Empty;

        private void Spatial() => TestSpatialExtension.Load(_connection);

        [Fact]
        public void Engine_ReportsDuckDb201()
        {
            string version = ScalarText("SELECT version()");
            Assert.StartsWith("v2.0.1", version, StringComparison.Ordinal);
            Assert.True(GeoParquetSql.SupportsGeoParquetV2(version));
        }

        [Fact]
        public void GersifySpheroidPoints_UseLongitudeLatitudeAxisOrder()
        {
            string places = GersSql.BuildPlacesCandidateTablesCommand(
                "/data/release/place/*.parquet",
                new GersifyOptions(),
                ["id", "names", "geometry"]);
            string addresses = GersSql.BuildAddressesCandidateTablesCommand(
                "/data/release/address/*.parquet",
                new GersifyOptions { TargetType = GersifyTargetType.Addresses },
                ["id", "number", "street", "geometry"]);
            foreach (string sql in new[] { places, addresses })
            {
                Assert.Contains("ST_Point(u.longitude, u.latitude)::POINT_2D", sql);
                Assert.Contains("ST_Point(o.overture_longitude, o.overture_latitude)::POINT_2D", sql);
                Assert.DoesNotContain("ST_Point(u.latitude, u.longitude)", sql);
            }
        }

        [SkippableFact]
        public void LocalGeoParquet_V1AndV2_RoundTripGeometryCrsBboxAndRowCount()
        {
            Spatial();
            const int expectedRows = 3;
            Sql(@"CREATE OR REPLACE TABLE src AS SELECT * FROM (VALUES
                (1, ST_GeomFromText('POINT(-119.78 36.74)')),
                (2, ST_GeomFromText('LINESTRING(-119.79 36.735, -119.78 36.745)')),
                (3, ST_GeomFromText('POLYGON((-119.79 36.735, -119.78 36.735, -119.78 36.745, -119.79 36.745, -119.79 36.735))'))
            ) AS t(id, geometry)");

            string v1 = Path.Combine(_folder, "local-v1.parquet");
            string v2 = Path.Combine(_folder, "local-v2.parquet");
            Sql(GeoParquetSql.BuildCopyCommand("SELECT * FROM src", v1, "ZSTD", "V1"));
            Sql(GeoParquetSql.BuildCopyCommand("SELECT * FROM src", v2, "ZSTD", "V2"));

            AssertRoundTrip(v1, expectedRows, geoVersionPrefix: "1.");
            AssertRoundTrip(v2, expectedRows, geoVersionPrefix: "2.");
        }

        [SkippableFact]
        public void LocalGeoParquet_ReadsExistingFileThroughIngestPath()
        {
            Spatial();
            string file = Path.Combine(_folder, "ingest.parquet");
            Sql(GeoParquetSql.BuildCopyCommand(
                "SELECT 'a' id, ST_Point(-119.78, 36.74) geometry, struct_pack(xmin := -119.78, xmax := -119.78, ymin := 36.74, ymax := 36.74) bbox",
                file, "ZSTD", "V1"));

            Sql(S3Ingester.BuildLoadQuery(file, "place", new[] { "id", "geometry", "bbox" },
                new ExtentBounds(-119.8, 36.7, -119.7, 36.8), preserveSource: true));

            Assert.Equal(1, GeoParquetSql.ToInt64(Scalar("SELECT count(*) FROM current_table")));
            Assert.Equal("POINT (-119.78 36.74)", ScalarText("SELECT ST_AsText(geometry) FROM current_table"));
            Assert.Equal("POINT", ScalarText($"SELECT {GeoParquetSql.GeometryTypeVarchar("geometry")} FROM current_table"));
            Assert.Equal(-119.78, Convert.ToDouble(Scalar("SELECT bbox.xmin FROM current_table")));
        }

        [SkippableFact]
        public void RemoteOverturePlaces_SmallBbox_ReadsAndWritesGeoParquet()
        {
            Spatial();
            try { TestSpatialExtension.LoadHttpfs(_connection); }
            catch (Exception ex)
            {
                throw new SkipException($"httpfs is unavailable: {ex.Message}");
            }

            Sql("SET s3_region='us-west-2'");
            Sql("SET geometry_always_xy=true");

            string path = GeoParquetSql.EscapeSqlLiteral(OverturePlacesGlob);
            string bbox = GeoParquetSql.BuildBboxOverlapPredicate(FresnoBbox);
            string polygon = GeoParquetSql.BuildExtentPolygon(FresnoBbox);

            try
            {
                Sql($@"
                    CREATE OR REPLACE TABLE overture_slice AS
                    SELECT id, geometry, bbox
                    FROM read_parquet('{path}', hive_partitioning=1, union_by_name=1)
                    WHERE {bbox}
                      AND ST_Intersects(geometry, {polygon})
                    LIMIT 50");
            }
            catch (Exception ex)
            {
                throw new SkipException($"Remote Overture {OvertureRelease} read failed: {ex.Message}");
            }

            long rows = GeoParquetSql.ToInt64(Scalar("SELECT count(*) FROM overture_slice"));
            Assert.True(rows > 0, $"Expected places inside the Fresno bbox from {OvertureRelease}, got {rows}.");
            Assert.Equal(rows, GeoParquetSql.ToInt64(Scalar("SELECT count(*) FROM overture_slice WHERE geometry IS NOT NULL")));
            Assert.False(string.IsNullOrWhiteSpace(ScalarText("SELECT ST_AsText(geometry) FROM overture_slice LIMIT 1")));
            Assert.Contains(
                ScalarText($"SELECT {GeoParquetSql.GeometryTypeVarchar("geometry")} FROM overture_slice LIMIT 1"),
                new[] { "POINT", "MULTIPOINT" });
            Assert.InRange(Convert.ToDouble(Scalar("SELECT min(bbox.xmin) FROM overture_slice")), -180, 180);
            Assert.InRange(Convert.ToDouble(Scalar("SELECT min(ST_X(geometry)) FROM overture_slice")), -119.79, -119.78);

            string v1 = Path.Combine(_folder, "overture-v1.parquet");
            string v2 = Path.Combine(_folder, "overture-v2.parquet");
            Sql(GeoParquetSql.BuildCopyCommand("SELECT * FROM overture_slice", v1, "ZSTD", "V1"));
            Sql(GeoParquetSql.BuildCopyCommand("SELECT * FROM overture_slice", v2, "ZSTD", "V2"));

            AssertRoundTrip(v1, rows, geoVersionPrefix: "1.");
            AssertRoundTrip(v2, rows, geoVersionPrefix: "2.");
        }

        private void AssertRoundTrip(string file, long expectedRows, string geoVersionPrefix)
        {
            string escaped = GeoParquetSql.EscapeSqlLiteral(file.Replace('\\', '/'));
            Assert.True(File.Exists(file), $"Expected GeoParquet output at {file}");

            long rows = GeoParquetSql.ToInt64(Scalar($"SELECT count(*) FROM read_parquet('{escaped}')"));
            Assert.Equal(expectedRows, rows);

            string wkt = ScalarText($"SELECT ST_AsText(geometry) FROM read_parquet('{escaped}') WHERE geometry IS NOT NULL LIMIT 1");
            Assert.False(string.IsNullOrWhiteSpace(wkt));
            Assert.False(string.Equals(wkt, "NULL", StringComparison.OrdinalIgnoreCase));

            long geomRows = GeoParquetSql.ToInt64(Scalar(
                $"SELECT count(*) FROM read_parquet('{escaped}') WHERE geometry IS NOT NULL"));
            Assert.Equal(expectedRows, geomRows);

            string geoJson = ReadUtf8Blob(
                $"SELECT value FROM parquet_kv_metadata('{escaped}') WHERE decode(key) = 'geo' LIMIT 1");
            Assert.False(string.IsNullOrWhiteSpace(geoJson), $"Missing geo key metadata in {file}");
            string compact = geoJson.Replace(" ", string.Empty);
            Assert.Contains("\"primary_column\":\"geometry\"", compact);
            Assert.True(
                compact.Contains($"\"version\":\"{geoVersionPrefix}", StringComparison.Ordinal),
                $"Expected geo.version starting with {geoVersionPrefix} in {file}: {geoJson}");
            Assert.Contains("bbox", geoJson, StringComparison.OrdinalIgnoreCase);
            // GeoParquet 1.0 makes crs optional; omitted means OGC:CRS84 (lon/lat).
            // DuckDB's V1 writer emits bbox + WKB and typically omits crs.
            if (geoVersionPrefix.StartsWith("1.", StringComparison.Ordinal))
                Assert.Contains("\"encoding\":\"WKB\"", compact);

            string crs = ScalarText($"SELECT coalesce(ST_CRS(geometry), '') FROM read_parquet('{escaped}') WHERE geometry IS NOT NULL LIMIT 1");
            // Unspecified CRS is the GeoParquet 1.0 default (OGC:CRS84 / lon-lat).
            Assert.True(
                string.IsNullOrEmpty(crs) ||
                crs.Contains("CRS84", StringComparison.OrdinalIgnoreCase) ||
                crs.Contains("4326", StringComparison.OrdinalIgnoreCase),
                $"Unexpected ST_CRS '{crs}' for {file}");

            string physicalType = ScalarText(
                $"SELECT type FROM parquet_schema('{escaped}') WHERE name = 'geometry' LIMIT 1");
            Assert.False(string.IsNullOrWhiteSpace(physicalType), $"Missing geometry column in parquet_schema for {file}");
            if (geoVersionPrefix.StartsWith("1.", StringComparison.Ordinal))
                Assert.Contains("BYTE_ARRAY", physicalType, StringComparison.OrdinalIgnoreCase);
            else
                Assert.False(string.IsNullOrWhiteSpace(physicalType));
        }

        /// <summary>
        /// DuckDB.NET 2.0 reads BLOB as <see cref="byte[]"/> (1.x returned a Stream).
        /// </summary>
        private string ReadUtf8Blob(string sql)
        {
            object value = Scalar(sql);
            return value switch
            {
                byte[] bytes => Encoding.UTF8.GetString(bytes),
                Stream stream => ReadStream(stream),
                null or DBNull => string.Empty,
                _ => Convert.ToString(value) ?? string.Empty
            };
        }

        private static string ReadStream(Stream stream)
        {
            using var reader = new StreamReader(stream, Encoding.UTF8, detectEncodingFromByteOrderMarks: true, bufferSize: 1024, leaveOpen: false);
            return reader.ReadToEnd();
        }

        public void Dispose()
        {
            _connection.Dispose();
            try { Directory.Delete(_folder, true); } catch (IOException) { }
        }
    }
}
