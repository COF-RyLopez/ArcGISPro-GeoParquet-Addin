using DuckDBGeoparquet.Models;
using DuckDBGeoparquet.Services;
using System;
using System.Globalization;
using Xunit;

namespace DuckDBGeoparquet.Tests
{
    public class GeoParquetSqlTests
    {
        [Theory]
        [InlineData("SNAPPY", "SNAPPY")]
        [InlineData("snappy", "SNAPPY")]
        [InlineData("GZIP", "GZIP")]
        [InlineData("gzip", "GZIP")]
        [InlineData("ZSTD", "ZSTD")]
        [InlineData("LZ4", "ZSTD")]
        [InlineData("", "ZSTD")]
        [InlineData(null, "ZSTD")]
        public void ValidateCompression_NormalizesOrDefaultsToZstd(string input, string expected)
        {
            Assert.Equal(expected, GeoParquetSql.ValidateCompression(input));
        }

        [Fact]
        public void CopyCommand_EscapesApostrophesInProjectPath()
        {
            Assert.Contains("O''Brien", GeoParquetSql.BuildCopyCommand("SELECT 1", "C:/O'Brien/data.parquet"));
        }

        [Fact]
        public void BuildCopyCommand_UsesForwardSlashesAndValidatedCompression()
        {
            string sql = GeoParquetSql.BuildCopyCommand(
                "SELECT 1", @"C:\data\out\file.parquet", "snappy");

            Assert.Contains("'C:/data/out/file.parquet'", sql);
            Assert.Contains("COMPRESSION 'SNAPPY'", sql);
            Assert.Contains($"ROW_GROUP_SIZE {GeoParquetSql.RowGroupSize}", sql);
            Assert.Contains("FORMAT 'PARQUET'", sql);
            Assert.Contains("SELECT 1", sql);
            Assert.Contains($"{GeoParquetSql.GeoParquetVersionCopyOption} 'V1'", sql);
        }

        [Theory]
        [InlineData(null, "V1")]
        [InlineData("", "V1")]
        [InlineData("V1", "V1")]
        [InlineData("1.x (default)", "V1")]
        [InlineData("v2", "V2")]
        [InlineData("2.0", "V2")]
        [InlineData("2.0.0", "V2")]
        [InlineData("2", "V2")]
        public void NormalizeGeoParquetVersion_MapsUiAndCopyValues(string input, string expected)
        {
            Assert.Equal(expected, GeoParquetSql.NormalizeGeoParquetVersion(input));
        }

        [Fact]
        public void BuildCopyCommand_PinsV1For1xDefault()
        {
            string sql = GeoParquetSql.BuildCopyCommand("SELECT 1", "/tmp/out.parquet", "ZSTD", "V1");

            Assert.Contains($"{GeoParquetSql.GeoParquetVersionCopyOption} 'V1'", sql);
            Assert.DoesNotContain("'V2'", sql);
        }

        [Fact]
        public void BuildCopyCommand_AddsGeoParquetVersionV2()
        {
            string sql = GeoParquetSql.BuildCopyCommand("SELECT 1", "/tmp/out.parquet", "ZSTD", "2.0");

            Assert.Contains($"{GeoParquetSql.GeoParquetVersionCopyOption} '{GeoParquetSql.GeoParquetVersion2}'", sql);
        }

        [Theory]
        [InlineData("v1.5.3", 1, 5, 3)]
        [InlineData("1.4.1", 1, 4, 1)]
        [InlineData("v1.5.3-dev123", 1, 5, 3)]
        public void TryParseDuckDbVersion_ReadsCommonVersionStrings(string input, int major, int minor, int build)
        {
            Assert.True(GeoParquetSql.TryParseDuckDbVersion(input, out var version));
            Assert.Equal(new Version(major, minor, build), version);
        }

        [Theory]
        [InlineData(null)]
        [InlineData("")]
        [InlineData("not-a-version")]
        public void TryParseDuckDbVersion_RejectsInvalidStrings(string input)
        {
            Assert.False(GeoParquetSql.TryParseDuckDbVersion(input, out var version));
            Assert.Null(version);
        }

        [Theory]
        [InlineData("1.4.1", true)]
        [InlineData("v1.5.3", true)]
        [InlineData("1.4.0", false)]
        [InlineData("1.3.2", false)]
        [InlineData(null, false)]
        public void SupportsGeoParquetV2_GatesOnDuckDb141(string versionText, bool expected)
        {
            Assert.Equal(expected, GeoParquetSql.SupportsGeoParquetV2(versionText));
        }

        [Fact]
        public void EnsureGeoParquetVersionWritable_AllowsV2OnDuckDb153()
        {
            var version = new Version(1, 5, 3);
            GeoParquetSql.EnsureGeoParquetVersionWritable("V2", version, "v1.5.3");
        }

        [Fact]
        public void EnsureGeoParquetVersionWritable_AllowsV1OnOldDuckDb()
        {
            GeoParquetSql.EnsureGeoParquetVersionWritable("V1", new Version(1, 3, 2), "v1.3.2");
        }

        [Fact]
        public void EnsureGeoParquetVersionWritable_RejectsV2OnOldOrUnknownDuckDb()
        {
            var old = Assert.Throws<InvalidOperationException>(
                () => GeoParquetSql.EnsureGeoParquetVersionWritable("2.0", new Version(1, 3, 2), "v1.3.2"));
            Assert.Contains("1.4.1", old.Message);
            Assert.Contains("v1.3.2", old.Message);

            var unknown = Assert.Throws<InvalidOperationException>(
                () => GeoParquetSql.EnsureGeoParquetVersionWritable("V2", null));
            Assert.Contains("unknown", unknown.Message);
            Assert.Contains(GeoParquetSql.GeoParquetVersionCopyOption, unknown.Message);
        }

        [Fact]
        public void ToInt64_ReadsDuckDbNet20IntegerScalars()
        {
            Assert.Equal(0, GeoParquetSql.ToInt64(null));
            Assert.Equal(0, GeoParquetSql.ToInt64(DBNull.Value));
            Assert.Equal(3, GeoParquetSql.ToInt64(3));
            Assert.Equal(4L, GeoParquetSql.ToInt64(4L));
            Assert.Equal(5L, GeoParquetSql.ToInt64((Int128)5));
            Assert.Equal(int.MaxValue, GeoParquetSql.ToInt32((Int128)int.MaxValue + 10));
        }

        [Fact]
        public void CoordinateFormatting_IsCultureInvariant()
        {
            // A German-locale machine writing "36,76" instead of "36.76"
            // into SQL was a real production bug — pin the invariant.
            var original = CultureInfo.CurrentCulture;
            try
            {
                CultureInfo.CurrentCulture = new CultureInfo("de-DE");
                var extent = new ExtentBounds(-119.80264120716375, 36.76077899574986,
                                              -119.7224864965243, 36.84735915194328);

                string predicate = GeoParquetSql.BuildBboxOverlapPredicate(extent);
                string polygon = GeoParquetSql.BuildExtentPolygon(extent);

                Assert.DoesNotContain(",76", predicate);
                Assert.Contains("-119.80264120716375", predicate);
                Assert.Contains("36.84735915194328", polygon);
            }
            finally
            {
                CultureInfo.CurrentCulture = original;
            }
        }

        [Fact]
        public void BuildBboxOverlapPredicate_ComparesOpposingEdges()
        {
            var extent = new ExtentBounds(1, 2, 3, 4);
            string predicate = GeoParquetSql.BuildBboxOverlapPredicate(extent);

            // Overlap test: dataset bbox min edges against extent max edges
            // and vice versa.
            Assert.Contains("bbox.xmin <= 3", predicate);
            Assert.Contains("bbox.xmax >= 1", predicate);
            Assert.Contains("bbox.ymin <= 4", predicate);
            Assert.Contains("bbox.ymax >= 2", predicate);
        }

        [Theory]
        [InlineData(null, "")]
        [InlineData("", "")]
        [InlineData("plain", "plain")]
        [InlineData("O'Brien's", "O''Brien''s")]
        public void EscapeSqlLiteral_DoublesSingleQuotes(string input, string expected)
        {
            Assert.Equal(expected, GeoParquetSql.EscapeSqlLiteral(input));
        }

        [Fact]
        public void BuildExtentPolygon_ClosesTheRing()
        {
            var extent = new ExtentBounds(10, 20, 30, 40);
            string polygon = GeoParquetSql.BuildExtentPolygon(extent);

            Assert.StartsWith("ST_GeomFromText('POLYGON((", polygon);
            // First and last vertex must match for a valid ring.
            Assert.Contains("10 20, 30 20, 30 40, 10 40, 10 20", polygon);
        }

        [Theory]
        [InlineData(null)]
        [InlineData("")]
        [InlineData("   ")]
        [InlineData("subtype = 'road'")]
        [InlineData("WHERE subtype = 'road'")]
        [InlineData("class IN ('motorway', 'primary') AND num_floors > 10")]
        [InlineData("names.primary LIKE '%Main%'")]
        [InlineData("name = 'select'")] // banned word inside a string literal is fine
        [InlineData("\"class\" = 'x'")] // quoted identifier
        [InlineData("extract(year FROM update_time) = 2026")]
        [InlineData("height IS NOT NULL")]
        public void ValidateAttributeFilter_AcceptsPlainConditions(string filter)
        {
            Assert.Null(GeoParquetSql.ValidateAttributeFilter(filter));
        }

        [Theory]
        [InlineData("1=1; DROP TABLE current_table", ";")]
        [InlineData("id IN (SELECT id FROM other)", "SELECT")]
        [InlineData("id in (sElEcT 1)", "sElEcT")]
        [InlineData("read_parquet('C:/secrets.parquet') IS NOT NULL", "read_parquet")]
        [InlineData("getenv('PATH') = 'x'", "getenv")]
        [InlineData("read_text('C:/secrets.txt') = 'x'", "read_text")]
        [InlineData("glob('C:/*') IS NOT NULL", "glob")]
        [InlineData("a = 1 -- comment", "comment")]
        [InlineData("a = 1 /* comment */", "comment")]
        [InlineData("a = 1 UNION ALL SELECT 2", "UNION")]
        [InlineData("name = 'unterminated", "quote")]
        [InlineData("a = $tag$x$tag$", "$")]
        public void ValidateAttributeFilter_RejectsDangerousInput(string filter, string _)
        {
            Assert.NotNull(GeoParquetSql.ValidateAttributeFilter(filter));
        }

        [Fact]
        public void ValidateAttributeFilter_RejectsOverlongFilter()
        {
            string filter = "a = 1 AND " + new string('x', GeoParquetSql.MaxAttributeFilterLength);
            Assert.NotNull(GeoParquetSql.ValidateAttributeFilter(filter));
        }

        [Fact]
        public void NormalizeAttributeFilter_StripsLeadingWhereAndWhitespace()
        {
            Assert.Equal("subtype = 'road'", GeoParquetSql.NormalizeAttributeFilter("  WHERE subtype = 'road'  "));
            Assert.Equal("wherever = 1", GeoParquetSql.NormalizeAttributeFilter("wherever = 1"));
            Assert.Null(GeoParquetSql.NormalizeAttributeFilter("   "));
            Assert.Null(GeoParquetSql.NormalizeAttributeFilter(null));
        }

        [Fact]
        public void BuildAttributeFilterPredicate_WrapsValidFilter_ThrowsOnInvalid()
        {
            Assert.Equal("(subtype = 'road')", GeoParquetSql.BuildAttributeFilterPredicate("WHERE subtype = 'road'"));
            Assert.Null(GeoParquetSql.BuildAttributeFilterPredicate(" "));
            Assert.Throws<System.ArgumentException>(() => GeoParquetSql.BuildAttributeFilterPredicate("1=1; DROP TABLE x"));
        }

        [Theory]
        [InlineData("POLYGON((-119.9 36.6, -119.6 36.6, -119.75 36.9, -119.9 36.6))", true)]
        [InlineData("MULTIPOLYGON(((-119.9 36.6, -119.6 36.6, -119.75 36.9, -119.9 36.6)), ((-120 37, -119 37, -119.5 38, -120 37)))", true)]
        [InlineData("POLYGON ((1 2, 3 4, 5 6, 1 2))", true)]
        [InlineData("POLYGON Z ((1 2 3, 4 5 6, 7 8 9, 1 2 3))", false)] // Z must be stripped before validation
        [InlineData("POINT(1 2)", false)]
        [InlineData("POLYGON((1 2, 3 4)); DROP TABLE x", false)]
        [InlineData("POLYGON((1 2, 3 4, ST_Read('x')))", false)]
        [InlineData("", false)]
        [InlineData(null, false)]
        public void IsValidAoiWkt_AcceptsOnly2DPolygonShapes(string wkt, bool expected)
        {
            Assert.Equal(expected, GeoParquetSql.IsValidAoiWkt(wkt));
        }

        [Fact]
        public void BuildPolygonWkt_OutputPassesAoiWktValidation()
        {
            string wkt = GeoParquetSql.BuildPolygonWkt(new[] { (-119.9, 36.6), (-119.6, 36.6), (-119.75, 36.9) });
            Assert.True(GeoParquetSql.IsValidAoiWkt(wkt));
        }

        [Fact]
        public void BuildPolygonWkt_ClosesOpenRing_InvariantCulture()
        {
            var previous = System.Globalization.CultureInfo.CurrentCulture;
            try
            {
                System.Globalization.CultureInfo.CurrentCulture = new System.Globalization.CultureInfo("de-DE");
                string wkt = GeoParquetSql.BuildPolygonWkt(new[] { (-119.9, 36.6), (-119.6, 36.6), (-119.75, 36.9) });
                Assert.Equal("POLYGON((-119.9 36.6, -119.6 36.6, -119.75 36.9, -119.9 36.6))", wkt);
            }
            finally
            {
                System.Globalization.CultureInfo.CurrentCulture = previous;
            }
        }

        [Fact]
        public void BuildPolygonWkt_KeepsAlreadyClosedRing()
        {
            string wkt = GeoParquetSql.BuildPolygonWkt(new[] { (0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 0.0) });
            Assert.Equal("POLYGON((0 0, 1 0, 1 1, 0 0))", wkt);
        }

        [Fact]
        public void BuildPolygonWkt_RejectsDegenerateInput()
        {
            Assert.Throws<System.ArgumentException>(() => GeoParquetSql.BuildPolygonWkt(null));
            Assert.Throws<System.ArgumentException>(() => GeoParquetSql.BuildPolygonWkt(new[] { (0.0, 0.0), (1.0, 1.0) }));
            // Closed pair = only 2 distinct vertices.
            Assert.Throws<System.ArgumentException>(() => GeoParquetSql.BuildPolygonWkt(new[] { (0.0, 0.0), (1.0, 1.0), (0.0, 0.0) }));
            Assert.Throws<System.ArgumentException>(() => GeoParquetSql.BuildPolygonWkt(new[] { (0.0, 0.0), (double.NaN, 1.0), (1.0, 1.0) }));
        }

        [Fact]
        public void BuildAoiPolygonExpression_WrapsWktAsGeometry()
        {
            Assert.Equal("ST_GeomFromText('POLYGON((0 0, 1 0, 1 1, 0 0))')",
                GeoParquetSql.BuildAoiPolygonExpression("POLYGON((0 0, 1 0, 1 1, 0 0))"));
        }

        [Fact]
        public void BuildGeometryExportSelect_UsesCachedGeometryTypeAndExcludesInternalColumn()
        {
            string sql = GeoParquetSql.BuildGeometryExportSelect("MULTIPOLYGON", currentTableHasBbox: true, hasCachedGeometryType: true);

            Assert.Contains($"* EXCLUDE(geometry, bbox, {GeoParquetSql.InternalGeometryTypeColumn})", sql);
            Assert.Contains($"{GeoParquetSql.InternalGeometryTypeColumn} = 'MULTIPOLYGON'", sql);
            Assert.DoesNotContain("ST_GeometryType(geometry) = 'MULTIPOLYGON'", sql);
            Assert.Contains("struct_pack", sql);
        }

        [Fact]
        public void BuildGeometryExportSelect_FallsBackToGeometryFunctionWhenNoCachedColumn()
        {
            string sql = GeoParquetSql.BuildGeometryExportSelect("POINT", currentTableHasBbox: false, hasCachedGeometryType: false);

            Assert.Contains("* EXCLUDE(geometry)", sql);
            Assert.Contains($"{GeoParquetSql.GeometryTypeVarchar("geometry")} = 'POINT'", sql);
            Assert.DoesNotContain(GeoParquetSql.InternalGeometryTypeColumn, sql);
            Assert.DoesNotContain("struct_pack", sql);
        }
    }
}
