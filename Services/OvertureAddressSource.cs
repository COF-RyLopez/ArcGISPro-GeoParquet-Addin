using DuckDB.NET.Data;
using DuckDBGeoparquet.Models;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace DuckDBGeoparquet.Services
{
    /// <summary>
    /// Reads downloaded Overture addresses as flat columns: number, street, unit, city,
    /// state, zip, country, longitude, latitude. Works on the original download
    /// (address_levels) and on the display files made from it.
    /// </summary>
    public static class OvertureAddressSource
    {
        // Overture lists address levels from the largest area to the smallest: [state, city] in the US.
        public const string RegionFromLevels = "nullif(trim(address_levels[1].value), '')";
        public const string CityFromLevels = "CASE WHEN len(address_levels) > 1 THEN nullif(trim(address_levels[len(address_levels)].value), '') END";

        public static string DivisionAreasPath(string release) =>
            $"s3://overturemaps-us-west-2/release/{release}/theme=divisions/type=division_area/*.parquet";

        /// <summary>
        /// The address (or place) file of one download: the original when it was kept, because display
        /// files from before this version have no city or state. Null when there is none.
        /// </summary>
        public static string FindFile(string snapshotFolder, string type = "address")
        {
            string original = Path.Combine(snapshotFolder, "_source", type + ".geoparquet");
            if (File.Exists(original)) return original;
            string display = Path.Combine(snapshotFolder, type);
            return Directory.Exists(display) && Directory.EnumerateFiles(display, "*.parquet").Any()
                ? Path.Combine(display, "*.parquet") : null;
        }

        public static async Task<HashSet<string>> ReadColumnsAsync(DuckDBConnection connection, string file, CancellationToken token = default)
        {
            var columns = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            using var command = connection.CreateCommand();
            command.CommandText = $"DESCRIBE SELECT * FROM {Read(file)}";
            using var reader = await command.ExecuteReaderAsync(token).ConfigureAwait(false);
            while (await reader.ReadAsync(token).ConfigureAwait(false)) columns.Add(reader.GetString(0));
            return columns;
        }

        private static string Read(string file) =>
            $"read_parquet('{GeoParquetSql.EscapeSqlLiteral(file.Replace('\\', '/'))}', hive_partitioning=1, union_by_name=1)";

        public static string BuildSelect(string file, ISet<string> columns)
        {
            string First(params string[] expressions)
            {
                var available = expressions.Where(e => columns.Contains(e) || e.Contains('(')).Select(e => $"nullif(trim(CAST({e} AS VARCHAR)), '')").ToList();
                return available.Count == 0 ? "CAST(NULL AS VARCHAR)" : $"coalesce({string.Join(", ", available)})";
            }
            bool levels = columns.Contains("address_levels");
            string city = levels ? First("postal_city", "address_locality", $"({CityFromLevels})") : First("postal_city", "address_locality", "city", "locality");
            string state = levels ? First("address_region", $"({RegionFromLevels})") : First("address_region", "region", "state");
            return $@"SELECT {First("number")} AS number, {First("street")} AS street, {First("unit")} AS unit,
                {city} AS city, {state} AS state, {First("postcode")} AS zip, {First("country")} AS country,
                CAST(ST_X(geometry) AS DOUBLE) AS longitude, CAST(ST_Y(geometry) AS DOUBLE) AS latitude
                FROM {Read(file)} WHERE geometry IS NOT NULL AND {First("number")} IS NOT NULL AND {First("street")} IS NOT NULL";
        }

        /// <summary>
        /// Writes the addresses to <paramref name="outputFile"/>, giving each one without a city the
        /// name of the Overture locality it lies in. <paramref name="findDivisionAreas"/> gives the path or S3 pattern
        /// of the boundaries and is only called when a city is missing; null skips that step. The city_source
        /// column says which cities were filled in.
        /// </summary>
        public static async Task PrepareAsync(DuckDBConnection connection, string file, Func<Task<string>> findDivisionAreas, string outputFile,
            CancellationToken token = default)
        {
            var columns = await ReadColumnsAsync(connection, file, token).ConfigureAwait(false);
            using var command = connection.CreateCommand();
            async Task Run(string sql) { command.CommandText = sql; await command.ExecuteNonQueryAsync(token).ConfigureAwait(false); }

            try
            {
                await Run($"CREATE OR REPLACE TEMP TABLE geocode_addresses AS SELECT row_number() OVER () AS rid, * FROM ({BuildSelect(file, columns)})").ConfigureAwait(false);
                await Run("CREATE OR REPLACE TEMP TABLE geocode_cities(name VARCHAR, area DOUBLE, geometry GEOMETRY)").ConfigureAwait(false);
                ExtentBounds extent = findDivisionAreas == null ? null : await ExtentWithoutCityAsync(connection, token).ConfigureAwait(false);
                if (extent != null)
                {
                    string divisionAreas = await findDivisionAreas().ConfigureAwait(false);
                    await Run($@"INSERT INTO geocode_cities SELECT names.primary, ST_Area(geometry), geometry
                        FROM read_parquet('{GeoParquetSql.EscapeSqlLiteral(divisionAreas)}')
                        WHERE subtype = 'locality' AND names.primary IS NOT NULL AND {GeoParquetSql.BuildBboxOverlapPredicate(extent)}").ConfigureAwait(false);
                }
                // Smallest area first, so a town inside another locality keeps its own name.
                await Run(GeoParquetSql.BuildCopyCommand(@"
                    WITH filled AS (
                        SELECT a.rid, arg_min(c.name, c.area) AS city
                        FROM geocode_addresses a JOIN geocode_cities c ON ST_Intersects(c.geometry, ST_Point(a.longitude, a.latitude))
                        WHERE a.city IS NULL GROUP BY a.rid)
                    SELECT a.number, a.street, a.unit, coalesce(a.city, f.city) AS city, a.state, a.zip, a.country,
                        CASE WHEN a.city IS NOT NULL THEN 'overture' WHEN f.city IS NOT NULL THEN 'boundary' END AS city_source,
                        a.longitude, a.latitude
                    FROM geocode_addresses a LEFT JOIN filled f USING (rid)", outputFile)).ConfigureAwait(false);
            }
            finally
            {
                command.CommandText = "DROP TABLE IF EXISTS geocode_addresses; DROP TABLE IF EXISTS geocode_cities";
                await command.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
            }
        }

        private static async Task<ExtentBounds> ExtentWithoutCityAsync(DuckDBConnection connection, CancellationToken token)
        {
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT min(longitude), min(latitude), max(longitude), max(latitude) FROM geocode_addresses WHERE city IS NULL";
            using var reader = await command.ExecuteReaderAsync(token).ConfigureAwait(false);
            return await reader.ReadAsync(token).ConfigureAwait(false) && !reader.IsDBNull(0)
                ? new ExtentBounds(reader.GetDouble(0), reader.GetDouble(1), reader.GetDouble(2), reader.GetDouble(3)) : null;
        }

        /// <summary>SELECT over a file written by <see cref="PrepareAsync"/>.</summary>
        public static string BuildPreparedSelect(string preparedFile) => $"SELECT * FROM {Read(preparedFile)}";
    }
}
