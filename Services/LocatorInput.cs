using DuckDB.NET.Data;
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;

namespace DuckDBGeoparquet.Services
{
    /// <summary>The arguments of ArcGIS's Create Locator tool that depend on the data.</summary>
    public sealed record LocatorToolArguments(string Country, string PrimaryTables, string FieldMapping, string Language);

    /// <summary>
    /// Prepares downloaded Overture data for ArcGIS's Create Locator tool: street names split
    /// into parts, full state names, and the tool's own role field names. Free of ArcGIS types
    /// so the field names and the data can be tested anywhere.
    /// </summary>
    public static class LocatorInput
    {
        public const string AddressTable = "address_points";
        public const string PlaceTable = "place_points";
        private const string PointCompression = "SNAPPY"; // a Pro tool reads these files, and Pro 3.5 can't read ZSTD

        // Role fields as in the samples of Esri's Create Locator help page; unit is from Esri's NENA locator sample.
        private static readonly (string Role, string Column)[] AddressFields =
        [
            ("HOUSE_NUMBER", "house_number"), ("STREET_PREFIX_DIR", "pre_dir"), ("STREET_NAME", "street_name"),
            ("STREET_SUFFIX_TYPE", "street_type"), ("STREET_SUFFIX_DIR", "post_dir"), ("SUB_ADDRESS_UNIT", "unit"),
            ("CITY", "city"), ("REGION", "region"), ("REGION_ABBR", "region_abbr"), ("POSTAL", "postal"), ("COUNTRY_CODE", "country_code")
        ];

        private static readonly (string Role, string Column)[] PlaceFields =
        [
            ("PLACE_NAME", "place_name"), ("CATEGORY", "category"), ("HOUSE_NUMBER", "house_number"), ("STREET_NAME", "street_name"),
            ("CITY", "city"), ("REGION", "region"), ("POSTAL", "postal"), ("COUNTRY_CODE", "country_code")
        ];

        // Used when the tool rejects the full mapping: only fields shown in Esri's own point address sample.
        private static readonly string[] BasicAddressRoles = ["HOUSE_NUMBER", "STREET_NAME", "CITY", "REGION", "POSTAL"];

        /// <param name="addressPath">Feature class whose name is <see cref="AddressTable"/>.</param>
        /// <param name="placePath">Feature class whose name is <see cref="PlaceTable"/>, or null for addresses only.</param>
        /// <param name="basic">Map only the core address fields, with the whole street in one field.</param>
        /// <param name="quoteTables">
        /// Each mapping is one quoted "role field, table.field" pair, as in Esri's string samples. Newer samples
        /// also quote the table name inside the pair; this follows those.
        /// </param>
        /// <param name="exists">Whether a table has a field; fields that are missing are left out. Null maps all.</param>
        public static LocatorToolArguments BuildArguments(string addressPath, string placePath, IReadOnlyList<string> countries, bool basic = false,
            bool quoteTables = false, Func<string, string, bool> exists = null)
        {
            string Pair(string role, string table, string column) =>
                quoteTables ? $"'{role} '{table}'.{column}'" : $"'{role} {table}.{column}'";
            bool Exists(string table, string column) => exists == null || exists(table, column);
            var tables = new List<string> { $"'{addressPath}' PointAddress" };
            var mapping = AddressFields.Where(f => !basic || BasicAddressRoles.Contains(f.Role))
                .Select(f => basic && f.Role == "STREET_NAME" ? (f.Role, Column: "full_street") : f)
                .Where(f => Exists(AddressTable, f.Column))
                .Select(f => Pair("PointAddress." + f.Role, AddressTable, f.Column)).ToList();
            if (placePath != null)
            {
                tables.Add($"'{placePath}' POI");
                mapping.AddRange(PlaceFields.Where(f => Exists(PlaceTable, f.Column)).Select(f => Pair("POI." + f.Role, PlaceTable, f.Column)));
            }
            string country = countries.Count == 1 ? countries[0] : "AS_DEFINED_IN_DATA";
            return new(country, string.Join(";", tables), string.Join(";", mapping), "ENG");
        }

        /// <summary>
        /// Writes point files for the locator into <paramref name="outputFolder"/> and returns their paths and the
        /// three-letter codes of the countries in the address data.
        /// </summary>
        public static async Task<(string AddressFile, string PlaceFile, IReadOnlyList<string> Countries)> WriteAsync(
            DuckDBConnection connection, string addressSql, string placeFile, string outputFolder, CancellationToken token = default)
        {
            using var command = connection.CreateCommand();
            async Task Run(string sql) { command.CommandText = sql; await command.ExecuteNonQueryAsync(token).ConfigureAwait(false); }
            async Task<List<string>> List(string sql)
            {
                var values = new List<string>();
                command.CommandText = sql;
                using var reader = await command.ExecuteReaderAsync(token).ConfigureAwait(false);
                while (await reader.ReadAsync(token).ConfigureAwait(false)) if (!reader.IsDBNull(0)) values.Add(reader.GetString(0));
                return values;
            }

            string addressOutput = Path.Combine(outputFolder, AddressTable + ".parquet");
            string placeOutput = placeFile == null ? null : Path.Combine(outputFolder, PlaceTable + ".parquet");
            try
            {
                await Run($"CREATE OR REPLACE TEMP TABLE locator_addresses AS {addressSql}").ConfigureAwait(false);
                var countries = (await List("SELECT DISTINCT upper(country) FROM locator_addresses WHERE country IS NOT NULL ORDER BY 1").ConfigureAwait(false));
                await WriteLookupAsync(command, connection, "locator_countries", ["code2", "code3"],
                    countries.Select(c => new[] { c, ThreeLetterCode(c) }), token).ConfigureAwait(false);
                await WriteLookupAsync(command, connection, "locator_streets", ["street", "pre_dir", "street_name", "street_type", "post_dir"],
                    (await List("SELECT DISTINCT street FROM locator_addresses").ConfigureAwait(false)).Select(street =>
                    {
                        var parts = AddressText.ParseStreetForDisplay(street);
                        return new[] { street, parts.PreDirection, parts.Name, parts.Type, parts.PostDirection };
                    }), token).ConfigureAwait(false);
                await WriteLookupAsync(command, connection, "locator_regions", ["code", "name"],
                    (await List("SELECT DISTINCT state FROM locator_addresses WHERE state IS NOT NULL").ConfigureAwait(false))
                        .Select(s => new[] { s, AddressText.StateName(s) ?? s }), token).ConfigureAwait(false);

                // The same address is often listed more than once; a locator would return each copy as a tie.
                await Run(GeoParquetSql.BuildCopyCommand(@"
                    SELECT a.number AS house_number, s.pre_dir, s.street_name, s.street_type, s.post_dir, a.street AS full_street, a.unit,
                        a.city, coalesce(r.name, a.state) AS region, a.state AS region_abbr, a.zip AS postal, c.code3 AS country_code,
                        ST_Point(any_value(a.longitude), any_value(a.latitude)) AS geometry
                    FROM locator_addresses a JOIN locator_streets s ON s.street = a.street
                        LEFT JOIN locator_regions r ON r.code = a.state LEFT JOIN locator_countries c ON c.code2 = upper(a.country)
                    GROUP BY ALL", addressOutput, PointCompression)).ConfigureAwait(false);

                if (placeFile != null)
                    await WritePlacesAsync(command, connection, placeFile, placeOutput, List, Run, token).ConfigureAwait(false);
                return (addressOutput, placeOutput, countries.Select(ThreeLetterCode).Distinct().ToList());
            }
            finally
            {
                command.CommandText = string.Join(";", new[] { "locator_addresses", "locator_streets", "locator_regions", "locator_countries", "locator_places", "locator_place_lines" }
                    .Select(t => $"DROP TABLE IF EXISTS {t}"));
                await command.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
            }
        }

        private static async Task WritePlacesAsync(DuckDBCommand command, DuckDBConnection connection, string placeFile, string output,
            Func<string, Task<List<string>>> list, Func<string, Task> run, CancellationToken token)
        {
            var columns = await OvertureAddressSource.ReadColumnsAsync(connection, placeFile, token).ConfigureAwait(false);
            bool original = columns.Contains("addresses");
            string Address(string field, string derived) => original ? $"addresses[1].{field}" : columns.Contains(derived) ? derived : "NULL";
            string category = columns.Contains("taxonomy") ? "taxonomy.primary" : columns.Contains("taxonomy_primary") ? "taxonomy_primary"
                : columns.Contains("categories") ? "categories.primary" : columns.Contains("categories_primary") ? "categories_primary"
                : columns.Contains("basic_category") ? "basic_category" : "NULL";
            string name = columns.Contains("names") ? "names.primary" : columns.Contains("names_primary") ? "names_primary" : "name";
            string open = columns.Contains("operating_status") ? " AND coalesce(operating_status, '') <> 'permanently_closed'" : "";

            await run($@"CREATE OR REPLACE TEMP TABLE locator_places AS SELECT CAST({name} AS VARCHAR) AS place_name, CAST({category} AS VARCHAR) AS category,
                CAST({Address("freeform", "address_freeform")} AS VARCHAR) AS line, CAST({Address("locality", "address_locality")} AS VARCHAR) AS city,
                CAST({Address("region", "address_region")} AS VARCHAR) AS region, left(CAST({Address("postcode", "address_postcode")} AS VARCHAR), 5) AS postal,
                CAST({Address("country", "address_country")} AS VARCHAR) AS country, geometry
                FROM read_parquet('{GeoParquetSql.EscapeSqlLiteral(placeFile.Replace('\\', '/'))}', union_by_name=1)
                WHERE {name} IS NOT NULL AND geometry IS NOT NULL{open}").ConfigureAwait(false);
            await WriteLookupAsync(command, connection, "locator_place_lines", ["line", "house_number", "street_name"],
                (await list("SELECT DISTINCT line FROM locator_places WHERE line IS NOT NULL").ConfigureAwait(false)).Select(line =>
                {
                    Match match = Regex.Match(line, @"^\s*(\d+[A-Za-z]?)\s+([^,#]+)");
                    return match.Success ? new[] { line, match.Groups[1].Value, match.Groups[2].Value.Trim() } : new[] { line, null, line };
                }), token).ConfigureAwait(false);
            await WriteLookupAsync(command, connection, "locator_regions", ["code", "name"],
                (await list("SELECT DISTINCT region FROM locator_places WHERE region IS NOT NULL").ConfigureAwait(false))
                    .Select(s => new[] { s, AddressText.StateName(s) ?? s }), token).ConfigureAwait(false);
            await WriteLookupAsync(command, connection, "locator_countries", ["code2", "code3"],
                (await list("SELECT DISTINCT upper(country) FROM locator_places WHERE country IS NOT NULL").ConfigureAwait(false))
                    .Select(c => new[] { c, ThreeLetterCode(c) }), token).ConfigureAwait(false);
            await run(GeoParquetSql.BuildCopyCommand(@"
                SELECT p.place_name, p.category, l.house_number, l.street_name, p.city, coalesce(r.name, p.region) AS region, p.postal,
                    c.code3 AS country_code, p.geometry
                FROM locator_places p LEFT JOIN locator_place_lines l ON l.line = p.line
                    LEFT JOIN locator_regions r ON r.code = p.region LEFT JOIN locator_countries c ON c.code2 = upper(p.country)", output, PointCompression)).ConfigureAwait(false);
        }

        private static async Task WriteLookupAsync(DuckDBCommand command, DuckDBConnection connection, string table, string[] columns,
            IEnumerable<string[]> rows, CancellationToken token)
        {
            command.CommandText = $"CREATE OR REPLACE TABLE {table}({string.Join(", ", columns.Select(c => c + " VARCHAR"))})";
            await command.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            using var appender = connection.CreateAppender(table);
            foreach (string[] values in rows)
            {
                var row = appender.CreateRow();
                foreach (string value in values)
                    if (string.IsNullOrEmpty(value)) row.AppendNullValue(); else row.AppendValue(value);
                row.EndRow();
            }
        }

        internal static string ThreeLetterCode(string country)
        {
            try { return new RegionInfo(country).ThreeLetterISORegionName; }
            catch (ArgumentException) { return country; }
        }

        /// <summary>Files that make up one locator: name.loc, name.loz, name.loc.xml and the like.</summary>
        public static IReadOnlyList<string> FindLocatorFiles(string locatorPath)
        {
            string folder = Path.GetDirectoryName(locatorPath), name = Path.GetFileNameWithoutExtension(locatorPath);
            return [.. Directory.EnumerateFiles(folder, name + ".*").Where(f =>
                Path.GetFileName(f).StartsWith(name + ".lo", StringComparison.OrdinalIgnoreCase))];
        }

        /// <summary>
        /// Copies a locator to <paramref name="targetPath"/> (.loc) with every file it is made of,
        /// and a note crediting the data. Returns the files written.
        /// </summary>
        public static IReadOnlyList<string> CopyLocator(string locatorPath, string targetPath, string credit)
        {
            var files = FindLocatorFiles(locatorPath);
            if (!files.Any(f => f.EndsWith(".loc", StringComparison.OrdinalIgnoreCase)))
                throw new FileNotFoundException("The locator's files were not found. Build it again.", locatorPath);
            string sourceName = Path.GetFileNameWithoutExtension(locatorPath);
            string targetFolder = Path.GetDirectoryName(Path.GetFullPath(targetPath)), targetName = Path.GetFileNameWithoutExtension(targetPath);
            var written = new List<string>();
            // The .loc goes last: a copy that failed halfway must not look like a usable locator.
            foreach (string file in files.OrderBy(f => f.EndsWith(".loc", StringComparison.OrdinalIgnoreCase)))
            {
                string target = Path.Combine(targetFolder, targetName + Path.GetFileName(file)[sourceName.Length..]);
                File.Copy(file, target, overwrite: true);
                written.Add(target);
            }
            string note = Path.Combine(targetFolder, targetName + "_data_sources.txt");
            File.WriteAllText(note, credit);
            written.Add(note);
            return written;
        }

        /// <summary>Whether a file in the add-in's locator folder is one of its own builds, which a rebuild may delete.</summary>
        public static bool IsBuildOutput(string fileName) =>
            Regex.IsMatch(fileName, @"^Overture(Address|Place|Hybrid|Locator)_\d{14}\.lo", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
    }
}
