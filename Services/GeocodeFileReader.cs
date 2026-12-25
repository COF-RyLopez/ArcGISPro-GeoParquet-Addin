using DuckDB.NET.Data;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;

namespace DuckDBGeoparquet.Services
{
    /// <summary>Reads a table of addresses from delimited text, Excel (.xlsx), a file geodatabase, GeoPackage or dBASE table.</summary>
    public static class GeocodeFileReader
    {
        private static readonly string[] ContainerExtensions = [".gdb", ".xlsx", ".gpkg"];

        /// <summary>
        /// Splits a path as ArcGIS Pro's browse window returns it, such as
        /// C:\data\list.xlsx\Sheet1$ or C:\data\city.gdb\addresses, into file and table.
        /// The table is null when the path is only the file.
        /// </summary>
        public static (string File, string Table) SplitPath(string path)
        {
            foreach (string extension in ContainerExtensions)
            {
                Match match = Regex.Match(path, $@"^(.*?{Regex.Escape(extension)})(?:[\\/](.+))?$", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
                if (!match.Success) continue;
                if (!match.Groups[2].Success) return (match.Groups[1].Value, null);
                // A geodatabase table can sit in a feature dataset; its own name is the last part.
                string table = extension == ".xlsx" ? match.Groups[2].Value : match.Groups[2].Value.Split('\\', '/')[^1];
                table = table.Trim('\'');
                if (extension == ".xlsx") table = table.TrimEnd('$');
                if (extension == ".gpkg" && table.StartsWith("main.", StringComparison.OrdinalIgnoreCase)) table = table[5..];
                return (match.Groups[1].Value, table);
            }
            return (path, null);
        }

        public static async Task<GeocodeInputTable> ReadAsync(DuckDBConnection connection, string path, CancellationToken token = default)
        {
            var (file, table) = SplitPath(path);
            string extension = Path.GetExtension(file).ToLowerInvariant();
            switch (extension)
            {
                case ".xls":
                    throw new InvalidOperationException("Old Excel files (.xls) can't be read. Open the file in Excel and save it as .xlsx.");
                case ".gdb" or ".xlsx" or ".gpkg" or ".dbf":
                    return await ReadWithSpatialAsync(connection, file, table, token).ConfigureAwait(false);
                case ".csv" or ".txt" or ".tsv" or ".tab":
                    return ParseDelimited(await File.ReadAllLinesAsync(file, token).ConfigureAwait(false));
                default:
                    throw new InvalidOperationException(
                        "This kind of file can't be geocoded. Use CSV, TXT, TSV, Excel (.xlsx), or a table in a file geodatabase or GeoPackage.");
            }
        }

        private static async Task<GeocodeInputTable> ReadWithSpatialAsync(DuckDBConnection connection, string file, string table, CancellationToken token)
        {
            string source = GeoParquetSql.EscapeSqlLiteral(file.Replace('\\', '/'));
            using var command = connection.CreateCommand();
            if (table == null)
            {
                if (file.EndsWith(".gdb", StringComparison.OrdinalIgnoreCase))
                    throw new InvalidOperationException($"Open {Path.GetFileName(file)} in the browse window and pick one table in it.");
                command.CommandText = $"SELECT l.name, list_transform(l.fields, lambda f: f.name) FROM (SELECT unnest(layers) AS l FROM st_read_meta('{source}'))";
                var tables = new List<(string Name, List<string> Fields)>();
                using (var reader = await command.ExecuteReaderAsync(token).ConfigureAwait(false))
                    while (await reader.ReadAsync(token).ConfigureAwait(false))
                        tables.Add((reader.GetString(0), reader.GetFieldValue<List<string>>(1)));
                var usable = tables.Where(t => GeocodeInputTable.HasAddressColumn(t.Fields)).Select(t => t.Name).ToList();
                if (usable.Count == 0)
                    throw new InvalidOperationException($"No sheet or table in {Path.GetFileName(file)} has an address column. Name one column Address.");
                if (usable.Count > 1)
                    throw new InvalidOperationException(
                        $"{Path.GetFileName(file)} has several tables with addresses: {string.Join(", ", usable)}. Open it in the browse window and pick one.");
                table = usable[0];
            }

            source = $"st_read('{source}', layer='{GeoParquetSql.EscapeSqlLiteral(table)}')";
            var kept = new List<string>();
            var columns = new List<GeocodeInputColumn>();
            command.CommandText = $"DESCRIBE SELECT * FROM {source}";
            using (var reader = await command.ExecuteReaderAsync(token).ConfigureAwait(false))
                while (await reader.ReadAsync(token).ConfigureAwait(false))
                {
                    string name = reader.GetString(0), type = reader.GetString(1).ToUpperInvariant();
                    // Row numbers GDAL adds, and geometry: the output has its own of both.
                    if (type.StartsWith("GEOMETRY", StringComparison.Ordinal) || type is "BLOB" or "WKB_BLOB" || name is "OGC_FID" or "fid") continue;
                    var kind = type switch
                    {
                        "TINYINT" or "SMALLINT" or "INTEGER" or "UTINYINT" or "USMALLINT" => GeocodeColumnKind.Integer,
                        "BIGINT" or "UINTEGER" or "FLOAT" or "DOUBLE" => GeocodeColumnKind.Number,
                        "DATE" => GeocodeColumnKind.Date,
                        _ when type.StartsWith("TIMESTAMP", StringComparison.Ordinal) => GeocodeColumnKind.Date,
                        _ => GeocodeColumnKind.Text
                    };
                    columns.Add(new(name, kind));
                    string sqlType = kind switch
                    {
                        GeocodeColumnKind.Integer => "INTEGER",
                        GeocodeColumnKind.Number => "DOUBLE",
                        GeocodeColumnKind.Date => "TIMESTAMP",
                        _ => "VARCHAR"
                    };
                    kept.Add($"CAST(\"{name.Replace("\"", "\"\"")}\" AS {sqlType})");
                }
            if (kept.Count == 0) throw new InvalidOperationException("The table has no columns.");

            command.CommandText = $"SELECT {string.Join(", ", kept)} FROM {source}";
            using var rowsReader = await command.ExecuteReaderAsync(token).ConfigureAwait(false);
            var rows = new List<object[]>();
            while (await rowsReader.ReadAsync(token).ConfigureAwait(false))
                rows.Add([.. kept.Select((_, i) => rowsReader.IsDBNull(i) ? null : rowsReader.GetValue(i))]);
            return GeocodeInputTable.Create(columns, rows);
        }

        public static GeocodeInputTable ParseDelimited(IReadOnlyList<string> lines)
        {
            var records = ReadRecords(lines);
            if (records.Count == 0) throw new InvalidOperationException("The selected file is empty.");
            char delimiter = DetectDelimiter(records[0]);
            string[] first = Split(records[0], delimiter);
            if (GeocodeInputTable.LooksLikeHeader(first))
            {
                var columns = first.Select((name, i) => new GeocodeInputColumn(name.Trim().Length > 0 ? name.Trim() : $"Column{i + 1}")).ToList();
                var rows = Cells(records.Skip(1), delimiter);
                // Cells past the last heading are kept too.
                for (int i = columns.Count; i < rows.Select(r => r.Length).DefaultIfEmpty().Max(); i++)
                    columns.Add(new($"Column{i + 1}"));
                return GeocodeInputTable.Create(columns, rows);
            }
            // No header: use the first column that reads like "123 Main St".
            int address = Array.FindIndex(first, c => Regex.IsMatch(c, @"^\s*\d+\S*\s+\S*\p{L}"));
            return GeocodeInputTable.CreateWithoutHeader(Cells(records, delimiter), Math.Max(address, 0));
        }

        private static List<object[]> Cells(IEnumerable<string> records, char delimiter) =>
            [.. records.Select(r => Split(r, delimiter).Select(c => (object)c.Trim()).ToArray())];

        private static List<string> ReadRecords(IReadOnlyList<string> lines)
        {
            var records = new List<string>();
            var raw = new StringBuilder();
            bool inQuotes = false;
            int firstLine = 1;
            for (int i = 0; i < lines.Count; i++)
            {
                if (inQuotes) raw.Append('\n');
                raw.Append(lines[i]);
                // A doubled quote inside a cell toggles twice, which leaves the state unchanged.
                if (lines[i].Count(c => c == '"') % 2 == 1) inQuotes = !inQuotes;
                if (inQuotes) continue;
                records.Add(raw.ToString());
                raw.Clear();
                firstLine = i + 2;
            }
            if (inQuotes) throw new InvalidOperationException($"Unclosed quoted field starting at line {firstLine}. Fix the input file before geocoding.");
            while (records.Count > 0 && string.IsNullOrWhiteSpace(records[^1])) records.RemoveAt(records.Count - 1);
            return records;
        }

        private static char DetectDelimiter(string line) =>
            new[] { '\t', ',', ';', '|' }.MaxBy(d => Split(line, d).Length);

        private static string[] Split(string line, char delimiter)
        {
            var cells = new List<string>();
            var cell = new StringBuilder();
            bool inQuotes = false;
            for (int i = 0; i < line.Length; i++)
            {
                char ch = line[i];
                if (ch == '"')
                {
                    if (inQuotes && i + 1 < line.Length && line[i + 1] == '"') { cell.Append('"'); i++; continue; }
                    inQuotes = !inQuotes;
                }
                else if (ch == delimiter && !inQuotes)
                {
                    cells.Add(cell.ToString());
                    cell.Clear();
                }
                else
                {
                    cell.Append(ch);
                }
            }
            cells.Add(cell.ToString());
            return [.. cells];
        }
    }
}
