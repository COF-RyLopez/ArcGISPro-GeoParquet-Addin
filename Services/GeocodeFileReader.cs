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
                    return await ReadWithSpatialAsync(connection, file, table, path[file.Length..].Contains('$'), token).ConfigureAwait(false);
                case ".csv" or ".txt" or ".tsv" or ".tab":
                    return ParseDelimited(await File.ReadAllLinesAsync(file, token).ConfigureAwait(false));
                default:
                    throw new InvalidOperationException(
                        "This kind of file can't be geocoded. Use CSV, TXT, TSV, Excel (.xlsx), or a table in a file geodatabase or GeoPackage.");
            }
        }

        private static async Task<GeocodeInputTable> ReadWithSpatialAsync(DuckDBConnection connection, string file, string table, bool namesSheet, CancellationToken token)
        {
            string source = GeoParquetSql.EscapeSqlLiteral(file.Replace('\\', '/'));
            string name = Path.GetFileName(file);
            bool excel = file.EndsWith(".xlsx", StringComparison.OrdinalIgnoreCase);
            if (file.EndsWith(".gdb", StringComparison.OrdinalIgnoreCase))
            {
                if (table == null) throw new InvalidOperationException($"Open {name} in the browse window and pick one table in it.");
                // st_read_meta lists nothing for a geodatabase, so its table name can't be checked below.
                return await ReadTableAsync(connection, source, table, excel, token).ConfigureAwait(false);
            }

            var tables = new List<(string Name, List<string> Fields)>();
            using (var command = connection.CreateCommand())
            {
                command.CommandText = $"SELECT l.name, list_transform(l.fields, lambda f: f.name) FROM (SELECT unnest(layers) AS l FROM st_read_meta('{source}'))";
                using var reader = await command.ExecuteReaderAsync(token).ConfigureAwait(false);
                while (await reader.ReadAsync(token).ConfigureAwait(false))
                    tables.Add((reader.GetString(0), reader.GetFieldValue<List<string>>(1)));
            }

            if (table != null)
            {
                // st_read crashes the whole process when it is asked for a table that isn't there,
                // for example a named range, which Pro lists beside a workbook's sheets.
                var names = tables.Select(t => t.Name).ToList();
                string found = excel ? FindSheet(names, table, namesSheet)
                    : names.FirstOrDefault(n => n == table) ?? names.FirstOrDefault(n => string.Equals(n, table, StringComparison.OrdinalIgnoreCase));
                table = found ?? throw new InvalidOperationException(
                    $"{table} is not a {(excel ? "sheet" : "table")} that can be read in {name}. Pick one of these: {string.Join(", ", tables.Select(t => t.Name))}.");
                return await ReadTableAsync(connection, source, table, excel, token).ConfigureAwait(false);
            }

            if (excel)
            {
                // The names listed above miss a header row when the sheet holds only text, so read each sheet.
                var sheets = tables.Where(t => t.Fields.Count > 0).Select(t => t.Name).ToList();
                if (sheets.Count == 0) throw new InvalidOperationException($"{name} is empty.");
                if (sheets.Count == 1) return await ReadTableAsync(connection, source, sheets[0], excel, token).ConfigureAwait(false);
                var withAddresses = new List<(string Name, GeocodeInputTable Table)>();
                foreach (string sheet in sheets)
                {
                    var (columns, rows) = await ReadRowsAsync(connection, source, sheet, excel, token).ConfigureAwait(false);
                    if (GeocodeInputTable.HasAddressColumn(columns.Select(c => c.Name)))
                        withAddresses.Add((sheet, GeocodeInputTable.Create(columns, rows)));
                }
                return PickOnly(withAddresses, t => t.Name, name).Table;
            }
            table = PickOnly(tables.Where(t => GeocodeInputTable.HasAddressColumn(t.Fields)).ToList(), t => t.Name, name).Name;
            return await ReadTableAsync(connection, source, table, excel, token).ConfigureAwait(false);
        }

        private static T PickOnly<T>(List<T> usable, Func<T, string> nameOf, string file) => usable.Count switch
        {
            1 => usable[0],
            0 => throw new InvalidOperationException($"No sheet or table in {file} has an address column. Name one column Address."),
            _ => throw new InvalidOperationException(
                $"{file} has several tables with addresses: {string.Join(", ", usable.Select(nameOf))}. Open it in the browse window and pick one.")
        };

        /// <summary>
        /// The sheet that <paramref name="picked"/> stands for, or null when none or several fit.
        /// ArcGIS Pro turns a sheet name into a table name: it adds $, puts quotes around a name
        /// with a space or other special character, then writes each character a table name can't
        /// hold as _ (or #), with a T in front if it would not start with a letter. The sheet
        /// My Sites arrives as T_My_Sites$_. A name without $ is a named range, not a sheet.
        /// </summary>
        public static string FindSheet(IReadOnlyList<string> sheets, string picked, bool namesSheet = true)
        {
            string exact = sheets.FirstOrDefault(s => s == picked)
                ?? sheets.FirstOrDefault(s => string.Equals(s, picked, StringComparison.OrdinalIgnoreCase));
            if (exact != null || !namesSheet) return exact;

            string wanted = picked.TrimEnd('$');
            var fits = sheets.Where(s => WrittenNames(s).Any(w => Stands(wanted, w))).ToList();
            // My_Sites needs no quotes, so beside My Sites it is not the one that arrived with them.
            if (fits.Count > 1) fits.RemoveAll(s => Regex.IsMatch(s, "^[A-Za-z][A-Za-z0-9_]*$"));
            return fits.Count == 1 ? fits[0] : null;
        }

        private static IEnumerable<string> WrittenNames(string sheet)
        {
            foreach (string name in new[] { sheet, $"'{sheet}$'", $"'{sheet.Replace("'", "''")}$'" })
            {
                yield return name;
                if (!char.IsLetter(name[0])) yield return "T" + name;
            }
        }

        private static bool Stands(string written, string original) =>
            written.Length == original.Length && written.Zip(original).All(c =>
                char.ToUpperInvariant(c.First) == char.ToUpperInvariant(c.Second) ||
                (c.First is '_' or '#' && !char.IsAsciiLetterOrDigit(c.Second)));

        private static async Task<GeocodeInputTable> ReadTableAsync(DuckDBConnection connection, string source, string table, bool excel, CancellationToken token)
        {
            var (columns, rows) = await ReadRowsAsync(connection, source, table, excel, token).ConfigureAwait(false);
            // An Excel sheet without column names is read like a text file without them.
            if (excel && rows.Count > 0 && HasGeneratedNames(columns))
                return GeocodeInputTable.CreateWithoutHeader(rows, GeocodeInputTable.FindAddressCell(rows[0].Select(c => c?.ToString() ?? "")));
            return GeocodeInputTable.Create(columns, rows);
        }

        private static bool HasGeneratedNames(IReadOnlyList<GeocodeInputColumn> columns) =>
            columns.Count > 0 && columns.Select((c, i) => c.Name == $"Field{i + 1}").All(generated => generated);

        /// <summary>
        /// A table's columns and rows. GDAL takes a sheet's first row as column names only when the
        /// next row holds a number or date; in a sheet of text it names them Field1, Field2 and so on
        /// and returns the real names as a row. Those are put back here.
        /// </summary>
        private static async Task<(List<GeocodeInputColumn> Columns, List<object[]> Rows)> ReadRowsAsync(
            DuckDBConnection connection, string source, string table, bool excel, CancellationToken token)
        {
            string from = $"st_read('{source}', layer='{GeoParquetSql.EscapeSqlLiteral(table)}'";
            (List<GeocodeInputColumn> Columns, List<object[]> Rows) result;
            try
            {
                result = await QueryRowsAsync(connection, from + ")", token).ConfigureAwait(false);
            }
            catch (DuckDBException ex) when (excel && ex.Message.Contains("duplicate column name", StringComparison.OrdinalIgnoreCase))
            {
                result = await QueryRowsAsync(connection, from + ", open_options=['HEADERS=DISABLE'])", token).ConfigureAwait(false);
            }
            if (!excel || !HasGeneratedNames(result.Columns)) return result;

            int header = result.Rows.FindIndex(r => r.Any(c => !string.IsNullOrWhiteSpace(c?.ToString())));
            if (header < 0 || !GeocodeInputTable.LooksLikeHeader(result.Rows[header].Select(c => c?.ToString()))) return result;
            var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            var columns = result.Rows[header].Select((cell, i) =>
            {
                string wanted = string.IsNullOrWhiteSpace(cell?.ToString()) ? $"Column{i + 1}" : cell.ToString().Trim(), unique = wanted;
                for (int n = 2; !names.Add(unique); n++) unique = $"{wanted}_{n}";
                return new GeocodeInputColumn(unique, result.Columns[i].Kind);
            }).ToList();
            return (columns, result.Rows.Skip(header + 1).ToList());
        }

        private static async Task<(List<GeocodeInputColumn> Columns, List<object[]> Rows)> QueryRowsAsync(DuckDBConnection connection, string source, CancellationToken token)
        {
            using var command = connection.CreateCommand();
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
            return (columns, rows);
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
            return GeocodeInputTable.CreateWithoutHeader(Cells(records, delimiter), GeocodeInputTable.FindAddressCell(first));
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
