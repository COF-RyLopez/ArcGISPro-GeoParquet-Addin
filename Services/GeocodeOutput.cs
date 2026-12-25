using DuckDB.NET.Data;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace DuckDBGeoparquet.Services
{
    /// <summary>
    /// Writes a geocoded table to a file geodatabase: every input row and column, then the result.
    /// Only matched rows get a point. A row to review has its suggestion in the geocode_ fields.
    /// </summary>
    public static class GeocodeOutput
    {
        public const string LayerName = "results";

        private static readonly (string Name, string Type)[] ResultFields =
        [
            ("geocode_status", "VARCHAR"), ("geocode_score", "INTEGER"), ("geocode_note", "VARCHAR"),
            ("geocode_address", "VARCHAR"), ("geocode_lon", "DOUBLE"), ("geocode_lat", "DOUBLE")
        ];

        private const int MaxFieldName = 64;
        private static readonly string[] ReservedNames =
            ["objectid", "fid", "oid", "ogc_fid", "shape", "geom", "geometry", "shape_length", "shape_area", "select", "from", "where", "table", "order",
             "group", "by", "add", "alter", "and", "between", "column", "create", "date", "delete", "drop", "exists", "for", "in", "insert", "into", "is",
             "like", "not", "null", "or", "set", "update", "values"];

        /// <summary>Names a geodatabase accepts, unique and as close to the input names as possible.</summary>
        public static IReadOnlyList<string> FieldNames(IEnumerable<string> inputNames)
        {
            var used = new HashSet<string>(ResultFields.Select(f => f.Name).Concat(ReservedNames), StringComparer.OrdinalIgnoreCase);
            var names = new List<string>();
            foreach (string input in inputNames)
            {
                string name = string.Concat((input ?? "").Trim().Select(c => char.IsLetterOrDigit(c) ? c : '_'));
                if (name.Trim('_').Length == 0) name = "field";
                if (!char.IsLetter(name[0])) name = "f_" + name.TrimStart('_');
                if (name.Length > MaxFieldName) name = name[..MaxFieldName];
                string unique = name;
                for (int i = 1; !used.Add(unique); i++)
                {
                    string suffix = $"_{i}";
                    unique = name[..Math.Min(name.Length, MaxFieldName - suffix.Length)] + suffix;
                }
                names.Add(unique);
            }
            return names;
        }

        public static async Task WriteAsync(DuckDBConnection connection, GeocodeInputTable table, IReadOnlyList<AddressMatch> matches,
            string geodatabase, CancellationToken token = default)
        {
            if (matches.Count != table.Rows.Count)
                throw new ArgumentException($"{matches.Count} results for {table.Rows.Count} rows.", nameof(matches));

            async Task Run(string sql)
            {
                using var command = connection.CreateCommand();
                command.CommandText = sql;
                await command.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            }

            var names = FieldNames(table.Columns.Select(c => c.Name));
            var fields = names.Select((name, i) => $"\"{name}\" {SqlType(table.Columns[i].Kind)}")
                .Concat(ResultFields.Select(f => $"{f.Name} {f.Type}"));
            await Run($"CREATE OR REPLACE TEMP TABLE geocode_output (geocode_row INTEGER, {string.Join(", ", fields)})").ConfigureAwait(false);
            try
            {
                using (var appender = connection.CreateAppender("temp", "main", "geocode_output"))
                {
                    for (int i = 0; i < matches.Count; i++)
                    {
                        token.ThrowIfCancellationRequested();
                        var row = appender.CreateRow().AppendValue(i);
                        for (int c = 0; c < table.Columns.Count; c++)
                            Append(row, c < table.Rows[i].Length ? table.Rows[i][c] : null);
                        var match = matches[i];
                        row.AppendValue(match.Status.ToString()).AppendValue(match.Score).AppendValue(match.Reason)
                            .AppendValue(match.Address?.Label).AppendValue(match.Address?.Longitude).AppendValue(match.Address?.Latitude)
                            .EndRow();
                    }
                }
                await Run($@"COPY (
                        SELECT * EXCLUDE (geocode_row),
                            CASE WHEN geocode_status = '{AddressMatchStatus.Matched}' THEN ST_Point(geocode_lon, geocode_lat) END AS geom
                        FROM geocode_output ORDER BY geocode_row)
                    TO '{GeoParquetSql.EscapeSqlLiteral(geodatabase.Replace('\\', '/'))}'
                    WITH (FORMAT GDAL, DRIVER 'OpenFileGDB', SRS 'EPSG:4326', GEOMETRY_TYPE 'POINT', LAYER_NAME '{LayerName}')").ConfigureAwait(false);
            }
            finally
            {
                using var drop = connection.CreateCommand();
                drop.CommandText = "DROP TABLE IF EXISTS temp.geocode_output";
                await drop.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
            }
        }

        private static string SqlType(GeocodeColumnKind kind) => kind switch
        {
            GeocodeColumnKind.Integer => "INTEGER",
            GeocodeColumnKind.Number => "DOUBLE",
            GeocodeColumnKind.Date => "TIMESTAMP",
            _ => "VARCHAR"
        };

        private static void Append(IDuckDBAppenderRow row, object value)
        {
            switch (value)
            {
                case null: row.AppendNullValue(); break;
                case int number: row.AppendValue(number); break;
                case double number: row.AppendValue(number); break;
                case DateTime date: row.AppendValue(date); break;
                default: row.AppendValue(value as string ?? GeocodeInputTable.Text(value)); break;
            }
        }
    }
}
