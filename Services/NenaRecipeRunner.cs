using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace DuckDBGeoparquet.Services
{
    /// <summary>What a recipe run wrote: the GeoPackage of each layer with features, and the report.</summary>
    public sealed class NenaRecipeResult
    {
        public string ReportPath { get; init; }
        public IReadOnlyDictionary<string, long> LayerCounts { get; init; }
        public IReadOnlyList<string> Warnings { get; init; }
        /// <summary>One line per layer read: the features received, all of the server's own count.</summary>
        public IReadOnlyList<string> Reads { get; init; }
        /// <summary>Layer name to its GeoPackage; an empty layer has none.</summary>
        public IReadOnlyDictionary<string, string> GeoPackages { get; init; }
    }

    /// <summary>
    /// Runs a <see cref="NenaRecipe"/> for one county: reads the agencies' layers, runs the recipe's SQL on a DuckDB
    /// connection with the spatial extension, and writes one GeoPackage per NENA layer and a report in the shape
    /// <see cref="NenaGdbPlan.FromReport"/> reads. The C# twin of open-ng911-addresses' recipe_run.py; it decides
    /// nothing about the data itself.
    /// </summary>
    public sealed class NenaRecipeRunner
    {
        private const string WorkToken = "@@WORK@@", GeoidToken = "@@GEOID@@", UpdatedToken = "@@UPDATED@@", YearToken = "@@YEAR@@", EachToken = "@@EACH@@";

        /// <summary>
        /// DuckDB needs memory for each thread, so one per core runs out in a large county at the add-in's default
        /// limit. The pipeline's CI runs every recipe with this many threads and that limit.
        /// </summary>
        private const int MaxThreads = 4;

        private readonly DbConnection _connection;
        private readonly ArcGisFeatureReader _reader;
        private readonly int _thisYear;

        public NenaRecipeRunner(DbConnection connection, ArcGisFeatureReader reader, int? thisYear = null)
        {
            _connection = connection ?? throw new ArgumentNullException(nameof(connection));
            _reader = reader ?? throw new ArgumentNullException(nameof(reader));
            _thisYear = thisYear ?? DateTime.UtcNow.Year;
        }

        /// <summary>One run's own state.</summary>
        private sealed class Run
        {
            public Dictionary<string, string> Tokens { get; init; }
            public IProgress<string> Progress { get; init; }
            public CancellationToken Token { get; init; }
            public string Extent { get; set; }
            public List<string> Warnings { get; } = new();
            public List<string> Reads { get; } = new();

            public string Text(string s) => Tokens.Aggregate(s, (t, kv) => t.Replace(kv.Key, kv.Value));
            public string Sql(string s) => Tokens.Aggregate(s, (t, kv) => t.Replace(kv.Key, GeoParquetSql.EscapeSqlLiteral(kv.Value)));
            
            /// <summary>Said once, however many of an "each" step's rows it applies to.</summary>
            public void Warn(string message)
            {
                if (Warnings.Contains(message))
                    return;
                Warnings.Add(message);
                Progress?.Report("Warning: " + message);
            }
        }

        public async Task<NenaRecipeResult> RunAsync(NenaRecipe recipe, string geoid, string workFolder,
            IProgress<string> progress = null, CancellationToken token = default)
        {
            if (string.IsNullOrEmpty(geoid) || !geoid.All(char.IsAsciiDigit))
                throw new ArgumentException($"'{geoid}' isn't a county or census division code.", nameof(geoid));
            Directory.CreateDirectory(workFolder);
            var run = new Run
            {
                Progress = progress,
                Token = token,
                Tokens = new Dictionary<string, string>
                {
                    [WorkToken] = Path.GetFullPath(workFolder).Replace('\\', '/'),
                    [GeoidToken] = geoid,
                    [UpdatedToken] = DateTime.UtcNow.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
                },
            };
            await UseWorkDatabaseAsync(workFolder, token).ConfigureAwait(false);
            await RunStepsAsync(recipe, recipe.Steps, run).ConfigureAwait(false);
            return await WriteAsync(recipe, geoid, workFolder, run).ConfigureAwait(false);
        }

        /// <summary>Keeps the run's tables in a file in the work folder instead of in memory, and limits the threads.</summary>
        private async Task UseWorkDatabaseAsync(string workFolder, CancellationToken token)
        {
            string name = "recipe_" + Guid.NewGuid().ToString("N"); // a connection may run more than one recipe
            string path = GeoParquetSql.EscapeSqlLiteral(Path.Combine(Path.GetFullPath(workFolder), name + ".duckdb").Replace('\\', '/'));
            long threads = Convert.ToInt64(await ScalarAsync("SELECT current_setting('threads')", token).ConfigureAwait(false), CultureInfo.InvariantCulture);
            await ExecuteAsync($"SET threads = {Math.Min(threads, MaxThreads)}", token).ConfigureAwait(false);
            await ExecuteAsync($"ATTACH '{path}' AS {name} (STORAGE_VERSION 'latest')", token).ConfigureAwait(false);
            await ExecuteAsync($"USE {name}", token).ConfigureAwait(false);
        }

        private async Task RunStepsAsync(NenaRecipe recipe, IEnumerable<NenaRecipeStep> steps, Run run)
        {
            foreach (var step in steps)
            {
                run.Token.ThrowIfCancellationRequested();
                if (step.Sql != null)
                    await ExecuteAsync(run.Sql(step.Sql), run.Token).ConfigureAwait(false);
                else if (step.Fetch != null)
                    await FetchAsync(recipe, step.Fetch, run).ConfigureAwait(false);
                else if (step.ExtentSql != null)
                    run.Extent = await ReadExtentAsync(run.Sql(step.ExtentSql), run).ConfigureAwait(false);
                else if (step.When != null)
                {
                    if (await ScalarAsync(run.Sql(step.When), run.Token).ConfigureAwait(false) is true)
                        await RunStepsAsync(recipe, step.Steps, run).ConfigureAwait(false);
                }
                else if (step.Each != null)
                {
                    foreach (var row in await RowsAsync(run.Sql(step.Each), run.Token).ConfigureAwait(false))
                    {
                        run.Tokens[EachToken] = Convert.ToString(row[0], CultureInfo.InvariantCulture);
                        await RunStepsAsync(recipe, step.Steps, run).ConfigureAwait(false);
                    }
                }
                else if (step.Download != null)
                {
                    if (!await DownloadAsync(step.Download, run).ConfigureAwait(false))
                        return;
                }
                else
                    throw new InvalidDataException("The recipe has a step this add-in doesn't know.");
            }
        }

        private async Task FetchAsync(NenaRecipe recipe, NenaRecipeFetch fetch, Run run)
        {
            var source = recipe.Sources.FirstOrDefault(s => s.Key == fetch.Source);
            string what = source == null ? "boundaries" : $"{source.Layer} from {source.Agency}";
            run.Progress?.Report($"Reading {what}...");
            string path = run.Text(fetch.Path);
            var query = new Dictionary<string, string>(fetch.Query ?? new());
            if (fetch.Clip)
            {
                query["geometry"] = run.Extent ?? throw new InvalidDataException("The recipe reads an area before it sets one.");
                query["geometryType"] = "esriGeometryEnvelope";
                query["inSR"] = "4326";
                query["spatialRel"] = "esriSpatialRelIntersects";
            }
            try
            {
                string url = await LayerUrlAsync(fetch.Url, run.Token).ConfigureAwait(false);
                var n = await _reader.FetchAsync(url, path, fetch.Where, fetch.OutFields, query, fetch.Page, run.Token).ConfigureAwait(false);
                string read = $"Received all {n.Total:N0} features the server counts for this area ({what}).";
                run.Reads.Add(read);
                run.Progress?.Report(read);
                if (n.WithoutGeometry > 0)
                    run.Warn($"{n.WithoutGeometry:N0} of {n.Total:N0} features have no location in the service, so they were left out ({what}, {url}).");
            }
            catch (Exception ex) when (fetch.Optional && ArcGisFeatureReader.IsNetworkFailure(ex) && !run.Token.IsCancellationRequested)
            {
                run.Warn($"{what} couldn't be read, so the layers it feeds are left empty: {ex.Message}");
                await File.WriteAllTextAsync(path, string.Empty, run.Token).ConfigureAwait(false);
            }
        }

        /// <summary>A recipe's <c>.../{layer:Name}</c> with the ID the service gives that layer.</summary>
        private async Task<string> LayerUrlAsync(string url, CancellationToken token)
        {
            int at = url.IndexOf("/{layer:", StringComparison.Ordinal);
            if (at < 0)
                return url;
            string service = url[..at], name = url[(at + "/{layer:".Length)..].TrimEnd('}');
            var info = await _reader.LayerInfoAsync(service, token).ConfigureAwait(false);
            foreach (var layer in info.GetProperty("layers").EnumerateArray())
                if (layer.GetProperty("name").GetString() == name)
                    return $"{service}/{layer.GetProperty("id").GetInt32()}";
            throw new InvalidDataException($"{service} has no layer named {name}.");
        }

        private async Task<string> ReadExtentAsync(string sql, Run run)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = sql;
            using var reader = await command.ExecuteReaderAsync(run.Token).ConfigureAwait(false);
            if (!await reader.ReadAsync(run.Token).ConfigureAwait(false))
                throw new InvalidDataException($"The boundary service has no area {run.Tokens[GeoidToken]}.");
            return string.Join(",", Enumerable.Range(0, 4).Select(i => Convert.ToDouble(reader.GetValue(i), CultureInfo.InvariantCulture).ToString("R", CultureInfo.InvariantCulture)));
        }

        /// <summary>The zip for the newest year that has one; false when none does.</summary>
        private async Task<bool> DownloadAsync(NenaRecipeDownload download, Run run)
        {
            for (int year = _thisYear; year > _thisYear - download.Years; year--)
            {
                run.Tokens[YearToken] = year.ToString(CultureInfo.InvariantCulture);
                string url = run.Text(download.Url);
                run.Progress?.Report($"Downloading {url}...");
                try
                {
                    byte[] data = await _reader.DownloadAsync(url, run.Token).ConfigureAwait(false);
                    // census.gov's firewall answers some files with a web page and HTTP 200
                    if (data is { Length: > 2 } && data[0] == 'P' && data[1] == 'K')
                    {
                        await File.WriteAllBytesAsync(run.Text(download.Path), data, run.Token).ConfigureAwait(false);
                        if (!string.IsNullOrEmpty(download.Note))
                            run.Warn(download.Note);
                        return true;
                    }
                }
                catch (Exception ex) when (ArcGisFeatureReader.IsNetworkFailure(ex) && !run.Token.IsCancellationRequested)
                {
                    run.Warn($"{url} couldn't be downloaded: {ex.Message}");
                }
            }
            run.Warn($"Nothing was found at {run.Text(download.Url)} or for the {download.Years - 1} years after it, so what it feeds is left empty.");
            return false;
        }

        private async Task<NenaRecipeResult> WriteAsync(NenaRecipe recipe, string geoid, string workFolder, Run run)
        {
            var counts = new Dictionary<string, long>();
            var owed = new Dictionary<string, Dictionary<string, long>>();
            var problems = new Dictionary<string, Dictionary<string, Dictionary<string, long>>>();
            var files = new Dictionary<string, string>();
            foreach (var layer in recipe.Layers)
            {
                run.Token.ThrowIfCancellationRequested();
                string select = run.Sql(layer.Select);
                long n = Convert.ToInt64(await ScalarAsync($"SELECT count(*) FROM ({select})", run.Token).ConfigureAwait(false), CultureInfo.InvariantCulture);
                counts[layer.Layer] = n;
                if (n == 0)
                    continue;
                run.Progress?.Report($"Writing {layer.Layer} ({n:N0} features)...");
                foreach (var row in await RowsAsync(run.Sql(layer.Checks), run.Token).ConfigureAwait(false))
                {
                    if (!problems.TryGetValue(layer.Layer, out var fields))
                        problems[layer.Layer] = fields = new();
                    if (!fields.TryGetValue((string)row[0], out var found))
                        fields[(string)row[0]] = found = new();
                    found[(string)row[1]] = Convert.ToInt64(row[2], CultureInfo.InvariantCulture);
                }
                if (layer.AgencyFields.Count > 0)
                    owed[layer.Layer] = layer.AgencyFields.ToDictionary(f => f, _ => n);
                files[layer.Layer] = Path.Combine(workFolder, layer.Layer + ".gpkg");
                File.Delete(files[layer.Layer]); // DuckDB's writer doesn't replace a GeoPackage
                await ExecuteAsync(CopySql(select, files[layer.Layer], layer), run.Token).ConfigureAwait(false);
            }
            var dropped = (await RowsAsync(run.Sql(recipe.DroppedSql), run.Token).ConfigureAwait(false))
                .Select(r => new { layer = r[0]?.ToString(), reason = r[1]?.ToString(), n = Convert.ToInt64(r[2], CultureInfo.InvariantCulture) });
            string report = Path.Combine(workFolder, "report.json");
            await File.WriteAllTextAsync(report, JsonSerializer.Serialize(new
            {
                job = recipe.Job,
                packages = new[] { geoid },
                layers = counts,
                agency_owed = owed,
                problems,
                dropped,
                warnings = run.Warnings,
                reads = run.Reads,
                sources = recipe.Sources.Where(s => s.CoversArea(geoid)),
            }, new JsonSerializerOptions { WriteIndented = true }), run.Token).ConfigureAwait(false);
            return new NenaRecipeResult { ReportPath = report, LayerCounts = counts, GeoPackages = files, Warnings = run.Warnings, Reads = run.Reads };
        }

        /// <summary>
        /// The layer to its own GeoPackage. The geometry type is declared because ArcGIS doesn't open a layer of
        /// undeclared type as a feature class; GDAL marks the Z itself.
        /// </summary>
        public static string CopySql(string select, string path, NenaRecipeLayer layer)
            => $"COPY ({select}) TO '{GeoParquetSql.EscapeSqlLiteral(path.Replace('\\', '/'))}' (FORMAT GDAL, DRIVER 'GPKG', " +
               $"LAYER_NAME '{layer.Layer}', GEOMETRY_TYPE '{layer.Geometry.Split(' ')[0].ToUpperInvariant()}', SRS 'EPSG:4326')";

        private async Task ExecuteAsync(string sql, CancellationToken token)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = sql;
            await command.ExecuteNonQueryAsync(token).ConfigureAwait(false);
        }

        private async Task<object> ScalarAsync(string sql, CancellationToken token)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = sql;
            return await command.ExecuteScalarAsync(token).ConfigureAwait(false);
        }

        private async Task<List<object[]>> RowsAsync(string sql, CancellationToken token)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = sql;
            using var reader = await command.ExecuteReaderAsync(token).ConfigureAwait(false);
            var rows = new List<object[]>();
            while (await reader.ReadAsync(token).ConfigureAwait(false))
            {
                var row = new object[reader.FieldCount];
                reader.GetValues(row);
                rows.Add(row);
            }
            return rows;
        }
    }
}
