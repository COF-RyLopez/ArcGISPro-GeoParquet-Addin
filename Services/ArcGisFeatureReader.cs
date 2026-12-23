using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace DuckDBGeoparquet.Services
{
    /// <summary>
    /// Reads an ArcGIS FeatureServer/MapServer layer page by page as GeoJSON into a newline-delimited file: one
    /// {"p": properties, "g": geometry as GeoJSON text} per line, the format the recipes' SQL reads. The same reads as
    /// open-ng911-addresses' arcgis.py. Government services are sometimes down for a minute or two, so each request is
    /// retried with a growing wait.
    /// </summary>
    public sealed class ArcGisFeatureReader
    {
        private const int MaxPage = 2000;
        private const int ParallelPages = 4;
        private const int Tries = 5;

        private static readonly Lazy<HttpClient> SharedClient = new(() =>
        {
            var client = new HttpClient(new HttpClientHandler
            {
                UseProxy = true,
                DefaultProxyCredentials = CredentialCache.DefaultCredentials,
                AutomaticDecompression = DecompressionMethods.All,
            }) { Timeout = TimeSpan.FromMinutes(3) };
            client.DefaultRequestHeaders.UserAgent.ParseAdd("ArcGISPro-GeoParquet-Addin/0.8");
            return client;
        });

        private readonly HttpClient _http;
        private readonly TimeSpan _firstWait;
        private readonly Dictionary<string, JsonElement> _info = new(StringComparer.Ordinal);

        /// <param name="http">For tests; the default goes through the Windows proxy.</param>
        /// <param name="firstWait">The wait before the first retry (default 3 s); each later one doubles.</param>
        public ArcGisFeatureReader(HttpClient http = null, TimeSpan? firstWait = null)
        {
            _http = http ?? SharedClient.Value;
            _firstWait = firstWait ?? TimeSpan.FromSeconds(3);
        }

        /// <summary>The layer's metadata, read once.</summary>
        public async Task<JsonElement> LayerInfoAsync(string url, CancellationToken token)
        {
            if (!_info.TryGetValue(url, out var info))
                _info[url] = info = await GetJsonAsync($"{url}?f=json", token).ConfigureAwait(false);
            return info;
        }

        /// <summary>
        /// Every feature matching <paramref name="where"/>, in WGS84, to <paramref name="path"/>. Returns the features
        /// written; one without a geometry is skipped.
        /// </summary>
        public async Task<int> FetchAsync(string url, string path, string where, string outFields,
            IReadOnlyDictionary<string, string> extra, int? pageCap, CancellationToken token)
        {
            var info = await LayerInfoAsync(url, token).ConfigureAwait(false);
            int page = info.TryGetProperty("maxRecordCount", out var max) && max.TryGetInt32(out int m) && m > 0 ? m : 1000;
            page = Math.Min(Math.Min(page, MaxPage), pageCap ?? MaxPage);

            var area = extra.Where(kv => kv.Key is "geometry" or "geometryType" or "inSR" or "spatialRel");
            var count = new Dictionary<string, string>(area) { ["where"] = where, ["returnCountOnly"] = "true", ["f"] = "json" };
            int total = (await GetJsonAsync(QueryUrl(url, count), token).ConfigureAwait(false)).GetProperty("count").GetInt32();

            var query = new Dictionary<string, string>(extra)
            {
                ["where"] = where, ["outFields"] = outFields, ["outSR"] = "4326", ["f"] = "geojson",
            };
            if (ObjectIdField(info) is { } oid)
                query["orderByFields"] = oid; // stable paging

            int written = 0;
            await using var writer = new StreamWriter(path, append: false, new UTF8Encoding(false));
            var offsets = Enumerable.Range(0, (total + page - 1) / page).Select(i => i * page).ToList();
            foreach (var batch in offsets.Chunk(ParallelPages))
            {
                var pages = await Task.WhenAll(batch.Select(offset => GetJsonAsync(QueryUrl(url, new Dictionary<string, string>(query)
                {
                    ["resultOffset"] = offset.ToString(CultureInfo.InvariantCulture),
                    ["resultRecordCount"] = page.ToString(CultureInfo.InvariantCulture),
                }), token))).ConfigureAwait(false);
                foreach (var feature in pages.SelectMany(p => p.GetProperty("features").EnumerateArray()))
                {
                    if (!feature.TryGetProperty("geometry", out var geometry) || geometry.ValueKind != JsonValueKind.Object)
                        continue;
                    string properties = feature.TryGetProperty("properties", out var p) && p.ValueKind == JsonValueKind.Object
                        ? p.GetRawText().ReplaceLineEndings(" ") : "{}";
                    await writer.WriteAsync($"{{\"p\": {properties}, \"g\": {JsonSerializer.Serialize(geometry.GetRawText())}}}\n").ConfigureAwait(false);
                    written++;
                }
            }
            return written;
        }

        /// <summary>The distinct (ID, name) pairs of a boundary layer, by name, without geometry.</summary>
        public async Task<IReadOnlyList<NenaArea>> ListAreasAsync(NenaRecipeAreas areas, CancellationToken token)
        {
            var json = await GetJsonAsync(QueryUrl(areas.Url, new Dictionary<string, string>
            {
                ["where"] = areas.Where, ["outFields"] = $"{areas.GeoidField},{areas.NameField}",
                ["returnGeometry"] = "false", ["returnDistinctValues"] = "true", ["f"] = "json",
            }), token).ConfigureAwait(false);
            return json.GetProperty("features").EnumerateArray()
                .Select(f => f.GetProperty("attributes"))
                .Select(a => new NenaArea(a.GetProperty(areas.GeoidField).ToString(), a.GetProperty(areas.NameField).ToString()))
                .Distinct().OrderBy(a => a.Name, StringComparer.CurrentCulture).ToList();
        }

        /// <summary>A file's bytes, or null when the server doesn't have it (404).</summary>
        public Task<byte[]> DownloadAsync(string url, CancellationToken token)
            => RetryAsync(async () =>
            {
                using var response = await _http.GetAsync(url, token).ConfigureAwait(false);
                if (response.StatusCode == HttpStatusCode.NotFound)
                    return null;
                response.EnsureSuccessStatusCode();
                return await response.Content.ReadAsByteArrayAsync(token).ConfigureAwait(false);
            }, token);

        private static string ObjectIdField(JsonElement info)
        {
            if (info.TryGetProperty("objectIdField", out var name) && name.ValueKind == JsonValueKind.String && name.GetString() != "")
                return name.GetString();
            if (!info.TryGetProperty("fields", out var fields) || fields.ValueKind != JsonValueKind.Array)
                return null;
            return fields.EnumerateArray().Where(f => f.TryGetProperty("type", out var t) && t.GetString() == "esriFieldTypeOID")
                .Select(f => f.GetProperty("name").GetString()).FirstOrDefault();
        }

        private static string QueryUrl(string url, IEnumerable<KeyValuePair<string, string>> query)
            => $"{url}/query?" + string.Join("&", query.Select(kv => $"{Uri.EscapeDataString(kv.Key)}={Uri.EscapeDataString(kv.Value)}"));

        private Task<JsonElement> GetJsonAsync(string url, CancellationToken token)
            => RetryAsync(async () =>
            {
                using var response = await _http.GetAsync(url, token).ConfigureAwait(false);
                response.EnsureSuccessStatusCode();
                using var doc = JsonDocument.Parse(await response.Content.ReadAsStringAsync(token).ConfigureAwait(false));
                if (doc.RootElement.TryGetProperty("error", out var error)) // ArcGIS answers an error with HTTP 200
                    throw new HttpRequestException($"ArcGIS error: {error.GetRawText()}");
                return doc.RootElement.Clone();
            }, token);

        private async Task<T> RetryAsync<T>(Func<Task<T>> request, CancellationToken token)
        {
            for (int i = 0; ; i++)
            {
                try
                {
                    return await request().ConfigureAwait(false);
                }
                catch (Exception ex) when (IsNetworkFailure(ex) && !token.IsCancellationRequested && i < Tries - 1)
                {
                    await Task.Delay(_firstWait * Math.Pow(2, i), token).ConfigureAwait(false);
                }
            }
        }

        /// <summary>A failed, cut off or timed-out answer from the server, rather than a mistake of ours.</summary>
        public static bool IsNetworkFailure(Exception ex)
            => ex is HttpRequestException or IOException or JsonException or TaskCanceledException;
    }

    /// <summary>A county or census division a recipe can build.</summary>
    public sealed record NenaArea(string Geoid, string Name);
}
