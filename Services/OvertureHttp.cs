using DuckDBGeoparquet.Models;
using System;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;

namespace DuckDBGeoparquet.Services
{
    /// <summary>
    /// The one web client for Overture metadata requests. It uses the proxy from the add-in's
    /// Settings, or Windows' own proxy when that is blank, like the DuckDB reads do.
    /// </summary>
    internal static class OvertureHttp
    {
        private static readonly object ClientLock = new();
        private static HttpClient _client;

        public static HttpClient Client
        {
            get { lock (ClientLock) return _client ??= CreateClient(AddinSettingsStore.Load()); }
        }

        /// <summary>
        /// Call after the proxy settings change. The old client is not disposed, because a request may still be using it.
        /// </summary>
        public static void Refresh()
        {
            lock (ClientLock) _client = null;
        }

        public static Task<string> GetStringAsync(Uri uri, CancellationToken token) => Client.GetStringAsync(uri, token);

        internal static HttpClient CreateClient(AddinSettings settings)
        {
            var client = new HttpClient(CreateHandler(settings)) { Timeout = TimeSpan.FromSeconds(15) };
            client.DefaultRequestHeaders.UserAgent.ParseAdd("ArcGISPro-GeoParquet-Addin/0.8");
            return client;
        }

        internal static HttpClientHandler CreateHandler(AddinSettings settings)
        {
            var handler = new HttpClientHandler
            {
                UseProxy = true,
                DefaultProxyCredentials = CredentialCache.DefaultCredentials
            };
            // With no Proxy set, .NET uses the Windows proxy.
            var manual = HttpProxySettingsBuilder.Resolve(settings, detectedSystemProxy: null);
            if (manual.IsConfigured) handler.Proxy = HttpProxySettingsBuilder.ToWebProxy(manual);
            return handler;
        }
    }
}
