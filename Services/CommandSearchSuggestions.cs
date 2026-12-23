using System;

namespace DuckDBGeoparquet.Services
{
    /// <summary>
    /// The add-in's commands that ArcGIS Pro's Command Search suggests, before anything
    /// is typed, while the GeoParquet tab is active. ArcGIS-free, so a test can check
    /// the ids against Config.daml.
    /// </summary>
    public static class CommandSearchSuggestions
    {
        public const string TabId = "DuckDBGeoparquet_Tab";

        /// <summary>Suggested command ids for the tab, or null when it isn't the add-in's.</summary>
        public static string[] ForTab(string activeTabId) =>
            string.Equals(activeTabId, TabId, StringComparison.OrdinalIgnoreCase)
                ?
                [
                    "DuckDBGeoparquet_DownloadOvertureButton",
                    "DuckDBGeoparquet_DownloadOsmButton",
                    "DuckDBGeoparquet_DownloadSourceCoopButton",
                    "DuckDBGeoparquet_AddSourceButton",
                    "DuckDBGeoparquet_Views_OvertureGeocoderDockpane_ShowButton",
                    "DuckDBGeoparquet_Views_GersifyDockpane_ShowButton",
                    "DuckDBGeoparquet_Views_MfcDockpane_ShowButton",
                ]
                : null;
    }
}
