using System;

namespace DuckDBGeoparquet.Views
{
    /// <summary>
    /// Opens the README section for a pane when its ? button or F1 is used. The
    /// anchors must match README headings (SimplePaneContractTests checks them).
    /// </summary>
    internal static class PaneHelp
    {
        private const string Readme = "https://github.com/COF-RyLopez/ArcGISPro-GeoParquet-Addin#";

        public const string DataLoader = "geoparquet-data-loader";
        public const string Geocoder = "overture-geocoder";
        public const string Gersify = "gersify-your-data";
        public const string CreateMfc = "create-mfc";

        public static void Open(string anchor)
        {
            try
            {
                UiActions.OpenInShell(Readme + anchor);
            }
            catch (Exception ex)
            {
                UiErrors.Show("Help", "Unable to open the help page.", ex);
            }
        }
    }
}
