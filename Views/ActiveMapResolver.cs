using ArcGIS.Desktop.Framework;
using ArcGIS.Desktop.Mapping;
using System.Linq;

namespace DuckDBGeoparquet.Views
{
    /// <summary>
    /// Finds the map view a command should work on. Right after a project opens,
    /// ArcGIS Pro can show a map pane while <see cref="MapView.Active"/> is still
    /// null until the user clicks the map, which made "Add to map" stop early.
    /// Falls back to the active pane if it is a map, then to the first open map pane.
    /// Pane lists belong to the UI thread, so a call from another thread (such as
    /// inside QueuedTask.Run) is passed to the UI thread. Prefer resolving the map
    /// before QueuedTask.Run.
    /// </summary>
    internal static class ActiveMapResolver
    {
        /// <summary>The message to show when <see cref="GetMapView"/> finds no map.</summary>
        public const string NoMapMessage = "Open a map view in this project first.";

        public static MapView GetMapView()
        {
            var dispatcher = FrameworkApplication.Current?.Dispatcher;
            if (dispatcher != null && !dispatcher.CheckAccess())
                return dispatcher.Invoke<MapView>(GetMapViewOnUiThread);
            return GetMapViewOnUiThread();
        }

        /// <summary>The map of <see cref="GetMapView"/>, or null.</summary>
        public static Map GetMap() => GetMapView()?.Map;

        private static MapView GetMapViewOnUiThread()
        {
            var active = MapView.Active;
            if (active?.Map != null) return active;

            if (FrameworkApplication.Panes.ActivePane is IMapPane activeMapPane && activeMapPane.MapView?.Map != null)
                return activeMapPane.MapView;

            return FrameworkApplication.Panes
                .OfType<IMapPane>()
                .Select(pane => pane.MapView)
                .FirstOrDefault(view => view?.Map != null);
        }
    }
}
