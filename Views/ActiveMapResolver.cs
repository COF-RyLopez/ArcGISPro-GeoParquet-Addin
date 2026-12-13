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
    /// Call on the UI thread.
    /// </summary>
    internal static class ActiveMapResolver
    {
        public static MapView GetMapView()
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
