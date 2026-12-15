using ArcGIS.Core.Geometry;
using ArcGIS.Desktop.Framework;
using ArcGIS.Desktop.Framework.Contracts;
using ArcGIS.Desktop.Framework.Threading.Tasks;
using ArcGIS.Desktop.Mapping;
using System;
using System.Threading.Tasks;
using DuckDBGeoparquet.Services;

namespace DuckDBGeoparquet.Views
{
    /// <summary>
    /// Custom map tool for drawing an extent rectangle
    /// </summary>
    internal class CustomExtentTool : MapTool
    {
        // Static event to notify when an extent is created - this will work across different instances
        public static event Action<Envelope> ExtentCreatedStatic;

        // Keep the instance event for backward compatibility
        public event Action<Envelope> ExtentCreated;

        public CustomExtentTool()
        {
            // Standard rectangle tool
            SketchType = SketchGeometryType.Rectangle;
            // Don't keep the sketch on the map
            SketchOutputMode = SketchOutputMode.Map;
            // Use standard cursor
            IsSketchTool = true;
            // No special properties for sketch
            SketchSymbol = null;

            AddinLog.Write("CustomExtentTool constructor called");
        }

        protected override Task OnToolActivateAsync(bool active)
        {
            AddinLog.Write($"CustomExtentTool activated: {active}");
            return base.OnToolActivateAsync(active);
        }

        protected override Task<bool> OnSketchCompleteAsync(Geometry geometry)
        {
            // Log the completion
            AddinLog.Write("OnSketchCompleteAsync called with geometry type: " +
                (geometry != null ? geometry.GeometryType.ToString() : "null"));

            try
            {
                if (geometry != null)
                {
                    AddinLog.Write($"Geometry created: {geometry.GeometryType}");

                    // Get the envelope from the drawn geometry
                    Envelope extent = geometry.Extent;
                    AddinLog.Write($"Extent: {extent.XMin}, {extent.YMin}, {extent.XMax}, {extent.YMax}");

                    // Check if instance event has subscribers
                    if (ExtentCreated != null)
                    {
                        AddinLog.Write("Instance ExtentCreated event has subscribers, invoking");
                        // Invoke the event with the new extent
                        ExtentCreated?.Invoke(extent);
                    }
                    else
                    {
                        AddinLog.Write("Instance ExtentCreated event has no subscribers");
                    }

                    // Check if static event has subscribers
                    if (ExtentCreatedStatic != null)
                    {
                        AddinLog.Write("Static ExtentCreatedStatic event has subscribers, invoking");
                        // Invoke the static event with the new extent
                        ExtentCreatedStatic?.Invoke(extent);
                    }
                    else
                    {
                        AddinLog.Write("WARNING: ExtentCreatedStatic event has no subscribers!");
                    }

                    // The view model deactivates the tool after it handles this event.
                }
                else
                {
                    AddinLog.Write("WARNING: Geometry is null in OnSketchCompleteAsync");
                }
            }
            catch (Exception ex)
            {
                AddinLog.Write($"Error in OnSketchCompleteAsync: {ex.Message}");
                AddinLog.Write($"Stack trace: {ex.StackTrace}");
            }

            return Task.FromResult(true);
        }
    }
}