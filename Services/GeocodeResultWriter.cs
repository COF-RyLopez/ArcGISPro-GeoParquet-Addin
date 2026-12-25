using ArcGIS.Core.Data;
using ArcGIS.Core.Geometry;
using ArcGIS.Desktop.Core;
using ArcGIS.Desktop.Core.Geoprocessing;
using ArcGIS.Desktop.Framework.Threading.Tasks;
using ArcGIS.Desktop.Mapping;
using DuckDBGeoparquet.Models;
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace DuckDBGeoparquet.Services
{
    /// <summary>
    /// Persists geocode results as a point feature class in the project's
    /// default geodatabase and adds it to the active map — mirroring the
    /// Locate pane's "Add To Feature Class".
    /// </summary>
    public static class GeocodeResultWriter
    {
        /// <param name="candidates">Results to persist (WGS84 lon/lat).</param>
        /// <param name="featureClassName">Output feature class / layer name.</param>
        /// <returns>The output feature class path.</returns>
        public static async Task<string> WriteToFeatureClassAsync(
            IReadOnlyList<GeocodeCandidate> candidates,
            string featureClassName)
        {
            if (candidates == null || candidates.Count == 0)
            {
                throw new ArgumentException("No candidates to write.", nameof(candidates));
            }

            string csvPath = Path.Combine(Path.GetTempPath(), $"{featureClassName}.csv");
            var sb = new StringBuilder();
            sb.AppendLine("label,longitude,latitude,source,match,confidence,score");
            for (int i = 0; i < candidates.Count; i++)
            {
                var c = candidates[i];
                sb.AppendLine(string.Join(",",
                    Csv(c.DisplayLabel),
                    c.Longitude.ToString("G", CultureInfo.InvariantCulture),
                    c.Latitude.ToString("G", CultureInfo.InvariantCulture),
                    Csv(c.SourceType),
                    Csv(c.MatchSummary),
                    Csv(c.ConfidenceSummary),
                    c.Score.ToString(CultureInfo.InvariantCulture)));
            }
            File.WriteAllText(csvPath, sb.ToString(), Encoding.UTF8);

            try
            {
                string outputPath = Path.Combine(Project.Current.DefaultGeodatabasePath, featureClassName);
                var parameters = Geoprocessing.MakeValueArray(
                    csvPath, outputPath, "longitude", "latitude", "", SpatialReferences.WGS84);
                var result = await Geoprocessing.ExecuteToolAsync(
                    "management.XYTableToPoint", parameters, null, flags: GPExecuteToolFlags.None);
                if (result.IsFailed)
                {
                    throw new Exception("XY Table To Point failed: " +
                        string.Join(" | ", result.Messages.Select(m => m.Text)));
                }

                await CheckAndAddToMapAsync(outputPath, featureClassName, candidates.Count);
                return outputPath;
            }
            finally
            {
                try { File.Delete(csvPath); } catch { /* temp file; best effort */ }
            }
        }

        /// <summary>
        /// Copies a geocoded table (see <see cref="GeocodeOutput"/>) into the project's default
        /// geodatabase and adds it to the map. Rows without a match are kept, without a point.
        /// </summary>
        public static async Task<string> CopyToProjectAsync(string scratchGeodatabase, string featureClassName, int rowCount)
        {
            string outputPath = Path.Combine(Project.Current.DefaultGeodatabasePath, featureClassName);
            var result = await Geoprocessing.ExecuteToolAsync("conversion.ExportFeatures",
                Geoprocessing.MakeValueArray(Path.Combine(scratchGeodatabase, GeocodeOutput.LayerName), outputPath),
                null, flags: GPExecuteToolFlags.None);
            if (result.IsFailed)
            {
                throw new Exception("Export Features failed: " + string.Join(" | ", result.Messages.Select(m => m.Text)));
            }
            await CheckAndAddToMapAsync(outputPath, featureClassName, rowCount);
            return outputPath;
        }

        private static async Task CheckAndAddToMapAsync(string outputPath, string featureClassName, int expectedCount)
        {
            int outputCount = await CountFeaturesAsync(outputPath);
            if (outputCount != expectedCount)
            {
                throw new Exception(
                    $"Output feature class contains {outputCount} row(s), but {expectedCount} geocode result(s) were expected.");
            }

            var map = Views.ActiveMapResolver.GetMap();
            if (map != null)
            {
                await QueuedTask.Run(() =>
                    LayerFactory.Instance.CreateLayer(new Uri(outputPath), map, layerName: featureClassName));
            }
        }

        private static async Task<int> CountFeaturesAsync(string featureClassPath)
        {
            return await QueuedTask.Run(() =>
            {
                string gdbPath = Path.GetDirectoryName(featureClassPath);
                string featureClassName = Path.GetFileName(featureClassPath);
                var gdbConnectionPath = new FileGeodatabaseConnectionPath(new Uri(gdbPath));
                using var gdb = new Geodatabase(gdbConnectionPath);
                using var featureClass = gdb.OpenDataset<FeatureClass>(featureClassName);
                using var cursor = featureClass.Search(new QueryFilter(), false);

                int count = 0;
                while (cursor.MoveNext())
                {
                    count++;
                }

                return count;
            });
        }

        private static string Csv(string value)
        {
            value ??= string.Empty;
            return $"\"{value.Replace("\"", "\"\"")}\"";
        }
    }
}
