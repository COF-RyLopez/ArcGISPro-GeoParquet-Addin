using ArcGIS.Desktop.Framework.Contracts;
using DuckDBGeoparquet.Services;
using System;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Windows;
using MessageBox = ArcGIS.Desktop.Framework.Dialogs.MessageBox;

namespace DuckDBGeoparquet.Views
{
    /// <summary>
    /// Builds a NENA NG9-1-1 file geodatabase from a statewide NENA GeoPackage and its export report, using
    /// NENA's v3.0 template bundled with the add-in (no download). Not on the ribbon yet; see Config.daml.
    /// </summary>
    internal class NenaGdbButton : Button
    {
        private const string Title = "NENA File Geodatabase";
        private bool _running;

        protected override async void OnClick()
        {
            string gpkg = UiActions.BrowseForFile("Select a statewide NENA GeoPackage", "NENA GeoPackage (*.gpkg)|*.gpkg");
            if (gpkg == null)
                return;

            string gdb = NenaGdbBuilder.DefaultGeodatabasePath(gpkg);
            bool overwrite = false;
            if (Directory.Exists(gdb))
            {
                var answer = MessageBox.Show($"{gdb} already exists. Replace it?", Title,
                    MessageBoxButton.YesNo, MessageBoxImage.Question);
                if (answer != MessageBoxResult.Yes)
                    return;
                overwrite = true;
            }

            _running = true;
            try
            {
                string addInFolder = Path.GetDirectoryName(Assembly.GetExecutingAssembly().Location) ?? ".";
                var builder = new NenaGdbBuilder(new ArcGisGeoprocessingRunner());
                var result = await builder.BuildAsync(gpkg, gdb, NenaGdbBuilder.BundledTemplatePath(addInFolder), overwrite);
                if (!result.Succeeded) // nothing was replaced, so the .load.txt beside an existing geodatabase stays too
                {
                    AddinLog.Write("NENA GDB build failed: " + string.Join(" | ", result.Messages));
                    MessageBox.Show(result.Messages.LastOrDefault() ?? "The geodatabase could not be built.", Title,
                        MessageBoxButton.OK, MessageBoxImage.Error);
                    return;
                }
                string log = Path.ChangeExtension(gdb, ".load.txt");
                await File.WriteAllLinesAsync(log, result.Messages);
                string last = result.Messages.LastOrDefault() ?? string.Empty;
                MessageBox.Show($"{last}\n\nDetails: {log}", Title,
                    MessageBoxButton.OK, MessageBoxImage.Information);
            }
            catch (Exception ex)
            {
                AddinLog.Write($"NENA GDB build failed: {ex}");
                MessageBox.Show($"Building the NENA file geodatabase failed: {ex.Message}", Title,
                    MessageBoxButton.OK, MessageBoxImage.Error);
            }
            finally
            {
                _running = false;
            }
        }

        protected override void OnUpdate()
        {
            Enabled = !_running;
        }
    }
}
