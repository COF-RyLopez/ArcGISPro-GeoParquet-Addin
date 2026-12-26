using ArcGIS.Desktop.Framework.Controls;
using DuckDBGeoparquet.Services;
using System;
using System.ComponentModel;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using MessageBox = ArcGIS.Desktop.Framework.Dialogs.MessageBox;

namespace DuckDBGeoparquet.Views
{
    /// <summary>
    /// Ribbon-launched dialog that builds one county's NENA geodatabase from the agencies' own services: pick a state
    /// (a bundled recipe) and a county, then the recipe runs on a DuckDB connection of its own and
    /// <see cref="NenaGdbBuilder"/> fills NENA's template from what it wrote.
    /// </summary>
    public partial class NenaBuildWindow : ProWindow
    {
        private readonly ArcGisFeatureReader _reader = new();
        private readonly string _addInFolder = Path.GetDirectoryName(Assembly.GetExecutingAssembly().Location) ?? ".";
        private CancellationTokenSource _listing;
        private CancellationTokenSource _build;

        public NenaBuildWindow()
        {
            InitializeComponent();
        }

        private NenaRecipe Recipe => StateBox.SelectedItem as NenaRecipe;
        private NenaArea Area => AreaBox.SelectedItem as NenaArea;

        private void OnLoaded(object sender, RoutedEventArgs e)
        {
            FolderBox.Text = Path.Combine(ProjectDataLocator.GetAddinDataBase(), "NENA");
            try
            {
                StateBox.ItemsSource = NenaRecipe.LoadBundled(_addInFolder);
                StatusBlock.Text = StateBox.Items.Count > 0 ? "Pick a state or province." : "This build of the add-in has no state recipes.";
            }
            catch (Exception ex)
            {
                AddinLog.Write($"NENA recipes could not be read: {ex}");
                StatusBlock.Text = $"The state recipes could not be read: {ex.Message}";
            }
        }

        private async void OnStateChanged(object sender, SelectionChangedEventArgs e)
        {
            _listing?.Cancel();
            AreaBox.ItemsSource = null;
            AreaBox.IsEnabled = false;
            SourcesBox.Text = string.Empty;
            if (Recipe is not { } recipe)
                return;
            AreaLabel.Text = recipe.Country == "CA" ? "Census division" : "County";
            StatusBlock.Text = $"Reading the list for {recipe.Name}...";
            var listing = _listing = new CancellationTokenSource();
            try
            {
                var areas = await _reader.ListAreasAsync(recipe.Areas, listing.Token);
                if (listing.IsCancellationRequested)
                    return;
                AreaBox.ItemsSource = areas;
                AreaBox.IsEnabled = areas.Count > 0;
                StatusBlock.Text = $"Pick a {recipe.AreaKind}.";
            }
            catch (Exception ex)
            {
                if (listing.IsCancellationRequested)
                    return; // another state was picked, or the dialog closed
                AddinLog.Write($"NENA {recipe.Job}: area list failed: {ex}");
                StatusBlock.Text = $"The list for {recipe.Name} could not be read: {ex.Message} Pick the state again to retry.";
                StateBox.SelectedItem = null;
            }
        }

        private void OnAreaChanged(object sender, SelectionChangedEventArgs e)
        {
            BuildButton.IsEnabled = Area != null;
            if (Recipe == null || Area == null)
                return;
            SourcesBox.Text = string.Join("\n", Recipe.SourceNotes(Area.Geoid));
            StatusBlock.Text = $"Ready to build {Recipe.GeodatabaseName(Area)}. A large {Recipe.AreaKind} can take several minutes.";
        }

        private void OnBrowseClick(object sender, RoutedEventArgs e)
        {
            string folder = UiActions.BrowseForFolder("Select where to save the NENA geodatabase", FolderBox.Text, ProjectDataLocator.GetProjectRoot());
            if (folder != null)
                FolderBox.Text = folder;
        }

        private async void OnBuildClick(object sender, RoutedEventArgs e)
        {
            string folder = FolderBox.Text?.Trim();
            if (Recipe is not { } recipe || Area is not { } area)
                return;
            if (string.IsNullOrEmpty(folder) || !Path.IsPathFullyQualified(folder))
            {
                StatusBlock.Text = "Enter a full folder path to save in.";
                return;
            }
            string gdb = Path.Combine(folder, recipe.GeodatabaseName(area));
            bool overwrite = false;
            if (Directory.Exists(gdb))
            {
                if (MessageBox.Show($"{gdb} already exists. Replace it?", Title, MessageBoxButton.YesNo, MessageBoxImage.Question) != MessageBoxResult.Yes)
                    return;
                if (NenaGdbBuilder.IsInUse(gdb)) // before the download; the builder checks again before it replaces it
                {
                    StatusBlock.Text = NenaGdbBuilder.InUseMessage(gdb);
                    return;
                }
                overwrite = true;
            }

            SetBusy(true);
            _build = new CancellationTokenSource();
            string work = Path.Combine(Path.GetTempPath(), "nena_recipe_" + Guid.NewGuid().ToString("N"));
            try
            {
                Directory.CreateDirectory(folder);
                var progress = new Progress<string>(m => { StatusBlock.Text = m; AddinLog.Write($"NENA {recipe.Job} {area.Geoid}: {m}"); });
                var result = await BuildAsync(recipe, area, work, gdb, overwrite, progress, _build.Token);
                await Task.Yield(); // let the last progress line land before the outcome replaces it
                StatusBlock.Text = result;
            }
            catch (Exception ex) when (_build.IsCancellationRequested)
            {
                AddinLog.Write($"NENA {recipe.Job} {area.Geoid}: cancelled ({ex.GetType().Name})");
                StatusBlock.Text = "Cancelled." + Unchanged(overwrite);
            }
            catch (Exception ex)
            {
                AddinLog.Write($"NENA {recipe.Job} {area.Geoid} failed: {ex}");
                string hint = ex.Message.Contains("Out of Memory", StringComparison.OrdinalIgnoreCase)
                    ? " Raise Memory limit and Max memory in the add-in's settings, then build again." : "";
                StatusBlock.Text = $"The build failed: {ex.Message}{hint}" + Unchanged(overwrite);
            }
            finally
            {
                _build.Dispose();
                _build = null;
                DeleteWorkFolder(work);
                SetBusy(false);
            }
        }

        private async Task<string> BuildAsync(NenaRecipe recipe, NenaArea area, string work, string gdb, bool overwrite,
            IProgress<string> progress, CancellationToken token)
        {
            NenaRecipeResult data;
            // a connection of its own: the recipe makes its own tables and settings
            using (var duck = new DuckDBManager())
            {
                progress.Report("Starting DuckDB...");
                await duck.InitializeAsync(token);
                data = await duck.RunAsync(() => new NenaRecipeRunner(duck.Connection, _reader)
                    .RunAsync(recipe, area.Geoid, work, progress, token), token);
            }
            if (data.GeoPackages.Count == 0)
                return $"The agencies' services returned nothing for {area.Name}.";

            var built = await new NenaGdbBuilder(new ArcGisGeoprocessingRunner()).BuildAsync(data.ReportPath,
                layer => NenaGdbBuilder.GeoPackageTable(data.GeoPackages[layer], layer), gdb,
                NenaGdbBuilder.BundledTemplatePath(_addInFolder), overwrite, progress, token);
            if (!built.Succeeded) // the files beside an existing geodatabase still describe it, so they stay too
                return built.Messages.LastOrDefault() ?? "The geodatabase could not be filled.";
            OpenFolderButton.Visibility = Visibility.Visible;
            string notes = string.Concat(built.Leftovers.Select(l => " " + l));
            try
            {
                File.Copy(data.ReportPath, Path.ChangeExtension(gdb, ".report.json"), overwrite: true);
                await File.WriteAllLinesAsync(Path.ChangeExtension(gdb, ".load.txt"),
                    data.Reads.Concat(data.Warnings).Concat(built.Messages), CancellationToken.None);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                AddinLog.Write($"NENA report files for {gdb} were not written: {ex.Message}");
                notes += $" The report files beside it could not be written: {ex.Message}";
            }
            string counts = string.Join(", ", data.LayerCounts.Where(l => l.Value > 0).Select(l => $"{l.Key} {l.Value:N0}"));
            string warnings = data.Warnings.Count == 0 ? "" : $" {data.Warnings.Count} warning(s), see the report.";
            return $"Built {Path.GetFileName(gdb)}: {counts}.{warnings}{notes}";
        }

        /// <summary>What a stopped build adds to its message when it was to replace a geodatabase.</summary>
        private static string Unchanged(bool overwrite) => overwrite ? " The geodatabase you had is unchanged." : string.Empty;

        private static void DeleteWorkFolder(string work)
        {
            try
            {
                if (Directory.Exists(work))
                    Directory.Delete(work, recursive: true);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                AddinLog.Write($"NENA folder {work} was not deleted: {ex.Message}"); // Pro may still hold a GeoPackage
            }
        }

        private void SetBusy(bool busy)
        {
            InputPanel.IsEnabled = !busy;
            BuildButton.IsEnabled = !busy;
            BusyBar.Visibility = busy ? Visibility.Visible : Visibility.Hidden;
            CloseButton.Content = busy ? "Cancel" : "Close";
            CloseButton.IsEnabled = true;
        }

        private void OnOpenFolderClick(object sender, RoutedEventArgs e) => UiActions.OpenInShell(FolderBox.Text?.Trim());

        private void OnCloseClick(object sender, RoutedEventArgs e) => Close();

        /// <summary>Closing during a build cancels it and keeps the dialog open to say so.</summary>
        private void OnClosing(object sender, CancelEventArgs e)
        {
            if (_build != null)
            {
                e.Cancel = true;
                CloseButton.IsEnabled = false;
                StatusBlock.Text = "Cancelling...";
                _build.Cancel();
                return;
            }
            _listing?.Cancel();
        }
    }
}
