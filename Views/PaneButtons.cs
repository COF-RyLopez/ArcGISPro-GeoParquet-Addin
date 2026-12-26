using ArcGIS.Desktop.Framework;
using ArcGIS.Desktop.Framework.Contracts;
using System;

namespace DuckDBGeoparquet.Views
{
    /// <summary>
    /// Base for ribbon buttons that open one of the add-in's panes or dialogs. A failure
    /// to open is logged and shown once, with the pane's name, instead of each button
    /// repeating its own try/catch and message box. Buttons are enabled by default, so
    /// no OnUpdate is needed.
    /// </summary>
    internal abstract class PaneButton : Button
    {
        /// <summary>The name the user sees on the button or pane, used in the error message.</summary>
        protected abstract string PaneTitle { get; }

        protected abstract void ShowPane();

        protected override void OnClick()
        {
            try
            {
                ShowPane();
            }
            catch (Exception ex)
            {
                UiErrors.Show(PaneTitle, $"Unable to open {PaneTitle}.", ex);
            }
        }
    }

    /// <summary>Finds and activates a dock pane by its DAML id.</summary>
    internal static class DockPaneHelper
    {
        /// <summary>The pane, activated, or null when Pro has not registered it.</summary>
        public static T Activate<T>(string dockPaneId) where T : DockPane
        {
            if (FrameworkApplication.DockPaneManager.Find(dockPaneId) is not T pane)
                return null;
            pane.Activate();
            return pane;
        }
    }

    internal class OvertureGeocoderShowButton : PaneButton
    {
        protected override string PaneTitle => "Overture Geocoder";
        protected override void ShowPane() => OvertureGeocoderDockpaneViewModel.Show();
    }

    internal class GersifyShowButton : PaneButton
    {
        protected override string PaneTitle => "GERSify Your Data";
        protected override void ShowPane() => GersifyDockpaneViewModel.Show();
    }

    internal class MfcDockpane_ShowButton : PaneButton
    {
        protected override string PaneTitle => "Create MFC";
        protected override void ShowPane() => MfcDockpaneViewModel.Show();
    }

    /// <summary>Opens the Add GeoParquet Data Source dialog.</summary>
    internal class AddSourceButton : PaneButton
    {
        protected override string PaneTitle => "Add Data Source";
        protected override void ShowPane() =>
            new AddSourceWindow { Owner = FrameworkApplication.Current.MainWindow }.ShowDialog();
    }

    /// <summary>Opens the dialog that builds a county's NENA geodatabase from its agencies' own services.</summary>
    internal class NenaBuildButton : PaneButton
    {
        protected override string PaneTitle => "Build NENA Data";
        protected override void ShowPane() =>
            new NenaBuildWindow { Owner = FrameworkApplication.Current.MainWindow }.ShowDialog();
    }

    /// <summary>
    /// Per-provider ribbon buttons. Each opens the GeoParquet Data Loader scoped to that
    /// provider's group in the theme tree. Overture themes are the top-level nodes, so
    /// its button passes no key.
    /// </summary>
    internal abstract class ProviderDownloadButton : PaneButton
    {
        protected abstract string ThemeKey { get; }
        protected override string PaneTitle => "the GeoParquet Data Loader";
        protected override void ShowPane() => WizardDockpaneViewModel.ShowFocused(ThemeKey);
    }

    internal class DownloadOvertureButton : ProviderDownloadButton
    {
        protected override string ThemeKey => null; // top-level themes; nothing to expand
    }

    internal class DownloadOsmButton : ProviderDownloadButton
    {
        protected override string ThemeKey => Services.PresetCatalog.OsmThemeKey;
    }

    internal class DownloadSourceCoopButton : ProviderDownloadButton
    {
        protected override string ThemeKey => Services.PresetCatalog.SourceCoopThemeKey;
    }

    internal class DownloadCustomSourcesButton : ProviderDownloadButton
    {
        protected override string ThemeKey => WizardDockpaneViewModel.CustomSourcesThemeKey;
    }
}
