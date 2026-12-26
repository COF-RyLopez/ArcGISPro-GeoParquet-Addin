using ArcGIS.Desktop.Catalog;
using ArcGIS.Desktop.Core;
using DuckDBGeoparquet.Services;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Windows;
using MessageBox = ArcGIS.Desktop.Framework.Dialogs.MessageBox;

namespace DuckDBGeoparquet.Views
{
    /// <summary>
    /// The small UI actions every pane repeats: pick a folder or file, open a folder,
    /// file or link in Windows, copy a path. One implementation keeps the dialogs alike.
    /// </summary>
    internal static class UiActions
    {
        private const string FolderFilter = "esri_browseDialogFilters_folders";
        private const string FileGeodatabaseFilter = "esri_browseDialogFilters_geodatabases_file";
        private const string PortalBrowsePlace = "esri_browsePlaces_Online";

        /// <summary>
        /// Shows ArcGIS Pro's browse window for folders and returns the chosen folder, or
        /// null when cancelled. See <see cref="BrowseLocation"/> for where it opens.
        /// </summary>
        public static string BrowseForFolder(string title, params string[] startFolders) =>
            BrowseForDirectory(title, "Choose a folder on this computer or a network drive.",
                WithoutPortal(new BrowseProjectFilter(FolderFilter)), startFolders);

        /// <summary>
        /// Shows ArcGIS Pro's browse window for a file geodatabase or, from its type list,
        /// a folder. Returns the chosen path, or null when cancelled.
        /// </summary>
        public static string BrowseForGeodatabaseOrFolder(string title, params string[] startFolders)
        {
            var filter = new BrowseProjectFilter();
            filter.AddFilter(WithoutPortal(new BrowseProjectFilter(FileGeodatabaseFilter)));
            filter.AddFilter(WithoutPortal(new BrowseProjectFilter(FolderFilter)));
            return BrowseForDirectory(title, "Choose a file geodatabase or a folder on this computer or a network drive.",
                WithoutPortal(filter), startFolders);
        }

        private static BrowseProjectFilter WithoutPortal(BrowseProjectFilter filter)
        {
            filter.Excludes.Add(PortalBrowsePlace);
            return filter;
        }

        private static string BrowseForDirectory(string title, string notADirectory, BrowseProjectFilter filter, string[] startFolders)
        {
            var dialog = new OpenItemDialog { Title = title, MultiSelect = false, BrowseFilter = filter };
            string start = BrowseLocation.FindStart(startFolders);
            if (start != null)
            {
                dialog.InitialLocation = start;
                // Otherwise Pro reopens the last place this filter was used.
                dialog.AlwaysUseInitialLocation = true;
            }

            if (dialog.ShowDialog() != true)
                return null;
            string path = dialog.Items?.FirstOrDefault()?.Path;
            if (string.IsNullOrWhiteSpace(path))
                return null;
            if (Directory.Exists(path))
                return path;

            // Pro can also list places that are not on disk, such as cloud storage.
            MessageBox.Show($"{path} can't be used here. {notADirectory}", title, MessageBoxButton.OK, MessageBoxImage.Warning);
            return null;
        }

        /// <summary>Shows a file picker and returns the chosen file, or null when cancelled.</summary>
        public static string BrowseForFile(string title, string filter)
        {
            var dialog = new Microsoft.Win32.OpenFileDialog { Title = title, Filter = filter };
            return dialog.ShowDialog() == true ? dialog.FileName : null;
        }

        /// <summary>Pro's Excel filter; ItemFilters.File_Excel names it only in newer SDKs than the one this add-in is built with.</summary>
        private const string ExcelFilter = "esri_browseDialogFilters_excel_files";

        /// <summary>
        /// Shows ArcGIS Pro's browse window for a table: a text file, an Excel sheet, or a
        /// geodatabase table or feature class. Returns its path, or null when cancelled.
        /// </summary>
        public static string BrowseForTable(string title)
        {
            var filter = new BrowseProjectFilter();
            foreach (string id in new[] { ItemFilters.Tables_All, ItemFilters.TextFiles, ExcelFilter, ItemFilters.FeatureClasses_All })
                filter.AddFilter(WithoutPortal(new BrowseProjectFilter(id)));
            var dialog = new OpenItemDialog { Title = title, MultiSelect = false, BrowseFilter = WithoutPortal(filter) };
            return dialog.ShowDialog() == true ? dialog.Items?.FirstOrDefault()?.Path : null;
        }

        /// <summary>Asks where to save a file and returns the path, or null when cancelled.</summary>
        public static string BrowseToSaveFile(string title, string filter, string fileName)
        {
            var dialog = new Microsoft.Win32.SaveFileDialog { Title = title, Filter = filter, FileName = fileName };
            return dialog.ShowDialog() == true ? dialog.FileName : null;
        }

        /// <summary>Opens a folder, file or web link with its Windows default app.</summary>
        public static void OpenInShell(string pathOrUrl)
        {
            if (string.IsNullOrWhiteSpace(pathOrUrl))
                return;
            Process.Start(new ProcessStartInfo { FileName = pathOrUrl, UseShellExecute = true });
        }

        public static void CopyToClipboard(string text)
        {
            if (!string.IsNullOrEmpty(text))
                System.Windows.Clipboard.SetText(text);
        }
    }
}
