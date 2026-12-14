using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Windows.Forms;

namespace DuckDBGeoparquet.Views
{
    /// <summary>
    /// The small UI actions every pane repeats: pick a folder or file, open a folder,
    /// file or link in Windows, copy a path. One implementation keeps the dialogs alike.
    /// </summary>
    internal static class UiActions
    {
        /// <summary>
        /// Shows a folder picker and returns the chosen folder, or null when cancelled.
        /// The picker opens at the first start folder that exists, else the first one given.
        /// </summary>
        public static string BrowseForFolder(string description, params string[] startFolders)
        {
            using var dialog = new FolderBrowserDialog
            {
                Description = description,
                UseDescriptionForTitle = true
            };
            string start = startFolders?.FirstOrDefault(f => !string.IsNullOrWhiteSpace(f) && Directory.Exists(f))
                ?? startFolders?.FirstOrDefault(f => !string.IsNullOrWhiteSpace(f));
            if (start != null)
                dialog.SelectedPath = start;
            return dialog.ShowDialog() == DialogResult.OK ? dialog.SelectedPath : null;
        }

        /// <summary>Shows a file picker and returns the chosen file, or null when cancelled.</summary>
        public static string BrowseForFile(string title, string filter)
        {
            var dialog = new Microsoft.Win32.OpenFileDialog { Title = title, Filter = filter };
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
