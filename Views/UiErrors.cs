using DuckDBGeoparquet.Services;
using System;
using System.Windows;
using MessageBox = ArcGIS.Desktop.Framework.Dialogs.MessageBox;

namespace DuckDBGeoparquet.Views
{
    /// <summary>
    /// One way to tell the user something failed: the full exception goes to the add-in
    /// log, and a short message goes to a Pro message box.
    /// </summary>
    internal static class UiErrors
    {
        public static void Show(string title, string message, Exception ex = null)
        {
            AddinLog.Write(ex == null ? $"{title}: {message}" : $"{title}: {message} {ex}");
            string text = ex == null ? message : $"{message}\n\n{ex.Message}";
            MessageBox.Show(text, title, MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }
}
