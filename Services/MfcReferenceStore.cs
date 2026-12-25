using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;

namespace DuckDBGeoparquet.Services
{
    /// <summary>An MFC the add-in created and the data folder it reads.</summary>
    public sealed record MfcReference(string MfcPath, string SourceFolder);

    /// <summary>
    /// Remembers every MFC the add-in creates, wherever the user saved it, so
    /// "Remove old downloads" never deletes the data an MFC reads.
    /// </summary>
    public static class MfcReferenceStore
    {
        private static readonly object Gate = new();

        public static string DefaultPath => Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), "DuckDBGeoparquet", "mfc-references.json");

        public static void Record(string storePath, string mfcPath, string sourceFolder)
        {
            lock (Gate)
            {
                string full = Path.GetFullPath(mfcPath);
                var references = Load(storePath)
                    .Where(r => !string.Equals(r.MfcPath, full, StringComparison.OrdinalIgnoreCase))
                    .Append(new MfcReference(full, Path.GetFullPath(sourceFolder))).ToList();
                Directory.CreateDirectory(Path.GetDirectoryName(storePath)!);
                string temp = storePath + ".tmp";
                File.WriteAllText(temp, JsonSerializer.Serialize(references));
                File.Move(temp, storePath, true);
            }
        }

        /// <summary>
        /// Data folders that MFCs still read. An entry is dropped only when the MFC's folder is
        /// reachable and the file is gone; a disconnected drive keeps its data. Throws when the
        /// list exists but cannot be read, so the caller can refuse to delete anything.
        /// </summary>
        public static IReadOnlyList<string> SourceFoldersInUse(string storePath) =>
            Load(storePath)
                .Where(r => File.Exists(r.MfcPath) || !Directory.Exists(Path.GetDirectoryName(r.MfcPath)))
                .Select(r => r.SourceFolder).ToList();

        private static List<MfcReference> Load(string storePath) =>
            File.Exists(storePath)
                ? JsonSerializer.Deserialize<List<MfcReference>>(File.ReadAllText(storePath)) ?? new()
                : new();
    }
}
