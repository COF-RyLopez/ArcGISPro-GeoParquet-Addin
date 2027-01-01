using DuckDBGeoparquet.Services;
using System;
using System.IO;
using Xunit;

namespace DuckDBGeoparquet.Tests
{
    public class OvertureDataPathsTests
    {
        [Fact]
        public void ResolveNewestReleaseFolder_ReturnsNull_ForMissingDirectory()
        {
            string missing = Path.Combine(Path.GetTempPath(), $"odp_missing_{Guid.NewGuid():N}");
            Assert.Null(OvertureDataPaths.ResolveNewestReleaseFolder(missing));
        }

        [Theory]
        [InlineData(null)]
        [InlineData("")]
        [InlineData("   ")]
        public void ResolveNewestReleaseFolder_ReturnsNull_ForBlankInput(string input)
        {
            Assert.Null(OvertureDataPaths.ResolveNewestReleaseFolder(input));
        }

        [Fact]
        public void ResolveNewestReleaseFolder_ReturnsNull_WhenNoSubfolders()
        {
            string dir = CreateTempDir();
            try
            {
                // A file (not a folder) present — still no release subfolders.
                File.WriteAllText(Path.Combine(dir, "note.txt"), "x");
                Assert.Null(OvertureDataPaths.ResolveNewestReleaseFolder(dir));
            }
            finally { Directory.Delete(dir, recursive: true); }
        }

        [Fact]
        public void ResolveNewestReleaseFolder_PicksMostRecentlyModifiedSubfolder()
        {
            string dataDir = CreateTempDir();
            try
            {
                string older = Directory.CreateDirectory(Path.Combine(dataDir, "2026-05-01.0")).FullName;
                string newer = Directory.CreateDirectory(Path.Combine(dataDir, "2026-10-21.0")).FullName;
                string oldest = Directory.CreateDirectory(Path.Combine(dataDir, "2026-04-01.0")).FullName;

                foreach (var folder in new[] { older, newer, oldest })
                {
                    Directory.CreateDirectory(Path.Combine(folder, "address"));
                    File.WriteAllText(Path.Combine(folder, "address", "data.parquet"), "legacy");
                }
                // Set explicit write times so the assertion doesn't depend on creation order.
                var baseTime = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
                Directory.SetLastWriteTimeUtc(oldest, baseTime);
                Directory.SetLastWriteTimeUtc(older, baseTime.AddDays(10));
                Directory.SetLastWriteTimeUtc(newer, baseTime.AddDays(20));

                Assert.Equal(newer, OvertureDataPaths.ResolveNewestReleaseFolder(dataDir));
            }
            finally { Directory.Delete(dataDir, recursive: true); }
        }

        [Fact]
        public void DownloadFolder_IsSearched_WhenTheProjectFolderDoesNotExist()
        {
            string picked = CreateTempDir();
            try
            {
                string missing = Path.Combine(picked, "no-project-data");
                string download = AddSnapshot(picked, "Overture_a", "address", daysAgo: 1, current: true);

                Assert.Equal(download, OvertureDataPaths.FindNewestFolderContaining(missing, Has("address"), false, [picked]));
                Assert.Equal(download, OvertureDataPaths.ResolveNewestReleaseFolder(missing, [picked]));
                Assert.Null(OvertureDataPaths.FindNewestFolderContaining(missing, Has("place"), false, [picked]));
                Assert.Null(OvertureDataPaths.ResolveNewestReleaseFolder(missing, [null, Path.Combine(picked, "gone")]));
            }
            finally { Directory.Delete(picked, recursive: true); }
        }

        [Theory]
        [InlineData(5, 1, true)]
        [InlineData(1, 5, false)]
        public void NewestDownloadWins_AcrossProjectAndDownloadFolder(int projectDaysAgo, int pickedDaysAgo, bool expectPicked)
        {
            string project = CreateTempDir(), picked = CreateTempDir();
            try
            {
                string release = Directory.CreateDirectory(Path.Combine(project, "2026-11-18.0")).FullName;
                string inProject = AddSnapshot(release, "Overture_p", "address", projectDaysAgo, current: true);
                string inPicked = AddSnapshot(picked, "Overture_c", "address", pickedDaysAgo, current: true);
                string expected = expectPicked ? inPicked : inProject;

                Assert.Equal(expected, OvertureDataPaths.FindNewestFolderContaining(project, Has("address"), false, [picked]));
                Assert.Equal(expected, OvertureDataPaths.ResolveNewestReleaseFolder(project, [picked]));
            }
            finally { Directory.Delete(project, recursive: true); Directory.Delete(picked, recursive: true); }
        }

        [Fact]
        public void DownloadFolder_IgnoresTheUsersOwnFiles()
        {
            string picked = CreateTempDir();
            try
            {
                string own = Directory.CreateDirectory(Path.Combine(picked, "my data", "address")).FullName;
                File.WriteAllText(Path.Combine(own, "mine.parquet"), "x");

                Assert.Null(OvertureDataPaths.FindNewestFolderContaining(null, Has("address"), false, [picked]));
                Assert.Null(OvertureDataPaths.ResolveNewestReleaseFolder(null, [picked]));
            }
            finally { Directory.Delete(picked, recursive: true); }
        }

        [Fact]
        public void ProjectRemembersFoldersItDownloadedTo_ButNotItsOwn()
        {
            string projectBase = CreateTempDir(), picked = CreateTempDir();
            try
            {
                Assert.Empty(OvertureDataPaths.ReadDownloadFolders(projectBase));
                OvertureDataPaths.RememberDownloadFolder(projectBase, Path.Combine(projectBase, "Data", "2026-12-16.0"));
                OvertureDataPaths.RememberDownloadFolder(projectBase, picked);
                OvertureDataPaths.RememberDownloadFolder(projectBase, picked + Path.DirectorySeparatorChar);
                Assert.Equal(new[] { picked }, OvertureDataPaths.ReadDownloadFolders(projectBase));

                File.WriteAllText(Path.Combine(projectBase, "download-folders.json"), "not json");
                Assert.Empty(OvertureDataPaths.ReadDownloadFolders(projectBase));
            }
            finally { Directory.Delete(projectBase, recursive: true); Directory.Delete(picked, recursive: true); }
        }

        private static Func<string, bool> Has(string type) => folder => Directory.Exists(Path.Combine(folder, type));

        private static string AddSnapshot(string parent, string id, string type, int daysAgo, bool current)
        {
            string folder = Directory.CreateDirectory(Path.Combine(parent, id)).FullName;
            Directory.CreateDirectory(Path.Combine(folder, type));
            File.WriteAllText(Path.Combine(folder, type, "data.parquet"), "x");
            string manifest = Path.Combine(folder, DownloadSnapshot.ManifestName);
            File.WriteAllText(manifest, "{}");
            File.SetLastWriteTimeUtc(manifest, new DateTime(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc).AddDays(-daysAgo));
            if (current) File.WriteAllText(Path.Combine(parent, DownloadSnapshot.CurrentName), $"\"{id}\"");
            return folder;
        }

        private static string CreateTempDir()
        {
            string dir = Path.Combine(Path.GetTempPath(), $"odp_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            return dir;
        }
    }
}
