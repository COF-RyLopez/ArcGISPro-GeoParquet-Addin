using DuckDBGeoparquet.Models;
using DuckDBGeoparquet.Services;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using Xunit;

namespace DuckDBGeoparquet.Tests
{
    public sealed class DownloadStorageTests : IDisposable
    {
        private readonly string _root = Path.Combine(Path.GetTempPath(), "storage-" + Guid.NewGuid().ToString("N"));
        private string Release => Path.Combine(_root, "Data", "2026-11-18.0");

        public void Dispose()
        {
            if (Directory.Exists(_root)) Directory.Delete(_root, true);
        }

        private static string Commit(string dataDirectory, string type, ExtentBounds area, DateTime createdUtc, int bytes = 10,
            string filter = null, string polygon = null, bool clip = false, bool recordSelection = true, string sourceUri = null)
        {
            using var snapshot = new DownloadSnapshot(dataDirectory, "2026-11-18.0", area, "ZSTD");
            if (recordSelection) snapshot.Manifest.RecordSelection(filter, polygon, clip);
            Directory.CreateDirectory(Path.Combine(snapshot.StagingPath, type));
            File.WriteAllText(Path.Combine(snapshot.StagingPath, type, $"{type}.parquet"), new string('x', bytes));
            File.WriteAllText(Path.Combine(snapshot.StagingPath, "source.geoparquet"), "source fixture");
            snapshot.Manifest.Datasets.Add(new DatasetLoadResult
            {
                Type = type, SourceUri = sourceUri, Status = DatasetLoadStatus.Completed, RowCount = 1,
                SourceFile = "source.geoparquet", DisplayFiles = new() { $"{type}/{type}.parquet" }
            });
            typeof(SnapshotManifest).GetProperty(nameof(SnapshotManifest.CreatedUtc))!.SetValue(snapshot.Manifest, createdUtc);
            return snapshot.Commit();
        }

        private static readonly ExtentBounds AreaA = new(-120, 35, -119, 36);
        private static readonly ExtentBounds AreaB = new(-80, 25, -79, 26);
        private static readonly DateTime T0 = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

        private StorageCleanupPlan Plan(params string[] inUse) =>
            DownloadStorage.PlanCleanup(DownloadStorage.FindSnapshots(new[] { Path.Combine(_root, "Data") }), inUse);

        [Fact]
        public void OlderRepeatOfSameAreaAndDatasets_IsRemoved_NewestAndCurrentKept()
        {
            string old1 = Commit(Release, "place", AreaA, T0);
            string old2 = Commit(Release, "place", AreaA, T0.AddDays(1));
            string newest = Commit(Release, "place", AreaA, T0.AddDays(2)); // also current

            var plan = Plan();

            Assert.Equal(new[] { old1, old2 }, plan.Remove.Select(s => s.Path));
            Assert.Contains(plan.Keep, s => s.Path == newest);
            Assert.True(plan.BytesFreed > 0);
        }

        [Fact]
        public void DifferentAreaOrDatasets_AreKept()
        {
            string places = Commit(Release, "place", AreaA, T0);
            string otherArea = Commit(Release, "place", AreaB, T0.AddDays(1));
            string buildings = Commit(Release, "building", AreaA, T0.AddDays(2));

            var plan = Plan();

            Assert.Empty(plan.Remove);
            Assert.Equal(3, plan.Keep.Count);
            Assert.Contains(plan.Keep, s => s.Path == places);
            Assert.Contains(plan.Keep, s => s.Path == otherArea);
            Assert.Contains(plan.Keep, s => s.Path == buildings);
        }

        [Fact]
        public void DifferentFilterPolygonClipOrSource_AreKept()
        {
            Commit(Release, "place", AreaA, T0);
            Commit(Release, "place", AreaA, T0.AddDays(1), filter: "basic_category = 'restaurant'");
            Commit(Release, "place", AreaA, T0.AddDays(2), filter: "basic_category = 'Restaurant'");
            Commit(Release, "place", AreaA, T0.AddDays(3), polygon: "POLYGON((0 0,1 0,1 1,0 0))");
            Commit(Release, "place", AreaA, T0.AddDays(4), polygon: "POLYGON((0 0,1 0,0 1,0 0))");
            Commit(Release, "place", AreaA, T0.AddDays(5), polygon: "POLYGON((0 0,1 0,0 1,0 0))", clip: true);
            Commit(Release, "place", AreaA, T0.AddDays(6), sourceUri: "https://example.com/other.parquet");

            Assert.Empty(Plan().Remove);

            string repeat = Commit(Release, "place", AreaA, T0.AddDays(-1), filter: "basic_category = 'restaurant'");
            Commit(Release, "building", AreaB, T0.AddDays(7)); // becomes the current download
            Assert.Equal(new[] { repeat }, Plan().Remove.Select(s => s.Path));
        }

        [Fact]
        public void DownloadsThatDidNotRecordTheirSelection_AreAlwaysKept()
        {
            Commit(Release, "place", AreaA, T0, recordSelection: false);
            Commit(Release, "place", AreaA, T0.AddDays(1), recordSelection: false);
            Commit(Release, "place", AreaA, T0.AddDays(2));

            Assert.Empty(Plan().Remove);
        }

        [Fact]
        public void SnapshotReadByAnMfcSavedAnywhere_IsKeptUntilTheMfcIsDeleted()
        {
            string old = Commit(Release, "place", AreaA, T0);
            Commit(Release, "place", AreaA, T0.AddDays(1));
            string store = Path.Combine(_root, "settings", "mfc-references.json");
            string mfc = Path.Combine(_root, "elsewhere", "my.mfc");
            Directory.CreateDirectory(Path.GetDirectoryName(mfc)!);
            File.WriteAllText(mfc, "{}");
            StorageCleanupPlan WithMfcs() => DownloadStorage.PlanCleanup(
                DownloadStorage.FindSnapshots(new[] { Path.Combine(_root, "Data") }), null, null,
                MfcReferenceStore.SourceFoldersInUse(store));
            Assert.Single(WithMfcs().Remove);

            MfcReferenceStore.Record(store, mfc, old);
            Assert.Empty(WithMfcs().Remove);
            MfcReferenceStore.Record(store, mfc, Release); // built from the folder above the snapshots
            Assert.Empty(WithMfcs().Remove);

            File.Delete(mfc);
            Assert.Single(WithMfcs().Remove);
            Directory.Delete(Path.GetDirectoryName(mfc)!); // like a disconnected drive: cannot tell, so keep
            Assert.Empty(WithMfcs().Remove);

            File.WriteAllText(store, "not json");
            Assert.ThrowsAny<System.Text.Json.JsonException>(() => MfcReferenceStore.SourceFoldersInUse(store));
        }

        [Fact]
        public void CurrentSnapshot_IsKeptEvenWhenANewerRepeatExistsElsewhere()
        {
            // The pointer is per folder: a newer repeat in the same folder replaces it,
            // so point it back at the older one to simulate a user who reverted.
            string older = Commit(Release, "place", AreaA, T0);
            Commit(Release, "place", AreaA, T0.AddDays(1));
            File.WriteAllText(Path.Combine(Release, DownloadSnapshot.CurrentName), $"\"{Path.GetFileName(older)}\"");

            var plan = Plan();

            Assert.Empty(plan.Remove);
        }

        [Fact]
        public void SnapshotUsedByAProjectLayer_IsKept()
        {
            string old = Commit(Release, "place", AreaA, T0);
            Commit(Release, "place", AreaA, T0.AddDays(1));

            var plan = Plan(Path.Combine(old, "place", "place.parquet"));

            Assert.Empty(plan.Remove);
        }

        [Fact]
        public void SnapshotNamedByAConnectionFile_IsKept()
        {
            string old = Commit(Release, "place", AreaA, T0);
            Commit(Release, "place", AreaA, T0.AddDays(1));
            string mfcJson = "{\"connection\":{\"type\":\"filesystem\",\"properties\":{\"path\":\"C:\\\\Data\\\\" + Path.GetFileName(old) + "\"}}}";

            var plan = DownloadStorage.PlanCleanup(
                DownloadStorage.FindSnapshots(new[] { Path.Combine(_root, "Data") }), null, new[] { mfcJson });

            Assert.Empty(plan.Remove);
        }

        [Fact]
        public void InvalidPointer_KeepsEverythingInThatFolder()
        {
            Commit(Release, "place", AreaA, T0);
            Commit(Release, "place", AreaA, T0.AddDays(1));
            File.WriteAllText(Path.Combine(Release, DownloadSnapshot.CurrentName), "\"missing_folder\"");

            Assert.Empty(Plan().Remove);
        }

        [Fact]
        public void StagingAndLegacyFolders_AreNeverListed()
        {
            Commit(Release, "place", AreaA, T0);
            Directory.CreateDirectory(Path.Combine(Release, ".staging", "half_done"));
            File.WriteAllText(Path.Combine(Release, ".staging", "half_done", DownloadSnapshot.ManifestName), "{}");
            string legacy = Path.Combine(_root, "Data", "2025-01-01.0", "place");
            Directory.CreateDirectory(legacy);
            File.WriteAllText(Path.Combine(legacy, "place.parquet"), "old");

            var found = DownloadStorage.FindSnapshots(new[] { Path.Combine(_root, "Data") });

            Assert.Single(found);
            Assert.DoesNotContain(found, s => s.Path.Contains(".staging"));
        }

        [Fact]
        public void Remove_DeletesOnlyPlannedFolders()
        {
            string old = Commit(Release, "place", AreaA, T0);
            string newest = Commit(Release, "place", AreaA, T0.AddDays(1));

            var failed = DownloadStorage.Remove(Plan());

            Assert.Empty(failed);
            Assert.False(Directory.Exists(old));
            Assert.True(Directory.Exists(newest));
            Assert.Empty(Plan().Remove);
        }

        [Fact]
        public void Remove_SkipsAFolderWithAnOpenFile_AndLeavesItIntact()
        {
            string old = Commit(Release, "place", AreaA, T0);
            Commit(Release, "place", AreaA, T0.AddDays(1));
            string parquet = Path.Combine(old, "place", "place.parquet");

            IReadOnlyList<string> failed;
            using (new FileStream(parquet, FileMode.Open, FileAccess.Read, FileShare.None))
                failed = DownloadStorage.Remove(Plan());

            Assert.Equal(new[] { old }, failed);
            Assert.True(File.Exists(Path.Combine(old, DownloadSnapshot.ManifestName)));
            Assert.True(File.Exists(parquet));
            Assert.Equal(new[] { old }, Plan().Remove.Select(s => s.Path)); // retried next time

            Assert.Empty(DownloadStorage.Remove(Plan())); // released: now it goes
            Assert.False(Directory.Exists(old));
        }

        [Fact]
        public void Remove_WhenOnlyTheEmptyFoldersAreHeld_CountsAsRemoved_AndTheyGoLater()
        {
            string old = Commit(Release, "place", AreaA, T0);
            string newest = Commit(Release, "place", AreaA, T0.AddDays(1));

            var failed = DownloadStorage.Remove(Plan(), _ => throw new IOException("held by another process"));

            Assert.Empty(failed); // the data is gone and the space is free
            Assert.True(Directory.Exists(old));
            Assert.Empty(Directory.GetFiles(old, "*", SearchOption.AllDirectories));

            DownloadStorage.RemoveEmptyLeftovers(new[] { Path.Combine(_root, "Data"), null, "" });
            Assert.False(Directory.Exists(old));
            Assert.True(File.Exists(Path.Combine(newest, "place", "place.parquet")));
        }

        [Fact]
        public void Remove_RetriesAFolderThatIsBrieflyHeld()
        {
            string old = Commit(Release, "place", AreaA, T0);
            Commit(Release, "place", AreaA, T0.AddDays(1));
            int calls = 0;

            var failed = DownloadStorage.Remove(Plan(), d =>
            {
                if (++calls == 1) throw new UnauthorizedAccessException("briefly held");
                Directory.Delete(d, false);
            });

            Assert.Empty(failed);
            Assert.False(Directory.Exists(old));
        }

        [Fact]
        public void Remove_DeletesReadOnlyFolders()
        {
            string old = Commit(Release, "place", AreaA, T0);
            Commit(Release, "place", AreaA, T0.AddDays(1));
            foreach (string dir in new[] { Path.Combine(old, "place"), old })
                File.SetAttributes(dir, File.GetAttributes(dir) | FileAttributes.ReadOnly);

            Assert.Empty(DownloadStorage.Remove(Plan()));
            Assert.False(Directory.Exists(old));
        }

        [Fact]
        public void RemoveEmptyLeftovers_LeavesOtherFoldersAlone()
        {
            string stagingChild = Path.Combine(Release, ".staging", "Overture_2026-11-18.0_20261201000000_0a1b2c3d", "place");
            string userFolder = Path.Combine(Release, "my empty folder");
            string partial = Path.Combine(Release, "Overture_2026-11-18.0_20261201000000_0a1b2c3e", "place");
            foreach (string dir in new[] { stagingChild, userFolder, partial }) Directory.CreateDirectory(dir);
            File.WriteAllText(Path.Combine(partial, "place.parquet"), "data without a manifest");

            DownloadStorage.RemoveEmptyLeftovers(new[] { Path.Combine(_root, "Data") });

            Assert.True(Directory.Exists(stagingChild));
            Assert.True(Directory.Exists(userFolder));
            Assert.True(File.Exists(Path.Combine(partial, "place.parquet")));
        }

        [Fact]
        public void OverlappingRoots_DoNotDoubleCount()
        {
            Commit(Release, "place", AreaA, T0);
            var found = DownloadStorage.FindSnapshots(new[] { Path.Combine(_root, "Data"), Release, null, "" });
            Assert.Single(found);
        }

        [Theory]
        [InlineData(0, "0 B")]
        [InlineData(1023, "1023 B")]
        [InlineData(1536, "1.5 KB")]
        [InlineData(5L * 1024 * 1024 * 1024, "5 GB")]
        public void FormatBytes_IsReadable(long bytes, string expected) =>
            Assert.Equal(expected, DownloadStorage.FormatBytes(bytes));
    }
}
