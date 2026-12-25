using DuckDBGeoparquet.Models;
using DuckDBGeoparquet.Services;
using System;
using System.IO;
using System.Linq;
using Xunit;

namespace DuckDBGeoparquet.Tests
{
    public sealed class DownloadSnapshotTests : IDisposable
    {
        private readonly string _root = Path.Combine(Path.GetTempPath(), "snapshots-" + Guid.NewGuid().ToString("N"));
        private DownloadSnapshot Create() => new(_root, "2026-08-19.0", new ExtentBounds(-120, 35, -119, 36), "ZSTD");
        private static void Complete(DownloadSnapshot snapshot)
        {
            Directory.CreateDirectory(Path.Combine(snapshot.StagingPath, "segment"));
            File.WriteAllText(Path.Combine(snapshot.StagingPath, "segment", "roads.parquet"), "display fixture");
            File.WriteAllText(Path.Combine(snapshot.StagingPath, "source.geoparquet"), "source fixture");
            snapshot.Manifest.Datasets.Add(new DatasetLoadResult
            {
                Type = "segment", Status = DatasetLoadStatus.Completed, RowCount = 1,
                SourceFile = "source.geoparquet", DisplayFiles = new() { "segment/roads.parquet" }
            });
        }
        private static string CommitWith(string dataDirectory, string type, DateTime manifestTimeUtc)
        {
            using var snapshot = new DownloadSnapshot(dataDirectory, "2026-11-18.0", new ExtentBounds(0, 0, 1, 1), "ZSTD");
            Directory.CreateDirectory(Path.Combine(snapshot.StagingPath, type));
            File.WriteAllText(Path.Combine(snapshot.StagingPath, type, $"{type}.parquet"), "display fixture");
            File.WriteAllText(Path.Combine(snapshot.StagingPath, "source.geoparquet"), "source fixture");
            snapshot.Manifest.Datasets.Add(new DatasetLoadResult
            {
                Type = type, Status = DatasetLoadStatus.Completed, RowCount = 1,
                SourceFile = "source.geoparquet", DisplayFiles = new() { $"{type}/{type}.parquet" }
            });
            string path = snapshot.Commit();
            File.SetLastWriteTimeUtc(Path.Combine(path, DownloadSnapshot.ManifestName), manifestTimeUtc);
            return path;
        }
        [Theory]
        [InlineData(false, "whole_intersecting_features")]
        [InlineData(true, "clipped_to_area")]
        public void Manifest_SaysWhetherFeaturesWereClipped(bool clipped, string expected)
        {
            using var snapshot = Create();
            if (clipped)
                snapshot.Manifest.GeometryPolicy = SnapshotManifest.ClippedFeatures;
            Complete(snapshot);
            string json = File.ReadAllText(Path.Combine(snapshot.Commit(), DownloadSnapshot.ManifestName));
            Assert.Contains($"\"GeometryPolicy\": \"{expected}\"", json);
        }

        private static bool HasPlaces(string folder) => Directory.Exists(Path.Combine(folder, "place"));

        [Fact]
        public void FindNewestFolderContaining_LooksPastNewerDownloadWithoutPlaces()
        {
            // GERSify bug: the latest download (buildings only) hid an older one with Places.
            string release = Path.Combine(_root, "2026-11-18.0");
            string places = CommitWith(release, "place", new DateTime(2026, 11, 20, 0, 0, 0, DateTimeKind.Utc));
            CommitWith(release, "building", new DateTime(2026, 11, 22, 0, 0, 0, DateTimeKind.Utc));
            Assert.NotEqual(places, OvertureDataPaths.ResolveNewestReleaseFolder(_root));
            Assert.Equal(places, OvertureDataPaths.FindNewestFolderContaining(_root, HasPlaces));
        }

        [Fact]
        public void FindNewestFolderContaining_PrefersNewestMatchAcrossReleases()
        {
            string older = CommitWith(Path.Combine(_root, "2026-10-22.0"), "place", new DateTime(2026, 10, 25, 0, 0, 0, DateTimeKind.Utc));
            string newer = CommitWith(Path.Combine(_root, "2026-11-18.0"), "place", new DateTime(2026, 11, 21, 0, 0, 0, DateTimeKind.Utc));
            Assert.Equal(newer, OvertureDataPaths.FindNewestFolderContaining(_root, HasPlaces));
            // A folder the user browsed to (one release, or one snapshot) limits the search.
            Assert.Equal(older, OvertureDataPaths.FindNewestFolderContaining(Path.Combine(_root, "2026-10-22.0"), HasPlaces));
            Assert.Equal(older, OvertureDataPaths.FindNewestFolderContaining(older, HasPlaces));
        }

        [Fact]
        public void FindNewestFolderContaining_IgnoresStagingAndReportsNone()
        {
            string release = Path.Combine(_root, "2026-11-18.0");
            CommitWith(release, "building", DateTime.UtcNow);
            using var staged = new DownloadSnapshot(release, "2026-11-18.0", new ExtentBounds(0, 0, 1, 1), "ZSTD");
            Directory.CreateDirectory(Path.Combine(staged.StagingPath, "place"));
            Assert.Null(OvertureDataPaths.FindNewestFolderContaining(_root, HasPlaces));
            Assert.Null(OvertureDataPaths.FindNewestFolderContaining(Path.Combine(_root, "missing"), HasPlaces));
        }

        [Fact]
        public void FindNewestFolderContaining_DataRootNeverFallsBackToStagedFirstDownload()
        {
            // Codex review on PR 46: with only a staged (uncommitted) download, the plain-folder
            // fallback offered the data root itself, and a recursive check found the staged files.
            string release = Path.Combine(_root, "2026-11-18.0");
            using var staged = new DownloadSnapshot(release, "2026-11-18.0", new ExtentBounds(0, 0, 1, 1), "ZSTD");
            Directory.CreateDirectory(Path.Combine(staged.StagingPath, "place"));
            File.WriteAllText(Path.Combine(staged.StagingPath, "place", "place.parquet"), "unpublished");
            static bool AnyPlaceAnywhere(string folder) =>
                Directory.EnumerateFiles(folder, "place.parquet", SearchOption.AllDirectories).Any();

            Assert.Null(OvertureDataPaths.FindNewestFolderContaining(_root, AnyPlaceAnywhere, allowPlainRoot: false));
        }

        [Fact]
        public void FindNewestFolderContaining_ReadsLegacyReleaseFolders()
        {
            string legacy = Path.Combine(_root, "2026-07-22.0");
            Directory.CreateDirectory(Path.Combine(legacy, "place"));
            File.WriteAllText(Path.Combine(legacy, "place", "p.parquet"), "legacy fixture");
            Assert.Equal(Path.GetFullPath(legacy), OvertureDataPaths.FindNewestFolderContaining(_root, HasPlaces));
        }

        [Fact]
        public void FailedNewRelease_DoesNotHidePublishedPreviousRelease()
        {
            using var first = new DownloadSnapshot(Path.Combine(_root, "2026-07-22.0"), "2026-07-22.0", new ExtentBounds(0, 0, 1, 1), "ZSTD");
            Complete(first); string published = first.Commit();
            using (var failed = new DownloadSnapshot(Path.Combine(_root, "2026-08-19.0"), "2026-08-19.0", new ExtentBounds(0, 0, 1, 1), "ZSTD"))
                Assert.Equal(published, OvertureDataPaths.ResolveNewestReleaseFolder(_root));
            Assert.Equal(published, OvertureDataPaths.ResolveNewestReleaseFolder(_root));
        }

        [Fact]
        public void FailedOrCancelledReplacement_PreservesPublishedData()
        {
            using var first = Create(); Complete(first); string original = first.Commit();
            using (var failed = Create())
            {
                failed.Manifest.Datasets.Add(new DatasetLoadResult { Type = "segment", Status = DatasetLoadStatus.Failed });
                Assert.Throws<InvalidOperationException>(() => failed.Commit());
                Assert.Equal(original, OvertureDataPaths.ResolveNewestReleaseFolder(_root));
            }
            using (var cancelled = Create()) { Complete(cancelled); }
            Assert.Equal(original, OvertureDataPaths.ResolveNewestReleaseFolder(_root));
            Assert.True(File.Exists(Path.Combine(original, "segment", "roads.parquet")));
        }
        [Fact]
        public void SuccessfulReplacement_PublishesCompleteSnapshotAndRetainsPrevious()
        {
            using var first = Create(); Complete(first); string original = first.Commit();
            using var second = Create(); Complete(second); string current = second.Commit();
            Assert.Equal(current, DownloadSnapshot.ResolveCurrent(_root));
            Assert.True(Directory.Exists(original));
            Assert.Equal("2026-08-19.0", DownloadSnapshot.ReadRelease(current));
        }
        [Fact]
        public void LayerRefreshPlan_ReplacesOnlyMatchingDatasetFilesFromOlderSnapshots()
        {
            using var first = Create(); Complete(first); string old = first.Commit();
            using var second = Create(); Complete(second); string current = second.Commit();
            var files = SnapshotLayerPlan.GetSupersededFiles(current);
            Assert.Equal(Path.Combine(old, "segment", "roads.parquet"), Assert.Single(files));
            Assert.DoesNotContain(Path.Combine(current, "segment", "roads.parquet"), files);
            using var unrelated = Create();
            unrelated.Manifest.Datasets.Add(new DatasetLoadResult { Type = "address", Status = DatasetLoadStatus.Empty });
            Assert.Empty(SnapshotLayerPlan.GetSupersededFiles(unrelated.Commit()));
        }

        [Fact]
        public void LayerRefreshPlan_FindsPreviousReleaseAndLegacyFiles()
        {
            using var first = new DownloadSnapshot(Path.Combine(_root, "2026-07-22.0"), "2026-07-22.0", new ExtentBounds(0, 0, 1, 1), "ZSTD");
            Complete(first); string old = first.Commit();
            using var second = new DownloadSnapshot(Path.Combine(_root, "2026-08-19.0"), "2026-08-19.0", new ExtentBounds(0, 0, 1, 1), "ZSTD");
            Complete(second); string current = second.Commit();
            string legacy = Path.Combine(_root, "2026-06-17.0", "segment", "legacy.parquet");
            Directory.CreateDirectory(Path.GetDirectoryName(legacy)); File.WriteAllText(legacy, "fixture");
            var files = SnapshotLayerPlan.GetSupersededFiles(current);
            Assert.Equal(2, files.Count);
            Assert.Contains(Path.Combine(old, "segment", "roads.parquet"), files);
            Assert.Contains(legacy, files);
            Assert.DoesNotContain(Path.Combine(current, "segment", "roads.parquet"), files);
        }

        [Fact]
        public void MissingOutputCannotBePublished()
        {
            using var snapshot = Create(); Complete(snapshot);
            File.Delete(Path.Combine(snapshot.StagingPath, "segment", "roads.parquet"));
            Assert.Throws<InvalidDataException>(() => snapshot.Commit());
            Assert.Null(DownloadSnapshot.ResolveCurrent(_root));
            Assert.Null(OvertureDataPaths.ResolveNewestReleaseFolder(_root));
        }
        [Theory]
        [InlineData(179.9999, 0)]
        [InlineData(-179.9999, 0)]
        [InlineData(0, 89.9999)]
        public void RadiusBounds_ConservativelyIncludeDatelineAndPoles(double x, double y)
        {
            var bounds = GeographicBounds.Expand(new ExtentBounds(x, y, x, y), 75);
            Assert.Equal(-180, bounds.XMin); Assert.Equal(180, bounds.XMax);
            GeographicBounds.Validate(bounds);
        }
        public void Dispose() { if (Directory.Exists(_root)) Directory.Delete(_root, true); }
    }
}
