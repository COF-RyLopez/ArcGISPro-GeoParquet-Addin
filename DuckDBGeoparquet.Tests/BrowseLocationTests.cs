using System;
using System.IO;
using DuckDBGeoparquet.Services;
using Xunit;

namespace DuckDBGeoparquet.Tests
{
    public sealed class BrowseLocationTests : IDisposable
    {
        private readonly string _root = Directory.CreateTempSubdirectory("browse-location").FullName;

        public void Dispose() => Directory.Delete(_root, recursive: true);

        private string Folder(params string[] parts) =>
            Directory.CreateDirectory(Path.Combine([_root, .. parts])).FullName;

        [Fact]
        public void PicksTheFirstFolderThatExists()
        {
            string existing = Folder("data");
            Assert.Equal(existing, BrowseLocation.FindStart(null, " ", Path.Combine(_root, "missing"), existing, _root));
        }

        [Fact]
        public void FallsBackToTheNearestExistingParent() =>
            Assert.Equal(_root, BrowseLocation.FindStart(Path.Combine(_root, "not", "made", "yet")));

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void AGeodatabaseOpensAtTheFolderThatHoldsIt(bool trailingSeparator)
        {
            string gdb = Folder("data", "Overture.gdb") + (trailingSeparator ? Path.DirectorySeparatorChar : "");
            Assert.Equal(Path.Combine(_root, "data"), BrowseLocation.FindStart(gdb));
        }

        [Fact]
        public void NothingUsable_LeavesTheChoiceToPro()
        {
            Assert.Null(BrowseLocation.FindStart());
            Assert.Null(BrowseLocation.FindStart(null));
            Assert.Null(BrowseLocation.FindStart("", "some relative folder"));
        }
    }
}
