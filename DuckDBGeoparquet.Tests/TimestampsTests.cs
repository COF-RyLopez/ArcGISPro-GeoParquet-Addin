using DuckDBGeoparquet.Services;
using System;
using Xunit;

namespace DuckDBGeoparquet.Tests
{
    public class TimestampsTests
    {
        private static readonly DateTime Utc = new(2026, 12, 14, 20, 15, 7, 123, DateTimeKind.Utc);

        [Fact]
        public void NameStamps_AreUtcAndSortable()
        {
            Assert.Equal("20261214201507", Timestamps.UtcStamp(Utc));
            Assert.Equal("20261214201507123", Timestamps.UtcStampMillis(Utc));
            Assert.Equal("20261214_201507", Timestamps.UtcSuffix(Utc));
            // A local time passed in is converted, so names never depend on the machine's zone.
            Assert.Equal("20261214201507", Timestamps.UtcStamp(Utc.ToLocalTime()));
        }

        [Fact]
        public void TryParseUtcStamp_RoundTripsAsUtc()
        {
            Assert.True(Timestamps.TryParseUtcStamp(Timestamps.UtcStamp(Utc), out var parsed));
            Assert.Equal(DateTimeKind.Utc, parsed.Kind);
            Assert.Equal(new DateTime(2026, 12, 14, 20, 15, 7, DateTimeKind.Utc), parsed);
            Assert.False(Timestamps.TryParseUtcStamp("2026-12-14", out _));
        }

        [Fact]
        public void LocalLabels_UseTheGivenLocalTime()
        {
            var local = new DateTime(2026, 12, 14, 12, 15, 7, DateTimeKind.Local);
            Assert.Equal("20261214_121507", Timestamps.LocalSuffix(local));
            Assert.Equal("12:15:07", Timestamps.LocalClock(local));
        }
    }
}
