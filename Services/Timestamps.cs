using System;
using System.Globalization;

namespace DuckDBGeoparquet.Services
{
    /// <summary>
    /// Every timestamp the add-in writes into a name or a log. Folder and file names use
    /// UTC so they sort the same on every machine and stay readable by older versions;
    /// anything a person reads (layer names, log lines) uses local time.
    /// </summary>
    public static class Timestamps
    {
        /// <summary>Sortable UTC stamp for folder and file names, e.g. 20261214201500.</summary>
        public const string StampFormat = "yyyyMMddHHmmss";

        public static string UtcStamp(DateTime? utcNow = null) => Format(utcNow, StampFormat);

        /// <summary>UTC stamp with milliseconds, for names created several times a second.</summary>
        public static string UtcStampMillis(DateTime? utcNow = null) => Format(utcNow, "yyyyMMddHHmmssfff");

        /// <summary>UTC stamp with an underscore between date and time, e.g. 20261214_201500.</summary>
        public static string UtcSuffix(DateTime? utcNow = null) => Format(utcNow, "yyyyMMdd_HHmmss");

        /// <summary>Local-time suffix for names a person reads, such as map layer names.</summary>
        public static string LocalSuffix(DateTime? localNow = null) =>
            (localNow ?? DateTime.Now).ToString("yyyyMMdd_HHmmss", CultureInfo.InvariantCulture);

        /// <summary>Local clock time for log lines, e.g. 12:15:00.</summary>
        public static string LocalClock(DateTime? localNow = null) =>
            (localNow ?? DateTime.Now).ToString("HH:mm:ss", CultureInfo.InvariantCulture);

        /// <summary>Reads a <see cref="StampFormat"/> stamp as a UTC time.</summary>
        public static bool TryParseUtcStamp(string stamp, out DateTime utc)
        {
            bool ok = DateTime.TryParseExact(stamp, StampFormat, CultureInfo.InvariantCulture,
                DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out utc);
            if (ok) utc = DateTime.SpecifyKind(utc, DateTimeKind.Utc);
            return ok;
        }

        private static string Format(DateTime? utcNow, string format) =>
            (utcNow?.ToUniversalTime() ?? DateTime.UtcNow).ToString(format, CultureInfo.InvariantCulture);
    }
}
