using System.Diagnostics;

namespace DuckDBGeoparquet.Services
{
    /// <summary>
    /// The add-in's diagnostic log. Every message goes through here (including the
    /// "[perf]" timing lines), so output can later be routed to a file in one place.
    /// Today it writes to the debugger output, as Debug.WriteLine did.
    /// </summary>
    public static class AddinLog
    {
        public static void Write(string message) => Debug.WriteLine(message);

        public static void Write(object value) => Debug.WriteLine(value);

        public static void Write(string format, params object[] args) => Debug.WriteLine(format, args);

        public static void Write(string message, string category) => Debug.WriteLine(message, category);
    }
}
