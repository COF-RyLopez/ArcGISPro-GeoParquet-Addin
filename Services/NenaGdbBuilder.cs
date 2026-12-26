using System;
using System.Collections.Generic;
using System.IO;
using System.Globalization;
using System.IO.Compression;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using System.Xml.Linq;

namespace DuckDBGeoparquet.Services
{
    /// <summary>
    /// What a NENA GeoPackage's export report says the file geodatabase needs: the layers to load, and the fields
    /// that must be allowed empty because a source left them empty (agency-owned fields such as Agency_ID, and
    /// NENA-required fields a source did not fill). Nothing is filled in.
    /// </summary>
    public sealed class NenaGdbPlan
    {
        public IReadOnlyList<string> Layers { get; init; } = Array.Empty<string>();
        public IReadOnlyList<(string Layer, string Field)> NullableFields { get; init; } = Array.Empty<(string, string)>();
        /// <summary>Layers the export did not write because a value was too long for NENA's field.</summary>
        public IReadOnlyList<string> SkippedLayers { get; init; } = Array.Empty<string>();
        /// <summary>Features each layer should have once it is loaded.</summary>
        public IReadOnlyDictionary<string, long> Counts { get; init; } = new Dictionary<string, long>();
        /// <summary>Values left empty because they were too long for NENA's field.</summary>
        public IReadOnlyList<(string Layer, string Field, long Count)> EmptiedValues { get; init; } = Array.Empty<(string, string, long)>();

        /// <summary>
        /// Reads the report open-ng911-addresses writes next to the GeoPackage (<c>&lt;gpkg&gt;.report.json</c>):
        /// <c>layers</c> (feature counts), <c>agency_owed</c> and <c>problems</c> (<c>missing_required</c>,
        /// <c>too_long_emptied</c>; <c>too_long</c> in older exports, which left the whole layer out).
        /// </summary>
        public static NenaGdbPlan FromReport(string json)
        {
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;
            var nullable = new List<(string, string)>();
            var skipped = new HashSet<string>(StringComparer.Ordinal);
            var emptied = new List<(string, string, long)>();

            if (root.TryGetProperty("agency_owed", out var owed) && owed.ValueKind == JsonValueKind.Object)
                foreach (var layer in owed.EnumerateObject())
                    foreach (var field in layer.Value.EnumerateObject())
                        nullable.Add((layer.Name, field.Name));

            if (root.TryGetProperty("problems", out var problems) && problems.ValueKind == JsonValueKind.Object)
                foreach (var layer in problems.EnumerateObject())
                    foreach (var field in layer.Value.EnumerateObject())
                    {
                        if (Count(field.Value, "missing_required") > 0)
                            nullable.Add((layer.Name, field.Name));
                        if (Count(field.Value, "too_long") > 0)
                            skipped.Add(layer.Name);
                        if (Count(field.Value, "too_long_emptied") is > 0 and var n)
                            emptied.Add((layer.Name, field.Name, n));
                    }

            var layers = new List<string>();
            var expected = new Dictionary<string, long>(StringComparer.Ordinal);
            if (root.TryGetProperty("layers", out var counts) && counts.ValueKind == JsonValueKind.Object)
                foreach (var layer in counts.EnumerateObject())
                    if (layer.Value.ValueKind == JsonValueKind.Number && layer.Value.GetInt64() > 0 && !skipped.Contains(layer.Name))
                    {
                        layers.Add(layer.Name);
                        expected[layer.Name] = layer.Value.GetInt64();
                    }

            return new NenaGdbPlan
            {
                Layers = layers,
                NullableFields = nullable.Distinct().Where(f => layers.Contains(f.Item1)).ToList(),
                Counts = expected,
                EmptiedValues = emptied,
                SkippedLayers = skipped.OrderBy(s => s, StringComparer.Ordinal).ToList(),
            };
        }

        private static long Count(JsonElement e, string name)
            => e.ValueKind == JsonValueKind.Object && e.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.Number
                ? v.GetInt64() : 0;
    }

    public sealed class NenaGdbResult
    {
        public bool Succeeded { get; init; }
        public string GeodatabasePath { get; init; }
        public int LoadedLayers { get; init; }
        /// <summary>What happened, the outcome last.</summary>
        public IReadOnlyList<string> Messages { get; init; } = Array.Empty<string>();
        /// <summary>Folders the user has to delete, because ArcGIS still held them. Also at the end of the last message.</summary>
        public IReadOnlyList<string> Leftovers { get; init; } = Array.Empty<string>();
    }

    /// <summary>
    /// Builds a NENA NG9-1-1 file geodatabase from a statewide NENA GeoPackage (open-ng911-addresses' export):
    /// copies NENA's own v3.0 template (bundled; Apache-2.0), lets the fields the report flags be empty, then appends
    /// each layer and counts its rows. Layer and field names already match the template, so Append runs without a field
    /// map. The template marks those fields Required, and Alter Field changes nothing but the alias of a required field
    /// (without failing), after which Append drops every row that leaves one empty. So the template's schema goes
    /// through an XML workspace document, where the fields are changed, into a new geodatabase. Everything is built in a
    /// temporary geodatabase beside the target, which takes the target's name only once it is complete, so a failed or
    /// cancelled build, or a target that is open, leaves what was there as it was. ArcGIS stays behind
    /// <see cref="IGeoprocessingRunner"/> so the flow can be unit-tested.
    /// </summary>
    public sealed class NenaGdbBuilder
    {
        public const string TemplateZipName = "NG911_GISDataModelTemplate_v3.0.gdb.zip";
        public const string ExportXmlTool = "management.ExportXMLWorkspaceDocument";
        public const string CreateFileGdbTool = "management.CreateFileGDB";
        public const string ImportXmlTool = "management.ImportXMLWorkspaceDocument";
        public const string AppendTool = "management.Append";
        public const string GetCountTool = "management.GetCount";
        public const string DeleteTool = "management.Delete";

        private readonly IGeoprocessingRunner _geoprocessing;

        public NenaGdbBuilder(IGeoprocessingRunner geoprocessing)
        {
            _geoprocessing = geoprocessing ?? throw new ArgumentNullException(nameof(geoprocessing));
        }

        /// <summary>The bundled template inside the add-in's install folder.</summary>
        public static string BundledTemplatePath(string addInFolder) => Path.Combine(addInFolder, "Nena", TemplateZipName);

        /// <summary>The report the export writes next to the GeoPackage.</summary>
        public static string ReportPath(string geoPackagePath) => geoPackagePath + ".report.json";

        /// <summary>Where the geodatabase goes by default: beside the GeoPackage, same name.</summary>
        public static string DefaultGeodatabasePath(string geoPackagePath)
            => Path.Combine(Path.GetDirectoryName(Path.GetFullPath(geoPackagePath)) ?? ".",
                Path.GetFileNameWithoutExtension(geoPackagePath) + ".gdb");

        /// <summary>A GeoPackage table as geoprocessing tools name it.</summary>
        public static string GeoPackageTable(string geoPackagePath, string layer) => Path.Combine(geoPackagePath, "main." + layer);

        public async Task<NenaGdbResult> BuildAsync(
            string geoPackagePath,
            string geodatabasePath,
            string templateZipPath,
            bool overwriteExisting,
            IProgress<string> progress = null,
            CancellationToken cancellationToken = default)
        {
            if (!File.Exists(geoPackagePath))
                return Failed($"GeoPackage not found: {geoPackagePath}", geodatabasePath, progress);
            return await BuildAsync(ReportPath(geoPackagePath), layer => GeoPackageTable(geoPackagePath, layer),
                geodatabasePath, templateZipPath, overwriteExisting, progress, cancellationToken);
        }

        private static NenaGdbResult Failed(string message, string geodatabasePath, IProgress<string> progress)
        {
            progress?.Report(message);
            return new NenaGdbResult { Succeeded = false, GeodatabasePath = geodatabasePath, Messages = new[] { message } };
        }

        /// <summary>
        /// The same from a report and any source per layer: <paramref name="layerSource"/> gives the dataset Append
        /// reads for a NENA layer (a recipe run writes one GeoPackage per layer).
        /// </summary>
        public async Task<NenaGdbResult> BuildAsync(
            string reportPath,
            Func<string, string> layerSource,
            string geodatabasePath,
            string templateZipPath,
            bool overwriteExisting,
            IProgress<string> progress = null,
            CancellationToken cancellationToken = default)
        {
            var messages = new List<string>();
            void Say(string m) { messages.Add(m); progress?.Report(m); }

            if (Directory.Exists(geodatabasePath) && !overwriteExisting)
                return Failed($"{geodatabasePath} already exists.", geodatabasePath, progress);
            if (IsInUse(geodatabasePath)) // before the long part; the swap checks again
                return Failed(InUseMessage(geodatabasePath), geodatabasePath, progress);

            string building = Beside(geodatabasePath, "building");
            var leftovers = new List<string>();
            NenaGdbResult built;
            try
            {
                built = await FillAsync(reportPath, layerSource, building, templateZipPath, messages, Say, cancellationToken);
                if (built.Succeeded)
                {
                    cancellationToken.ThrowIfCancellationRequested(); // the last chance: the swap isn't interrupted
                    string problem = await SwapAsync(building, geodatabasePath, leftovers);
                    Say(problem ?? $"NENA file geodatabase ready: {built.LoadedLayers} layer(s) in {geodatabasePath}.");
                    built = new NenaGdbResult { Succeeded = problem == null, LoadedLayers = built.LoadedLayers };
                }
                else if (Directory.Exists(geodatabasePath))
                    messages[^1] += " The geodatabase you had is unchanged.";
            }
            finally
            {
                if (!await RemoveAsync(building))
                {
                    leftovers.Add($"A temporary geodatabase could not be deleted: delete {building} after you close ArcGIS Pro.");
                    progress?.Report(leftovers[^1]); // a cancelled build returns no messages
                }
            }
            messages[^1] = string.Join(" ", leftovers.Prepend(messages[^1]));
            return new NenaGdbResult
            {
                Succeeded = built.Succeeded, GeodatabasePath = geodatabasePath, LoadedLayers = built.LoadedLayers,
                Messages = messages, Leftovers = leftovers,
            };
        }

        /// <summary>Fills a new geodatabase at <paramref name="geodatabasePath"/> and checks that every feature arrived.</summary>
        private async Task<NenaGdbResult> FillAsync(string reportPath, Func<string, string> layerSource, string geodatabasePath,
            string templateZipPath, List<string> messages, Action<string> Say, CancellationToken cancellationToken)
        {
            NenaGdbResult Fail(string m, int loaded = 0)
            {
                Say(m);
                return new NenaGdbResult { Succeeded = false, GeodatabasePath = geodatabasePath, LoadedLayers = loaded, Messages = messages };
            }

            if (!File.Exists(reportPath))
                return Fail($"Export report not found: {reportPath}. It is written next to the GeoPackage by the export and says which fields may be empty.");
            if (!File.Exists(templateZipPath))
                return Fail($"NENA template not found: {templateZipPath}");

            NenaGdbPlan plan;
            try
            {
                plan = NenaGdbPlan.FromReport(await File.ReadAllTextAsync(reportPath, cancellationToken));
            }
            catch (JsonException ex)
            {
                return Fail($"Could not read the export report {reportPath}: {ex.Message}");
            }
            foreach (string layer in plan.SkippedLayers)
                Say($"{layer} was not written to the GeoPackage (a value is too long for NENA's field; see the report), so it stays empty here.");
            foreach (var (layer, field, n) in plan.EmptiedValues)
                Say($"{layer}.{field}: {n:N0} value(s) too long for NENA's field were left empty. The features are kept.");

            try
            {
                if (plan.NullableFields.Count == 0)
                    CopyTemplate(templateZipPath, geodatabasePath);
                else if (await CreateRelaxedAsync(plan, templateZipPath, geodatabasePath, cancellationToken) is { } problem)
                    return Fail(problem);
            }
            catch (Exception ex) when (ex is IOException || ex is InvalidDataException || ex is UnauthorizedAccessException || ex is System.Xml.XmlException)
            {
                return Fail($"Could not copy NENA's template to {geodatabasePath}: {ex.Message}");
            }
            Say("Copied NENA's v3.0 template.");

            foreach (var (layer, field) in plan.NullableFields)
                Say($"{layer}.{field} may be empty: the source left it empty (listed in the report).");

            int loaded = 0;
            var incomplete = new List<string>();
            foreach (string layer in plan.Layers)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var r = await _geoprocessing.ExecuteAsync(AppendTool,
                    new object[] { layerSource(layer), Path.Combine(geodatabasePath, layer), "NO_TEST" },
                    overwriteOutput: false, cancellationToken);
                if (!r.Succeeded)
                    return Fail($"Append into {layer} failed: {r.Messages}", loaded);
                loaded++;
                // Append succeeds even when it leaves rows out, so the rows are counted
                var counted = await _geoprocessing.ExecuteAsync(GetCountTool,
                    new object[] { Path.Combine(geodatabasePath, layer) }, overwriteOutput: false, cancellationToken);
                if (!counted.Succeeded || !long.TryParse(counted.ReturnValue, NumberStyles.Integer, CultureInfo.InvariantCulture, out long rows))
                {
                    incomplete.Add($"{layer} could not be counted");
                    Say($"Loaded {layer}, but its rows could not be counted: {counted.Messages}");
                }
                else if (rows == plan.Counts[layer])
                    Say($"Loaded {layer}: {rows:N0} features.");
                else
                {
                    incomplete.Add($"{layer} has {rows:N0} of {plan.Counts[layer]:N0} features");
                    Say($"{layer} has {rows:N0} of {plan.Counts[layer]:N0} features. Append said: {r.Messages}");
                }
            }

            if (incomplete.Count > 0)
                return Fail($"The new geodatabase was incomplete, so it was not kept: {string.Join(", ", incomplete)}.", loaded);
            return new NenaGdbResult { Succeeded = true, GeodatabasePath = geodatabasePath, LoadedLayers = loaded, Messages = messages };
        }

        /// <summary>
        /// A new geodatabase with the template's schema, but the plan's fields allowed to be empty. Returns what went
        /// wrong, or null.
        /// </summary>
        private async Task<string> CreateRelaxedAsync(NenaGdbPlan plan, string templateZipPath, string geodatabasePath,
            CancellationToken token)
        {
            string folder = Path.GetDirectoryName(Path.GetFullPath(geodatabasePath)) ?? ".";
            string staging = Path.Combine(Path.GetTempPath(), "nena_schema_" + Guid.NewGuid().ToString("N"));
            try
            {
                string template = Path.Combine(staging, "template.gdb"), xml = Path.Combine(staging, "schema.xml");
                CopyTemplate(templateZipPath, template);
                var r = await _geoprocessing.ExecuteAsync(ExportXmlTool,
                    new object[] { template, xml, "SCHEMA_ONLY", "NORMALIZED", "NO_METADATA" }, overwriteOutput: true, token);
                if (!r.Succeeded)
                    return $"Could not read the schema of NENA's template: {r.Messages}";
                AllowEmpty(xml, plan.NullableFields);

                token.ThrowIfCancellationRequested();
                Directory.CreateDirectory(folder);
                r = await _geoprocessing.ExecuteAsync(CreateFileGdbTool,
                    new object[] { folder, Path.GetFileName(geodatabasePath) }, overwriteOutput: false, token);
                if (!r.Succeeded)
                    return $"Could not create {geodatabasePath}: {r.Messages}";
                r = await _geoprocessing.ExecuteAsync(ImportXmlTool,
                    new object[] { geodatabasePath, xml, "SCHEMA_ONLY" }, overwriteOutput: false, token);
                return r.Succeeded ? null : $"Could not write NENA's schema to {geodatabasePath}: {r.Messages}";
            }
            finally
            {
                try
                {
                    if (Directory.Exists(staging))
                        Directory.Delete(staging, recursive: true);
                }
                catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException)
                {
                    // ArcGIS can still hold the copied template; it is a small temp folder
                }
            }
        }

        /// <summary>Marks fields nullable and not required in an XML workspace document.</summary>
        public static void AllowEmpty(string xmlPath, IEnumerable<(string Layer, string Field)> fields)
        {
            var doc = XDocument.Load(xmlPath, LoadOptions.PreserveWhitespace);
            static XElement Child(XElement e, string name) => e.Elements().FirstOrDefault(x => x.Name.LocalName == name);
            var found = doc.Descendants()
                .Where(e => Child(e, "IsNullable") != null && Child(e, "Name") != null)
                .ToLookup(e => (e.Ancestors().FirstOrDefault(a => a.Name.LocalName == "DataElement") is { } table ? Child(table, "Name")?.Value : null,
                    Child(e, "Name").Value));
            foreach (var (layer, field) in fields)
            {
                if (!found.Contains((layer, field)))
                    throw new InvalidDataException($"NENA's template has no field {layer}.{field}.");
                foreach (var e in found[(layer, field)])
                {
                    Child(e, "IsNullable").Value = "true";
                    if (Child(e, "Required") is { } required)
                        required.Value = "false";
                }
            }
            doc.Save(xmlPath, SaveOptions.DisableFormatting);
        }

        /// <summary>What to tell the user when <see cref="IsInUse"/> is true.</summary>
        public static string InUseMessage(string geodatabasePath)
            => $"{Path.GetFileName(geodatabasePath)} is open, so it was not replaced and nothing in it changed. Close its tables and remove its layers " +
               "from every map in ArcGIS Pro, then build again. If it still says this, restart ArcGIS Pro.";

        /// <summary>True when a program has a file of the geodatabase open, so it can't be replaced. Changes nothing.</summary>
        public static bool IsInUse(string geodatabasePath)
        {
            if (!Directory.Exists(geodatabasePath))
                return false;
            try
            {
                foreach (string file in Directory.GetFiles(geodatabasePath))
                    using (new FileStream(file, FileMode.Open, FileAccess.Read, FileShare.None))
                    {
                    }
                return false;
            }
            catch (FileNotFoundException)
            {
                return true; // a lock file came and went: something is using it
            }
            catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException)
            {
                return true;
            }
        }

        /// <summary>An unused name for a temporary geodatabase in the same folder, so that it can be swapped in by a rename.</summary>
        private static string Beside(string geodatabasePath, string purpose)
            => Path.Combine(Path.GetDirectoryName(Path.GetFullPath(geodatabasePath)) ?? ".",
                $"{Path.GetFileNameWithoutExtension(geodatabasePath)}_{purpose}_{Guid.NewGuid().ToString("N")[..8]}.gdb");

        /// <summary>
        /// Gives the finished geodatabase the target's name. The old one is renamed first, and only deleted once the new
        /// one is in place. Returns what went wrong (the old one is then back under its name), or null.
        /// </summary>
        private static async Task<string> SwapAsync(string building, string geodatabasePath, List<string> leftovers)
        {
            string old = null;
            if (Directory.Exists(geodatabasePath))
            {
                old = Beside(geodatabasePath, "old");
                for (int i = 1; !TryMoveUnused(geodatabasePath, old); i++)
                {
                    if (i == 3)
                        return InUseMessage(geodatabasePath);
                    await Task.Delay(500); // a virus scanner or indexer holds a file only for a moment
                }
            }

            try
            {
                MoveOrCopy(building, geodatabasePath);
            }
            catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException)
            {
                string problem = $"The new geodatabase could not be saved as {geodatabasePath}: {ex.Message}";
                try
                {
                    if (Directory.Exists(geodatabasePath))
                        Directory.Delete(geodatabasePath, recursive: true); // a part copy
                    if (old != null)
                        Directory.Move(old, geodatabasePath);
                    return problem + (old == null ? "" : " The old one was put back.");
                }
                catch (Exception undo) when (undo is IOException || undo is UnauthorizedAccessException)
                {
                    return problem + (old == null ? "" : $" The old one is complete, in {old}.");
                }
            }

            try
            {
                if (old != null)
                    Directory.Delete(old, recursive: true);
            }
            catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException)
            {
                leftovers.Add($"What is left of the replaced geodatabase could not be deleted: delete {old} after you close ArcGIS Pro.");
            }
            return null;
        }

        private static bool TryMoveUnused(string from, string to)
        {
            if (IsInUse(from))
                return false;
            try
            {
                Directory.Move(from, to); // Windows refuses this while any file inside is open
                return true;
            }
            catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException)
            {
                return false;
            }
        }

        /// <summary>
        /// Renames the finished geodatabase, or copies it when ArcGIS still holds a file in it after filling it. Its
        /// lock files are left behind.
        /// </summary>
        private static void MoveOrCopy(string from, string to)
        {
            try
            {
                Directory.Move(from, to);
            }
            catch (Exception ex) when ((ex is IOException || ex is UnauthorizedAccessException) && Directory.Exists(from) && !Directory.Exists(to))
            {
                Directory.CreateDirectory(to);
                foreach (string file in Directory.GetFiles(from).Where(f => !f.EndsWith(".lock", StringComparison.OrdinalIgnoreCase)))
                    File.Copy(file, Path.Combine(to, Path.GetFileName(file)));
            }
        }

        /// <summary>Removes the temporary geodatabase; ArcGIS deletes it itself when it still holds a file in it.</summary>
        private async Task<bool> RemoveAsync(string building)
        {
            for (int i = 0; i < 2 && Directory.Exists(building); i++)
            {
                if (i == 1)
                    await _geoprocessing.ExecuteAsync(DeleteTool, new object[] { building }, overwriteOutput: false, CancellationToken.None);
                try
                {
                    if (Directory.Exists(building))
                        Directory.Delete(building, recursive: true);
                }
                catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException)
                {
                    // tried once more, then reported
                }
            }
            return !Directory.Exists(building);
        }

        /// <summary>Unzips the template's .gdb folder to <paramref name="geodatabasePath"/>, which must not exist.</summary>
        public static void CopyTemplate(string templateZipPath, string geodatabasePath)
        {
            string staging = Path.Combine(Path.GetTempPath(), "nena_template_" + Guid.NewGuid().ToString("N"));
            try
            {
                ZipFile.ExtractToDirectory(templateZipPath, staging);
                string gdb = Directory.GetDirectories(staging, "*.gdb", SearchOption.AllDirectories).FirstOrDefault()
                    ?? throw new InvalidDataException($"{templateZipPath} holds no .gdb folder.");
                Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(geodatabasePath)) ?? ".");
                Directory.CreateDirectory(geodatabasePath);
                foreach (string file in Directory.GetFiles(gdb))
                    File.Copy(file, Path.Combine(geodatabasePath, Path.GetFileName(file)));
            }
            finally
            {
                if (Directory.Exists(staging))
                    Directory.Delete(staging, recursive: true);
            }
        }
    }
}
