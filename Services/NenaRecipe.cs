using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace DuckDBGeoparquet.Services
{
    /// <summary>
    /// How to build one county's (or census division's) NENA layers in a state or province from the agencies' own web
    /// services: the reads and the SQL, with no agency data. Written by open-ng911-addresses (its ADR 0012,
    /// <c>python -m open_ng911.recipe</c>) and bundled in Nena\recipes. A recipe's SQL is run as it is, so only the
    /// recipes that ship with the add-in are ever loaded.
    /// </summary>
    public sealed class NenaRecipe
    {
        public const int SupportedVersion = 1;

        [JsonPropertyName("recipe_version")] public int Version { get; set; }
        [JsonPropertyName("job")] public string Job { get; set; }
        [JsonPropertyName("name")] public string Name { get; set; }
        [JsonPropertyName("country")] public string Country { get; set; }
        [JsonPropertyName("areas")] public NenaRecipeAreas Areas { get; set; }
        [JsonPropertyName("sources")] public List<NenaRecipeSource> Sources { get; set; } = new();
        [JsonPropertyName("steps")] public List<NenaRecipeStep> Steps { get; set; } = new();
        [JsonPropertyName("dropped")] public string DroppedSql { get; set; }
        [JsonPropertyName("layers")] public List<NenaRecipeLayer> Layers { get; set; } = new();

        /// <summary>"county" in the US, "census division" in Canada.</summary>
        public string AreaKind => Country == "CA" ? "census division" : "county";

        /// <summary>The geodatabase's default name, e.g. "NENA_us-vt_50007_Chittenden_County.gdb".</summary>
        public string GeodatabaseName(NenaArea area)
        {
            string name = string.Join("_", new string(area.Name.Select(ch => char.IsLetterOrDigit(ch) ? ch : ' ').ToArray())
                .Split(' ', StringSplitOptions.RemoveEmptyEntries));
            return $"NENA_{Job}_{area.Geoid}_{name}.gdb";
        }

        /// <summary>One line per Source that covers the area: whose data it is and what its licence allows.</summary>
        public IReadOnlyList<string> SourceNotes(string geoid) => Sources.Where(s => s.CoversArea(geoid))
            .GroupBy(s => (s.Agency, s.LicenseStatus, s.LicenseUrl))
            .Select(g => $"{g.Key.Agency} ({string.Join(", ", g.Select(s => s.Layer).Distinct())}). " + g.Key.LicenseStatus switch
            {
                "open" => "Openly licensed.",
                "share-alike" => "Licensed share-alike: anything you publish from it must carry the same licence.",
                _ => "Licence not confirmed: check the agency's terms before you share this data.",
            } + (string.IsNullOrEmpty(g.Key.LicenseUrl) ? "" : $" {g.Key.LicenseUrl}")).ToList();

        public static NenaRecipe Parse(string json)
        {
            var recipe = JsonSerializer.Deserialize<NenaRecipe>(json) ?? throw new InvalidDataException("The recipe is empty.");
            if (recipe.Version != SupportedVersion)
                throw new InvalidDataException($"Recipe version {recipe.Version} isn't supported (this add-in reads {SupportedVersion}).");
            if (string.IsNullOrEmpty(recipe.Job) || recipe.Areas == null || recipe.Steps.Count == 0 || recipe.Layers.Count == 0)
                throw new InvalidDataException("The recipe is incomplete.");
            return recipe;
        }

        /// <summary>The recipes bundled in the add-in's install folder, by state or province name.</summary>
        public static IReadOnlyList<NenaRecipe> LoadBundled(string addInFolder)
        {
            string folder = Path.Combine(addInFolder, "Nena", "recipes");
            if (!Directory.Exists(folder))
                return Array.Empty<NenaRecipe>();
            return Directory.GetFiles(folder, "*.json").Select(f => Parse(File.ReadAllText(f)))
                .OrderBy(r => r.Name, StringComparer.CurrentCulture).ToList();
        }
    }

    /// <summary>The service that lists a state's counties, and its ID and name fields.</summary>
    public sealed class NenaRecipeAreas
    {
        [JsonPropertyName("url")] public string Url { get; set; }
        [JsonPropertyName("where")] public string Where { get; set; }
        [JsonPropertyName("geoid")] public string GeoidField { get; set; }
        [JsonPropertyName("name")] public string NameField { get; set; }
    }

    public sealed class NenaRecipeSource
    {
        [JsonPropertyName("key")] public string Key { get; set; }
        [JsonPropertyName("agency")] public string Agency { get; set; }
        [JsonPropertyName("layer")] public string Layer { get; set; }
        [JsonPropertyName("license_status")] public string LicenseStatus { get; set; }
        [JsonPropertyName("license_url")] public string LicenseUrl { get; set; }
        [JsonPropertyName("attribution")] public string Attribution { get; set; }
        /// <summary>"*" or the list of the Packages the Source covers.</summary>
        [JsonPropertyName("covers")] public JsonElement Covers { get; set; }

        public bool CoversArea(string geoid)
            => Covers.ValueKind != JsonValueKind.Array || Covers.EnumerateArray().Any(e => e.GetString() == geoid);
    }

    /// <summary>One step: exactly one of its kinds is set (<see cref="Steps"/> goes with <see cref="When"/> and <see cref="Each"/>).</summary>
    public sealed class NenaRecipeStep
    {
        [JsonPropertyName("sql")] public string Sql { get; set; }
        [JsonPropertyName("fetch")] public NenaRecipeFetch Fetch { get; set; }
        [JsonPropertyName("extent")] public string ExtentSql { get; set; }
        [JsonPropertyName("when")] public string When { get; set; }
        /// <summary>A query: <see cref="Steps"/> run once per row, with its value as @@EACH@@.</summary>
        [JsonPropertyName("each")] public string Each { get; set; }
        [JsonPropertyName("steps")] public List<NenaRecipeStep> Steps { get; set; }
        [JsonPropertyName("download")] public NenaRecipeDownload Download { get; set; }
    }

    public sealed class NenaRecipeFetch
    {
        [JsonPropertyName("url")] public string Url { get; set; }
        [JsonPropertyName("path")] public string Path { get; set; }
        [JsonPropertyName("where")] public string Where { get; set; }
        [JsonPropertyName("out_fields")] public string OutFields { get; set; }
        [JsonPropertyName("query")] public Dictionary<string, string> Query { get; set; } = new();
        [JsonPropertyName("page")] public int? Page { get; set; }
        [JsonPropertyName("clip")] public bool Clip { get; set; }
        [JsonPropertyName("optional")] public bool Optional { get; set; }
        [JsonPropertyName("source")] public string Source { get; set; }
    }

    public sealed class NenaRecipeDownload
    {
        [JsonPropertyName("url")] public string Url { get; set; }
        [JsonPropertyName("path")] public string Path { get; set; }
        [JsonPropertyName("years")] public int Years { get; set; }
        /// <summary>What the user should know when this file is used.</summary>
        [JsonPropertyName("note")] public string Note { get; set; }
    }

    public sealed class NenaRecipeLayer
    {
        [JsonPropertyName("layer")] public string Layer { get; set; }
        [JsonPropertyName("geometry")] public string Geometry { get; set; }
        [JsonPropertyName("select")] public string Select { get; set; }
        [JsonPropertyName("checks")] public string Checks { get; set; }
        [JsonPropertyName("agency_fields")] public List<string> AgencyFields { get; set; } = new();
    }
}
