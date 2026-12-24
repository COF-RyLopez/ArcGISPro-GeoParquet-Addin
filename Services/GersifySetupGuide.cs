using DuckDBGeoparquet.Models;
using System;
using System.Collections.Generic;
using System.Linq;

namespace DuckDBGeoparquet.Services
{
    /// <summary>
    /// Plain-language setup text for the GERSify pane: what a run will match on, and what is
    /// still missing. Kept free of ArcGIS types so the wording and rules can be tested.
    /// </summary>
    public static class GersifySetupGuide
    {
        // Often holds a full address on address-point layers, so it says little about the layer.
        private static readonly string[] AmbiguousNameFields = ["label", "title"];

        /// <summary>
        /// A layer with a name field is usually places or facilities; without one it is
        /// usually address points.
        /// </summary>
        public static GersifyTargetType SuggestTarget(string nameField, string addressField, string streetNameField)
        {
            bool hasAddress = Has(addressField) || Has(streetNameField);
            if (!Has(nameField))
                return hasAddress ? GersifyTargetType.Addresses : GersifyTargetType.Places;
            bool ambiguous = AmbiguousNameFields.Contains(nameField.Trim(), StringComparer.OrdinalIgnoreCase);
            return ambiguous && hasAddress ? GersifyTargetType.Addresses : GersifyTargetType.Places;
        }

        /// <summary>What to fix before a run can find matches, or null when the fields are ready.</summary>
        public static string FindMissingFields(
            GersifyTargetType target, string idField, string nameField, string addressField, string streetNameField)
        {
            bool hasAddress = Has(addressField) || Has(streetNameField);
            if (!Has(idField))
                return "Pick a Unique ID field: one whose value is different for every feature.";
            if (target == GersifyTargetType.Addresses && !hasAddress)
                return "Couldn't find an address field in this layer. Pick Full Address, or Number and Street.";
            if (!Has(nameField) && !hasAddress)
                return "Couldn't find a name or address field in this layer. Pick at least one.";
            return null;
        }

        /// <summary>One or two sentences naming the fields a run will use.</summary>
        public static string DescribeMatch(
            GersifyTargetType target,
            string idField,
            bool generateStableLinkIds,
            string nameField,
            string addressField,
            string streetNumberField,
            string streetNameField)
        {
            string missing = FindMissingFields(target, idField, nameField, addressField, streetNameField);
            if (missing != null)
                return missing;

            // A full address wins over the parsed parts, as in the export.
            string address = Has(addressField)
                ? addressField
                : string.Join(" + ", new[] { streetNumberField, streetNameField }.Where(Has));
            var matchOn = new List<string>();
            // Addresses ignores names, so don't promise a name match there.
            if (target == GersifyTargetType.Places && Has(nameField)) matchOn.Add($"name ({nameField})");
            if (Has(addressField) || Has(streetNameField)) matchOn.Add($"address ({address})");

            string idText = GersifyRecordIdPolicy.ShouldGenerateStableLinkId(idField, generateStableLinkIds)
                ? "Each feature gets a new ID."
                : $"Each feature is identified by {idField}.";
            return $"Matching on {string.Join(" and ", matchOn)}. {idText}";
        }

        private static bool Has(string value) => !string.IsNullOrWhiteSpace(value);
    }
}
