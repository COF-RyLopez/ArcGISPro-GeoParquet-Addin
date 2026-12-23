using System;

namespace DuckDBGeoparquet.Models
{
    public enum GersifyTargetType
    {
        Places,
        Addresses
    }

    public class GersifyOptions
    {
        public GersifyTargetType TargetType { get; set; } = GersifyTargetType.Places;
        public string InputCsvPath { get; set; }
        public string InputLayerName { get; set; }
        public string UniqueIdField { get; set; }
        public string NameField { get; set; }
        public string AddressField { get; set; }
        public string StreetNumberField { get; set; }
        public string StreetFractionField { get; set; }
        public string StreetPrefixField { get; set; }
        public string StreetNameField { get; set; }
        public string StreetTypeField { get; set; }
        public string StreetSuffixField { get; set; }
        public string UnitField { get; set; }
        public string CityField { get; set; }
        public string StateField { get; set; }
        public string PostcodeField { get; set; }
        public string OvertureReleaseFolder { get; set; }
        public string OutputFolder { get; set; }
        public string DatasetName { get; set; } = "user_data";
        public ExtentBounds InputExtent { get; set; }
        public double MaxDistanceMeters { get; set; } = 75;
        public double NameSimilarityThreshold { get; set; } = 0.86;
        public double AddressSimilarityThreshold { get; set; } = 0.72;
        public double AcceptScoreThreshold { get; set; } = 72;
        public int ReviewCandidatesPerRecord { get; set; } = 5;
        public bool AllowNearbyOnlyMatches { get; set; } = true;
        public bool GenerateStableLinkIds { get; set; }

        public string TargetTheme => TargetType == GersifyTargetType.Addresses ? "addresses" : "places";
        public string TargetDatasetType => TargetType == GersifyTargetType.Addresses ? "address" : "place";
        public string TargetLabel => TargetType == GersifyTargetType.Addresses ? "Overture Addresses" : "Overture Places";

        public static string BuildTimestampSuffix() => DuckDBGeoparquet.Services.Timestamps.UtcSuffix();
    }

    public class TraceSourcesOptions
    {
        /// <summary>
        /// Overture's public S3 copy of the bridge files. DuckDB can list (glob) S3 but not
        /// plain HTTPS, so the Azure https:// root cannot be read with a wildcard path.
        /// </summary>
        public const string DefaultBridgeRoot = "s3://overturemaps-us-west-2/bridgefiles";

        /// <summary>The Azure root earlier versions used; mapped to <see cref="DefaultBridgeRoot"/>.</summary>
        public const string LegacyAzureBridgeRoot = "https://overturemapswestus2.blob.core.windows.net/bridgefiles";

        public string InputCsvPath { get; set; }
        public string OutputFolder { get; set; }
        public string BridgeRoot { get; set; } = DefaultBridgeRoot;
        /// <summary>
        /// Release whose bridge files to read. Leave blank for the newest published release;
        /// there is no built-in date because Overture deletes releases after about two months.
        /// </summary>
        public string Release { get; set; }
        public string Theme { get; set; } = "places";
        public string Type { get; set; } = "place";
        public int MaxRows { get; set; } = 250000;
    }
}
