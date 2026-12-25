using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.RegularExpressions;

namespace DuckDBGeoparquet.Services
{
    /// <summary>One address as the user supplied it. Everything but <paramref name="Line"/> may be empty.</summary>
    public sealed record AddressInput(string Line, string Unit = "", string City = "", string State = "", string Zip = "");

    /// <summary>A street name split the way ArcGIS locators want it, e.g. N | BLACKSTONE | AVE | "".</summary>
    public sealed record StreetParts(string PreDirection, string Name, string Type, string PostDirection)
    {
        public override string ToString() =>
            string.Join(" ", new[] { PreDirection, Name, Type, PostDirection }.Where(p => p.Length > 0));
    }

    /// <summary>One way to read an input address. A free-text line can have several, most literal first.</summary>
    public sealed record AddressReading(string Number, StreetParts Street, string Unit, string City, string State, string Zip,
        bool CityTakenFromLine = false);

    /// <summary>
    /// Reads and normalizes US-style address text: the same rules are applied to the
    /// user's addresses, to Overture's, and to the fields a locator is built from.
    /// </summary>
    public static class AddressText
    {
        private static Dictionary<string, string> Aliases(string pairs) => pairs
            .Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .SelectMany(group =>
            {
                string[] words = group.Split(' ', StringSplitOptions.RemoveEmptyEntries);
                return words.Select(word => (word, canonical: words[0]));
            })
            .ToDictionary(p => p.word, p => p.canonical, StringComparer.Ordinal);

        // USPS Publication 28 abbreviations; the first word of each group is the canonical one.
        private static readonly Dictionary<string, string> StreetTypes = Aliases(
            "ALY ALLEY;AVE AVENUE AV AVEN;BLVD BOULEVARD BOUL;BND BEND;BR BRANCH;BRG BRIDGE;BYP BYPASS;CIR CIRCLE CIRC;" +
            "CMN COMMON;CMNS COMMONS;COR CORNER;CRES CRESCENT;CRK CREEK;CT COURT;CTR CENTER CENTRE;CTS COURTS;CV COVE;DR DRIVE DRV;" +
            "EST ESTATE;ESTS ESTATES;EXPY EXPRESSWAY;EXT EXTENSION;FWY FREEWAY;GDNS GARDENS;GLN GLEN;GRN GREEN;GRV GROVE;" +
            "HL HILL;HLS HILLS;HOLW HOLLOW;HTS HEIGHTS;HWY HIGHWAY;IS ISLAND;JCT JUNCTION;KNL KNOLL;LN LANE;LNDG LANDING;LOOP;" +
            "MALL;MDWS MEADOWS;MNR MANOR;PARK;PASS;PATH;PIKE;PKWY PARKWAY PKY;PL PLACE;PLZ PLAZA;PT POINT;RD ROAD;RDG RIDGE;" +
            "ROW;RTE ROUTE;RUN;SQ SQUARE;ST STREET STR;STA STATION;TER TERRACE TERR;TPKE TURNPIKE;TRCE TRACE;TRL TRAIL;" +
            "VIS VISTA;VLG VILLAGE;VLY VALLEY;VW VIEW;WALK;WAY WY;XING CROSSING");

        private static readonly Dictionary<string, string> Directions = Aliases(
            "N NORTH;S SOUTH;E EAST;W WEST;NE NORTHEAST;NW NORTHWEST;SE SOUTHEAST;SW SOUTHWEST");

        private static readonly Dictionary<string, string> Ordinals = Aliases(
            "1ST FIRST;2ND SECOND;3RD THIRD;4TH FOURTH;5TH FIFTH;6TH SIXTH;7TH SEVENTH;8TH EIGHTH;9TH NINTH;10TH TENTH;" +
            "11TH ELEVENTH;12TH TWELFTH");

        private static readonly HashSet<string> UnitWords = new(StringComparer.Ordinal)
        {
            "APT", "APARTMENT", "BLDG", "BUILDING", "FL", "FLOOR", "LOT", "RM", "ROOM", "SPACE", "SPC", "STE", "SUITE", "TRLR", "UNIT", "#"
        };

        private static readonly Dictionary<string, string> StateNames = (
            "AL Alabama;AK Alaska;AZ Arizona;AR Arkansas;CA California;CO Colorado;CT Connecticut;DE Delaware;DC District of Columbia;" +
            "FL Florida;GA Georgia;HI Hawaii;ID Idaho;IL Illinois;IN Indiana;IA Iowa;KS Kansas;KY Kentucky;LA Louisiana;ME Maine;" +
            "MD Maryland;MA Massachusetts;MI Michigan;MN Minnesota;MS Mississippi;MO Missouri;MT Montana;NE Nebraska;NV Nevada;" +
            "NH New Hampshire;NJ New Jersey;NM New Mexico;NY New York;NC North Carolina;ND North Dakota;OH Ohio;OK Oklahoma;OR Oregon;" +
            "PA Pennsylvania;PR Puerto Rico;RI Rhode Island;SC South Carolina;SD South Dakota;TN Tennessee;TX Texas;UT Utah;VT Vermont;" +
            "VA Virginia;WA Washington;WV West Virginia;WI Wisconsin;WY Wyoming")
            .Split(';').ToDictionary(s => s[..2], s => s[3..], StringComparer.OrdinalIgnoreCase);

        private static readonly Dictionary<string, string> StateCodes =
            StateNames.ToDictionary(p => p.Value.ToUpperInvariant(), p => p.Key, StringComparer.Ordinal);

        // 123, 123A, 123-A, 12-34, 12 1/2. The letter must touch the number: "12 N Main St" is number 12.
        private static readonly Regex NumberPattern = new(@"^(\d+(?:-\d+|-?[A-Z])?(?:\s+\d+/\d+)?)(?=[\s,]|$)",
            RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
        private static readonly Regex ZipAtEnd = new(@"(?:^|[\s,])(\d{5})(?:-\d{4})?\s*$", RegexOptions.CultureInvariant);
        private static readonly Regex CountryAtEnd = new(@"[\s,]+(?:USA|U\.S\.A\.|US|UNITED STATES(?: OF AMERICA)?)\s*$",
            RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

        /// <summary>Upper-case words with punctuation removed; "#" is kept as its own word.</summary>
        public static List<string> Words(string text)
        {
            string cleaned = Regex.Replace((text ?? "").ToUpperInvariant(), @"['’.]", "");
            cleaned = cleaned.Replace("#", " # ", StringComparison.Ordinal);
            cleaned = Regex.Replace(cleaned, @"[^\p{L}\p{N}#]+", " ");
            return [.. cleaned.Split(' ', StringSplitOptions.RemoveEmptyEntries)];
        }

        /// <summary>House number in one spelling: upper case, no spaces, "123-A" and "123A" alike.</summary>
        public static string NormalizeNumber(string number)
        {
            string value = Regex.Replace((number ?? "").Trim().ToUpperInvariant(), @"\s+(?=\d+/\d+)", "+");
            value = Regex.Replace(value, @"\s+", "");
            return Regex.Replace(value, @"-(?=[A-Z]$)", "");
        }

        /// <summary>The DuckDB form of <see cref="NormalizeNumber"/>, so rows can be filtered before they are read.</summary>
        public static string NormalizeNumberSql(string expression) =>
            $"regexp_replace(regexp_replace(regexp_replace(upper(trim({expression})), '\\s+(\\d+/\\d+)', '+\\1', 'g'), '\\s+', '', 'g'), '-([A-Z])$', '\\1')";

        public static string NormalizeUnit(string unit) =>
            string.Concat(Words(unit).Where(w => !UnitWords.Contains(w)));

        public static string NormalizeCity(string city) => string.Join(" ", Words(city));

        /// <summary>"California" and "ca" both become CA; other regions come back upper-cased.</summary>
        public static string NormalizeState(string state)
        {
            string value = string.Join(" ", Words(state));
            return StateCodes.TryGetValue(value, out string code) ? code : value;
        }

        /// <summary>Full US state name for a code, or null when it isn't one.</summary>
        public static string StateName(string code) => StateNames.GetValueOrDefault((code ?? "").Trim());

        /// <summary>First five digits of a US ZIP. Restores leading zeros that spreadsheets drop.</summary>
        public static string NormalizeZip(string zip)
        {
            string value = (zip ?? "").Trim().ToUpperInvariant();
            if (Regex.IsMatch(value, @"^\d{5}-?\d{4}$")) return value[..5];
            if (Regex.IsMatch(value, @"^\d{3,4}$")) return value.PadLeft(5, '0');
            return Regex.Replace(value, @"\s+", "");
        }

        public static StreetParts ParseStreet(string street) => ParseStreet(Words(street));

        /// <summary>Splits a street but leaves its name as written ("FIFTH", "ROAD 206"), for text people will read.</summary>
        public static StreetParts ParseStreetForDisplay(string street) => ParseStreet(Words(street), keepName: true);

        private static StreetParts ParseStreet(IReadOnlyList<string> source, bool keepName = false)
        {
            var words = source.Where(w => w != "#").ToList();
            string pre = "", post = "", type = "";

            // A direction or type is only split off while a name is left: "E ST" and "AVENUE K" keep theirs.
            if (words.Count > 2 && Directions.TryGetValue(words[^1], out string postDirection) && StreetTypes.ContainsKey(words[^2]))
            {
                post = postDirection;
                words.RemoveAt(words.Count - 1);
            }
            if (words.Count > 1 && StreetTypes.TryGetValue(words[^1], out string streetType))
            {
                type = streetType;
                words.RemoveAt(words.Count - 1);
            }
            if (words.Count > 1 && Directions.TryGetValue(words[0], out string preDirection))
            {
                pre = preDirection;
                words.RemoveAt(0);
            }
            return new StreetParts(pre, string.Join(" ", words.Select(w => keepName ? w : Ordinals.GetValueOrDefault(w, StreetTypes.GetValueOrDefault(w, w)))), type, post);
        }

        /// <summary>
        /// Every reasonable reading of an input address, most literal first. Empty when it has
        /// no leading house number or no street. City, state and ZIP columns win over the same
        /// parts written in the address line.
        /// </summary>
        public static IReadOnlyList<AddressReading> Read(AddressInput input)
        {
            string line = CountryAtEnd.Replace((input.Line ?? "").Trim(), "");
            Match numberMatch = NumberPattern.Match(line);
            if (!numberMatch.Success) return [];
            string number = numberMatch.Groups[1].Value;
            string rest = line[numberMatch.Length..];

            string unit = NormalizeUnit(input.Unit), city = NormalizeCity(input.City);
            string state = NormalizeState(input.State), zip = NormalizeZip(input.Zip);

            string[] segments = rest.Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries);
            if (segments.Length == 0) return [];
            var streetWords = Words(segments[0]);
            int next = 1;
            if (next < segments.Length && Words(segments[next]) is { Count: > 0 } second && UnitWords.Contains(second[0]))
            {
                streetWords.AddRange(second);
                next++;
            }
            string locality = string.Join(" ", segments.Skip(next));
            if (locality.Length > 0)
            {
                string lineZip = TakeZip(ref locality);
                var words = Words(locality);
                string lineState = TakeState(words);
                if (zip.Length == 0) zip = lineZip;
                if (state.Length == 0) state = lineState;
                if (city.Length == 0) city = string.Join(" ", words);
            }

            var readings = new List<AddressReading>();
            void Add(IReadOnlyList<string> words, string readCity, string readState, string readZip, bool cityFromLine)
            {
                if (words.Count == 0) return;
                var (street, lineUnit) = SplitUnit(words);
                string readUnit = lineUnit.Length == 0 || lineUnit == unit ? unit : unit.Length == 0 ? lineUnit : lineUnit + unit;
                readings.Add(new(NormalizeNumber(number), ParseStreet(street), readUnit, readCity, readState, readZip, cityFromLine));
                // "1917 S CHESTNUT AVE 50A": a value after the street type can be a unit nobody labelled.
                if (lineUnit.Length == 0 && street.Count > 2 && Regex.IsMatch(street[^1], @"^(\d+[A-Z]?|[A-Z]\d*)$") && StreetTypes.ContainsKey(street[^2]))
                {
                    string bare = street[^1];
                    readings.Add(new(NormalizeNumber(number), ParseStreet(street.Take(street.Count - 1).ToList()),
                        unit.Length == 0 || unit == bare ? bare : bare + unit, readCity, readState, readZip, cityFromLine));
                }
            }

            Add(streetWords, city, state, zip, false);
            if (segments.Length == 1)
            {
                // No commas: "2370 S Taylor Ave Fresno CA 93706". The city has no marker, so try each split.
                string text = segments[0];
                string lineZip = TakeZip(ref text);
                var words = Words(text);
                string lineState = lineZip.Length > 0 || city.Length == 0 ? TakeState(words) : "";
                string readZip = zip.Length > 0 ? zip : lineZip, readState = state.Length > 0 ? state : lineState;
                if (lineZip.Length > 0 || lineState.Length > 0) Add(words, city, readState, readZip, false);
                for (int take = 1; take <= 3 && words.Count - take >= 1; take++)
                {
                    string lineCity = string.Join(" ", words.Skip(words.Count - take));
                    if (city.Length == 0 || city == lineCity)
                        Add(words.Take(words.Count - take).ToList(), lineCity, readState, readZip, true);
                }
            }
            return readings;
        }

        private static string TakeZip(ref string text)
        {
            Match match = ZipAtEnd.Match(text);
            if (!match.Success) return "";
            text = text[..match.Index];
            return match.Groups[1].Value;
        }

        private static string TakeState(List<string> words)
        {
            for (int length = Math.Min(3, words.Count); length >= 1; length--)
            {
                string tail = string.Join(" ", words.Skip(words.Count - length));
                string code = StateCodes.GetValueOrDefault(tail) ?? (StateNames.ContainsKey(tail) ? tail : null);
                // "New York" alone is the city, not a state with the city missing.
                if (code == null || (length == words.Count && tail.Length > 2)) continue;
                words.RemoveRange(words.Count - length, length);
                return code;
            }
            return "";
        }

        private static (List<string> Street, string Unit) SplitUnit(IReadOnlyList<string> words)
        {
            for (int i = 1; i < words.Count - 1; i++)
            {
                if (!UnitWords.Contains(words[i])) continue;
                string value = words.Skip(i + 1).FirstOrDefault(w => !UnitWords.Contains(w)) ?? "";
                // A unit is a number or a letter or two; "100 N LOT ST" is a street.
                if (value.Any(char.IsDigit) || (value.Length is 1 or 2 && !StreetTypes.ContainsKey(value)))
                    return ([.. words.Take(i)], NormalizeUnit(string.Join(" ", words.Skip(i))));
            }
            return ([.. words], "");
        }
    }
}
