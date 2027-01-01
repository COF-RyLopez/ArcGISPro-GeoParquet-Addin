using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;

namespace DuckDBGeoparquet.Services
{
    public enum GeocodeColumnKind { Text, Integer, Number, Date }

    public sealed record GeocodeInputColumn(string Name, GeocodeColumnKind Kind = GeocodeColumnKind.Text);

    /// <summary>A user's table of addresses: every row and column, plus which columns hold the address.</summary>
    public sealed class GeocodeInputTable
    {
        private static readonly string[] AddressNames =
            ["address", "singleline", "singlelineinput", "fulladdress", "fulladdr", "streetaddress", "siteaddress", "address1", "addressline1", "addr"];
        private static readonly string[] StreetNames = ["street", "streetname", "road", "saddstr", "name"];
        private static readonly string[] NumberNames = ["number", "housenumber", "streetnumber", "addressnumber", "saddno"];
        private static readonly string[] PrefixNames = ["prefix", "predir", "streetprefix", "saddpref"];
        private static readonly string[] TypeNames = ["streettype", "sttype", "saddsttyp"];
        private static readonly string[] SuffixNames = ["suffix", "postdir", "streetsuffix", "saddstsuf"];
        private static readonly string[] UnitNames = ["unit", "apt", "apartment", "suite", "sunit"];
        private static readonly string[] CityNames = ["city", "scity", "locality", "town"];
        private static readonly string[] StateNames = ["state", "state2", "region", "province"];
        private static readonly string[] ZipNames = ["zip", "zip5", "zipcode", "szip", "szip5", "postcode", "postalcode"];

        private readonly int _address, _street, _number, _prefix, _type, _suffix, _unit, _city, _state, _zip;

        public IReadOnlyList<GeocodeInputColumn> Columns { get; }
        public IReadOnlyList<object[]> Rows { get; }

        private GeocodeInputTable(IReadOnlyList<GeocodeInputColumn> columns, IReadOnlyList<object[]> rows, int addressColumn)
        {
            Columns = columns;
            Rows = rows;
            string[] names = [.. columns.Select(c => NormalizeName(c.Name))];
            _address = addressColumn >= 0 ? addressColumn : Find(names, AddressNames);
            _street = Find(names, StreetNames);
            _number = Find(names, NumberNames);
            _prefix = Find(names, PrefixNames);
            _type = Find(names, TypeNames);
            _suffix = Find(names, SuffixNames);
            _unit = Find(names, UnitNames);
            _city = Find(names, CityNames);
            _state = Find(names, StateNames);
            _zip = Find(names, ZipNames);
        }

        /// <summary>A table with named columns. Throws when none of them can hold an address.</summary>
        public static GeocodeInputTable Create(IReadOnlyList<GeocodeInputColumn> columns, IReadOnlyList<object[]> rows)
        {
            if (!HasAddressColumn(columns.Select(c => c.Name)))
                throw new InvalidOperationException(
                    "Could not find an address column. Name one column Address, or use separate Number and Street columns. " +
                    $"Columns found: {string.Join(", ", columns.Select(c => c.Name))}.");
            return new(columns, rows, -1);
        }

        /// <summary>A table without a header row, whose addresses are in <paramref name="addressColumn"/>.</summary>
        public static GeocodeInputTable CreateWithoutHeader(IReadOnlyList<object[]> rows, int addressColumn)
        {
            int width = rows.Count == 0 ? 1 : rows.Max(r => r.Length);
            return new([.. Enumerable.Range(1, width).Select(i => new GeocodeInputColumn($"Column{i}"))], rows, addressColumn);
        }

        public static bool HasAddressColumn(IEnumerable<string> columnNames)
        {
            string[] names = [.. columnNames.Select(NormalizeName)];
            return Find(names, AddressNames) >= 0 || Find(names, StreetNames) >= 0;
        }

        /// <summary>Without a header: the first cell that reads like "123 Main St", or else the first cell.</summary>
        public static int FindAddressCell(IEnumerable<string> cells) =>
            Math.Max(cells.ToList().FindIndex(c => Regex.IsMatch(c, @"^\s*\d+\S*\s+\S*\p{L}")), 0);

        /// <summary>Whether a first row reads as column names rather than as an address.</summary>
        public static bool LooksLikeHeader(IEnumerable<string> cells)
        {
            string[] names = [.. cells.Select(NormalizeName)];
            return new[] { AddressNames, StreetNames, NumberNames, CityNames, StateNames, ZipNames }.Any(n => Find(names, n) >= 0);
        }

        public AddressInput GetAddress(int row)
        {
            object[] cells = Rows[row];
            string Cell(int column) => column < 0 || column >= cells.Length ? "" : Text(cells[column]);
            string line = Cell(_address);
            if (line.Length == 0)
                line = string.Join(" ", new[] { Cell(_number), Cell(_prefix), Cell(_street), Cell(_type), Cell(_suffix) }.Where(p => p.Length > 0));
            return new(line, Cell(_unit), Cell(_city), Cell(_state), Cell(_zip));
        }

        /// <summary>Cell text with inner runs of white space collapsed; whole numbers have no decimals.</summary>
        public static string Text(object value)
        {
            string text = value switch
            {
                null => "",
                double number when Math.Abs(number) < 1e15 && number == Math.Floor(number) => number.ToString("F0", CultureInfo.InvariantCulture),
                IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
                _ => value.ToString()
            };
            return string.Join(" ", text.Split((char[])null, StringSplitOptions.RemoveEmptyEntries));
        }

        // The aliases are in order of preference, so "Name, Street" finds Street.
        private static int Find(string[] names, string[] aliases) =>
            aliases.Select(alias => Array.IndexOf(names, alias)).FirstOrDefault(i => i >= 0, -1);

        private static string NormalizeName(string name) =>
            string.Concat((name ?? "").Where(char.IsLetterOrDigit)).ToLowerInvariant();
    }
}
