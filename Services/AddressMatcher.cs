using DuckDB.NET.Data;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace DuckDBGeoparquet.Services
{
    /// <summary>One Overture address, as read for matching.</summary>
    public sealed record ReferenceAddress(string Number, string Street, string Unit, string City, string State, string Zip,
        double Longitude, double Latitude)
    {
        public string Label
        {
            get
            {
                string street = string.Join(" ", new[] { Number, Street, Unit }.Where(p => !string.IsNullOrWhiteSpace(p)));
                string region = string.Join(" ", new[] { State, Zip }.Where(p => !string.IsNullOrWhiteSpace(p)));
                return string.Join(", ", new[] { street, City, region }.Where(p => !string.IsNullOrWhiteSpace(p)));
            }
        }
    }

    public enum AddressMatchStatus { Matched, Review, Unmatched }

    /// <summary>
    /// The outcome for one input. <see cref="Address"/> is the location when matched and only a
    /// suggestion when the status is Review: it must not be used without a person's look.
    /// </summary>
    public sealed record AddressMatch(AddressMatchStatus Status, int Score, string Reason, ReferenceAddress Address)
    {
        public static AddressMatch None(string reason) => new(AddressMatchStatus.Unmatched, 0, reason, null);
    }

    /// <summary>
    /// Matches addresses to Overture's in one pass over the data, whatever the number of
    /// inputs. An address is only assigned when the house number, the street and any city,
    /// ZIP, state and unit that were supplied don't contradict the data and one location is left.
    /// </summary>
    public static class AddressMatcher
    {
        /// <summary>Records this close together are one building or complex.</summary>
        public const double SamePlaceMeters = 150;

        private const string NotFound = "Overture has no such house number on this street in the downloaded data.";

        /// <param name="addressSql">A SELECT with the columns of <see cref="OvertureAddressSource"/>.</param>
        public static async Task<IReadOnlyList<AddressMatch>> MatchAsync(DuckDBConnection connection, string addressSql,
            IReadOnlyList<AddressInput> inputs, CancellationToken token = default)
        {
            var readings = inputs.Select(AddressText.Read).ToList();
            var wanted = new Dictionary<string, List<ReferenceAddress>>(StringComparer.Ordinal);
            foreach (var reading in readings.SelectMany(r => r))
                wanted.TryAdd(LooseKey(reading.Number, reading.Street), []);
            if (wanted.Count > 0)
                await ReadReferenceAsync(connection, addressSql, readings, wanted, token).ConfigureAwait(false);

            return [.. readings.Select((r, i) => string.IsNullOrWhiteSpace(inputs[i].Line)
                ? AddressMatch.None("The address is empty.")
                : r.Count == 0 ? AddressMatch.None("The address does not start with a house number and street.") : Decide(r, wanted))];
        }

        private static string LooseKey(string number, StreetParts street) => number + "|" + street.Name;

        private static async Task ReadReferenceAsync(DuckDBConnection connection, string addressSql,
            IEnumerable<IReadOnlyList<AddressReading>> readings, Dictionary<string, List<ReferenceAddress>> wanted, CancellationToken token)
        {
            using var command = connection.CreateCommand();
            command.CommandText = "CREATE OR REPLACE TEMP TABLE geocode_numbers(number_key VARCHAR)";
            await command.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            try
            {
                foreach (string[] batch in readings.SelectMany(r => r).Select(r => r.Number).Distinct(StringComparer.Ordinal).Chunk(1000))
                {
                    var sql = new StringBuilder("INSERT INTO geocode_numbers VALUES ");
                    sql.AppendJoin(",", batch.Select(n => $"('{GeoParquetSql.EscapeSqlLiteral(n)}')"));
                    command.CommandText = sql.ToString();
                    await command.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                command.CommandText = $@"SELECT number, street, unit, city, state, zip, longitude, latitude FROM ({addressSql})
                    WHERE {AddressText.NormalizeNumberSql("number")} IN (SELECT number_key FROM geocode_numbers)";
                var streets = new Dictionary<string, StreetParts>(StringComparer.Ordinal);
                using var reader = await command.ExecuteReaderAsync(token).ConfigureAwait(false);
                while (await reader.ReadAsync(token).ConfigureAwait(false))
                {
                    string Text(int i) => reader.IsDBNull(i) ? "" : reader.GetString(i).Trim();
                    string street = Text(1);
                    if (!streets.TryGetValue(street, out var parts)) streets[street] = parts = AddressText.ParseStreet(street);
                    string number = Text(0);
                    if (wanted.TryGetValue(LooseKey(AddressText.NormalizeNumber(number), parts), out var list))
                        list.Add(new(number, street, Text(2), Text(3), Text(4), Text(5), reader.GetDouble(6), reader.GetDouble(7)));
                }
            }
            finally
            {
                command.CommandText = "DROP TABLE IF EXISTS geocode_numbers";
                await command.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
            }
        }

        private static AddressMatch Decide(IReadOnlyList<AddressReading> readings, Dictionary<string, List<ReferenceAddress>> reference)
        {
            AddressMatch best = null;
            foreach (var reading in readings)
            {
                var result = Decide(reading, reference[LooseKey(reading.Number, reading.Street)]);
                if (result.Status == AddressMatchStatus.Matched) return result;
                if (best == null || result.Score > best.Score) best = result;
            }
            return best;
        }

        private enum Locality { Conflict, NotInOverture, Partial, Agrees }

        private static AddressMatch Decide(AddressReading input, List<ReferenceAddress> sameNumberAndName)
        {
            var candidates = sameNumberAndName
                .Select(a => (Address: a, Street: AddressText.ParseStreet(a.Street), Locality: CompareLocality(input, a)))
                .Where(c => !input.CityTakenFromLine || AddressText.NormalizeCity(c.Address.City) == input.City)
                .ToList();
            if (candidates.Count == 0)
                return AddressMatch.None(NotFound);

            var streets = candidates.Where(c => c.Street == input.Street).ToList();
            bool exactStreet = streets.Count > 0;
            if (!exactStreet)
                streets = candidates.Where(c => IsCompatible(input.Street, c.Street)).ToList();
            if (streets.Count == 0)
            {
                var other = candidates.MaxBy(c => c.Locality);
                return other.Locality == Locality.Conflict
                    ? AddressMatch.None(NotFound)
                    : Review(40, "Only a different street direction or type has this house number.", other.Address);
            }

            var bestLocality = streets.Max(c => c.Locality);
            var near = streets.Where(c => c.Locality == bestLocality).ToList();
            if (bestLocality == Locality.Conflict)
                return Review(30, "Found only in a different city, ZIP or state.", near[0].Address);
            if (bestLocality == Locality.NotInOverture && (input.City.Length > 0 || input.Zip.Length > 0))
                return Review(60, "Overture gives no city or ZIP for this address, so it can't be checked.", near[0].Address);
            if (!exactStreet && near.Select(c => c.Street).Distinct().Count() > 1)
                return Review(50, "More than one street fits. Add the street direction or type.", near[0].Address);

            var addresses = near.Select(c => c.Address).ToList();
            string note = "";
            if (input.Unit.Length > 0)
            {
                var units = addresses.Where(a => AddressText.NormalizeUnit(a.Unit) == input.Unit).ToList();
                // Never weaken a supplied unit to the building without a person's look.
                if (units.Count == 0)
                    return Review(70, "The building was found, but not this unit.", Nearest(addresses).Address);
                addresses = units;
            }
            else if (addresses.Any(a => string.IsNullOrWhiteSpace(a.Unit)))
            {
                addresses = [.. addresses.Where(a => string.IsNullOrWhiteSpace(a.Unit))];
            }

            var (address, spread) = Nearest(addresses);
            if (spread > SamePlaceMeters)
                return Review(50, "Several separate locations fit this address.", address);
            if (input.Unit.Length == 0 && !string.IsNullOrWhiteSpace(address.Unit))
            {
                note = " Placed at one of the units there.";
                address = address with { Unit = "" };
            }

            if (!exactStreet)
                return Matched(85, "Matched, but the street direction or type is missing on one side." + note, address);
            if (bestLocality == Locality.Partial)
                return Matched(90, "Matched. City and ZIP don't both agree." + note, address);
            if (bestLocality == Locality.NotInOverture)
                return Matched(90, "The only such address in the downloaded data; no city or ZIP to check." + note, address);
            return Matched(note.Length > 0 ? 95 : 100, "Matched." + note, address);
        }

        private static AddressMatch Matched(int score, string reason, ReferenceAddress address) => new(AddressMatchStatus.Matched, score, reason, address);
        private static AddressMatch Review(int score, string reason, ReferenceAddress address) => new(AddressMatchStatus.Review, score, reason, address);

        /// <summary>A missing direction or type is compatible with any; two different ones are not.</summary>
        private static bool IsCompatible(StreetParts a, StreetParts b)
        {
            static bool Fits(string x, string y) => x.Length == 0 || y.Length == 0 || x == y;
            return Fits(a.PreDirection, b.PreDirection) && Fits(a.Type, b.Type) && Fits(a.PostDirection, b.PostDirection);
        }

        private static Locality CompareLocality(AddressReading input, ReferenceAddress address)
        {
            string state = AddressText.NormalizeState(address.State);
            if (input.State.Length > 0 && state.Length > 0 && input.State != state) return Locality.Conflict;

            int agree = 0, differ = 0;
            void Compare(string supplied, string actual)
            {
                if (supplied.Length == 0 || actual.Length == 0) return;
                if (supplied == actual) agree++; else differ++;
            }
            Compare(input.City, AddressText.NormalizeCity(address.City));
            Compare(input.Zip, AddressText.NormalizeZip(address.Zip));
            return agree > 0 ? (differ > 0 ? Locality.Partial : Locality.Agrees)
                : differ > 0 ? Locality.Conflict : Locality.NotInOverture;
        }

        /// <summary>The address nearest the middle of the group, and how far the group reaches from it.</summary>
        private static (ReferenceAddress Address, double Spread) Nearest(IReadOnlyList<ReferenceAddress> addresses)
        {
            double x = addresses.Average(a => a.Longitude), y = addresses.Average(a => a.Latitude);
            var nearest = addresses.MinBy(a => Meters(a.Longitude, a.Latitude, x, y));
            return (nearest, addresses.Max(a => Meters(a.Longitude, a.Latitude, nearest.Longitude, nearest.Latitude)));
        }

        internal static double Meters(double x1, double y1, double x2, double y2)
        {
            double dx = (x1 - x2) * Math.Cos((y1 + y2) / 2 * Math.PI / 180), dy = y1 - y2;
            return Math.Sqrt(dx * dx + dy * dy) * 111_195;
        }
    }
}
