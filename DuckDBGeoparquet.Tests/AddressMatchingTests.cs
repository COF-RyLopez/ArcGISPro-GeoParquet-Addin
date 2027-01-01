using DuckDB.NET.Data;
using DuckDBGeoparquet.Services;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Xunit;

namespace DuckDBGeoparquet.Tests
{
    /// <summary>Matching a table of addresses to Overture's: what is assigned, and what is left for a person.</summary>
    public sealed class AddressMatchingTests : IDisposable
    {
        private readonly DuckDBConnection _connection = new("DataSource=:memory:");

        public AddressMatchingTests() => _connection.Open();
        public void Dispose() => _connection.Dispose();

        // number, street, unit, city, state, zip, longitude, latitude
        private const string Reference = @"SELECT * REPLACE (longitude::DOUBLE AS longitude, latitude::DOUBLE AS latitude) FROM (VALUES
            ('123', 'N MAIN ST', NULL, 'FRESNO', 'CA', '93721', -119.79, 36.73),
            ('123', 'N MAIN ST', NULL, 'MADERA', 'CA', '93637', -120.06, 36.96),
            ('12', 'OAK AVE', NULL, 'FRESNO', 'CA', '93721', -119.80, 36.74),
            ('12 1/2', 'ELM AVE', NULL, 'FRESNO', 'CA', '93721', -119.80, 36.74),
            ('500', 'PALM AVE', '1', 'FRESNO', 'CA', '93704', -119.8000, 36.7600),
            ('500', 'PALM AVE', '2', 'FRESNO', 'CA', '93704', -119.8001, 36.7600),
            ('40', 'E SHAW AVE', NULL, 'FRESNO', 'CA', '93710', -119.78, 36.80),
            ('40', 'W SHAW AVE', NULL, 'FRESNO', 'CA', '93704', -119.80, 36.80),
            ('77', 'BARE RD', NULL, NULL, 'CA', NULL, -119.70, 36.82),
            ('9', 'FAR LN', NULL, 'FRESNO', 'CA', '93721', -119.70, 36.70),
            ('9', 'FAR LN', NULL, 'FRESNO', 'CA', '93721', -119.60, 36.70)
            ) v(number, street, unit, city, state, zip, longitude, latitude)";

        private async Task<AddressMatch> Match(string line, string city = "", string state = "", string zip = "", string unit = "") =>
            (await AddressMatcher.MatchAsync(_connection, Reference, [new AddressInput(line, unit, city, state, zip)]))[0];

        [Theory]
        [InlineData("123 North Main Street", "Fresno", "California", "93721-1234", 100)]
        [InlineData("123 n. main st.", "", "", "93721", 100)]
        [InlineData("123 Main St", "Fresno", "CA", "", 85)]
        [InlineData("12 Oak Ave", "Fresno", "CA", "93710", 90)]
        [InlineData("123 N Main St, Fresno, CA 93721", "", "", "", 100)]
        [InlineData("123 N Main St Fresno CA 93721", "", "", "", 100)]
        [InlineData("12 Oak Ave", "", "", "", 90)]
        [InlineData("12 1/2 Elm Ave", "Fresno", "CA", "", 100)]
        [InlineData("500 Palm Ave Apt 2", "Fresno", "CA", "", 100)]
        [InlineData("500 Palm Ave", "Fresno", "CA", "", 95)]
        public async Task Matches(string line, string city, string state, string zip, int score)
        {
            var match = await Match(line, city, state, zip);
            Assert.Equal((AddressMatchStatus.Matched, score), (match.Status, match.Score));
        }

        [Theory]
        [InlineData("23 N Main St", "Fresno", AddressMatchStatus.Unmatched)]
        [InlineData("12 Elm Ave", "Fresno", AddressMatchStatus.Unmatched)]
        [InlineData("12 1/2 Oak Ave", "Fresno", AddressMatchStatus.Unmatched)]
        [InlineData("12 Oak Ave", "Madera", AddressMatchStatus.Review)]
        [InlineData("123 N Main St", "", AddressMatchStatus.Review)]
        [InlineData("500 Palm Ave Apt 3", "Fresno", AddressMatchStatus.Review)]
        [InlineData("40 Shaw Ave", "Fresno", AddressMatchStatus.Review)]
        [InlineData("12 Oak St", "Fresno", AddressMatchStatus.Review)]
        [InlineData("77 Bare Rd", "Clovis", AddressMatchStatus.Review)]
        [InlineData("9 Far Ln", "Fresno", AddressMatchStatus.Review)]
        [InlineData("", "Fresno", AddressMatchStatus.Unmatched)]
        [InlineData("PO Box 12", "Fresno", AddressMatchStatus.Unmatched)]
        public async Task NeverAssignsADifferentAddress(string line, string city, AddressMatchStatus expected)
        {
            var match = await Match(line, city);
            Assert.Equal(expected, match.Status);
            Assert.Equal(expected == AddressMatchStatus.Unmatched, match.Address == null);
            Assert.NotEmpty(match.Reason);
        }

        [Fact]
        public async Task SeparateUnitColumn_IsNotWeakenedToTheBuilding()
        {
            Assert.Equal("500 PALM AVE 2, FRESNO, CA 93704", (await Match("500 Palm Ave", "Fresno", unit: "#2")).Address.Label);
            Assert.Equal(AddressMatchStatus.Review, (await Match("500 Palm Ave", "Fresno", unit: "3")).Status);
        }

        [Fact]
        public async Task CityChoosesBetweenTwoTowns()
        {
            Assert.Equal(-120.06, (await Match("123 N Main St", "Madera")).Address.Longitude);
            Assert.Equal(-119.79, (await Match("123 N Main St", "Fresno")).Address.Longitude);
            // Fresno's name with Madera's ZIP fits both.
            Assert.Equal(AddressMatchStatus.Review, (await Match("123 N Main St", "Fresno", zip: "93637")).Status);
        }

        [Fact]
        public async Task ResultsKeepTheInputOrder()
        {
            var inputs = new List<AddressInput> { new("12 Oak Ave"), new(""), new("40 E Shaw Ave"), new("12 Oak Ave") };
            var matches = await AddressMatcher.MatchAsync(_connection, Reference, inputs);
            Assert.Equal(new[] { "12", null, "40", "12" }, matches.Select(m => m.Address?.Number));
        }
    }

    /// <summary>Reading tables, filling cities in, and the files handed to ArcGIS.</summary>
    public sealed class GeocodeTableTests : IDisposable
    {
        private readonly DuckDBConnection _connection = new("DataSource=:memory:");
        private readonly string _folder = Path.Combine(Path.GetTempPath(), "geocode-tests-" + Guid.NewGuid().ToString("N"));

        public GeocodeTableTests() { Directory.CreateDirectory(_folder); _connection.Open(); }
        public void Dispose() { _connection.Dispose(); Directory.Delete(_folder, true); }
        private string InFolder(string name) => Path.Combine(_folder, name);
        private void Sql(string sql) { using var command = _connection.CreateCommand(); command.CommandText = sql; command.ExecuteNonQuery(); }
        private List<string> Column(string sql)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = sql;
            using var reader = command.ExecuteReader();
            var values = new List<string>();
            while (reader.Read()) values.Add(string.Join("|", Enumerable.Range(0, reader.FieldCount).Select(i => reader.IsDBNull(i) ? "NULL" : GeocodeInputTable.Text(reader.GetValue(i)))));
            return values;
        }

        [Fact]
        public void Csv_KeepsEveryRowAndColumn()
        {
            var table = GeocodeFileReader.ParseDelimited(["ID,Address,City,Note", "007,1 Main St,Fresno,\"two", "lines, \"\"quoted\"\"\"", ",,,", "8,2 Main St,Clovis,x,extra"]);
            Assert.Equal(new[] { "ID", "Address", "City", "Note", "Column5" }, table.Columns.Select(c => c.Name));
            Assert.Equal(3, table.Rows.Count);
            Assert.Equal("007", table.Rows[0][0]);
            Assert.Equal("two\nlines, \"quoted\"", table.Rows[0][3]);
            Assert.Equal("", table.GetAddress(1).Line);
            Assert.Equal(new AddressInput("2 Main St", "", "Clovis", "", ""), table.GetAddress(2));
        }

        [Fact]
        public void Csv_HasNoRowLimit() =>
            Assert.Equal(2000, GeocodeFileReader.ParseDelimited(["address", .. Enumerable.Range(1, 2000).Select(i => $"{i} Main St")]).Rows.Count);

        [Fact]
        public void Csv_WithoutHeader_FindsTheAddressColumn() =>
            Assert.Equal("1 Main St", GeocodeFileReader.ParseDelimited(["a;1 Main St", "b;2 Main St"]).GetAddress(0).Line);

        [Fact]
        public void Csv_SeparateNumberAndStreet_AreJoined() =>
            Assert.Equal("12 N Main ST", GeocodeFileReader.ParseDelimited(["Number,PreDir,Street,StreetType", "12,N,Main,ST"]).GetAddress(0).Line);

        [Fact]
        public void Csv_ProblemsAreExplained()
        {
            Assert.Contains("line 2", Assert.Throws<InvalidOperationException>(() => GeocodeFileReader.ParseDelimited(["address", "\"1 Main St"])).Message);
            Assert.Contains("City, Zip", Assert.Throws<InvalidOperationException>(() => GeocodeFileReader.ParseDelimited(["City,Zip", "Fresno,93721"])).Message);
        }

        [Fact]
        public async Task OldExcelFiles_GetAClearMessage() =>
            Assert.Contains(".xlsx", (await Assert.ThrowsAsync<InvalidOperationException>(() => GeocodeFileReader.ReadAsync(_connection, @"C:\a\b.xls\Sheet1$"))).Message);

        [Theory]
        [InlineData(@"C:\d\list.xlsx\Sheet1$", @"C:\d\list.xlsx", "Sheet1")]
        [InlineData(@"C:\d\list.xlsx\'My list$'", @"C:\d\list.xlsx", "My list")]
        [InlineData(@"C:\d\city.gdb\roads\addr", @"C:\d\city.gdb", "addr")]
        [InlineData(@"C:\d\city.gpkg\main.addr", @"C:\d\city.gpkg", "addr")]
        [InlineData(@"C:\d\city.gdb", @"C:\d\city.gdb", null)]
        [InlineData(@"C:\d\a.csv", @"C:\d\a.csv", null)]
        public void SplitsPathsFromTheBrowseWindow(string path, string file, string table) =>
            Assert.Equal((file, table), GeocodeFileReader.SplitPath(path));

        // Every value is text, so GDAL doesn't see the first row as column names.
        [SkippableTheory]
        [InlineData("('Address', 'Postcode'), ('1 Main St', '93706'), ('9 Main St', '93721')", "Address,Postcode")]
        [InlineData("(NULL, NULL), ('Address', 'Postcode'), ('1 Main St', '93706'), ('9 Main St', '93721')", "Address,Postcode")]
        [InlineData("('Address', 'address'), ('1 Main St', 'a'), ('9 Main St', 'b')", "Address,address_2")]
        [InlineData("('Address', NULL), ('1 Main St', 'a'), ('9 Main St', 'b')", "Address,Column2")]
        [InlineData("('1 Main St', '93706'), ('9 Main St', '93721')", "Column1,Column2")]
        public async Task ReadsExcelSheetsOfText(string rows, string columns)
        {
            TestSpatialExtension.Load(_connection);
            WriteSheet("text.xlsx", rows);
            foreach (string path in new[] { InFolder("text.xlsx"), InFolder("text.xlsx") + "/Sheet1$" })
            {
                var table = await GeocodeFileReader.ReadAsync(_connection, path);
                Assert.Equal(columns, string.Join(",", table.Columns.Select(c => c.Name)));
                Assert.Equal(new[] { "1 Main St", "9 Main St" }, Enumerable.Range(0, table.Rows.Count).Select(i => table.GetAddress(i).Line));
            }
        }

        [SkippableFact]
        public async Task ExcelProblems_AreExplained()
        {
            TestSpatialExtension.Load(_connection);
            WriteSheet("other.xlsx", "('Site', 'Postcode'), ('A', '93706')");
            Assert.Contains("Columns found: Site, Postcode", (await Assert.ThrowsAsync<InvalidOperationException>(
                () => GeocodeFileReader.ReadAsync(_connection, InFolder("other.xlsx")))).Message);
            // Asking st_read for a missing sheet would crash the process.
            Assert.Contains("Pick one of these: Sheet1", (await Assert.ThrowsAsync<InvalidOperationException>(
                () => GeocodeFileReader.ReadAsync(_connection, InFolder("other.xlsx") + "/MyRange"))).Message);
        }

        [Theory]
        [InlineData("T_My_Sites$_", "My Sites")] // as Pro 3.8.1 returned it
        [InlineData("My_Sites", "My_Sites")]
        [InlineData("My Sites", "My Sites")]
        [InlineData("T_North_South$_", "North-South")]
        [InlineData("T_Site__1_$_", "Site (1)")]
        [InlineData("T_2026$_", "2026")]
        [InlineData("T2026", "2026")]
        [InlineData("T_2026_list$_", "2026 list")]
        [InlineData("T_Bob_s_list$_", "Bob's list")]
        [InlineData("T_Bob__s_list$_", "Bob's list")]
        [InlineData("T_v1_2$_", "v1.2")]
        [InlineData("v1#2", "v1.2")]
        [InlineData("T_Se_or$_", "Señor")]
        [InlineData("T_Señor$_", "Señor")]
        [InlineData("sheet1", "Sheet1")]
        [InlineData("T_A_B$_", null)] // A B and A-B both fit
        [InlineData("Sheet1$Print_Area", null)]
        [InlineData("T_My_Sites$_Print_Area", null)]
        public void FindsTheSheetBehindProsTableName(string picked, string sheet)
        {
            string[] sheets = ["Sheet1", "My Sites", "My_Sites", "North-South", "Site (1)", "2026", "2026 list", "Bob's list", "v1.2", "Señor", "A B", "A-B"];
            Assert.Equal(sheet, GeocodeFileReader.FindSheet(sheets, picked));
        }

        [SkippableFact]
        public async Task ReadsASheetWithASpaceInItsName_ButNotANamedRange()
        {
            TestSpatialExtension.Load(_connection);
            WriteSheet("space.xlsx", "('Address', 'Postcode'), ('1 Main St', '93706')", "My Sites");
            Assert.Equal("1 Main St", (await GeocodeFileReader.ReadAsync(_connection, InFolder("space.xlsx") + "/T_My_Sites$_")).GetAddress(0).Line);
            await Assert.ThrowsAsync<InvalidOperationException>(() => GeocodeFileReader.ReadAsync(_connection, InFolder("space.xlsx") + "/My_Sites"));
        }

        /// <summary>A sheet with these rows and no column names of its own.</summary>
        private void WriteSheet(string name, string rows, string sheet = "Sheet1") =>
            Sql($"COPY (SELECT * FROM (VALUES {rows}) v(\"Field1\", \"Field2\")) TO '{InFolder(name)}' WITH (FORMAT GDAL, DRIVER 'XLSX', LAYER_NAME '{sheet}', LAYER_CREATION_OPTIONS 'HEADERS=NO')");

        [SkippableTheory]
        [InlineData("XLSX", "in.xlsx")]
        [InlineData("GPKG", "in.gpkg")]
        [InlineData("OpenFileGDB", "in.gdb")]
        public async Task ReadsExcelAndDatabases_AndWritesEveryRow(string driver, string name)
        {
            TestSpatialExtension.Load(_connection);
            string geometry = driver == "XLSX" ? "" : ", ST_Point(1, 2) AS geom", options = driver == "XLSX" ? "" : ", SRS 'EPSG:4326', GEOMETRY_TYPE 'POINT'";
            Sql($@"COPY (SELECT * {geometry} FROM (VALUES (1, '1 Main St', 'Fresno', 2.5), (2, NULL, NULL, NULL), (3, '9 Main St', 'Fresno', 1)) v(""my id"", address, city, amount))
                TO '{InFolder(name)}' WITH (FORMAT GDAL, DRIVER '{driver}', LAYER_NAME 'people'{options})");
            var table = await GeocodeFileReader.ReadAsync(_connection, InFolder(name) + "/people");
            Assert.Equal(3, table.Rows.Count);
            Assert.Equal("1 Main St", table.GetAddress(0).Line);
            Assert.Contains(table.Columns, c => c is { Name: "amount", Kind: GeocodeColumnKind.Number });
            // Without a table name, the only one with addresses is used. A geodatabase must name its table.
            if (driver == "OpenFileGDB") await Assert.ThrowsAsync<InvalidOperationException>(() => GeocodeFileReader.ReadAsync(_connection, InFolder(name)));
            else Assert.Equal(3, (await GeocodeFileReader.ReadAsync(_connection, InFolder(name))).Rows.Count);

            var place = new ReferenceAddress("1", "MAIN ST", "", "FRESNO", "CA", "", -119.5, 36.5);
            await GeocodeOutput.WriteAsync(_connection, table,
                [new(AddressMatchStatus.Matched, 100, "ok", place), AddressMatch.None("empty"), new(AddressMatchStatus.Review, 40, "look", place)], InFolder("out.gdb"));
            Assert.Equal(new[] { "1|1 Main St|2.5|Matched|100|true", "2|NULL|NULL|Unmatched|0|false", "3|9 Main St|1|Review|40|false" },
                Column($"SELECT my_id, address, amount, geocode_status, geocode_score, CASE WHEN SHAPE IS NULL THEN 'false' ELSE 'true' END FROM st_read('{InFolder("out.gdb")}', layer='results')"));
            Assert.Equal(new[] { "-119.5", "NULL", "-119.5" }, Column($"SELECT round(geocode_lon, 6) FROM st_read('{InFolder("out.gdb")}')"));
        }

        [Fact]
        public void OutputFieldNames_AreValidAndUnique()
        {
            string longName = new('a', 80);
            var names = GeocodeOutput.FieldNames(["Name", "name", "2nd line", "OBJECTID", "Zip Code", "", "geocode_status", longName, longName]);
            Assert.Equal(new[] { "Name", "name_1", "f_2nd_line", "OBJECTID_1", "Zip_Code", "field", "geocode_status_1", longName[..64], longName[..62] + "_1" }, names);
        }

        private const string Addresses = @"SELECT * FROM (VALUES
            ('1', 'N MAIN ST', NULL, [{'value':'CA'},{'value':'FRESNO'}], '93721', ST_Point(-119.5, 36.5)),
            ('2', 'OAK AVE', '4', [{'value':'CA'},{'value':NULL}], NULL, ST_Point(-119.7, 36.8)),
            ('3', 'ELM AVE', NULL, [{'value':'CA'},{'value':NULL}], NULL, ST_Point(-118.0, 36.0))
            ) v(number, street, unit, address_levels, postcode, geometry)";

        private void WriteOvertureFiles()
        {
            TestSpatialExtension.Load(_connection);
            Sql($"COPY (SELECT *, 'US' AS country FROM ({Addresses})) TO '{InFolder("address.parquet")}' (FORMAT PARQUET)");
            Sql($@"COPY (SELECT {{'primary': name}} AS names, 'locality' AS subtype, ST_GeomFromText(wkt) AS geometry,
                    {{'xmin': -119.8, 'ymin': 36.7, 'xmax': -119.6, 'ymax': 36.9}} AS bbox
                    FROM (VALUES ('Clovis', 'POLYGON((-119.75 36.75,-119.65 36.75,-119.65 36.85,-119.75 36.85,-119.75 36.75))'),
                                 ('Bigger', 'POLYGON((-119.8 36.7,-119.6 36.7,-119.6 36.9,-119.8 36.9,-119.8 36.7))')) v(name, wkt))
                TO '{InFolder("division.parquet")}' (FORMAT PARQUET)");
        }

        [SkippableFact]
        public async Task MissingCities_ComeFromTheSmallestBoundary()
        {
            WriteOvertureFiles();
            await OvertureAddressSource.PrepareAsync(_connection, InFolder("address.parquet"), () => Task.FromResult(InFolder("division.parquet")), InFolder("prepared.parquet"));
            Assert.Equal(new[] { "1|FRESNO|CA|overture", "2|Clovis|CA|boundary", "3|NULL|CA|NULL" },
                Column($"SELECT number, city, state, city_source FROM ({OvertureAddressSource.BuildPreparedSelect(InFolder("prepared.parquet"))}) ORDER BY number"));

            await OvertureAddressSource.PrepareAsync(_connection, InFolder("address.parquet"), null, InFolder("offline.parquet"));
            Assert.Equal("NULL", Column($"SELECT city FROM '{InFolder("offline.parquet")}' WHERE number = '2'")[0]);
        }

        [SkippableFact]
        public async Task LocatorInput_SplitsStreets_AndNamesTheRoleFields()
        {
            WriteOvertureFiles();
            await OvertureAddressSource.PrepareAsync(_connection, InFolder("address.parquet"), null, InFolder("prepared.parquet"));
            Sql($@"COPY (SELECT {{'primary': 'Cafe'}} AS names, {{'primary': 'cafe'}} AS categories, ST_Point(-119.5, 36.5) AS geometry,
                [{{'freeform': '1 N Main St', 'locality': 'Fresno', 'region': 'CA', 'postcode': '93721-1000', 'country': 'US'}}] AS addresses)
                TO '{InFolder("place.parquet")}' (FORMAT PARQUET)");
            var input = await LocatorInput.WriteAsync(_connection, OvertureAddressSource.BuildPreparedSelect(InFolder("prepared.parquet")), InFolder("place.parquet"), _folder);
            Assert.Equal(new[] { "USA" }, input.Countries);
            Assert.Equal(new[] { "1|N|MAIN|ST|California|CA|USA" },
                Column($"SELECT house_number, pre_dir, street_name, street_type, region, region_abbr, country_code FROM '{input.AddressFile}' WHERE house_number = '1'"));
            Assert.Equal(new[] { "Cafe|cafe|1|N Main St|Fresno|California|93721|USA" },
                Column($"SELECT place_name, category, house_number, street_name, city, region, postal, country_code FROM '{input.PlaceFile}'"));

            // Every mapped field must exist in the files.
            var arguments = LocatorInput.BuildArguments(@"C:\x y\in.gdb\address_points", @"C:\x y\in.gdb\place_points", input.Countries);
            Assert.StartsWith(@"'C:\x y\in.gdb\address_points' PointAddress;", arguments.PrimaryTables);
            var basic = LocatorInput.BuildArguments("a", null, input.Countries, basic: true);
            Assert.DoesNotContain("POI", basic.FieldMapping + basic.PrimaryTables);
            // Esri's string samples quote each pair as a whole: without that, Pro reports ERROR 002691.
            Assert.StartsWith("'PointAddress.HOUSE_NUMBER address_points.house_number';", arguments.FieldMapping);
            Assert.EndsWith("'POI.COUNTRY_CODE place_points.country_code'", arguments.FieldMapping);
            Assert.StartsWith("'PointAddress.HOUSE_NUMBER 'address_points'.house_number';",
                LocatorInput.BuildArguments("a", null, input.Countries, quoteTables: true).FieldMapping);
            Assert.DoesNotContain("country_code",
                LocatorInput.BuildArguments("a", "p", input.Countries, exists: (table, field) => field != "country_code").FieldMapping);
            foreach (string mapping in (arguments.FieldMapping + ";" + basic.FieldMapping).Split(';'))
            {
                var parts = mapping.Trim('\'').Split(' ')[1].Split('.');
                string file = parts[0] == "address_points" ? input.AddressFile : input.PlaceFile;
                Assert.Contains(parts[1], Column($"SELECT column_name FROM (DESCRIBE SELECT * FROM '{file}')"));
            }
        }

        [Fact]
        public void SavingALocator_CopiesItsFilesAndCredit()
        {
            foreach (string name in new[] { "Overture_1.loc", "Overture_1.loz", "Overture_1.loc.xml", "Overture_10.loc", "Overture_1.txt" }) File.WriteAllText(InFolder(name), name);
            string target = Directory.CreateDirectory(InFolder("saved")).FullName;
            LocatorInput.CopyLocator(InFolder("Overture_1.loc"), Path.Combine(target, "County.loc"), "credit");
            Assert.Equal(new[] { "County.loc", "County.loc.xml", "County.loz", "County_data_sources.txt" }, Directory.GetFiles(target).Select(Path.GetFileName).Order(StringComparer.Ordinal));
            Assert.Throws<FileNotFoundException>(() => LocatorInput.CopyLocator(InFolder("Missing.loc"), Path.Combine(target, "x.loc"), ""));
        }

        [Theory]
        [InlineData("OvertureLocator_20261223010203.loc", true)]
        [InlineData("OvertureHybrid_20261223010203.loz", true)]
        [InlineData("OvertureLocator.loc", false)]
        [InlineData("CountyLocator_20261223010203.loc", false)]
        public void OnlyTheAddinsOwnBuilds_AreReplaced(string name, bool expected) => Assert.Equal(expected, LocatorInput.IsBuildOutput(name));
    }
}
