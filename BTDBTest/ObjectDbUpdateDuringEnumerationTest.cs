using System;
using System.Collections.Generic;
using System.Linq;
using BTDB.ODBLayer;
using Xunit;
using Xunit.Abstractions;

namespace BTDBTest;

/// Updating the listed row while enumerating, when its primary key stays, lists every row once and keeps only the
/// current row in memory, so a whole relation can be changed without a ToList() first.
public class ObjectDbUpdateDuringEnumerationTest(ITestOutputHelper output) : ObjectDbTestBase(output)
{
    const int Companies = 3;
    const int Ids = 400; // enough rows for a B-tree of several levels, whose leaves split as the values grow

    [ThreadStatic] static int _created;

    [BTDB.Generate]
    public class Row
    {
        public Row() => _created++;

        [PrimaryKey(1)] public ulong CompanyId { get; set; }
        [PrimaryKey(2), SecondaryKey("Group", Order = 2)] public ulong Id { get; set; }
        [InKeyValue(3)] public int Rank { get; set; }
        [SecondaryKey("Group")] public int Group { get; set; }
        [SecondaryKey("Tag")] public int Tag { get; set; }
        public string Text { get; set; } = "";
    }

    [BTDB.Generate]
    public interface IRowTable : IRelation<Row>
    {
        void Insert(Row row);
        void Update(Row row);
        IEnumerable<Row> FindById(ulong companyId);
        IEnumerable<Row> ListById(AdvancedEnumeratorParam<ulong> param);
        IEnumerable<Row> ListById(ulong companyId, AdvancedEnumeratorParam<ulong> param);
        IEnumerable<Row> ListByGroup(AdvancedEnumeratorParam<int> param);
        IEnumerable<Row> ListByTag(AdvancedEnumeratorParam<int> param);
    }

    public static IEnumerable<object[]> Scans() => new[]
    {
        "foreach", "FindById", "ListById ascending", "ListById descending", "ListById range",
        "ListByGroup ascending", "ListByGroup descending", "query", "query descending"
    }.Select(s => new object[] { s });

    static IEnumerable<Row> Scan(IRowTable table, string scan) => scan switch
    {
        "foreach" => table,
        "FindById" => table.FindById(2),
        "ListById ascending" => table.ListById(new(EnumerationOrder.Ascending)),
        "ListById descending" => table.ListById(new(EnumerationOrder.Descending)),
        "ListById range" => table.ListById(2, new(EnumerationOrder.Ascending, 10, KeyProposition.Excluded, 300,
            KeyProposition.Included)),
        "ListByGroup ascending" => table.ListByGroup(new(EnumerationOrder.Ascending)),
        "ListByGroup descending" => table.ListByGroup(new(EnumerationOrder.Descending)),
        "query" => table.Query<Row>().Where(r => r.CompanyId >= 2),
        "query descending" => table.Query<Row>().OrderByDescending(r => r.CompanyId).ThenByDescending(r => r.Id),
        _ => throw new ArgumentOutOfRangeException(nameof(scan))
    };

    void Fill()
    {
        using var tr = _db.StartTransaction();
        var table = tr.GetRelation<IRowTable>();
        for (ulong company = 1; company <= Companies; company++)
        for (ulong id = 1; id <= Ids; id++)
            table.Insert(new()
            {
                CompanyId = company, Id = id, Rank = 1000, Group = (int)(id % 7), Tag = (int)id, Text = "short"
            });
        tr.Commit();
    }

    void UpdateEachListedRow(string scan, Action<Row> change, Func<Row, bool> changed)
    {
        Fill();
        List<(ulong, ulong)> expected;
        using (var read = _db.StartReadOnlyTransaction())
            expected = Scan(read.GetRelation<IRowTable>(), scan).Select(r => (r.CompanyId, r.Id)).ToList();
        Assert.True(expected.Count >= 290);

        using (var tr = _db.StartTransaction())
        {
            var table = tr.GetRelation<IRowTable>();
            var listed = new List<(ulong, ulong)>();
            _created = 0;
            foreach (var row in Scan(table, scan))
            {
                listed.Add((row.CompanyId, row.Id));
                change(row);
                table.Update(row);
                Assert.Equal(listed.Count, _created); // no row is loaded before its turn
            }
            Assert.Equal(expected, listed);
            tr.Commit();
        }

        using var check = _db.StartReadOnlyTransaction();
        var rows = check.GetRelation<IRowTable>();
        Assert.Equal(Companies * Ids, rows.Count);
        Assert.Equal(expected.Order(), rows.Where(changed).Select(r => (r.CompanyId, r.Id)));
        Assert.Equal(Companies * Ids, rows.ListByTag(new(EnumerationOrder.Ascending)).Count());
    }

    [Theory]
    [MemberData(nameof(Scans))]
    public void ChangingAValueListsEveryRowOnce(string scan)
    {
        var text = new string('x', 300);
        UpdateEachListedRow(scan, r => r.Text = text, r => r.Text == text);
    }

    /// The index is not the one being enumerated.
    [Theory]
    [MemberData(nameof(Scans))]
    public void ChangingAnotherSecondaryKeyListsEveryRowOnce(string scan) =>
        UpdateEachListedRow(scan, r => r.Tag += 10_000, r => r.Tag > 10_000);

    /// An InKeyValue field is stored in the key, after the primary key fields.
    [Theory]
    [MemberData(nameof(Scans))]
    public void RaisingAnInKeyValueListsEveryRowOnce(string scan) =>
        UpdateEachListedRow(scan, r => r.Rank = 100_000, r => r.Rank == 100_000);

    [Theory]
    [MemberData(nameof(Scans))]
    public void LoweringAnInKeyValueListsEveryRowOnce(string scan) =>
        UpdateEachListedRow(scan, r => r.Rank = 1, r => r.Rank == 1);

    /// The exception: an update of the enumerated index's own field moves the row, here ahead of the enumerator.
    [Fact]
    public void ARowMovedAheadInTheEnumeratedIndexIsListedAgain()
    {
        using var tr = _db.StartTransaction();
        var table = tr.GetRelation<IRowTable>();
        for (ulong id = 1; id <= 3; id++) table.Insert(new() { CompanyId = 1, Id = id, Tag = (int)id * 10 });
        var listed = new List<ulong>();
        foreach (var row in table.ListByTag(new(EnumerationOrder.Ascending)))
        {
            listed.Add(row.Id);
            if (row.Tag != 10) continue;
            row.Tag = 25;
            table.Update(row);
        }

        Assert.Equal([1, 2, 1, 3], listed);
    }

    public class SeatsV1
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
        public int SeatsLeft { get; set; }
    }

    public interface ISeatsV1 : IRelation<SeatsV1>
    {
        void Insert(SeatsV1 item);
    }

    public class SeatsV2
    {
        public SeatsV2() => _created++;

        [PrimaryKey(1)] public ulong Id { get; set; }
        public int SeatsLeft { get; set; }
        public int Capacity { get; set; }
    }

    public interface ISeatsV2 : IRelation<SeatsV2>
    {
        void Update(SeatsV2 item);
    }

    /// An upgrade fills a new field: rows of the older version are read and stored in the new one.
    [Fact]
    public void FillingANewFieldOfOlderRowsListsEveryRowOnce()
    {
        using (var tr = _db.StartTransaction())
        {
            var table = tr.InitRelation<ISeatsV1>("Seats")(tr);
            for (ulong id = 1; id <= 1000; id++) table.Insert(new() { Id = id, SeatsLeft = (int)id });
            tr.Commit();
        }

        ReopenDb();
        using (var tr = _db.StartTransaction())
        {
            var table = tr.InitRelation<ISeatsV2>("Seats")(tr);
            var listed = 0;
            _created = 0;
            foreach (var row in table)
            {
                Assert.Equal((ulong)++listed, row.Id);
                Assert.Equal(0, row.Capacity);
                row.Capacity = Math.Max(row.SeatsLeft, 100);
                table.Update(row);
                Assert.Equal(listed, _created);
            }
            Assert.Equal(1000, listed);
            Assert.All(table, row => Assert.Equal(Math.Max(row.SeatsLeft, 100), row.Capacity));
            tr.Commit();
        }
    }
}
