using System;
using System.Collections.Generic;
using System.Linq;
using BTDB.ODBLayer;
using Xunit;
using Xunit.Abstractions;

namespace BTDBTest;

public class RelationInsertTest(ITestOutputHelper output) : ObjectDbTestBase(output)
{
    [BTDB.Generate]
    public class Row
    {
        [PrimaryKey(1)] public int Id { get; set; }
        [SecondaryKey("Group")] public int Group { get; set; }
        [NotStored] public Action? OnRead { get; set; }

        public string Value
        {
            get
            {
                OnRead?.Invoke();
                return field;
            }
            set;
        } = "";
    }

    public interface IRows : IRelation<Row>
    {
        bool Insert(Row row);
        Row FindById(int id);
        IEnumerable<Row> FindByGroup(int group);
    }

    [Fact]
    public void InsertOnEitherSideOfALeafAndAcrossSplitsKeepsBothIndexesInOrder()
    {
        const int count = 2048;
        var ids = Enumerable.Range(0, count).ToArray();
        new Random(42).Shuffle(ids);
        using (var tr = _db.StartTransaction())
        {
            var rows = tr.GetRelation<IRows>();
            foreach (var id in ids)
                Assert.True(rows.Insert(new Row { Id = id, Group = id % 3, Value = id.ToString() }));
            tr.Commit();
        }

        using var read = _db.StartReadOnlyTransaction();
        var stored = read.GetRelation<IRows>();
        Assert.Equal(Enumerable.Range(0, count), stored.Select(row => row.Id));
        for (var group = 0; group < 3; group++)
            Assert.Equal(Enumerable.Range(0, count).Where(i => i % 3 == group), stored.FindByGroup(group).Select(r => r.Id));
        foreach (var id in ids) Assert.Equal(id.ToString(), stored.FindById(id).Value);
    }

    [Fact]
    public void DuplicateDoesNotSerializeTheValueOrStartWriting()
    {
        using (var tr = _db.StartTransaction())
        {
            Assert.True(tr.GetRelation<IRows>().Insert(new Row { Id = 1, Group = 1, Value = "first" }));
            tr.Commit();
        }

        using var read = _db.StartReadOnlyTransaction();
        var rows = read.GetRelation<IRows>();
        Assert.False(rows.Insert(new Row { Id = 1, Group = 2, OnRead = () => throw new Exception("Duplicate value read") }));
        Assert.False(read.KeyValueDBTransaction.IsWriting());
        Assert.Equal("first", rows.FindById(1).Value);
        Assert.Empty(rows.FindByGroup(2));
    }

    [BTDB.Generate]
    public class VersionedRow
    {
        [PrimaryKey(1)] public int Id { get; set; }
        [InKeyValue(2)] public int Version { get; set; }
    }

    public interface IVersions : IRelation<VersionedRow>
    {
        bool Insert(VersionedRow row);
    }

    [Fact]
    public void InKeyValueSuffixDoesNotMakeADuplicateUnique()
    {
        using var tr = _db.StartTransaction();
        var rows = tr.GetRelation<IVersions>();
        Assert.True(rows.Insert(new VersionedRow { Id = 1, Version = 1 }));
        Assert.False(rows.Insert(new VersionedRow { Id = 1, Version = 2 }));
        Assert.Equal(1, Assert.Single(rows).Version);
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public void NestedInsertDuringValueSerializationRechecksTheKey(int nestedId)
    {
        using var tr = _db.StartTransaction();
        var rows = tr.GetRelation<IRows>();
        Assert.True(rows.Insert(new Row { Id = 1 }));
        var inserted = rows.Insert(new Row
        {
            Id = 2, Group = 1, Value = "outer",
            OnRead = () => Assert.True(rows.Insert(new Row { Id = nestedId, Group = 2, Value = "inner" }))
        });

        Assert.Equal(nestedId != 2, inserted);
        Assert.Equal("inner", rows.FindById(nestedId).Value);
        Assert.Equal(nestedId, Assert.Single(rows.FindByGroup(2)).Id);
        if (inserted)
            Assert.Equal("outer", Assert.Single(rows.FindByGroup(1)).Value);
        else
            Assert.Empty(rows.FindByGroup(1));
    }
}
