using System;
using System.Collections.Generic;
using System.Linq;
using BTDB;
using BTDB.FieldHandler;
using BTDB.KVDBLayer;
using BTDB.ODBLayer;
using Xunit;
using Xunit.Abstractions;

namespace BTDBTest;

/// Changes of persisted classes which must not damage or lose what an older version stored.
public class ObjectDbUpgradeRegressionTest : ObjectDbTestBase
{
    public ObjectDbUpgradeRegressionTest(ITestOutputHelper output) : base(output)
    {
    }

    public class PlainValues
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
        public int Age { get; set; }
        public int Score { get; set; }
        public string? Name { get; set; }
    }

    [PersistedName("UpgradeMove")]
    public interface IPlainValuesTable : IRelation<PlainValues>
    {
    }

    public class AgeInKey
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
        [InKeyValue(2)] public int Age { get; set; }
        public int Score { get; set; }
        public string? Name { get; set; }
    }

    [PersistedName("UpgradeMove")]
    public interface IAgeInKeyTable : IRelation<AgeInKey>
    {
        bool UpdateById(ulong id, int age);
    }

    public class ScoreInKey
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
        public int Age { get; set; }
        [InKeyValue(2)] public int Score { get; set; }
        public string? Name { get; set; }
    }

    [PersistedName("UpgradeMove")]
    public interface IScoreInKeyTable : IRelation<ScoreInKey>
    {
    }

    public class YearsInKey
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
        [InKeyValue(2)] public int Years { get; set; }
        public int Score { get; set; }
        public string? Name { get; set; }
    }

    [PersistedName("UpgradeMove")]
    public interface IYearsInKeyTable : IRelation<YearsInKey>
    {
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ValueFieldMovedToInKeyValueKeepsFieldsStoredAfterIt(bool noEmit)
    {
        EventLayerRoundTripHelper.RunWithEmitMode(noEmit, () =>
        {
            using (var tr = _db.StartTransaction())
            {
                tr.GetRelation<IPlainValuesTable>().Upsert(new() { Id = 1, Age = 11, Score = 77, Name = "a" });
                tr.Commit();
            }

            ReopenDb();
            using var tr2 = _db.StartTransaction();
            var row = tr2.GetRelation<IAgeInKeyTable>().Single();
            Assert.Equal((11, 77, "a"), (row.Age, row.Score, row.Name));
        });
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void InKeyValueFieldMovedToValueKeepsItsContent(bool noEmit)
    {
        EventLayerRoundTripHelper.RunWithEmitMode(noEmit, () =>
        {
            using (var tr = _db.StartTransaction())
            {
                var t = tr.GetRelation<IAgeInKeyTable>();
                t.Upsert(new() { Id = 1, Age = 11, Score = 77, Name = "a" });
                t.Upsert(new() { Id = 2, Age = 22, Score = 88, Name = "b" });
                tr.Commit();
            }

            ReopenDb();
            using (var tr = _db.StartTransaction())
            {
                var t = tr.GetRelation<IPlainValuesTable>();
                Assert.Equal([(1ul, 11, 77, "a"), (2ul, 22, 88, "b")],
                    t.Select(r => (r.Id, r.Age, r.Score, r.Name!)));
                tr.Commit();
            }

            ReopenDb();
            using var tr2 = _db.StartTransaction();
            Assert.Equal([11, 22], tr2.GetRelation<IPlainValuesTable>().Select(r => r.Age));
        });
    }

    public class AgeInKeyWithMap
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
        [InKeyValue(2)] public int Age { get; set; }
        public IDictionary<int, int>? Kept { get; set; }
        public IDictionary<int, int>? Dropped { get; set; }
    }

    [PersistedName("UpgradeMany")]
    public interface IAgeInKeyWithMapTable : IRelation<AgeInKeyWithMap>
    {
    }

    public class AgeInValueWithMap
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
        [SecondaryKey("Age")] public int Age { get; set; }
        public IDictionary<int, int>? Kept { get; set; }
    }

    [PersistedName("UpgradeMany")]
    public interface IAgeInValueWithMapTable : IRelation<AgeInValueWithMap>
    {
        AgeInValueWithMap? FindByIdOrDefault(ulong id);
        IEnumerable<AgeInValueWithMap> FindByAge(int age);
        bool RemoveById(ulong id);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void InKeyValueFieldMovedToValueWorksForManyRowsAndTheirDictionaries(bool noEmit)
    {
        const int count = 3000;
        EventLayerRoundTripHelper.RunWithEmitMode(noEmit, () =>
        {
            using (var tr = _db.StartTransaction())
            {
                var t = tr.GetRelation<IAgeInKeyWithMapTable>();
                for (var i = 0; i < count; i++)
                    t.Upsert(new()
                    {
                        Id = (ulong)i * 100, Age = i * 7, Kept = new Dictionary<int, int> { [i] = 1 },
                        Dropped = new Dictionary<int, int> { [i] = 2 }
                    });
                tr.Commit();
            }

            ReopenDb();
            using (var tr = _db.StartTransaction())
            {
                var t = tr.GetRelation<IAgeInValueWithMapTable>();
                Assert.Equal(count, t.Count);
                for (var i = 0; i < count; i++)
                {
                    var row = t.FindByIdOrDefault((ulong)i * 100);
                    Assert.NotNull(row);
                    Assert.Equal(i * 7, row.Age);
                    Assert.Equal(1, row.Kept![i]);
                    Assert.Equal((ulong)i * 100, Assert.Single(t.FindByAge(i * 7)).Id);
                }

                tr.Commit();
            }

            using (var tr = _db.StartTransaction())
            {
                var t = tr.GetRelation<IAgeInValueWithMapTable>();
                for (var i = 0; i < count; i++) Assert.True(t.RemoveById((ulong)i * 100));
                // Neither rows nor kept nor dropped dictionaries leave anything behind
                using var cursor = tr.KeyValueDBTransaction.CreateCursor();
                Assert.Equal(0, cursor.GetKeyValueCount(ObjectDB.AllDictionariesPrefix));
                Assert.Equal(0, cursor.GetKeyValueCount(ObjectDB.AllRelationsPKPrefix));
                Assert.Equal(0, cursor.GetKeyValueCount(ObjectDB.AllRelationsSKPrefix));
            }
        });
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void SwappingWhichFieldIsInKeyValueKeepsBoth(bool noEmit)
    {
        EventLayerRoundTripHelper.RunWithEmitMode(noEmit, () =>
        {
            using (var tr = _db.StartTransaction())
            {
                tr.GetRelation<IAgeInKeyTable>().Upsert(new() { Id = 1, Age = 11, Score = 77, Name = "a" });
                tr.Commit();
            }

            ReopenDb();
            using var tr2 = _db.StartTransaction();
            var row = tr2.GetRelation<IScoreInKeyTable>().Single();
            Assert.Equal((11, 77, "a"), (row.Age, row.Score, row.Name));
        });
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void RenamedInKeyValueFieldKeepsItsContent(bool noEmit)
    {
        EventLayerRoundTripHelper.RunWithEmitMode(noEmit, () =>
        {
            using (var tr = _db.StartTransaction())
            {
                tr.GetRelation<IAgeInKeyTable>().Upsert(new() { Id = 1, Age = 11, Score = 77, Name = "a" });
                tr.Commit();
            }

            ReopenDb();
            using var tr2 = _db.StartTransaction();
            var row = tr2.GetRelation<IYearsInKeyTable>().Single();
            Assert.Equal((11, 77, "a"), (row.Years, row.Score, row.Name));
        });
    }

    public class LazyDictionary
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
        public IDictionary<int, int>? Map { get; set; }
    }

    [PersistedName("UpgradeDictionary")]
    public interface ILazyDictionaryTable : IRelation<LazyDictionary>
    {
    }

    public class EagerDictionary
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
        // No class may declare IDictionary<int, ushort>, otherwise its metadata would exist
        public Dictionary<int, ushort>? Map { get; set; }
    }

    [PersistedName("UpgradeDictionary")]
    public interface IEagerDictionaryTable : IRelation<EagerDictionary>
    {
    }

    public class LazyNested
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
        public IDictionary<int, IDictionary<int, sbyte>>? Map { get; set; }
    }

    public class EagerNested
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
        public Dictionary<int, Dictionary<int, short>>? Map { get; set; }
    }

    [PersistedName("UpgradeNested")]
    public interface ILazyNestedTable : IRelation<LazyNested>
    {
    }

    [PersistedName("UpgradeNested")]
    public interface IEagerNestedTable : IRelation<EagerNested>
    {
    }

    public class LazySet
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
        public IOrderedSet<int>? Set { get; set; }
    }

    [PersistedName("UpgradeSet")]
    public interface ILazySetTable : IRelation<LazySet>
    {
    }

    public class EagerSet
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
        // No class may declare IOrderedSet<ushort>, otherwise its metadata would exist
        public HashSet<ushort>? Set { get; set; }
    }

    [PersistedName("UpgradeSet")]
    public interface IEagerSetTable : IRelation<EagerSet>
    {
    }

    [Fact]
    public void LazyDictionaryChangedToDictionaryOfOtherwiseUnknownTypesKeepsItsContent()
    {
        using (var tr = _db.StartTransaction())
        {
            var t = tr.GetRelation<ILazyDictionaryTable>();
            t.Upsert(new() { Id = 1, Map = new Dictionary<int, int> { [1] = 10, [2] = 20 } });
            tr.Commit();
        }

        ReopenDb();
        using var tr2 = _db.StartTransaction();
        var row = tr2.GetRelation<IEagerDictionaryTable>().Single();
        Assert.NotNull(row.Map);
        Assert.Equal([(1, (ushort)10), (2, (ushort)20)], row.Map.OrderBy(p => p.Key).Select(p => (p.Key, p.Value)));
    }

    [Fact]
    public void NestedLazyDictionariesChangedToDictionariesKeepTheirContent()
    {
        using (var tr = _db.StartTransaction())
        {
            tr.GetRelation<ILazyNestedTable>().Upsert(new()
            {
                Id = 1,
                Map = new Dictionary<int, IDictionary<int, sbyte>>
                    { [1] = new Dictionary<int, sbyte> { [2] = 3 }, [4] = new Dictionary<int, sbyte> { [5] = 6 } }
            });
            tr.Commit();
        }

        ReopenDb();
        using var tr2 = _db.StartTransaction();
        var row = tr2.GetRelation<IEagerNestedTable>().Single();
        Assert.NotNull(row.Map);
        Assert.Equal(3, row.Map[1][2]);
        Assert.Equal(6, row.Map[4][5]);
    }

    [Fact]
    public void LazySetChangedToHashSetOfOtherwiseUnknownTypesKeepsItsContent()
    {
        using (var tr = _db.StartTransaction())
        {
            var t = tr.GetRelation<ILazySetTable>();
            var row = new LazySet { Id = 1 };
            t.Upsert(row);
            row = t.Single();
            row.Set!.Add(5);
            row.Set.Add(7);
            t.Upsert(row);
            tr.Commit();
        }

        ReopenDb();
        using var tr2 = _db.StartTransaction();
        var loaded = tr2.GetRelation<IEagerSetTable>().Single();
        Assert.NotNull(loaded.Set);
        Assert.Equal([(ushort)5, (ushort)7], loaded.Set.OrderBy(v => v));
    }

    public class TextInsteadOfMap
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
        public string? Map { get; set; }
    }

    [PersistedName("UpgradeIncompatible")]
    public interface ITextInsteadOfMapTable : IRelation<TextInsteadOfMap>
    {
    }

    [PersistedName("UpgradeIncompatible")]
    public interface IMapInsteadOfTextTable : IRelation<LazyDictionary>
    {
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void DictionaryReplacingIncompatibleFieldIsInitialized(bool noEmit)
    {
        EventLayerRoundTripHelper.RunWithEmitMode(noEmit, () =>
        {
            using (var tr = _db.StartTransaction())
            {
                tr.GetRelation<ITextInsteadOfMapTable>().Upsert(new() { Id = 1, Map = "text" });
                tr.Commit();
            }

            ReopenDb(new DBOptions().WithoutAutoRegistration());
            using var tr2 = _db.StartTransaction();
            var t = tr2.GetRelation<IMapInsteadOfTextTable>();
            var row = t.Single();
            Assert.NotNull(row.Map);
            row.Map[1] = 2;
            t.Upsert(row);
            Assert.Equal(2, t.Single().Map![1]);
        });
    }

    // The getters call this, because a getter just returning a field is replaced by direct access to that field
    static T Read<T>(T value) => value;

    public class LargeAccessorValues
    {
        Guid? _guid;
        decimal? _money;
        (string, int, int) _tuple;

        [PrimaryKey(1)] public ulong Id { get; set; }

        public Guid? Guid
        {
            get => Read(_guid);
            set => _guid = value;
        }

        public decimal? Money
        {
            get => Read(_money);
            set => _money = value;
        }

        public (string, int, int) Tuple
        {
            get => Read(_tuple);
            set => _tuple = value;
        }

        public string? After { get; set; }
    }

    public interface ILargeAccessorValuesTable : IRelation<LargeAccessorValues>
    {
    }

    [Generate]
    public class LargeAccessorSingleton
    {
        Guid? _guid;
        decimal? _money;
        (string, int, int) _tuple;

        public Guid? Guid
        {
            get => Read(_guid);
            set => _guid = value;
        }

        public decimal? Money
        {
            get => Read(_money);
            set => _money = value;
        }

        public (string, int, int) Tuple
        {
            get => Read(_tuple);
            set => _tuple = value;
        }

        public string? After { get; set; }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void LargeValuesBehindHandWrittenAccessorsRoundTripInRelation(bool noEmit)
    {
        EventLayerRoundTripHelper.RunWithEmitMode(noEmit, () =>
        {
            var guid = new Guid(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11);
            using (var tr = _db.StartTransaction())
            {
                tr.GetRelation<ILargeAccessorValuesTable>().Upsert(new()
                    { Id = 1, Guid = guid, Money = 12.5m, Tuple = ("t", 1, 2), After = "after" });
                tr.Commit();
            }

            ReopenDb();
            using var tr2 = _db.StartTransaction();
            var row = tr2.GetRelation<ILargeAccessorValuesTable>().Single();
            Assert.Equal((guid, 12.5m, ("t", 1, 2), "after"), (row.Guid, row.Money, row.Tuple, row.After));
        });
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void LargeValuesBehindHandWrittenAccessorsRoundTripInSingleton(bool noEmit)
    {
        EventLayerRoundTripHelper.RunWithEmitMode(noEmit, () =>
        {
            var guid = new Guid(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11);
            using (var tr = _db.StartTransaction())
            {
                var single = tr.Singleton<LargeAccessorSingleton>();
                single.Guid = guid;
                single.Money = 12.5m;
                single.Tuple = ("t", 1, 2);
                single.After = "after";
                tr.Store(single);
                tr.Commit();
            }

            ReopenDb();
            using var tr2 = _db.StartTransaction();
            var row = tr2.Singleton<LargeAccessorSingleton>();
            Assert.Equal((guid, 12.5m, ("t", 1, 2), "after"), (row.Guid, row.Money, row.Tuple, row.After));
        });
    }
}
