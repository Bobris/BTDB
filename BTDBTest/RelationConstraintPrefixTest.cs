using System;
using System.Collections.Generic;
using System.Linq;
using BTDB.ODBLayer;
using Xunit;
using Xunit.Abstractions;

namespace BTDBTest;

public class RelationConstraintPrefixTest : ObjectDbTestBase
{
    public RelationConstraintPrefixTest(ITestOutputHelper output) : base(output)
    {
    }

    public class Expiring
    {
        [PrimaryKey(1)] public DateTime? Until { get; set; }
        [PrimaryKey(2)] public string Name { get; set; } = "";
    }

    public interface IExpiringTable : IRelation<Expiring>
    {
        (ulong Count, ulong KeySizes, ulong ValueSizes) RemoveWithSizesById(Constraint<DateTime?> until);
    }

    public class Named
    {
        [PrimaryKey(1)] public string Name { get; set; } = "";
        [PrimaryKey(2)] public ulong Id { get; set; }
    }

    public interface INamedTable : IRelation<Named>
    {
        (ulong Count, ulong KeySizes, ulong ValueSizes) RemoveWithSizesById(Constraint<string> name);
    }

    static DateTime Day(int day) => new(2024, 1, day, 0, 0, 0, DateTimeKind.Utc);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void RemoveWithSizesRefusesConstraintWhosePrefixMatchesMore(bool noEmit)
    {
        EventLayerRoundTripHelper.RunWithEmitMode(noEmit, () =>
        {
            using var tr = _db.StartTransaction();
            var expiring = tr.GetRelation<IExpiringTable>();
            for (var i = 1; i <= 10; i++) expiring.Upsert(new() { Until = Day(i), Name = "n" });
            Assert.Throws<NotSupportedException>(() =>
                expiring.RemoveWithSizesById(Constraint.NullableDateTime.UpTo(Day(4))));
            Assert.Equal(10, expiring.Count);

            var named = tr.GetRelation<INamedTable>();
            named.Upsert(new() { Name = "a", Id = 1 });
            named.Upsert(new() { Name = "a", Id = 2 });
            named.Upsert(new() { Name = "a\U0001F600", Id = 3 });
            Assert.Throws<NotSupportedException>(() =>
                named.RemoveWithSizesById(Constraint.First(Constraint.String.Exact("a"))));
            // The high surrogate alone cannot be searched by key prefix
            Assert.Throws<NotSupportedException>(() =>
                named.RemoveWithSizesById(Constraint.String.StartsWith("a\uD83D")));
            Assert.Equal(3, named.Count);
            Assert.Equal(3ul, named.RemoveWithSizesById(Constraint.String.StartsWith("a")).Count);
        });
    }

    public class Session
    {
        [PrimaryKey(1)] public ulong TenantId { get; set; }
        [PrimaryKey(2)] public ulong Id { get; set; }
        [InKeyValue(3)] public ulong LastAccess { get; set; }
    }

    public interface ISessionTable : IRelation<Session>
    {
        ulong GatherById(ICollection<Session> target, long skip, long take, Constraint<ulong> tenantId);

        ulong GatherById(ICollection<Session> target, long skip, long take, Constraint<ulong> tenantId,
            IOrderer[] orderers);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void GatherByPartOfKeyBeforeInKeyValueWorks(bool noEmit)
    {
        EventLayerRoundTripHelper.RunWithEmitMode(noEmit, () =>
        {
            using var tr = _db.StartTransaction();
            var t = tr.GetRelation<ISessionTable>();
            for (var i = 0ul; i < 6; i++) t.Upsert(new() { TenantId = i % 2, Id = i, LastAccess = 10 - i });

            var target = new List<Session>();
            Assert.Equal(3ul, t.GatherById(target, 0, 100, Constraint.Unsigned.Exact(1)));
            Assert.Equal([1ul, 3, 5], target.Select(s => s.Id));

            target.Clear();
            Assert.Equal(6ul, t.GatherById(target, 1, 2, Constraint<ulong>.Any));
            Assert.Equal([2ul, 4], target.Select(s => s.Id));

            target.Clear();
            Assert.Equal(3ul, t.GatherById(target, 0, 100, Constraint.Unsigned.Exact(1),
                [Orderer.Ascending((Session s) => s.LastAccess)]));
            Assert.Equal([5ul, 3, 1], target.Select(s => s.Id));
        });
    }
}
