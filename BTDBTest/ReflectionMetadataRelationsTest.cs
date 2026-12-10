#pragma warning disable CS8620 // Params ReadOnlySpan<string> nullability warnings for direct arguments.

using System;
using BTDB.ODBLayer;
using BTDB.Serialization;
using Xunit;

namespace BTDBTest.RelationDiscovery
{
    public class RootItem
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
    }

    public interface IRootItemTable : IRelation<RootItem>;
}

namespace BTDBTest.RelationDiscovery.Sub
{
    public class SubItem
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
    }

    public interface ISubItemTable : IRelation<SubItem>;
}

namespace BTDBTest.RelationDiscoveryExtra
{
    public class ExtraItem
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
    }

    public interface IExtraItemTable : IRelation<ExtraItem>;
}

namespace BTDBTest.RelationDiscoveryOther
{
    public class OtherItem
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
    }

    public interface IOtherItemTable : IRelation<OtherItem>;
}

namespace BTDBTest
{
    public class ReflectionMetadataRelationsTest
    {
        [Fact]
        public void FindRelationTypesReturnsAllRegisteredRelationsSorted()
        {
            var all = ReflectionMetadata.FindRelationTypes();
            Assert.Contains(typeof(RelationDiscovery.IRootItemTable), all);
            Assert.Contains(typeof(RelationDiscovery.Sub.ISubItemTable), all);
            Assert.Contains(typeof(RelationDiscoveryExtra.IExtraItemTable), all);
            Assert.Contains(typeof(RelationDiscoveryOther.IOtherItemTable), all);
            for (var i = 1; i < all.Length; i++)
                Assert.True(StringComparer.Ordinal.Compare(all[i - 1].FullName, all[i].FullName) < 0);
        }

        [Fact]
        public void FindRelationTypesFiltersByExactAndSubNamespacesWithoutMatchingSiblingPrefix()
        {
            var found = ReflectionMetadata.FindRelationTypes("BTDBTest.RelationDiscovery");
            Assert.Equal([typeof(RelationDiscovery.IRootItemTable), typeof(RelationDiscovery.Sub.ISubItemTable)], found);

            var trailingDot = ReflectionMetadata.FindRelationTypes("BTDBTest.RelationDiscovery.");
            Assert.Equal(found, trailingDot);
        }

        [Fact]
        public void FindRelationTypesSupportsMultipleNamespaces()
        {
            var found = ReflectionMetadata.FindRelationTypes("BTDBTest.RelationDiscovery.Sub", "BTDBTest.RelationDiscoveryOther");
            Assert.Equal([typeof(RelationDiscovery.Sub.ISubItemTable), typeof(RelationDiscoveryOther.IOtherItemTable)], found);
        }

        [Fact]
        public void FindRelationTypesRejectsNullNamespace()
        {
            Assert.Throws<ArgumentNullException>(() => ReflectionMetadata.FindRelationTypes(new string?[] { null }!));
        }
    }
}
