using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using BTDB;
using BTDB.Bon;
using BTDB.Serialization;
using BTDB.StreamLayer;
using Xunit;

namespace BTDBTest.SerializationTests;

/// Crafted Bon whose containers are pointed to more than once would expand exponentially with their nesting: 115 bytes
/// took 400 MB. The builder never writes such, so deserialization and dumping refuse it.
public class BonSharedContainerTest
{
    [Generate]
    public class SharedNode
    {
        public SharedNode? Left { get; set; }
        public SharedNode? Right { get; set; }
    }

    static ulong WriteText(ref MemWriter writer, ReadOnlySpan<byte> text)
    {
        var offset = (ulong)writer.GetCurrentPosition();
        writer.WriteVUInt32((uint)text.Length);
        writer.WriteBlock(text);
        return offset;
    }

    // Every level is a container holding two pointers to the level below it.
    static byte[] Nested(byte pointerCode, int levels)
    {
        var writer = new MemWriter();
        var keysOffset = 0ul;
        if (pointerCode is Helpers.CodeObjectPtr or Helpers.CodeClassPtr)
        {
            var name = WriteText(ref writer, System.Text.Encoding.UTF8.GetBytes(
                ReflectionMetadata.FindByType(typeof(SharedNode))!.TruePersistedName));
            var left = WriteText(ref writer, "Left"u8);
            var right = WriteText(ref writer, "Right"u8);
            keysOffset = (ulong)writer.GetCurrentPosition();
            writer.WriteVUInt32(2);
            if (pointerCode == Helpers.CodeClassPtr) writer.WriteVUInt64(name);
            writer.WriteVUInt64(left);
            writer.WriteVUInt64(right);
        }

        var previous = 0ul;
        for (var level = 0; level <= levels; level++)
        {
            var offset = (ulong)writer.GetCurrentPosition();
            if (keysOffset != 0) writer.WriteVUInt64(keysOffset);
            else writer.WriteVUInt32(pointerCode == Helpers.CodeDictionaryPtr ? 1u : 2u);
            for (var i = 0; i < 2; i++)
            {
                if (level == 0)
                {
                    writer.WriteUInt8(Helpers.CodeNull);
                    continue;
                }

                writer.WriteUInt8(pointerCode);
                writer.WriteVUInt64(previous);
            }

            previous = offset;
        }

        var root = writer.GetCurrentPosition();
        writer.WriteUInt8(pointerCode);
        writer.WriteVUInt64(previous);
        writer.WriteUInt8((byte)(writer.GetCurrentPosition() - root));
        return writer.GetSpan().ToArray();
    }

    public static TheoryData<byte> PointerCodes() =>
        [Helpers.CodeArrayPtr, Helpers.CodeTuplePtr, Helpers.CodeDictionaryPtr, Helpers.CodeObjectPtr, Helpers.CodeClassPtr];

    static object? Deserialize(byte[] data)
    {
        var bon = new Bon(data);
        return BonSerializerFactory.Deserialize(ref bon);
    }

    [Theory]
    [MemberData(nameof(PointerCodes))]
    public void SharedContainersAreRejected(byte pointerCode)
    {
        var data = Nested(pointerCode, 16);
        Assert.True(data.Length < 250);
        Assert.Throws<InvalidDataException>(() => Deserialize(data));
        Assert.Throws<InvalidDataException>(() => new Bon(data).DumpToJson());
    }

    // Shows that the crafted data above are otherwise well formed.
    [Theory]
    [MemberData(nameof(PointerCodes))]
    public void OneLevelOfCraftedContainersIsReadable(byte pointerCode)
    {
        var data = Nested(pointerCode, 0);
        Assert.NotNull(Deserialize(data));
        Assert.NotEmpty(new Bon(data).DumpToJson());
    }

    [Theory]
    [InlineData(1)]
    [InlineData(32)]
    [InlineData(33)]
    [InlineData(10_000)]
    public void ValidBonWithSmallestItemsIsAccepted(int count)
    {
        var builder = new BonBuilder();
        builder.StartArray();
        for (var nested = 0; nested < 3; nested++)
        {
            builder.StartArray();
            for (var i = 0; i < count; i++) builder.WriteNull();
            builder.FinishArray();
            builder.StartDictionary();
            for (var i = 0; i < count; i++)
            {
                builder.Write(i % 2 == 0);
                builder.WriteNull();
            }

            builder.FinishDictionary();
        }

        builder.FinishArray();
        var data = builder.FinishAsMemory().ToArray();
        var bon = new Bon(data);
        // Dumping does not take from what can be deserialized afterwards, nor from another dump
        Assert.Equal(bon.DumpToJson(), new Bon(data).DumpToJson());
        var items = Assert.IsType<object?[]>(Deserialize(data));
        Assert.Equal(6, items.Length);
        Assert.Equal(count, Assert.IsType<object?[]>(items[4]).Length);
        Assert.Equal(Math.Min(count, 2), Assert.IsType<Dictionary<object, object?>>(items[5]).Count);
    }

    [Fact]
    public void LimitingItemsDoesNotAllocate()
    {
        var builder = new BonBuilder();
        builder.WriteNull();
        var original = new Bon(builder.FinishAsMemory());
        using var json = new System.Text.Json.Utf8JsonWriter(Stream.Null);
        for (var round = 0; round < 2; round++)
        {
            json.Reset();
            var toDeserialize = original;
            var toDump = original;
            var before = GC.GetAllocatedBytesForCurrentThread();
            var value = BonSerializerFactory.Deserialize(ref toDeserialize);
            toDump.DumpToJson(json);
            var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            Assert.Null(value);
            // The first round can allocate in static constructors and the buffer of the JSON writer
            if (round > 0) Assert.Equal(0, allocated);
        }
    }

    [Fact]
    public void ContainerCanBeReadRepeatedly()
    {
        var builder = new BonBuilder();
        BonSerializerFactory.Serialize(ref builder, new List<object?> { new List<object?> { 1L, 2L, 3L } });
        var original = new Bon(builder.FinishAsMemory());
        for (var round = 0; round < 100; round++)
        {
            var bon = original;
            Assert.True(bon.TryGetArray(out var outer));
            Assert.True(outer.TryGet(0, out var item));
            var copy = item;
            Assert.NotEmpty(copy.DumpToJson());
            Assert.Equal([1ul, 2ul, 3ul],
                Assert.IsType<object?[]>(BonSerializerFactory.Deserialize(ref item)).Select(Convert.ToUInt64));
            Assert.True(item.Eof);
        }
    }
}
