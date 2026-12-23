using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using BTDB.IL;
using BTDB.KVDBLayer;
using BTDB.ODBLayer;

namespace BTDB.Serialization;

// Helper class for getting offset of field in object
public sealed class RawData
{
    public byte Data;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ref byte Ref(object? @object)
    {
        return ref Unsafe.SubtractByteOffset(ref Unsafe.As<RawData>(@object)!.Data, Unsafe.SizeOf<object>());
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ref byte Ref(object? @object, uint offset)
    {
        return ref Unsafe.AddByteOffset(ref Ref(@object), offset);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static uint CalcOffset<T>(object @object, ref T field)
    {
        return (uint)Unsafe.ByteOffset(ref Ref(@object), ref Unsafe.As<T, byte>(ref field));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void SetMethodTable(object @object, Type type)
    {
        Unsafe.As<byte, nint>(ref Ref(@object)) = type.TypeHandle.Value;
    }

    // NativeAOT keeps an element type in bits 26-30 of the flags where CoreCLR keeps the type's category and
    // instantiation bits; the component size, base size, component size flag and GC pointers flag agree.
    static readonly bool NativeAotLayout = MethodTableOf(typeof(string)).NativeAotElementType == 20;

    [StructLayout(LayoutKind.Explicit)]
    public struct MethodTable
    {
        [FieldOffset(0)] public ushort ComponentSize;
        [FieldOffset(0)] public uint Flags;
        [FieldOffset(4)] public uint BaseSize;
        // CoreCLR layout only, as are the flags below without a NativeAOT branch.
        [FieldOffset(14)] public ushort InterfaceCount;
        [FieldOffset(16)] public unsafe MethodTable* ParentMethodTable;
        [FieldOffset(48)] public unsafe void* ElementType;
        [FieldOffset(56)] public unsafe MethodTable** InterfaceMap;

        public bool HasComponentSize => (this.Flags & 2147483648U) > 0U;

        public bool ContainsGCPointers => (this.Flags & 16777216U) > 0U;

        public bool NonTrivialInterfaceCast => (this.Flags & 1080819712U) > 0U;

        public bool HasTypeEquivalence => (this.Flags & 33554432U) > 0U;

        public bool HasDefaultConstructor => ((int)this.Flags & -2147483136) == 512;

        public bool IsMultiDimensionalArray
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => BaseSize > 3 * 8;
        }

        public int MultiDimensionalArrayRank
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => (int)((BaseSize - 3 * 8) / 8U);
        }

        // Primitives (2-15), structs (16) and nullables (18); enums carry their underlying primitive.
        public bool IsValueType => NativeAotLayout
            ? NativeAotElementType is >= 2 and <= 18
            : ((int)Flags & 786432) == 262144;

        public bool IsNullable => NativeAotLayout ? NativeAotElementType == 18 : ((int)Flags & 983040) == 327680;

        public bool HasInstantiation
        {
            get => NativeAotLayout
                ? (Flags & NativeAotIsGeneric) != 0 && !IsGenericTypeDefinition
                : ((int)this.Flags & int.MinValue) == 0 && (this.Flags & 48U) > 0U;
        }

        public bool IsGenericTypeDefinition => NativeAotLayout
            ? (Flags & NativeAotKindMask) == NativeAotGenericTypeDefinitionKind
            : ((int)this.Flags & -2147483600) == 48;

        public bool IsConstructedGenericType
        {
            get
            {
                if (NativeAotLayout) return HasInstantiation;
                uint num = this.Flags & 2147483696U;
                return num is 16U or 32U;
            }
        }

        const uint NativeAotKindMask = 0x00030000;
        const uint NativeAotGenericTypeDefinitionKind = 0x00030000;
        const uint NativeAotIsGeneric = 0x02000000;

        internal uint NativeAotElementType => (Flags >> 26) & 0x1F;
    }

    public static unsafe ref readonly MethodTable MethodTableRef(object @object)
    {
        return ref *(MethodTable*)Unsafe.As<byte, nint>(ref Ref(@object));
    }

    public static unsafe ref readonly MethodTable MethodTableOf(Type type)
    {
        return ref *(MethodTable*)type.TypeHandle.Value;
    }

    // Array returned could have more items than are actually in the list
    public static ref object[] ListItems(List<object> @this)
    {
        return ref Unsafe.As<byte, object[]>(ref Ref(@this, (uint)Unsafe.SizeOf<object>()));
    }

    public static ref HashSetEntry[] HashSetEntries(HashSet<object> @this)
    {
        return ref Unsafe.As<byte, HashSetEntry[]>(ref Ref(@this, 2 * (uint)Unsafe.SizeOf<object>()));
    }

    public struct HashSetEntry
    {
        public int HashCode;
        public int Next;
        public byte Value;
    }

    public static (uint OffsetNext, uint Offset, uint Size) GetHashSetEntriesLayout(Type memberType)
    {
        if (!memberType.IsValueType)
        {
            return (12, 0, 16);
        }

        if (ReflectionMetadata.FindCollectionByElementType(memberType) is { } metadata)
        {
            return (metadata.OffsetNext, metadata.OffsetKey, metadata.SizeOfEntry);
        }

        throw new BTDBException("Cannot find metadata for Collection<" + memberType.ToSimpleName() + ">");
    }

    public static (uint OffsetNext, uint OffsetKey, uint OffsetValue, uint Size) GetDictionaryEntriesLayout(
        Type keyType, Type valueType)
    {
        if (!keyType.IsValueType && !valueType.IsValueType)
        {
            return (20, 0, 8, 24);
        }

        var type1 = typeof(Dictionary<,>).MakeGenericType(keyType, valueType);
        if (ReflectionMetadata.FindCollectionByType(type1) is { } metadata)
        {
            return (metadata.OffsetNext, metadata.OffsetKey, metadata.OffsetValue, metadata.SizeOfEntry);
        }

        var type2 = typeof(IDictionary<,>).MakeGenericType(keyType, valueType);
        if (ReflectionMetadata.FindCollectionByType(type2) is { } metadata2)
        {
            return (metadata2.OffsetNext, metadata2.OffsetKey, metadata2.OffsetValue, metadata2.SizeOfEntry);
        }

        var type3 = typeof(IOrderedDictionary<,>).MakeGenericType(keyType, valueType);
        if (ReflectionMetadata.FindCollectionByType(type3) is { } metadata3)
        {
            return (metadata3.OffsetNext, metadata3.OffsetKey, metadata3.OffsetValue, metadata3.SizeOfEntry);
        }

        if (RuntimeFeature.IsDynamicCodeSupported)
        {
            var offsets = (uint[])typeof(DictionaryEntryLayout<,>).MakeGenericType(keyType, valueType)
                .GetMethod("Offsets")!.Invoke(null, null)!;
            return (offsets[0], offsets[1], offsets[2], offsets[3]);
        }

        throw new BTDBException("Cannot find metadata for Dictionary<" + keyType.ToSimpleName() + ", " +
                                valueType.ToSimpleName() + ">");
    }

    public static bool IsRefOrContainsRef(Type type)
    {
        return !type.IsValueType || MethodTableOf(type).ContainsGCPointers;
    }

    public static uint CombineAlign(uint align1, uint align2)
    {
        return align1 > align2 ? align1 : align2;
    }

    public static uint Align(uint size, uint align)
    {
        return (size + align - 1) & ~(align - 1);
    }

    public static (uint Size, uint Align) GetSizeAndAlign(Type type)
    {
        if (!type.IsValueType)
        {
            return ((uint)Unsafe.SizeOf<object>(), (uint)Unsafe.SizeOf<object>());
        }

        if (type.IsEnum)
        {
            type = Enum.GetUnderlyingType(type);
        }

        if (Nullable.GetUnderlyingType(type) is { } underlyingType)
        {
            var res = GetSizeAndAlign(underlyingType);
            return (Align(1, res.Align) + res.Size, res.Align);
        }

        if (type.SpecializationOf(typeof(KeyValuePair<,>)) is { } kvpType)
        {
            var arguments = kvpType.GetGenericArguments();
            var keySizeAlign = GetSizeAndAlign(arguments[0]);
            var valueSizeAlign = GetSizeAndAlign(arguments[1]);
            return Combine(keySizeAlign, valueSizeAlign);
        }

        // ValueTuple has automatic layout, which the combination below only approximates; measure it where possible.
        if (!RuntimeFeature.IsDynamicCodeSupported && type.SpecializationOf(typeof(ValueTuple<,>)) is { } vt2Type)
        {
            var arguments = vt2Type.GetGenericArguments();
            return Combine(GetSizeAndAlign(arguments[0]), GetSizeAndAlign(arguments[1]));
        }

        if (!RuntimeFeature.IsDynamicCodeSupported && type.SpecializationOf(typeof(ValueTuple<,,>)) is { } vt3Type)
        {
            var arguments = vt3Type.GetGenericArguments();
            return Combine(GetSizeAndAlign(arguments[0]), GetSizeAndAlign(arguments[1]), GetSizeAndAlign(arguments[2]));
        }

        if (type == typeof(decimal))
        {
            return (16, 8);
        }

        if (type == typeof(long) || type == typeof(ulong) || type == typeof(double))
        {
            return (8, 8);
        }

        if (type == typeof(int) || type == typeof(uint) || type == typeof(float))
        {
            return (4, 4);
        }

        if (type == typeof(short) || type == typeof(ushort) || type == typeof(char) || type == typeof(Half))
        {
            return (2, 2);
        }

        if (type == typeof(byte) || type == typeof(sbyte) || type == typeof(bool))
        {
            return (1, 1);
        }

        if (type == typeof(Guid))
        {
            return (16, 4);
        }

        var size = (uint)RuntimeHelpers.SizeOf(type.TypeHandle);
        // Nullable<T> stores its value right after HasValue at the alignment of T, and its size is a multiple of it
        return (size, NullableAlignment(type, size));
    }

    static uint NullableAlignment(Type type, uint size)
    {
        try
        {
            return (uint)RuntimeHelpers.SizeOf(typeof(Nullable<>).MakeGenericType(type).TypeHandle) - size;
        }
        catch (NotSupportedException)
        {
            // NativeAOT compiled no T?, so no nullable layout depends on it: the largest alignment dividing the size.
            var alignment = 8u;
            while (size % alignment != 0) alignment /= 2;
            return alignment;
        }
    }

    public static int GetArrayLength(ref byte array)
    {
        return Unsafe.As<byte, Array>(ref array).Length;
    }

    public static void BuildListOutOfArray(ref byte array, ref byte list, Type listType)
    {
        var res = new List<object>();
        SetMethodTable(res, listType);
        var length = GetArrayLength(ref array);
        Unsafe.As<byte, object>(ref Ref(res, (uint)Unsafe.SizeOf<object>())) = Unsafe.As<byte, object>(ref array);
        Unsafe.As<byte, int>(ref Ref(res, (uint)Unsafe.SizeOf<object>() * 2)) = length;
        Unsafe.As<byte, object>(ref list) = res;
    }

    static (uint Size, uint Align) Combine((uint Size, uint Align) f1, (uint Size, uint Align) f2)
    {
        var align = CombineAlign(f1.Align, f2.Align);
        return (Align(Align(f1.Size, f2.Align) + f2.Size, align), align);
    }

    static (uint Size, uint Align) Combine((uint Size, uint Align) f1, (uint Size, uint Align) f2,
        (uint Size, uint Align) f3)
    {
        var align = CombineAlign(CombineAlign(f1.Align, f2.Align), f3.Align);
        return (Align(Align(Align(f1.Size, f2.Align) + f2.Size, f3.Align) + f3.Size, align), align);
    }

    public static (uint Item1, uint Item2) GetOffsets(Type t1, Type t2)
    {
        var offsets = GetOffsets([t1, t2]);
        return (offsets[0], offsets[1]);
    }

    /// <summary>
    /// Offsets of the items of a ValueTuple. It has automatic layout, where the runtime places struct-typed items after
    /// primitive ones, which <see cref="GetOffsets"/> does not model; so the layout the source generator measured is used
    /// when registered, else the runtime's own when it can instantiate generic types.
    /// </summary>
    public static uint[] GetValueTupleOffsets(Type tupleType, Type[] itemTypes)
    {
        if (ReflectionMetadata.FindByType(tupleType) is { Fields: { } fields } && fields.Length == itemTypes.Length &&
            Array.TrueForAll(fields, f => f.ByteOffset != null))
            return Array.ConvertAll(fields, f => f.ByteOffset!.Value);
        if (RuntimeFeature.IsDynamicCodeSupported && itemTypes.Length is >= 1 and <= 7)
        {
            var probe = itemTypes.Length switch
            {
                1 => typeof(ValueTupleLayout<>),
                2 => typeof(ValueTupleLayout<,>),
                3 => typeof(ValueTupleLayout<,,>),
                4 => typeof(ValueTupleLayout<,,,>),
                5 => typeof(ValueTupleLayout<,,,,>),
                6 => typeof(ValueTupleLayout<,,,,,>),
                _ => typeof(ValueTupleLayout<,,,,,,>)
            };
            return (uint[])probe.MakeGenericType(itemTypes).GetMethod("Offsets")!.Invoke(null, null)!;
        }

        return GetOffsets(itemTypes);
    }

    /// <summary>
    /// Offsets of the items of a Tuple from the start of the object, laid out by the runtime like any class: the layout
    /// the source generator measured when registered, else the runtime's own when it can instantiate generic types.
    /// </summary>
    public static uint[] GetTupleOffsets(Type tupleType, Type[] itemTypes)
    {
        if (ReflectionMetadata.FindByType(tupleType) is { Fields: { } fields } && fields.Length == itemTypes.Length &&
            Array.TrueForAll(fields, f => f.ByteOffset != null))
            return Array.ConvertAll(fields, f => f.ByteOffset!.Value);
        if (RuntimeFeature.IsDynamicCodeSupported && itemTypes.Length is >= 1 and <= 7)
        {
            var probe = itemTypes.Length switch
            {
                1 => typeof(TupleLayout<>),
                2 => typeof(TupleLayout<,>),
                3 => typeof(TupleLayout<,,>),
                4 => typeof(TupleLayout<,,,>),
                5 => typeof(TupleLayout<,,,,>),
                6 => typeof(TupleLayout<,,,,,>),
                _ => typeof(TupleLayout<,,,,,,>)
            };
            return (uint[])probe.MakeGenericType(itemTypes).GetMethod("Offsets")!.Invoke(null, null)!;
        }

        var offsets = GetOffsets(itemTypes);
        for (var i = 0; i < offsets.Length; i++) offsets[i] += (uint)Unsafe.SizeOf<nint>();
        return offsets;
    }

    internal static uint OffsetOf<T>(ref byte start, ref T field) =>
        (uint)Unsafe.ByteOffset(ref start, ref Unsafe.As<T, byte>(ref field));

    public static uint[] GetOffsets(params Type[] types)
    {
        var fields = new OffsetField[types.Length];
        for (var i = 0; i < types.Length; i++)
        {
            var sizeAndAlign = GetSizeAndAlign(types[i]);
            fields[i] = new()
            {
                Index = i,
                Size = sizeAndAlign.Size,
                Align = sizeAndAlign.Align,
                IsReference = !types[i].IsValueType
            };
        }

        Array.Sort(fields, static (a, b) =>
        {
            if (a.IsReference != b.IsReference) return a.IsReference ? -1 : 1;
            var alignCompare = b.Align.CompareTo(a.Align);
            if (alignCompare != 0) return alignCompare;
            return a.Index.CompareTo(b.Index);
        });

        var offsets = new uint[types.Length];
        var offset = 0u;
        foreach (var field in fields)
        {
            offset = Align(offset, field.Align);
            offsets[field.Index] = offset;
            offset += field.Size;
        }

        return offsets;
    }

    struct OffsetField
    {
        public int Index;
        public uint Size;
        public uint Align;
        public bool IsReference;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void BulkMoveWithWriteBarrier(ref byte destination, ref byte source, nuint byteCount)
    {
        BufferBulkMoveWithWriteBarrier(null, ref destination, ref source, byteCount);
    }

    [UnsafeAccessor(UnsafeAccessorKind.StaticMethod, Name = "BulkMoveWithWriteBarrier")]
    static extern void BufferBulkMoveWithWriteBarrier(
        [UnsafeAccessorType("System.Buffer")] object? buffer,
        ref byte destination,
        ref byte source,
        nuint byteCount);

    public static bool FitsInInt128(Type type)
    {
        return !RawData.MethodTableOf(type).ContainsGCPointers &&
               RawData.GetSizeAndAlign(type).Size <= 16;
    }
}

static class DictionaryEntryLayout<TKey, TValue>
{
#pragma warning disable CS0649 // Only its layout is used
    // Same fields as Dictionary<TKey, TValue>.Entry, so the runtime lays them out equally
    struct Entry
    {
        public uint HashCode;
        public int Next;
        public TKey Key;
        public TValue Value;
    }
#pragma warning restore CS0649

    public static uint[] Offsets()
    {
        var v = default(Entry);
        ref var s = ref Unsafe.As<Entry, byte>(ref v);
        return
        [
            RawData.OffsetOf(ref s, ref v.Next), RawData.OffsetOf(ref s, ref v.Key), RawData.OffsetOf(ref s, ref v.Value),
            (uint)Unsafe.SizeOf<Entry>()
        ];
    }
}

static class ValueTupleLayout<T1>
{
    public static uint[] Offsets()
    {
        var v = default(ValueTuple<T1>);
        ref var s = ref Unsafe.As<ValueTuple<T1>, byte>(ref v);
        return [RawData.OffsetOf(ref s, ref v.Item1)];
    }
}

static class ValueTupleLayout<T1, T2>
{
    public static uint[] Offsets()
    {
        var v = default(ValueTuple<T1, T2>);
        ref var s = ref Unsafe.As<ValueTuple<T1, T2>, byte>(ref v);
        return [RawData.OffsetOf(ref s, ref v.Item1), RawData.OffsetOf(ref s, ref v.Item2)];
    }
}

static class ValueTupleLayout<T1, T2, T3>
{
    public static uint[] Offsets()
    {
        var v = default(ValueTuple<T1, T2, T3>);
        ref var s = ref Unsafe.As<ValueTuple<T1, T2, T3>, byte>(ref v);
        return [RawData.OffsetOf(ref s, ref v.Item1), RawData.OffsetOf(ref s, ref v.Item2), RawData.OffsetOf(ref s, ref v.Item3)];
    }
}

static class ValueTupleLayout<T1, T2, T3, T4>
{
    public static uint[] Offsets()
    {
        var v = default(ValueTuple<T1, T2, T3, T4>);
        ref var s = ref Unsafe.As<ValueTuple<T1, T2, T3, T4>, byte>(ref v);
        return
        [
            RawData.OffsetOf(ref s, ref v.Item1), RawData.OffsetOf(ref s, ref v.Item2), RawData.OffsetOf(ref s, ref v.Item3),
            RawData.OffsetOf(ref s, ref v.Item4)
        ];
    }
}

static class ValueTupleLayout<T1, T2, T3, T4, T5>
{
    public static uint[] Offsets()
    {
        var v = default(ValueTuple<T1, T2, T3, T4, T5>);
        ref var s = ref Unsafe.As<ValueTuple<T1, T2, T3, T4, T5>, byte>(ref v);
        return
        [
            RawData.OffsetOf(ref s, ref v.Item1), RawData.OffsetOf(ref s, ref v.Item2), RawData.OffsetOf(ref s, ref v.Item3),
            RawData.OffsetOf(ref s, ref v.Item4), RawData.OffsetOf(ref s, ref v.Item5)
        ];
    }
}

static class ValueTupleLayout<T1, T2, T3, T4, T5, T6>
{
    public static uint[] Offsets()
    {
        var v = default(ValueTuple<T1, T2, T3, T4, T5, T6>);
        ref var s = ref Unsafe.As<ValueTuple<T1, T2, T3, T4, T5, T6>, byte>(ref v);
        return
        [
            RawData.OffsetOf(ref s, ref v.Item1), RawData.OffsetOf(ref s, ref v.Item2), RawData.OffsetOf(ref s, ref v.Item3),
            RawData.OffsetOf(ref s, ref v.Item4), RawData.OffsetOf(ref s, ref v.Item5), RawData.OffsetOf(ref s, ref v.Item6)
        ];
    }
}

static class ValueTupleLayout<T1, T2, T3, T4, T5, T6, T7>
{
    public static uint[] Offsets()
    {
        var v = default(ValueTuple<T1, T2, T3, T4, T5, T6, T7>);
        ref var s = ref Unsafe.As<ValueTuple<T1, T2, T3, T4, T5, T6, T7>, byte>(ref v);
        return
        [
            RawData.OffsetOf(ref s, ref v.Item1), RawData.OffsetOf(ref s, ref v.Item2), RawData.OffsetOf(ref s, ref v.Item3),
            RawData.OffsetOf(ref s, ref v.Item4), RawData.OffsetOf(ref s, ref v.Item5), RawData.OffsetOf(ref s, ref v.Item6),
            RawData.OffsetOf(ref s, ref v.Item7)
        ];
    }
}

static class TupleLayout<T1>
{
    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item1")]
    static extern ref T1 Item1(Tuple<T1> tuple);

    public static uint[] Offsets()
    {
        var tuple = (Tuple<T1>)RuntimeHelpers.GetUninitializedObject(typeof(Tuple<T1>));
        return [RawData.CalcOffset(tuple, ref Item1(tuple))];
    }
}

static class TupleLayout<T1, T2>
{
    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item1")]
    static extern ref T1 Item1(Tuple<T1, T2> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item2")]
    static extern ref T2 Item2(Tuple<T1, T2> tuple);

    public static uint[] Offsets()
    {
        var tuple = (Tuple<T1, T2>)RuntimeHelpers.GetUninitializedObject(typeof(Tuple<T1, T2>));
        return [RawData.CalcOffset(tuple, ref Item1(tuple)), RawData.CalcOffset(tuple, ref Item2(tuple))];
    }
}

static class TupleLayout<T1, T2, T3>
{
    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item1")]
    static extern ref T1 Item1(Tuple<T1, T2, T3> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item2")]
    static extern ref T2 Item2(Tuple<T1, T2, T3> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item3")]
    static extern ref T3 Item3(Tuple<T1, T2, T3> tuple);

    public static uint[] Offsets()
    {
        var tuple = (Tuple<T1, T2, T3>)RuntimeHelpers.GetUninitializedObject(typeof(Tuple<T1, T2, T3>));
        return [RawData.CalcOffset(tuple, ref Item1(tuple)), RawData.CalcOffset(tuple, ref Item2(tuple)), RawData.CalcOffset(tuple, ref Item3(tuple))];
    }
}

static class TupleLayout<T1, T2, T3, T4>
{
    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item1")]
    static extern ref T1 Item1(Tuple<T1, T2, T3, T4> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item2")]
    static extern ref T2 Item2(Tuple<T1, T2, T3, T4> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item3")]
    static extern ref T3 Item3(Tuple<T1, T2, T3, T4> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item4")]
    static extern ref T4 Item4(Tuple<T1, T2, T3, T4> tuple);

    public static uint[] Offsets()
    {
        var tuple = (Tuple<T1, T2, T3, T4>)RuntimeHelpers.GetUninitializedObject(typeof(Tuple<T1, T2, T3, T4>));
        return [RawData.CalcOffset(tuple, ref Item1(tuple)), RawData.CalcOffset(tuple, ref Item2(tuple)), RawData.CalcOffset(tuple, ref Item3(tuple)), RawData.CalcOffset(tuple, ref Item4(tuple))];
    }
}

static class TupleLayout<T1, T2, T3, T4, T5>
{
    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item1")]
    static extern ref T1 Item1(Tuple<T1, T2, T3, T4, T5> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item2")]
    static extern ref T2 Item2(Tuple<T1, T2, T3, T4, T5> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item3")]
    static extern ref T3 Item3(Tuple<T1, T2, T3, T4, T5> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item4")]
    static extern ref T4 Item4(Tuple<T1, T2, T3, T4, T5> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item5")]
    static extern ref T5 Item5(Tuple<T1, T2, T3, T4, T5> tuple);

    public static uint[] Offsets()
    {
        var tuple = (Tuple<T1, T2, T3, T4, T5>)RuntimeHelpers.GetUninitializedObject(typeof(Tuple<T1, T2, T3, T4, T5>));
        return [RawData.CalcOffset(tuple, ref Item1(tuple)), RawData.CalcOffset(tuple, ref Item2(tuple)), RawData.CalcOffset(tuple, ref Item3(tuple)), RawData.CalcOffset(tuple, ref Item4(tuple)), RawData.CalcOffset(tuple, ref Item5(tuple))];
    }
}

static class TupleLayout<T1, T2, T3, T4, T5, T6>
{
    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item1")]
    static extern ref T1 Item1(Tuple<T1, T2, T3, T4, T5, T6> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item2")]
    static extern ref T2 Item2(Tuple<T1, T2, T3, T4, T5, T6> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item3")]
    static extern ref T3 Item3(Tuple<T1, T2, T3, T4, T5, T6> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item4")]
    static extern ref T4 Item4(Tuple<T1, T2, T3, T4, T5, T6> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item5")]
    static extern ref T5 Item5(Tuple<T1, T2, T3, T4, T5, T6> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item6")]
    static extern ref T6 Item6(Tuple<T1, T2, T3, T4, T5, T6> tuple);

    public static uint[] Offsets()
    {
        var tuple = (Tuple<T1, T2, T3, T4, T5, T6>)RuntimeHelpers.GetUninitializedObject(typeof(Tuple<T1, T2, T3, T4, T5, T6>));
        return [RawData.CalcOffset(tuple, ref Item1(tuple)), RawData.CalcOffset(tuple, ref Item2(tuple)), RawData.CalcOffset(tuple, ref Item3(tuple)), RawData.CalcOffset(tuple, ref Item4(tuple)), RawData.CalcOffset(tuple, ref Item5(tuple)), RawData.CalcOffset(tuple, ref Item6(tuple))];
    }
}

static class TupleLayout<T1, T2, T3, T4, T5, T6, T7>
{
    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item1")]
    static extern ref T1 Item1(Tuple<T1, T2, T3, T4, T5, T6, T7> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item2")]
    static extern ref T2 Item2(Tuple<T1, T2, T3, T4, T5, T6, T7> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item3")]
    static extern ref T3 Item3(Tuple<T1, T2, T3, T4, T5, T6, T7> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item4")]
    static extern ref T4 Item4(Tuple<T1, T2, T3, T4, T5, T6, T7> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item5")]
    static extern ref T5 Item5(Tuple<T1, T2, T3, T4, T5, T6, T7> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item6")]
    static extern ref T6 Item6(Tuple<T1, T2, T3, T4, T5, T6, T7> tuple);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "m_Item7")]
    static extern ref T7 Item7(Tuple<T1, T2, T3, T4, T5, T6, T7> tuple);

    public static uint[] Offsets()
    {
        var tuple = (Tuple<T1, T2, T3, T4, T5, T6, T7>)RuntimeHelpers.GetUninitializedObject(typeof(Tuple<T1, T2, T3, T4, T5, T6, T7>));
        return [RawData.CalcOffset(tuple, ref Item1(tuple)), RawData.CalcOffset(tuple, ref Item2(tuple)), RawData.CalcOffset(tuple, ref Item3(tuple)), RawData.CalcOffset(tuple, ref Item4(tuple)), RawData.CalcOffset(tuple, ref Item5(tuple)), RawData.CalcOffset(tuple, ref Item6(tuple)), RawData.CalcOffset(tuple, ref Item7(tuple))];
    }
}
