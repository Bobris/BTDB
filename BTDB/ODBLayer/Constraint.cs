using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using BTDB.Buffer;
using BTDB.FieldHandler;
using BTDB.IL;
using BTDB.Serialization;
using BTDB.StreamLayer;

namespace BTDB.ODBLayer;

public delegate bool PredicateSpanChar(in ReadOnlySpan<char> value);

public interface IConstraint
{
    public enum MatchType
    {
        NoPrefix,
        Prefix,
        Exact
    }

    public enum MatchResult : uint
    {
        No = 0,
        Yes = 1,
        NoAfterLast = 2,
        YesSkipNext = 3 // This cannot be returned from MatchType.Exact
    }

    static bool IsYesLike(MatchResult result)
    {
        return ((uint)result & 1) != 0;
    }

    public bool IsAnyConstraint();
    public bool IsSimpleExact();
    public MatchType Prepare(ref MemWriter buffer);

    // Will be called only for Prefix and Exact MatchTypes, for Exact it have to write full part of key
    public void WritePrefix(ref MemWriter writer, in MemWriter buffer);

    // return true only if Prefix MatchType matches every key starting with written prefix, so Match does not need to be
    // called at all. Operations working only with key prefixes refuse constraints which return false.
    public bool IsPrefixSufficient() => false;

    // return true if match was successful and in ALL CASES SKIP reader after this field
    // when MatchType is Exact this method does not need to be called at all if part of key matches written prefix
    public MatchResult Match(ref MemReader reader, in MemWriter buffer);

    // return true if match was successful, reader does not need to be updated (that's why it must at least as fast as Match)
    // when MatchType is Exact this method does not need to be called at all if part of key matches written prefix
    public MatchResult MatchLast(ref MemReader reader, in MemWriter buffer);
}

public abstract class Constraint<T> : IConstraint
{
    public virtual bool IsAnyConstraint() => false;
    public abstract bool IsSimpleExact();
    public virtual bool IsPrefixSufficient() => false;

    public abstract IConstraint.MatchType Prepare(ref MemWriter buffer);
    public abstract void WritePrefix(ref MemWriter writer, in MemWriter buffer);
    public abstract IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer);

    public virtual IConstraint.MatchResult MatchLast(ref MemReader reader, in MemWriter buffer)
    {
        return Match(ref reader, buffer);
    }

    public static IConstraint.MatchResult AsMatchResult(bool value)
    {
        return value ? IConstraint.MatchResult.Yes : IConstraint.MatchResult.No;
    }

    public static readonly Constraint<T> Any;

    static Constraint()
    {
        if (typeof(T) == typeof(bool))
        {
            Any = Unsafe.As<Constraint<T>>(new ConstraintBoolAny());
        }
        else if (typeof(T).IsEnum)
        {
            if (SignedFieldHandler.IsCompatibleWith(typeof(T).GetEnumUnderlyingType()))
            {
                Any = new ConstraintSignedAny<T>();
            }
            else
            {
                Any = new ConstraintUnsignedAny<T>();
            }
        }
        else if (typeof(T) == typeof(string))
        {
            Any = Unsafe.As<Constraint<T>>(new ConstraintStringAny());
        }
        else if (typeof(T) == typeof(DateTime))
        {
            Any = Unsafe.As<Constraint<T>>(new ConstraintDateTimeAny());
        }
        else if (typeof(T) == typeof(Guid))
        {
            Any = Unsafe.As<Constraint<T>>(new ConstraintGuidAny());
        }
        else if (typeof(T) == typeof(byte) || typeof(T) == typeof(sbyte))
        {
            // byte and sbyte keys are stored in one byte (UInt8 and Int8Orderable field handlers)
            Any = new ConstraintOneByteAny<T>();
        }
        else if (SignedFieldHandler.IsCompatibleWith(typeof(T)))
        {
            Any = new ConstraintSignedAny<T>();
        }
        else if (UnsignedFieldHandler.IsCompatibleWith(typeof(T)))
        {
            Any = new ConstraintUnsignedAny<T>();
        }
        else if (Nullable.GetUnderlyingType(typeof(T)) is { } ut)
        {
            if (ut.IsEnum)
            {
                if (SignedFieldHandler.IsCompatibleWith(ut.GetEnumUnderlyingType()))
                {
                    Any = new ConstraintNullableAny<T>(new ConstraintSignedAny<T>());
                }
                else
                {
                    Any = new ConstraintNullableAny<T>(new ConstraintUnsignedAny<T>());
                }
            }
            else if (ut == typeof(bool))
            {
                Any = new ConstraintNullableAny<T>(new ConstraintBoolAny());
            }
            else if (ut == typeof(DateTime))
            {
                Any = new ConstraintNullableAny<T>(new ConstraintDateTimeAny());
            }
            else if (ut == typeof(Guid))
            {
                Any = new ConstraintNullableAny<T>(new ConstraintGuidAny());
            }
            else if (ut == typeof(byte) || ut == typeof(sbyte))
            {
                Any = new ConstraintNullableAny<T>(new ConstraintOneByteAny<T>());
            }
            else if (SignedFieldHandler.IsCompatibleWith(ut))
            {
                Any = new ConstraintNullableAny<T>(new ConstraintSignedAny<T>());
            }
            else if (UnsignedFieldHandler.IsCompatibleWith(ut))
            {
                Any = new ConstraintNullableAny<T>(new ConstraintUnsignedAny<T>());
            }
            else
            {
                Any = new ConstraintNotImplemented<T>();
            }
        }
        else if (typeof(T) == typeof(List<string>) || typeof(T) == typeof(IList<string>))
        {
            Any = new ConstraintListStringAny<T>();
        }
        else if (typeof(T) == typeof(List<ulong>) || typeof(T) == typeof(IList<ulong>))
        {
            Any = new ConstraintListUlongAny<T>();
        }
        else
        {
            Any = new ConstraintNotImplemented<T>();
        }
    }
}

public class ConstraintListStringAny<T> : ConstraintAny<T>
{
    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        var count = reader.ReadVUInt32();
        for (var i = 0; i < count; i++)
        {
            reader.SkipString();
        }

        return IConstraint.MatchResult.Yes;
    }
}

public class ConstraintListUlongAny<T> : ConstraintAny<T>
{
    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        var count = reader.ReadVUInt32();
        for (var i = 0; i < count; i++)
        {
            reader.SkipVUInt64();
        }

        return IConstraint.MatchResult.Yes;
    }
}

public class ConstraintNullableAny<T> : Constraint<T>
{
    readonly IConstraint _anyT;

    public ConstraintNullableAny(IConstraint anyT)
    {
        Debug.Assert(anyT.IsAnyConstraint());
        _anyT = anyT;
    }

    public override bool IsAnyConstraint() => true;
    public override bool IsSimpleExact() => false;

    public override IConstraint.MatchType Prepare(ref MemWriter buffer)
    {
        return _anyT.Prepare(ref buffer);
    }

    public override void WritePrefix(ref MemWriter writer, in MemWriter buffer)
    {
    }

    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        if (reader.ReadUInt8() != 0)
        {
            return _anyT.Match(ref reader, buffer);
        }

        return IConstraint.MatchResult.Yes;
    }

    public override IConstraint.MatchResult MatchLast(ref MemReader reader, in MemWriter buffer)
    {
        if (reader.ReadUInt8() != 0)
        {
            return _anyT.MatchLast(ref reader, buffer);
        }

        return IConstraint.MatchResult.Yes;
    }
}

public class ConstraintNotImplemented<T> : Constraint<T>
{
    public override bool IsSimpleExact()
    {
        throw new NotImplementedException();
    }

    public override IConstraint.MatchType Prepare(ref MemWriter buffer)
    {
        throw new NotImplementedException();
    }

    public override void WritePrefix(ref MemWriter writer, in MemWriter buffer)
    {
        throw new NotImplementedException();
    }

    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        throw new NotImplementedException();
    }
}

public static partial class Constraint
{
    public static Constraint<T> First<T>(Constraint<T> of)
    {
        return new FirstConstraint<T>(of);
    }

    public static Constraint<T> Exact<T>(T value)
    {
        if (typeof(T) == typeof(bool))
            return Unsafe.As<Constraint<T>>(new ConstraintBoolExact(Unsafe.As<T, bool>(ref value)));
        if (typeof(T) == typeof(bool?))
        {
            ref var val = ref Unsafe.As<T, bool?>(ref value);
            if (val.HasValue) return new NullableExactValue<T>(new ConstraintBoolExact(val.Value));
            return new NullableExactNull<T>(new ConstraintBoolAny());
        }

        if (typeof(T) == typeof(string))
            return Unsafe.As<Constraint<T>>(new ConstraintStringExact(Unsafe.As<T, string>(ref value)));
        if (typeof(T) == typeof(System.Guid))
            return Unsafe.As<Constraint<T>>(new ConstraintGuidExact(Unsafe.As<T, System.Guid>(ref value)));
        if (typeof(T) == typeof(System.Guid?))
        {
            ref var val = ref Unsafe.As<T, System.Guid?>(ref value);
            if (val.HasValue) return new NullableExactValue<T>(new ConstraintGuidExact(val.Value));
            return new NullableExactNull<T>(new ConstraintGuidAny());
        }

        if (typeof(T) == typeof(System.DateTime))
            return Unsafe.As<Constraint<T>>(new ConstraintDateTimeExact(Unsafe.As<T, System.DateTime>(ref value)));
        if (typeof(T) == typeof(System.DateTime?))
        {
            ref var val = ref Unsafe.As<T, System.DateTime?>(ref value);
            if (val.HasValue) return new NullableExactValue<T>(new ConstraintDateTimeExact(val.Value));
            return new NullableExactNull<T>(new ConstraintDateTimeAny());
        }

        if (typeof(T) == typeof(sbyte))
            return Unsafe.As<Constraint<T>>(new ConstraintInt8Exact(Unsafe.As<T, sbyte>(ref value)));
        if (typeof(T) == typeof(sbyte?))
        {
            ref var val = ref Unsafe.As<T, sbyte?>(ref value);
            // Nullable item handler is created without Orderable option, so sbyte inside Nullable is stored raw
            if (val.HasValue) return new NullableExactValue<T>(new ConstraintInt8Exact(val.Value, false));
            return new NullableExactNull<T>(new ConstraintOneByteAny<sbyte>());
        }

        if (typeof(T) == typeof(short))
            return Unsafe.As<Constraint<T>>(new ConstraintSignedExact(Unsafe.As<T, short>(ref value)));
        if (typeof(T) == typeof(short?))
        {
            ref var val = ref Unsafe.As<T, short?>(ref value);
            if (val.HasValue) return new NullableExactValue<T>(new ConstraintSignedExact(val.Value));
            return new NullableExactNull<T>(new ConstraintSignedAny<short>());
        }

        if (typeof(T) == typeof(int))
            return Unsafe.As<Constraint<T>>(new ConstraintSignedExact(Unsafe.As<T, int>(ref value)));
        if (typeof(T) == typeof(int?))
        {
            ref var val = ref Unsafe.As<T, int?>(ref value);
            if (val.HasValue) return new NullableExactValue<T>(new ConstraintSignedExact(val.Value));
            return new NullableExactNull<T>(new ConstraintSignedAny<int>());
        }

        if (typeof(T) == typeof(long))
            return Unsafe.As<Constraint<T>>(new ConstraintSignedExact(Unsafe.As<T, long>(ref value)));
        if (typeof(T) == typeof(long?))
        {
            ref var val = ref Unsafe.As<T, long?>(ref value);
            if (val.HasValue) return new NullableExactValue<T>(new ConstraintSignedExact(val.Value));
            return new NullableExactNull<T>(new ConstraintSignedAny<long>());
        }

        if (typeof(T) == typeof(byte))
            return Unsafe.As<Constraint<T>>(new ConstraintUInt8Exact(Unsafe.As<T, byte>(ref value)));
        if (typeof(T) == typeof(byte?))
        {
            ref var val = ref Unsafe.As<T, byte?>(ref value);
            if (val.HasValue) return new NullableExactValue<T>(new ConstraintUInt8Exact(val.Value));
            return new NullableExactNull<T>(new ConstraintOneByteAny<byte>());
        }

        if (typeof(T) == typeof(ushort))
            return Unsafe.As<Constraint<T>>(new ConstraintUnsignedExact(Unsafe.As<T, ushort>(ref value)));
        if (typeof(T) == typeof(ushort?))
        {
            ref var val = ref Unsafe.As<T, ushort?>(ref value);
            if (val.HasValue) return new NullableExactValue<T>(new ConstraintUnsignedExact(val.Value));
            return new NullableExactNull<T>(new ConstraintUnsignedAny<ushort>());
        }

        if (typeof(T) == typeof(uint))
            return Unsafe.As<Constraint<T>>(new ConstraintUnsignedExact(Unsafe.As<T, uint>(ref value)));
        if (typeof(T) == typeof(uint?))
        {
            ref var val = ref Unsafe.As<T, uint?>(ref value);
            if (val.HasValue) return new NullableExactValue<T>(new ConstraintUnsignedExact(val.Value));
            return new NullableExactNull<T>(new ConstraintUnsignedAny<uint>());
        }

        if (typeof(T) == typeof(ulong))
            return Unsafe.As<Constraint<T>>(new ConstraintUnsignedExact(Unsafe.As<T, ulong>(ref value)));
        if (typeof(T) == typeof(ulong?))
        {
            ref var val = ref Unsafe.As<T, ulong?>(ref value);
            if (val.HasValue) return new NullableExactValue<T>(new ConstraintUnsignedExact(val.Value));
            return new NullableExactNull<T>(new ConstraintUnsignedAny<ulong>());
        }

        if (typeof(T).IsEnum)
        {
            var et = typeof(T).GetEnumUnderlyingType();
            if (et == typeof(sbyte))
                return Unsafe.As<Constraint<T>>(new ConstraintSignedExact(Unsafe.As<T, sbyte>(ref value)));
            if (et == typeof(short))
                return Unsafe.As<Constraint<T>>(new ConstraintSignedExact(Unsafe.As<T, short>(ref value)));
            if (et == typeof(int))
                return Unsafe.As<Constraint<T>>(new ConstraintSignedExact(Unsafe.As<T, int>(ref value)));
            if (Enum.GetUnderlyingType(typeof(T)) == typeof(long))
                return Unsafe.As<Constraint<T>>(new ConstraintSignedExact(Unsafe.As<T, long>(ref value)));
            if (Enum.GetUnderlyingType(typeof(T)) == typeof(byte))
                return Unsafe.As<Constraint<T>>(new ConstraintUnsignedExact(Unsafe.As<T, byte>(ref value)));
            if (Enum.GetUnderlyingType(typeof(T)) == typeof(ushort))
                return Unsafe.As<Constraint<T>>(new ConstraintUnsignedExact(Unsafe.As<T, ushort>(ref value)));
            if (Enum.GetUnderlyingType(typeof(T)) == typeof(uint))
                return Unsafe.As<Constraint<T>>(new ConstraintUnsignedExact(Unsafe.As<T, uint>(ref value)));
            if (Enum.GetUnderlyingType(typeof(T)) == typeof(ulong))
                return Unsafe.As<Constraint<T>>(new ConstraintUnsignedExact(Unsafe.As<T, ulong>(ref value)));
            throw new NotSupportedException("Enum with underlying type " +
                                            Enum.GetUnderlyingType(typeof(T)).ToSimpleName() + " is not supported");
        }

        if (Nullable.GetUnderlyingType(typeof(T)) is { IsEnum : true } ut)
        {
            var et = ut.GetEnumUnderlyingType();
            if (et == typeof(sbyte))
            {
                ref var val = ref Unsafe.As<T, sbyte?>(ref value);
                if (val.HasValue) return new NullableExactValue<T>(new ConstraintSignedExact(val.Value));
                return new NullableExactNull<T>(new ConstraintSignedAny<sbyte>());
            }

            if (et == typeof(short))
            {
                ref var val = ref Unsafe.As<T, short?>(ref value);
                if (val.HasValue) return new NullableExactValue<T>(new ConstraintSignedExact(val.Value));
                return new NullableExactNull<T>(new ConstraintSignedAny<short>());
            }

            if (et == typeof(int))
            {
                ref var val = ref Unsafe.As<T, int?>(ref value);
                if (val.HasValue) return new NullableExactValue<T>(new ConstraintSignedExact(val.Value));
                return new NullableExactNull<T>(new ConstraintSignedAny<int>());
            }

            if (et == typeof(long))
            {
                ref var val = ref Unsafe.As<T, long?>(ref value);
                if (val.HasValue) return new NullableExactValue<T>(new ConstraintSignedExact(val.Value));
                return new NullableExactNull<T>(new ConstraintSignedAny<long>());
            }

            if (et == typeof(byte))
            {
                ref var val = ref Unsafe.As<T, byte?>(ref value);
                if (val.HasValue) return new NullableExactValue<T>(new ConstraintUnsignedExact(val.Value));
                return new NullableExactNull<T>(new ConstraintUnsignedAny<byte>());
            }

            if (et == typeof(ushort))
            {
                ref var val = ref Unsafe.As<T, ushort?>(ref value);
                if (val.HasValue) return new NullableExactValue<T>(new ConstraintUnsignedExact(val.Value));
                return new NullableExactNull<T>(new ConstraintUnsignedAny<ushort>());
            }

            if (et == typeof(uint))
            {
                ref var val = ref Unsafe.As<T, uint?>(ref value);
                if (val.HasValue) return new NullableExactValue<T>(new ConstraintUnsignedExact(val.Value));
                return new NullableExactNull<T>(new ConstraintUnsignedAny<uint>());
            }

            if (et == typeof(ulong))
            {
                ref var val = ref Unsafe.As<T, ulong?>(ref value);
                if (val.HasValue) return new NullableExactValue<T>(new ConstraintUnsignedExact(val.Value));
                return new NullableExactNull<T>(new ConstraintUnsignedAny<ulong>());
            }

            throw new NotSupportedException("Nullable enum with underlying type " +
                                            et.ToSimpleName() + " is not supported");
        }

        throw new NotSupportedException("Exact with type " + typeof(T).ToSimpleName() + " is not supported");
    }

    public static partial class Bool
    {
        public static Constraint<bool> Exact(bool value) => new ConstraintBoolExact(value);
        public static readonly Constraint<bool> Any = Constraint<bool>.Any;
    }

    public static partial class DateTime
    {
        public static Constraint<System.DateTime> Exact(System.DateTime value) =>
            new ConstraintDateTimeExact(ForbidUnspecifiedKind(value));

        public static Constraint<System.DateTime> Predicate(Predicate<System.DateTime> predicate) =>
            new ConstraintDateTimePredicate(predicate);

        public static Constraint<System.DateTime> UpTo(System.DateTime value, bool including = true) =>
            new ConstraintDateTimeUpTo(ForbidUnspecifiedKind(value), including);

        public static Constraint<System.DateTime>
            Range(System.DateTime from, System.DateTime to, bool including = true) =>
            new ConstraintDateTimeRange(ForbidUnspecifiedKind(from), ForbidUnspecifiedKind(to), including);

        public static readonly Constraint<System.DateTime> Any = Constraint<System.DateTime>.Any;

        public static System.DateTime ForbidUnspecifiedKind(System.DateTime value)
        {
            if (value.Kind == DateTimeKind.Unspecified)
            {
                if (value == System.DateTime.MinValue)
                    value = System.DateTime.MinValue.ToUniversalTime();
                else if (value == System.DateTime.MaxValue)
                    value = System.DateTime.MaxValue.ToUniversalTime();
                else
                    throw new ArgumentOutOfRangeException(nameof(value),
                        "DateTime.Kind cannot be Unspecified");
            }
            else if (value.Kind == DateTimeKind.Local && MemWriter.ForbidLocalDateTimeKind)
            {
                // Keys cannot hold local DateTimes, so a local bound would match none of them.
                throw new ArgumentOutOfRangeException(nameof(value), "DateTime.Kind cannot be Local, convert it to UTC");
            }

            return value;
        }
    }

    public static partial class NullableDateTime
    {
        public static Constraint<System.DateTime?> Predicate(Predicate<System.DateTime?> predicate) =>
            new ConstraintNullableDateTimePredicate(predicate);

        public static Constraint<System.DateTime?> UpTo(System.DateTime value, bool including = true) =>
            new ConstraintNullableDateTimeUpTo(DateTime.ForbidUnspecifiedKind(value), including);
    }

    public static partial class Unsigned
    {
        public static Constraint<ulong> Exact(ulong value) => new ConstraintUnsignedExact(value);

        public static Constraint<ulong> Predicate(Predicate<ulong> predicate) =>
            new ConstraintUnsignedPredicate(predicate);

        public static Constraint<ulong> UpTo(ulong value, bool including = true) =>
            new ConstraintUnsignedUpTo(value, including);

        public static readonly Constraint<ulong> Any = Constraint<ulong>.Any;
    }

    public static partial class Signed
    {
        public static Constraint<long> Exact(long value) => new ConstraintSignedExact(value);

        public static Constraint<long> Predicate(Predicate<long> predicate) =>
            new ConstraintSignedPredicate(predicate);

        public static Constraint<long> UpTo(long value, bool including = true) =>
            new ConstraintSignedUpTo(value, including);

        public static readonly Constraint<long> Any = Constraint<long>.Any;
    }

    public static partial class Enum<T> where T : Enum
    {
        public static readonly bool IsSigned = SignedFieldHandler.IsCompatibleWith(typeof(T).GetEnumUnderlyingType());

        public static Constraint<T> Exact(T value) =>
            IsSigned ? new ConstraintSignedEnumExact<T>(ref value) : new ConstraintUnsignedEnumExact<T>(ref value);

        public static Constraint<T> Predicate(Predicate<T> predicate) =>
            IsSigned
                ? new ConstraintSignedEnumPredicate<T>(predicate)
                : new ConstraintUnsignedEnumPredicate<T>(predicate);

        public static readonly Constraint<T> Any = Constraint<T>.Any;
    }

    public static partial class String
    {
        public static Constraint<string> StartsWith(string value) =>
            value == "" ? Any : new ConstraintStringStartsWith(value);

        public static Constraint<string> EndsWith(string value) =>
            value == "" ? Any : Predicate((in ReadOnlySpan<char> v) => v.EndsWith(value));

        public static Constraint<string> Contains(string value) =>
            value == "" ? Any : new ConstraintStringContains(value);

        public static Constraint<string> ContainsCaseInsensitive(string value) =>
            value == ""
                ? Any
                : Predicate((in ReadOnlySpan<char> v) => v.Contains(value, StringComparison.OrdinalIgnoreCase));

        public static Constraint<string> Predicate(PredicateSpanChar predicate) =>
            new ConstraintStringPredicate(predicate);

        public static Constraint<string> PredicateSlow(Predicate<string> predicate) =>
            new ConstraintStringPredicateSlow(predicate);

        public static Constraint<string> Exact(string value) => new ConstraintStringExact(value);

        public static Constraint<string> ExactCaseInsensitive(string value) => Predicate((in ReadOnlySpan<char> v) =>
            v.Equals(value, StringComparison.OrdinalIgnoreCase));

        public static Constraint<string> UpTo(string value, bool including = true) =>
            new ConstraintStringUpTo(value, including);

        public static readonly Constraint<string> Any = Constraint<string>.Any;
    }

    public static partial class ListString
    {
        public static Constraint<List<string>> Contains(string value) => new ConstraintListStringContains(value);
    }

    public static partial class ListUlong
    {
        public static Constraint<List<ulong>> StartsWith(ulong value) =>
            new ConstraintListUlongStartsWith(value);
    }

    public static partial class Guid
    {
        public static Constraint<System.Guid> Exact(System.Guid value) => new ConstraintGuidExact(value);
    }
}

public class ConstraintListUlongStartsWith : Constraint<List<ulong>>
{
    readonly ulong _value;
    byte[]? _encoded;

    public ConstraintListUlongStartsWith(ulong value)
    {
        _value = value;
    }

    public override bool IsSimpleExact() => false;

    public override IConstraint.MatchType Prepare(ref MemWriter buffer)
    {
        if (_encoded == null)
        {
            var writer = new MemWriter();
            writer.WriteVUInt64(_value);
            _encoded = writer.GetSpan().ToArray();
        }

        return IConstraint.MatchType.NoPrefix;
    }

    public override void WritePrefix(ref MemWriter writer, in MemWriter buffer)
    {
    }

    public override IConstraint.MatchResult MatchLast(ref MemReader reader, in MemWriter buffer)
    {
        var count = reader.ReadVUInt32();
        if (count == 0) return IConstraint.MatchResult.No;
        var val = _encoded;
        return reader.CheckMagic(val) ? IConstraint.MatchResult.Yes : IConstraint.MatchResult.No;
    }

    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        var res = false;
        var count = reader.ReadVUInt32();
        if (count == 0) return IConstraint.MatchResult.No;
        var val = _encoded;
        if (reader.CheckMagic(val))
        {
            res = true;
        }
        else
        {
            reader.SkipVUInt64();
        }

        for (var i = 1; i < count; i++)
        {
            reader.SkipVUInt64();
        }

        return res ? IConstraint.MatchResult.Yes : IConstraint.MatchResult.No;
    }
}

public class ConstraintListStringContains : Constraint<List<string>>
{
    readonly string _value;
    byte[]? _encoded;

    public ConstraintListStringContains(string value)
    {
        _value = value;
    }

    public override bool IsSimpleExact() => false;

    public override IConstraint.MatchType Prepare(ref MemWriter buffer)
    {
        if (_encoded == null)
        {
            var writer = new MemWriter();
            writer.WriteString(_value);
            _encoded = writer.GetSpan().ToArray();
        }

        return IConstraint.MatchType.NoPrefix;
    }

    public override void WritePrefix(ref MemWriter writer, in MemWriter buffer)
    {
    }

    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        var res = false;
        var count = reader.ReadVUInt32();
        var val = _encoded;
        for (var i = 0; i < count; i++)
        {
            if (reader.CheckMagic(val))
                res = true;
            else
                reader.SkipString();
        }

        return res ? IConstraint.MatchResult.Yes : IConstraint.MatchResult.No;
    }
}

public class ConstraintDateTimeRange : Constraint<DateTime>
{
    readonly DateTime _from;
    readonly DateTime _to;
    readonly bool _including;

    public ConstraintDateTimeRange(DateTime from, DateTime to, bool including)
    {
        _from = from;
        _to = to;
        _including = including;
    }

    public override bool IsSimpleExact() => false;

    public override IConstraint.MatchType Prepare(ref MemWriter buffer)
    {
        return IConstraint.MatchType.NoPrefix;
    }

    public override void WritePrefix(ref MemWriter writer, in MemWriter buffer)
    {
    }

    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        var value = reader.ReadDateTime();
        if (value < _from) return IConstraint.MatchResult.No;
        if (value > _to || !_including && value == _to) return IConstraint.MatchResult.NoAfterLast;
        return IConstraint.MatchResult.Yes;
    }
}

public class NullableExactValue<T> : Constraint<T>
{
    readonly IConstraint _exact;

    public NullableExactValue(IConstraint exact)
    {
        _exact = exact;
    }

    public override bool IsSimpleExact() => _exact.IsSimpleExact();

    public override IConstraint.MatchType Prepare(ref MemWriter buffer)
    {
        _exact.Prepare(ref buffer);
        return IConstraint.MatchType.Exact;
    }

    public override void WritePrefix(ref MemWriter writer, in MemWriter buffer)
    {
        writer.WriteUInt8(1);
        _exact.WritePrefix(ref writer, buffer);
    }

    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        if (reader.ReadUInt8() == 1)
        {
            return _exact.Match(ref reader, buffer);
        }

        return IConstraint.MatchResult.No;
    }

    public override IConstraint.MatchResult MatchLast(ref MemReader reader, in MemWriter buffer)
    {
        if (reader.ReadUInt8() == 1)
        {
            return _exact.MatchLast(ref reader, buffer);
        }

        return IConstraint.MatchResult.No;
    }
}

public class NullableExactNull<T> : Constraint<T>
{
    readonly IConstraint _anyT;

    public NullableExactNull(IConstraint anyT)
    {
        _anyT = anyT;
    }

    public override bool IsSimpleExact() => true;

    public override IConstraint.MatchType Prepare(ref MemWriter buffer)
    {
        _anyT.Prepare(ref buffer);
        return IConstraint.MatchType.Exact;
    }

    public override void WritePrefix(ref MemWriter writer, in MemWriter buffer)
    {
        writer.WriteUInt8(0);
    }

    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        if (reader.ReadUInt8() == 0)
        {
            return IConstraint.MatchResult.Yes;
        }

        _anyT.Match(ref reader, buffer);
        return IConstraint.MatchResult.NoAfterLast;
    }

    public override IConstraint.MatchResult MatchLast(ref MemReader reader, in MemWriter buffer)
    {
        if (reader.ReadUInt8() == 0)
        {
            return IConstraint.MatchResult.Yes;
        }

        return IConstraint.MatchResult.NoAfterLast;
    }
}

public class FirstConstraint<T> : Constraint<T>
{
    readonly Constraint<T> _of;

    public FirstConstraint(Constraint<T> of)
    {
        _of = of;
    }

    public override bool IsSimpleExact() => false;
    public override bool IsAnyConstraint() => false;

    public override IConstraint.MatchType Prepare(ref MemWriter buffer)
    {
        var res = _of.Prepare(ref buffer);
        if (res == IConstraint.MatchType.Exact) return IConstraint.MatchType.Prefix;
        return res;
    }

    public override void WritePrefix(ref MemWriter writer, in MemWriter buffer)
    {
        _of.WritePrefix(ref writer, buffer);
    }

    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        var res = _of.Match(ref reader, buffer);
        if (res == IConstraint.MatchResult.Yes) return IConstraint.MatchResult.YesSkipNext;
        return res;
    }

    public override IConstraint.MatchResult MatchLast(ref MemReader reader, in MemWriter buffer)
    {
        var res = _of.MatchLast(ref reader, buffer);
        if (res == IConstraint.MatchResult.Yes) return IConstraint.MatchResult.YesSkipNext;
        return res;
    }
}

public class ConstraintStringPredicateSlow : ConstraintNoPrefix<string>
{
    readonly Predicate<string> _predicate;

    public ConstraintStringPredicateSlow(Predicate<string> predicate) => _predicate = predicate;

    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer) =>
        AsMatchResult(_predicate(reader.ReadStringOrdered()));
}

public class ConstraintStringPredicate : ConstraintNoPrefix<string>
{
    readonly PredicateSpanChar _predicate;

    public ConstraintStringPredicate(PredicateSpanChar predicate) => _predicate = predicate;

    public override bool IsSimpleExact() => false;

    [SkipLocalsInit]
    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        Span<char> bufStr = stackalloc char[512];
        var realStr = reader.ReadStringOrderedAsSpan(ref MemoryMarshal.GetReference(bufStr), bufStr.Length);
        return AsMatchResult(_predicate(realStr));
    }
}

public class ConstraintStringContains : ConstraintNoPrefix<string>
{
    readonly string _value;

    // The value as a key stores it when all its chars are single bytes there, so a key made of such chars is searched
    // without decoding it. Null when the value has another char, which such a key cannot contain.
    readonly byte[]? _encoded;

    public ConstraintStringContains(string value)
    {
        _value = value;
        if (value.AsSpan().ContainsAnyExceptInRange('\0', (char)126)) return;
        _encoded = new byte[value.Length];
        for (var i = 0; i < value.Length; i++) _encoded[i] = (byte)(value[i] + 1);
    }

    public override bool IsSimpleExact() => false;

    [SkipLocalsInit]
    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        if (reader.TryReadSimpleStringOrderedBytes(out var encoded))
            return AsMatchResult(_encoded != null && encoded.IndexOf(_encoded) >= 0);
        Span<char> bufStr = stackalloc char[512];
        var realStr = reader.ReadStringOrderedAsSpan(ref MemoryMarshal.GetReference(bufStr), bufStr.Length);
        return AsMatchResult(realStr.Contains(_value, StringComparison.Ordinal));
    }
}

public abstract class ConstraintNoPrefix<T> : Constraint<T>
{
    public override bool IsSimpleExact() => false;

    public override IConstraint.MatchType Prepare(ref MemWriter buffer) => IConstraint.MatchType.NoPrefix;

    public override void WritePrefix(ref MemWriter writer, in MemWriter buffer)
    {
    }
}

public class ConstraintUnsignedPredicate : ConstraintNoPrefix<ulong>
{
    readonly Predicate<ulong> _predicate;

    public ConstraintUnsignedPredicate(Predicate<ulong> predicate) => _predicate = predicate;

    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer) =>
        AsMatchResult(_predicate(reader.ReadVUInt64()));
}

public class ConstraintSignedPredicate : ConstraintNoPrefix<long>
{
    readonly Predicate<long> _predicate;

    public ConstraintSignedPredicate(Predicate<long> predicate) => _predicate = predicate;

    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer) =>
        AsMatchResult(_predicate(reader.ReadVInt64()));
}

public class ConstraintDateTimePredicate : ConstraintNoPrefix<DateTime>
{
    readonly Predicate<DateTime> _predicate;

    public ConstraintDateTimePredicate(Predicate<DateTime> predicate) => _predicate = predicate;

    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer) =>
        AsMatchResult(_predicate(reader.ReadDateTime()));
}

public class ConstraintNullableDateTimePredicate : ConstraintNoPrefix<DateTime?>
{
    readonly Predicate<DateTime?> _predicate;

    public ConstraintNullableDateTimePredicate(Predicate<DateTime?> predicate) => _predicate = predicate;

    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        if (reader.ReadUInt8() == 0)
        {
            return AsMatchResult(_predicate(null));
        }

        return AsMatchResult(_predicate(reader.ReadDateTime()));
    }
}

public class ConstraintNullableDateTimeUpTo : Constraint<DateTime?>
{
    readonly ConstraintDateTimeUpTo _upTo;

    public ConstraintNullableDateTimeUpTo(DateTime value, bool including)
    {
        _upTo = new ConstraintDateTimeUpTo(value, including);
    }

    public override bool IsSimpleExact() => false;

    public override IConstraint.MatchType Prepare(ref MemWriter buffer)
    {
        _upTo.Prepare(ref buffer);
        return IConstraint.MatchType.Prefix;
    }

    public override void WritePrefix(ref MemWriter writer, in MemWriter buffer)
    {
        writer.WriteUInt8(1);
    }

    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        if (reader.ReadUInt8() != 1) return IConstraint.MatchResult.No;
        return _upTo.Match(ref reader, buffer);
    }

    public override IConstraint.MatchResult MatchLast(ref MemReader reader, in MemWriter buffer)
    {
        if (reader.ReadUInt8() != 1) return IConstraint.MatchResult.No;
        return _upTo.MatchLast(ref reader, buffer);
    }
}

public abstract class ConstraintExact<T> : Constraint<T>
{
    // Kept in the constraint instead of the query buffer, so one instance can be used by several queries at once
    byte[]? _encoded;

    public override bool IsSimpleExact() => true;

    public override IConstraint.MatchType Prepare(ref MemWriter buffer)
    {
        if (_encoded == null)
        {
            var writer = new MemWriter();
            WriteExactValue(ref writer);
            _encoded = writer.GetSpan().ToArray();
        }

        return IConstraint.MatchType.Exact;
    }

    protected abstract void WriteExactValue(ref MemWriter writer);

    public override void WritePrefix(ref MemWriter writer, in MemWriter buffer)
    {
        writer.WriteBlock(_encoded!);
    }

    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        if (reader.CheckMagic(_encoded)) return IConstraint.MatchResult.Yes;
        Skip(ref reader);
        return IConstraint.MatchResult.No;
    }

    public override IConstraint.MatchResult MatchLast(ref MemReader reader, in MemWriter buffer)
    {
        if (reader.PeekSpanTillEof().StartsWith(_encoded)) return IConstraint.MatchResult.Yes;
        return IConstraint.MatchResult.No;
    }

    protected abstract void Skip(ref MemReader reader);
}

public abstract class ConstraintUpTo<T> : Constraint<T>
{
    byte[]? _encoded;
    readonly bool _including;

    public override bool IsSimpleExact() => false;

    protected ConstraintUpTo(bool including)
    {
        _including = including;
    }

    public override IConstraint.MatchType Prepare(ref MemWriter buffer)
    {
        if (_encoded == null)
        {
            var writer = new MemWriter();
            WriteUpToValue(ref writer);
            _encoded = writer.GetSpan().ToArray();
        }

        return IConstraint.MatchType.NoPrefix;
    }

    protected abstract void WriteUpToValue(ref MemWriter writer);

    public override void WritePrefix(ref MemWriter writer, in MemWriter buffer)
    {
    }

    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        var readerBuf = reader.PeekSpanTillEof();
        var encoded = _encoded.AsSpan();
        if (readerBuf.Length > encoded.Length) readerBuf = readerBuf.Slice(0, encoded.Length);
        var comp = readerBuf.SequenceCompareTo(encoded);
        Skip(ref reader);
        if (comp < 0 || _including && comp == 0) return IConstraint.MatchResult.Yes;
        return IConstraint.MatchResult.NoAfterLast;
    }

    public override IConstraint.MatchResult MatchLast(ref MemReader reader, in MemWriter buffer)
    {
        var readerBuf = reader.PeekSpanTillEof();
        var encoded = _encoded.AsSpan();
        if (readerBuf.Length > encoded.Length) readerBuf = readerBuf.Slice(0, encoded.Length);
        var comp = readerBuf.SequenceCompareTo(encoded);
        if (comp < 0 || _including && comp == 0) return IConstraint.MatchResult.Yes;
        return IConstraint.MatchResult.NoAfterLast;
    }

    protected abstract void Skip(ref MemReader reader);
}

public class ConstraintStringExact : ConstraintExact<string>
{
    readonly string _value;

    public ConstraintStringExact(string value)
    {
        _value = value;
    }

    protected override void WriteExactValue(ref MemWriter writer)
    {
        writer.WriteStringOrdered(_value);
    }

    protected override void Skip(ref MemReader reader)
    {
        reader.SkipStringOrdered();
    }
}

public class ConstraintStringUpTo : ConstraintUpTo<string>
{
    readonly string _value;

    public ConstraintStringUpTo(string value, bool including) : base(including) => _value = value;

    protected override void WriteUpToValue(ref MemWriter writer)
    {
        writer.WriteStringOrdered(_value);
    }

    protected override void Skip(ref MemReader reader)
    {
        reader.SkipStringOrdered();
    }
}

public abstract class ConstraintAny<T> : Constraint<T>
{
    public override bool IsAnyConstraint() => true;
    public override bool IsSimpleExact() => false;

    public override IConstraint.MatchType Prepare(ref MemWriter buffer)
    {
        return IConstraint.MatchType.NoPrefix;
    }

    public override IConstraint.MatchResult MatchLast(ref MemReader reader, in MemWriter buffer)
    {
        return IConstraint.MatchResult.Yes;
    }

    public override void WritePrefix(ref MemWriter writer, in MemWriter buffer)
    {
    }
}

public class ConstraintDateTimeAny : ConstraintAny<DateTime>
{
    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        reader.Skip8Bytes();
        return IConstraint.MatchResult.Yes;
    }
}

public class ConstraintGuidAny : ConstraintAny<Guid>
{
    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        reader.SkipGuid();
        return IConstraint.MatchResult.Yes;
    }
}

public class ConstraintGuidExact : ConstraintExact<Guid>
{
    readonly Guid _value;
    public ConstraintGuidExact(Guid value) => _value = value;

    protected override void WriteExactValue(ref MemWriter writer)
    {
        writer.WriteGuid(_value);
    }

    protected override void Skip(ref MemReader reader)
    {
        reader.SkipGuid();
    }
}

public class ConstraintStringAny : ConstraintAny<string>
{
    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        reader.SkipStringOrdered();
        return IConstraint.MatchResult.Yes;
    }
}

public class ConstraintBoolAny : ConstraintAny<bool>
{
    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        reader.Skip1Byte();
        return IConstraint.MatchResult.Yes;
    }
}

public class ConstraintStringStartsWith : Constraint<string>
{
    readonly string _value;
    byte[]? _encoded;

    // A key stores a surrogate pair as one code point, so a value ending with a high surrogate is no byte prefix of keys
    // continuing it with a low one. The prefix then leaves the high surrogate out, and the next code point must be it
    // alone or a pair it starts.
    readonly uint _highSurrogate;

    public override bool IsSimpleExact() => false;
    public override bool IsPrefixSufficient() => _highSurrogate == 0;

    public ConstraintStringStartsWith(string value)
    {
        if (value.Length != 0 && char.IsHighSurrogate(value[^1]))
        {
            _highSurrogate = value[^1];
            value = value[..^1];
        }

        _value = value;
    }

    public override IConstraint.MatchType Prepare(ref MemWriter buffer)
    {
        if (_encoded == null)
        {
            var writer = new MemWriter();
            writer.WriteStringOrderedPrefix(_value);
            _encoded = writer.GetSpan().ToArray();
        }

        return IConstraint.MatchType.Prefix;
    }

    public override void WritePrefix(ref MemWriter writer, in MemWriter buffer)
    {
        writer.WriteBlock(_encoded!);
    }

    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        if (reader.CheckMagic(_encoded))
        {
            if (_highSurrogate == 0)
            {
                reader.SkipStringOrdered();
                return IConstraint.MatchResult.Yes;
            }

            var next = reader.ReadVUInt32();
            // A terminator or a null ended the string.
            if (next is 0 or 0x110001) return IConstraint.MatchResult.No;
            reader.SkipStringOrdered();
            return ContinuesHighSurrogate(next) ? IConstraint.MatchResult.Yes : IConstraint.MatchResult.No;
        }

        reader.SkipStringOrdered();
        return IConstraint.MatchResult.No;
    }

    public override IConstraint.MatchResult MatchLast(ref MemReader reader, in MemWriter buffer)
    {
        var key = reader.PeekSpanTillEof();
        if (!key.StartsWith(_encoded)) return IConstraint.MatchResult.No;
        if (_highSurrogate == 0) return IConstraint.MatchResult.Yes;
        var rest = key[_encoded!.Length..];
        if (rest.IsEmpty) return IConstraint.MatchResult.No;
        var length = PackUnpack.LengthVUIntByFirstByte(rest[0]);
        if (rest.Length < length) return IConstraint.MatchResult.No;
        var next = PackUnpack.UnsafeUnpackVUInt(ref MemoryMarshal.GetReference(rest), length);
        return ContinuesHighSurrogate(next) ? IConstraint.MatchResult.Yes : IConstraint.MatchResult.No;
    }

    // Code points are stored plus one: the high surrogate alone, or a pair it starts.
    bool ContinuesHighSurrogate(ulong next)
    {
        if (next == _highSurrogate + 1) return true;
        var firstOfPairs = 0x10001u + (_highSurrogate - 0xD800) * 0x400;
        return next >= firstOfPairs && next < firstOfPairs + 0x400;
    }
}

public class ConstraintUnsignedExact : ConstraintExact<ulong>
{
    readonly ulong _value;

    public ConstraintUnsignedExact(ulong value) => _value = value;

    protected override void WriteExactValue(ref MemWriter writer)
    {
        writer.WriteVUInt64(_value);
    }

    protected override void Skip(ref MemReader reader)
    {
        reader.SkipVUInt64();
    }
}

public class ConstraintUnsignedUpTo : ConstraintUpTo<ulong>
{
    readonly ulong _value;

    public ConstraintUnsignedUpTo(ulong value, bool including) : base(including) => _value = value;

    protected override void WriteUpToValue(ref MemWriter writer)
    {
        writer.WriteVUInt64(_value);
    }

    protected override void Skip(ref MemReader reader)
    {
        reader.SkipVUInt64();
    }
}

public class ConstraintSignedExact : ConstraintExact<long>
{
    readonly long _value;

    public ConstraintSignedExact(long value) => _value = value;

    protected override void WriteExactValue(ref MemWriter writer)
    {
        writer.WriteVInt64(_value);
    }

    protected override void Skip(ref MemReader reader)
    {
        reader.SkipVInt64();
    }
}

public class ConstraintSignedUpTo : ConstraintUpTo<long>
{
    readonly long _value;

    public ConstraintSignedUpTo(long value, bool including) : base(including) => _value = value;

    protected override void WriteUpToValue(ref MemWriter writer)
    {
        writer.WriteVInt64(_value);
    }

    protected override void Skip(ref MemReader reader)
    {
        reader.SkipVInt64();
    }
}

public class ConstraintDateTimeExact : ConstraintExact<DateTime>
{
    readonly DateTime _value;

    public ConstraintDateTimeExact(DateTime value) => _value = value;

    protected override void WriteExactValue(ref MemWriter writer)
    {
        writer.WriteDateTimeForbidUnspecifiedKind(_value);
    }

    protected override void Skip(ref MemReader reader)
    {
        reader.Skip8Bytes();
    }
}

public class ConstraintDateTimeUpTo : ConstraintUpTo<DateTime>
{
    readonly DateTime _value;

    public ConstraintDateTimeUpTo(DateTime value, bool including) : base(including) => _value = value;

    protected override void WriteUpToValue(ref MemWriter writer)
    {
        writer.WriteDateTimeForbidUnspecifiedKind(_value);
    }

    protected override void Skip(ref MemReader reader)
    {
        reader.Skip8Bytes();
    }
}

public class ConstraintBoolExact : ConstraintExact<bool>
{
    readonly bool _value;

    public ConstraintBoolExact(bool value) => _value = value;

    protected override void WriteExactValue(ref MemWriter writer)
    {
        writer.WriteBool(_value);
    }

    protected override void Skip(ref MemReader reader)
    {
        reader.Skip1Byte();
    }
}

public class ConstraintSignedEnumExact<T> : ConstraintExact<T> where T : Enum
{
    readonly long _value;

    public ConstraintSignedEnumExact(ref T value)
    {
        DefaultTypeConverterFactory.Instance.GetConverter(typeof(T), typeof(long))!.Invoke(
            ref Unsafe.As<T, byte>(ref value), ref Unsafe.As<long, byte>(ref _value));
    }

    protected override void WriteExactValue(ref MemWriter writer)
    {
        writer.WriteVInt64(_value);
    }

    protected override void Skip(ref MemReader reader)
    {
        reader.SkipVInt64();
    }
}

public class ConstraintUnsignedEnumExact<T> : ConstraintExact<T> where T : Enum
{
    readonly ulong _value;

    public ConstraintUnsignedEnumExact(ref T value)
    {
        DefaultTypeConverterFactory.Instance.GetConverter(typeof(T), typeof(ulong))!.Invoke(
            ref Unsafe.As<T, byte>(ref value), ref Unsafe.As<ulong, byte>(ref _value));
    }

    protected override void WriteExactValue(ref MemWriter writer)
    {
        writer.WriteVUInt64(_value);
    }

    protected override void Skip(ref MemReader reader)
    {
        reader.SkipVUInt64();
    }
}

public class ConstraintOneByteAny<T> : ConstraintAny<T>
{
    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        reader.Skip1Byte();
        return IConstraint.MatchResult.Yes;
    }
}

public class ConstraintUInt8Exact : ConstraintExact<byte>
{
    readonly byte _value;

    public ConstraintUInt8Exact(byte value) => _value = value;

    protected override void WriteExactValue(ref MemWriter writer)
    {
        writer.WriteUInt8(_value);
    }

    protected override void Skip(ref MemReader reader)
    {
        reader.Skip1Byte();
    }
}

public class ConstraintInt8Exact : ConstraintExact<sbyte>
{
    readonly sbyte _value;
    readonly bool _ordered;

    public ConstraintInt8Exact(sbyte value, bool ordered = true)
    {
        _value = value;
        _ordered = ordered;
    }

    protected override void WriteExactValue(ref MemWriter writer)
    {
        if (_ordered)
            writer.WriteInt8Ordered(_value);
        else
            writer.WriteInt8(_value);
    }

    protected override void Skip(ref MemReader reader)
    {
        reader.Skip1Byte();
    }
}

public class ConstraintSignedAny<T> : ConstraintAny<T>
{
    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        reader.SkipVInt64();
        return IConstraint.MatchResult.Yes;
    }
}

public class ConstraintUnsignedAny<T> : ConstraintAny<T>
{
    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        reader.SkipVUInt64();
        return IConstraint.MatchResult.Yes;
    }
}

public class ConstraintSignedEnumPredicate<T> : ConstraintNoPrefix<T> where T : Enum
{
    readonly Predicate<T> _predicate;
    static readonly Converter Long2T = DefaultTypeConverterFactory.Instance.GetConverter(typeof(long), typeof(T))!;

    public ConstraintSignedEnumPredicate(Predicate<T> predicate) => _predicate = predicate;

    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        T enumValue = default;
        var value = reader.ReadVInt64();
        Long2T(ref Unsafe.As<long, byte>(ref value), ref Unsafe.As<T, byte>(ref enumValue));
        return AsMatchResult(_predicate(enumValue));
    }
}

public class ConstraintUnsignedEnumPredicate<T> : ConstraintNoPrefix<T> where T : Enum
{
    readonly Predicate<T> _predicate;
    static readonly Converter Ulong2T = DefaultTypeConverterFactory.Instance.GetConverter(typeof(ulong), typeof(T))!;

    public ConstraintUnsignedEnumPredicate(Predicate<T> predicate) => _predicate = predicate;

    public override IConstraint.MatchResult Match(ref MemReader reader, in MemWriter buffer)
    {
        T enumValue = default;
        var value = reader.ReadVUInt64();
        Ulong2T(ref Unsafe.As<ulong, byte>(ref value), ref Unsafe.As<T, byte>(ref enumValue));
        return AsMatchResult(_predicate(enumValue));
    }
}
