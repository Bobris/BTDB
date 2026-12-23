using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using BTDB.IL;
using BTDB.KVDBLayer;
using BTDB.Serialization;

namespace BTDB.ODBLayer;

static unsafe class ODBCollectionCreator
{
    /// Finds how to create the persistent collection for its interface (IDictionary, IOrderedDictionary, IOrderedSet).
    /// The interface has its own metadata only when some class still declares it, which is not the case after its last
    /// usage was changed to Dictionary or HashSet. Metadata of these create the same persistent collection.
    internal static delegate*<IInternalObjectDBTransaction, ODBDictionaryConfiguration, ulong, object> Find(Type type)
    {
        var creator = FindInMetadata(type);
        if (creator != null) return creator;
        var genericArguments = type.GetGenericArguments();
        var isDictionary = genericArguments.Length == 2;
        creator = FindInMetadata((isDictionary ? typeof(Dictionary<,>) : typeof(HashSet<>))
            .MakeGenericType(genericArguments));
        if (creator != null) return creator;
        if (!RuntimeFeature.IsDynamicCodeSupported)
            throw new BTDBException("Cannot find collection metadata for " + type.ToSimpleName());
        // For example outer dictionary of nested ones, its value type is not declared by any class anymore
        return (delegate*<IInternalObjectDBTransaction, ODBDictionaryConfiguration, ulong, object>)
            (isDictionary ? typeof(DictionaryFactory<,>) : typeof(SetFactory<>))
            .MakeGenericType(genericArguments).GetMethod("Create")!.MethodHandle.GetFunctionPointer();
    }

    static delegate*<IInternalObjectDBTransaction, ODBDictionaryConfiguration, ulong, object> FindInMetadata(Type type)
    {
        var metadata = ReflectionMetadata.FindCollectionByType(type);
        return metadata == null ? null : metadata.ODBCreator;
    }

    static class DictionaryFactory<TKey, TValue>
    {
        public static object Create(IInternalObjectDBTransaction tr, ODBDictionaryConfiguration config, ulong id) =>
            new ODBDictionary<TKey, TValue>(tr, config, id);
    }

    static class SetFactory<TKey>
    {
        public static object Create(IInternalObjectDBTransaction tr, ODBDictionaryConfiguration config, ulong id) =>
            new ODBSet<TKey>(tr, config, id);
    }
}
