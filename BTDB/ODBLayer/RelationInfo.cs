using System;
using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading;
using BTDB.Buffer;
using BTDB.Collections;
using BTDB.FieldHandler;
using BTDB.IL;
using BTDB.IOC;
using BTDB.KVDBLayer;
using BTDB.Serialization;
using BTDB.StreamLayer;
using Extensions = BTDB.FieldHandler.Extensions;

namespace BTDB.ODBLayer;

delegate void RelationLoader(IInternalObjectDBTransaction transaction, ref MemReader reader, object value);

delegate object RelationLoaderFunc(IInternalObjectDBTransaction transaction, ref MemReader reader, object? value);

delegate int RelationSaver(IInternalObjectDBTransaction transaction, ref MemWriter writer, object value);

delegate void RelationSaverItem(ref MemWriter writer, IWriterCtx? writerCtx, object? value, ref int offsetInKeyValue);

public delegate bool RelationBeforeRemove(IInternalObjectDBTransaction transaction, object value);

public delegate bool RelationBeforeRemoveWithContainer(IInternalObjectDBTransaction transaction, IContainer? container,
    object value);

public class RelationInfo
{
    static readonly IFieldHandler StoredStringHandler =
        BasicSerializersFactory.FieldHandlers.Single(h => h.Name == "String");
    static readonly IFieldHandler OrderedStringHandler =
        BasicSerializersFactory.FieldHandlers.Single(h => h.Name == "StringOrderable");

    static readonly IFieldHandler SignedHandler =
        BasicSerializersFactory.FieldHandlers.Single(h => h.Name == "Signed");
    static readonly IFieldHandler UnsignedHandler =
        BasicSerializersFactory.FieldHandlers.Single(h => h.Name == "Unsigned");

    delegate void SerializedFieldCopy(ref MemReader reader, ref MemWriter writer);

    static (SerializedFieldCopy? Copy, string? MethodName) GetSerializedFieldCopy(IFieldHandler source,
        IFieldHandler target)
    {
        if (ReferenceEquals(source, StoredStringHandler) && ReferenceEquals(target, OrderedStringHandler))
            return (static (ref reader, ref writer) => reader.CopyStringToOrdered(ref writer),
                nameof(MemReader.CopyStringToOrdered));
        if (ReferenceEquals(source, SignedHandler) && ReferenceEquals(target, SignedHandler))
            return (static (ref reader, ref writer) => reader.CopyVInt64ToWriter(ref writer),
                nameof(MemReader.CopyVInt64ToWriter));
        if (ReferenceEquals(source, UnsignedHandler) && ReferenceEquals(target, UnsignedHandler))
            return (static (ref reader, ref writer) => reader.CopyVUInt64ToWriter(ref writer),
                nameof(MemReader.CopyVUInt64ToWriter));
        return default;
    }

    public readonly uint _id;
    public readonly string _name;
    readonly IRelationInfoResolver _relationInfoResolver;
    public readonly Type _interfaceType;
    public readonly Type _clientType;
    readonly object _defaultClientObject;

    RelationVersionInfo?[] _relationVersions = [];
    RelationSaver _primaryKeysSaver;
    RelationSaver _valueSaver;
    RelationBeforeRemove? _beforeRemove;
    bool _hasInKeyValue;

    public IFieldHandler[] ClientVersionValueHandlers;
    public bool ClientVersionNeedsCtx;

    internal StructList<ItemLoaderInfo> ItemLoaderInfos;
    readonly ConcurrentDictionary<Type, ItemLoaderInfo> _queryItemLoaderInfos = new();

    /// Loader for relation queries; building one is expensive, so it is shared by all queries of the same type.
    internal ItemLoaderInfo GetQueryItemLoaderInfo(Type itemType)
    {
        return _queryItemLoaderInfos.GetOrAdd(itemType, static (type, owner) => new(owner, type), this);
    }

    ref struct FieldSaverCtx
    {
        internal nint StoragePtr;
        internal object Object;
        internal FieldHandlerSave Saver;
        internal IWriterCtx? Ctx;
        internal ref MemWriter Writer;

        internal unsafe delegate*<object, ref byte, void> Getter;
    }

    public class ItemLoaderInfo
    {
        readonly RelationInfo _owner;
        readonly Type _itemType;
        readonly ReadOnlyMemory<TableFieldInfo> _pkFields;
        readonly ItemLoaderInfo?[] _primaryKeySuffixLoaders;

        public ItemLoaderInfo(RelationInfo owner, Type itemType)
        {
            _owner = owner;
            _itemType = itemType;
            _pkFields = _owner.ClientRelationVersionInfo.PrimaryKeyFields;
            _primaryKeySuffixLoaders = new ItemLoaderInfo?[_pkFields.Length];
            _valueLoaders = new RelationLoader?[_owner._relationVersions.Length];
            _primaryKeysLoader = CreatePkLoader(itemType, _owner.ClientRelationVersionInfo.PrimaryKeyFields.Span,
                $"RelationKeyLoader_{_owner.Name}_{itemType.ToSimpleName()}", out _primaryKeyIsEnough,
                out _loadAsMemory);
        }

        public ItemLoaderInfo(RelationInfo owner, Type itemType, ReadOnlyMemory<TableFieldInfo> pkFields)
        {
            _owner = owner;
            _itemType = itemType;
            _pkFields = pkFields;
            _primaryKeySuffixLoaders = new ItemLoaderInfo?[pkFields.Length];
            _valueLoaders = new RelationLoader?[_owner._relationVersions.Length];
            _primaryKeysLoader = CreatePkLoader(itemType, pkFields.Span,
                $"RelationKeyLoader_{_owner.Name}_{itemType.ToSimpleName()}", out _primaryKeyIsEnough,
                out _loadAsMemory);
        }

        IFieldHandler? TryCreateTargetFieldHandler(Type fieldType)
        {
            try
            {
                return _owner._relationInfoResolver.FieldHandlerFactory.CreateFromType(fieldType,
                    FieldHandlerOptions.None);
            }
            catch
            {
                return null;
            }
        }

        void ReportTypeIncompatibility(IFieldHandler sourceHandler, Type fieldType)
        {
            _owner._relationInfoResolver.FieldHandlerLogger?.ReportTypeIncompatibility(sourceHandler.HandledType(),
                sourceHandler, fieldType, TryCreateTargetFieldHandler(fieldType));
        }

        [SkipLocalsInit]
        internal unsafe object CreateInstance(IInternalObjectDBTransaction tr, IKeyValueDBCursor cursor,
            scoped in ReadOnlySpan<byte> keyBytes, object? instance = null)
        {
            fixed (void* pKeyBytes = keyBytes)
            {
                var reader = new MemReader(pKeyBytes, keyBytes.Length);
                reader.SkipBlock((uint)_owner.Prefix.Length);
                var obj = _primaryKeysLoader(tr, ref reader, instance);
                if (_primaryKeyIsEnough) return obj;
                if (_loadAsMemory)
                {
                    var buffer = new Memory<byte>();
                    var valueBytes = cursor.GetValueMemory(ref buffer);
                    reader = MemReader.CreateFromReadOnlyMemory(valueBytes);
                    var version = reader.ReadVUInt32();
                    GetValueLoader(version)(tr, ref reader, obj);
                    return obj;
                }
                else
                {
                    Span<byte> buf = stackalloc byte[4096];
                    var valueSpan = cursor.GetValueSpan(ref buf);
                    fixed (void* _ = valueSpan)
                    {
                        reader = MemReader.CreateFromPinnedSpan(valueSpan);
                        var version = reader.ReadVUInt32();
                        GetValueLoader(version)(tr, ref reader, obj);
                        return obj;
                    }
                }
            }
        }

        internal ItemLoaderInfo GetPrimaryKeySuffixLoader(int prefixFieldCount)
        {
            if (prefixFieldCount == 0) return this;
            var loader = Volatile.Read(ref _primaryKeySuffixLoaders[prefixFieldCount - 1]);
            if (loader == null)
            {
                loader = new(_owner, _itemType, _pkFields[prefixFieldCount..]);
                Interlocked.CompareExchange(ref _primaryKeySuffixLoaders[prefixFieldCount - 1], loader, null);
                loader = _primaryKeySuffixLoaders[prefixFieldCount - 1]!;
            }

            return loader._primaryKeyIsEnough ? loader : this;
        }

        internal unsafe void LoadPrimaryKeyInstance(IInternalObjectDBTransaction tr,
            scoped in ReadOnlySpan<byte> keyBytes, uint keyPrefixLength, object value)
        {
            fixed (void* pKeyBytes = keyBytes)
            {
                var reader = new MemReader(pKeyBytes, keyBytes.Length);
                reader.SkipBlock(keyPrefixLength);
                _primaryKeysLoader(tr, ref reader, value);
            }
        }

        internal unsafe object CreateInstance(IInternalObjectDBTransaction tr, in ReadOnlySpan<byte> keyBytes,
            in ReadOnlySpan<byte> valueBytes)
        {
            fixed (void* pKeyBytes = keyBytes)
            {
                var reader = new MemReader(pKeyBytes, keyBytes.Length);
                reader.Skip1Byte(); // 3
                reader.SkipVUInt64(); // RelationId
                var obj = _primaryKeysLoader(tr, ref reader, null);
                if (_primaryKeyIsEnough) return obj;
                fixed (void* _ = valueBytes)
                {
                    reader = MemReader.CreateFromPinnedSpan(valueBytes);
                    var version = reader.ReadVUInt32();
                    GetValueLoader(version)(tr, ref reader, obj);
                    return obj;
                }
            }
        }

        internal readonly RelationLoaderFunc _primaryKeysLoader;
        internal readonly bool _primaryKeyIsEnough;
        readonly RelationLoader?[] _valueLoaders;
        internal readonly bool _loadAsMemory;

        internal RelationLoader GetValueLoader(uint version)
        {
            // The version comes from the stored value, which damage can change to one the relation never had.
            if (version >= (uint)_valueLoaders.Length || _owner._relationVersions[version] == null)
                throw new BTDBException($"Relation {_owner.Name} has no version {version}; the stored value is damaged.");
            RelationLoader? res;
            do
            {
                res = _valueLoaders[version];
                if (res != null) return res;
                StructList<TableFieldInfo> filteredFields = new();
                foreach (var tableFieldInfo in _owner._relationVersions[version]!.Fields.Span)
                {
                    if (tableFieldInfo.Computed) continue;
                    filteredFields.Add(tableFieldInfo);
                }

                res = CreateLoader(_itemType,
                    filteredFields,
                    $"RelationValueLoader_{_owner.Name}_{version}_{_itemType.ToSimpleName()}");
            } while (Interlocked.CompareExchange(ref _valueLoaders[version], res, null) != null);

            return res;
        }

        delegate void LoadFunc(object obj, ref MemReader reader, IReaderCtx? ctx);

        ref struct FieldLoaderCtx
        {
            internal nint StoragePtr;
            internal object Object;
            internal FieldHandlerLoad Loader;
            internal IReaderCtx? Ctx;
            internal ref MemReader Reader;

            internal unsafe delegate*<object, ref byte, void> Setter;
            internal FieldHandlerInit Init;
        }

        unsafe RelationLoaderFunc CreatePkLoader(Type instanceType, ReadOnlySpan<TableFieldInfo> fields,
            string loaderName,
            out bool primaryKeyIsEnough, out bool loadAsMemory)
        {
#pragma warning disable CS0162 // Unreachable code detected
            if (IFieldHandler.UseNoEmitForRelations)
            {
                loadAsMemory = false;
                var thatType = typeof(Func<>).MakeGenericType(instanceType);
                var container = _owner._relationInfoResolver.Container;
                Func<object> that = null;
                var metadata = ReflectionMetadata.FindByType(instanceType);
                if (metadata == null)
                {
                    throw new BTDBException(
                        $"Cannot create loader for {instanceType.ToSimpleName()}. It is not registered in BTDB.");
                }

                if (container != null)
                {
                    var tempThat = container.ResolveOptional(thatType);
                    that = Unsafe.As<object?, Func<object>?>(ref tempThat);
                }

                that ??= () => metadata.Creator();

                var usedFields = 0;
                StructList<LoadFunc> loaders = new();
                var anyNeedsCtx = false;
                foreach (var srcFieldInfo in fields)
                {
                    var field = metadata.Fields.FirstOrDefault(f => f.Name == srcFieldInfo.Name);
                    anyNeedsCtx |= srcFieldInfo.Handler!.NeedsCtx();
                    if (field != null)
                    {
                        usedFields++;
                        var fieldType = field.Type;

                        FieldHandlerLoad handlerLoad;
                        try
                        {
                            handlerLoad =
                                srcFieldInfo.Handler.Load(fieldType, _owner._relationInfoResolver.TypeConverterFactory);
                        }
                        catch (Exception)
                        {
                            ReportTypeIncompatibility(srcFieldInfo.Handler, fieldType);
                            loaders.Add((_, ref reader, ctx) => { srcFieldInfo.Handler!.Skip(ref reader, ctx); });
                            continue;
                        }
                        if (field.PropRefSetter == null)
                        {
                            var offset = field.ByteOffset!.Value;
                            loaders.Add((obj, ref reader, ctx) =>
                            {
                                handlerLoad(ref reader, ctx, ref RawData.Ref(obj, offset));
                            });
                            continue;
                        }

                        var propRefSetter = field.PropRefSetter;
                        if (!fieldType.IsValueType)
                        {
                            loaders.Add((obj, ref reader, ctx) =>
                            {
                                object? value = null;
                                handlerLoad(ref reader, ctx, ref Unsafe.As<object, byte>(ref value));
                                propRefSetter(obj, ref Unsafe.As<object, byte>(ref value));
                            });
                            continue;
                        }

                        if (RawData.FitsInInt128(fieldType))
                        {
                            loaders.Add((obj, ref reader, ctx) =>
                            {
                                Int128 value = 0;
                                handlerLoad(ref reader, ctx, ref Unsafe.As<Int128, byte>(ref value));
                                propRefSetter(obj, ref Unsafe.As<Int128, byte>(ref value));
                            });
                            continue;
                        }

                        var stackAllocator = ReflectionMetadata.FindStackAllocatorByType(fieldType);
                        loaders.Add((obj, ref reader, ctx) =>
                        {
                            var fieldLoaderCtx = new FieldLoaderCtx
                            {
                                Object = obj,
                                Loader = handlerLoad,
                                Setter = propRefSetter,
                                Ctx = ctx,
                                Reader = ref reader
                            };

                            stackAllocator(ref Unsafe.As<FieldLoaderCtx, byte>(ref fieldLoaderCtx),
                                ref fieldLoaderCtx.StoragePtr, &Nested);

                            static void Nested(ref byte value)
                            {
                                ref var context = ref Unsafe.As<byte, FieldLoaderCtx>(ref value);
                                context.Loader(ref context.Reader, context.Ctx,
                                    ref Unsafe.AsRef<byte>((void*)context.StoragePtr));
                                context.Setter(context.Object, ref Unsafe.AsRef<byte>((void*)context.StoragePtr));
                            }
                        });
                        continue;
                    }

                    loaders.Add((_, ref reader, ctx) => { srcFieldInfo.Handler!.Skip(ref reader, ctx); });
                }

                primaryKeyIsEnough = metadata.Fields.Length == usedFields;
                var loadersArray = loaders.ToArray();
                if (anyNeedsCtx)
                {
                    return (transaction, ref reader, value) =>
                    {
                        var res = value ?? that();
                        var ctx = new DBReaderCtx(transaction);
                        foreach (var loader in loadersArray)
                        {
                            loader(res, ref reader, ctx);
                        }

                        return res;
                    };
                }

                return (_, ref reader, value) =>
                {
                    var res = value ?? that();
                    foreach (var t in loadersArray)
                    {
                        t(res, ref reader, null);
                    }

                    return res;
                };
            }
            else
            {
                loadAsMemory = false;
                var thatType = typeof(Func<>).MakeGenericType(instanceType);
                var method = ILBuilder.Instance.NewMethod(
                    loaderName, typeof(RelationLoaderFunc), typeof(Func<object>));
                var ilGenerator = method.Generator;
                var container = _owner._relationInfoResolver.Container;
                object that = null;
                if (container != null)
                {
                    that = container.ResolveOptional(thatType);
                }

                ilGenerator.DeclareLocal(instanceType);
                var haveInstance = ilGenerator.DefineLabel();
                ilGenerator
                    .Ldarg(3)
                    .Dup()
                    .BrtrueS(haveInstance)
                    .Pop();
                if (that == null)
                {
                    var defaultConstructor = instanceType.GetDefaultConstructor();
                    if (defaultConstructor == null)
                    {
                        ilGenerator
                            .Ldtoken(instanceType)
                            .Call(() => Type.GetTypeFromHandle(new()))
                            .Call(() => RuntimeHelpers.GetUninitializedObject(null));
                    }
                    else
                    {
                        ilGenerator
                            .Newobj(defaultConstructor);
                    }
                }
                else
                {
                    ilGenerator
                        .Ldarg(0)
                        .Callvirt(thatType.GetMethod(nameof(Func<object>.Invoke))!);
                }

                ilGenerator
                    .Mark(haveInstance)
                    .Castclass(instanceType)
                    .Stloc(0);

                var loadInstructions = new StructList<(IFieldHandler, Action<IILGen>?, MethodInfo?)>();
                var props = instanceType.GetVisibleInstanceProperties().Where(pi =>
                    pi.GetCustomAttribute<NotStoredAttribute>(true) == null &&
                    pi.GetIndexParameters().Length == 0).ToList();
                var usedFields = 0;
                foreach (var srcFieldInfo in fields)
                {
                    var fieldInfo = props.FirstOrDefault(p => GetPersistentName(p) == srcFieldInfo.Name);
                    if (fieldInfo != null)
                    {
                        usedFields++;
                        var setterMethod = fieldInfo.GetAnySetMethod();
                        var fieldType = setterMethod!.GetParameters()[0].ParameterType;
                        var specializedSrcHandler =
                            srcFieldInfo.Handler!.SpecializeLoadForType(fieldType, null,
                                _owner._relationInfoResolver.FieldHandlerLogger);
                        loadAsMemory |= specializedSrcHandler.DoesPreferLoadAsMemory();
                        var willLoad = specializedSrcHandler.HandledType();
                        var converterGenerator =
                            _owner._relationInfoResolver.TypeConvertorGenerator
                                .GenerateConversion(willLoad!, fieldType);
                        if (converterGenerator != null)
                        {
                            loadInstructions.Add((specializedSrcHandler, converterGenerator, setterMethod));
                            continue;
                        }

                        ReportTypeIncompatibility(specializedSrcHandler, fieldType);
                    }

                    loadInstructions.Add((srcFieldInfo.Handler!, null, null));
                }

                primaryKeyIsEnough = props.Count == usedFields;
                // Remove useless skips from end
                while (loadInstructions is { Count: > 0, Last.Item2: null })
                {
                    loadInstructions.RemoveAt(^1);
                }

                var anyNeedsCtx = false;
                for (var i = 0; i < loadInstructions.Count; i++)
                {
                    if (!loadInstructions[i].Item1.NeedsCtx()) continue;
                    anyNeedsCtx = true;
                    break;
                }

                if (anyNeedsCtx)
                {
                    ilGenerator.DeclareLocal(typeof(IReaderCtx));
                    ilGenerator
                        .Ldarg(1)
                        .Newobj(() => new DBReaderCtx(null))
                        .Stloc(1);
                }

                for (var i = 0; i < loadInstructions.Count; i++)
                {
                    ref var loadInstruction = ref loadInstructions[i];
                    var readerOrCtx = loadInstruction.Item1.NeedsCtx() ? (Action<IILGen>?)(il => il.Ldloc(1)) : null;
                    if (loadInstruction.Item2 != null)
                    {
                        ilGenerator.Ldloc(0);
                        loadInstruction.Item1.Load(ilGenerator, il => il.Ldarg(2), readerOrCtx);
                        loadInstruction.Item2(ilGenerator);
                        ilGenerator.Call(loadInstruction.Item3!);
                        continue;
                    }

                    loadInstruction.Item1.Skip(ilGenerator, il => il.Ldarg(2), readerOrCtx);
                }

                ilGenerator.Ldloc(0).Ret();
                return (RelationLoaderFunc)method.Create(that);
            }
#pragma warning restore CS0162 // Unreachable code detected
        }

        unsafe RelationLoader CreateLoader(Type instanceType,
            ReadOnlySpan<TableFieldInfo> fields, string loaderName)
        {
#pragma warning disable CS0162 // Unreachable code detected
            if (IFieldHandler.UseNoEmitForRelations)
            {
                var metadata = ReflectionMetadata.FindByType(instanceType);
                if (metadata == null)
                {
                    throw new BTDBException(
                        $"Cannot create loader for {instanceType.ToSimpleName()}. It is not registered in BTDB.");
                }

                var anyNeedsCtx = false;
                var loadedProps = new HashSet<string>();
                StructList<LoadFunc> loaders = [];
                foreach (var srcFieldInfo in fields)
                {
                    var isPrimaryKeyField = false;
                    foreach (var pkField in _pkFields.Span)
                    {
                        if (pkField.Name != srcFieldInfo.Name) continue;
                        loadedProps.Add(srcFieldInfo.Name);
                        isPrimaryKeyField = true;
                        break;
                    }

                    anyNeedsCtx |= srcFieldInfo.Handler!.NeedsCtx();
                    if (isPrimaryKeyField)
                    {
                        // Older version of value still contains the field which was moved into the key since then
                        loaders.Add((_, ref reader, ctx) => { srcFieldInfo.Handler!.Skip(ref reader, ctx); });
                        continue;
                    }

                    var field = metadata.Fields.FirstOrDefault(f => f.Name == srcFieldInfo.Name);
                    if (field != null)
                    {
                        var fieldType = field.Type;

                        FieldHandlerLoad handlerLoad;
                        try
                        {
                            handlerLoad =
                                srcFieldInfo.Handler.Load(fieldType, _owner._relationInfoResolver.TypeConverterFactory);
                        }
                        catch (Exception)
                        {
                            ReportTypeIncompatibility(srcFieldInfo.Handler, fieldType);
                            loaders.Add((_, ref reader, ctx) => { srcFieldInfo.Handler!.Skip(ref reader, ctx); });
                            continue;
                        }

                        loadedProps.Add(srcFieldInfo.Name);
                        if (field.PropRefSetter == null)
                        {
                            var offset = field.ByteOffset!.Value;
                            loaders.Add((obj, ref reader, ctx) =>
                            {
                                handlerLoad(ref reader, ctx, ref RawData.Ref(obj, offset));
                            });
                            continue;
                        }

                        var propRefSetter = field.PropRefSetter;
                        if (!fieldType.IsValueType)
                        {
                            loaders.Add((obj, ref reader, ctx) =>
                            {
                                object? value = null;
                                handlerLoad(ref reader, ctx, ref Unsafe.As<object, byte>(ref value));
                                propRefSetter(obj, ref Unsafe.As<object, byte>(ref value));
                            });
                            continue;
                        }

                        if (RawData.FitsInInt128(fieldType))
                        {
                            loaders.Add((obj, ref reader, ctx) =>
                            {
                                Int128 value = 0;
                                handlerLoad(ref reader, ctx, ref Unsafe.As<Int128, byte>(ref value));
                                propRefSetter(obj, ref Unsafe.As<Int128, byte>(ref value));
                            });
                            continue;
                        }

                        var stackAllocator = ReflectionMetadata.FindStackAllocatorByType(fieldType);
                        loaders.Add((obj, ref reader, ctx) =>
                        {
                            var fieldLoaderCtx = new FieldLoaderCtx
                            {
                                Object = obj,
                                Loader = handlerLoad,
                                Setter = propRefSetter,
                                Ctx = ctx,
                                Reader = ref reader
                            };

                            stackAllocator(ref Unsafe.As<FieldLoaderCtx, byte>(ref fieldLoaderCtx),
                                ref fieldLoaderCtx.StoragePtr, &Nested);

                            static void Nested(ref byte value)
                            {
                                ref var context = ref Unsafe.As<byte, FieldLoaderCtx>(ref value);
                                context.Loader(ref context.Reader, context.Ctx,
                                    ref Unsafe.AsRef<byte>((void*)context.StoragePtr));
                                context.Setter(context.Object, ref Unsafe.AsRef<byte>((void*)context.StoragePtr));
                            }
                        });
                        continue;
                    }

                    loaders.Add((_, ref reader, ctx) => { srcFieldInfo.Handler!.Skip(ref reader, ctx); });
                }

                foreach (var metadataField in metadata.Fields)
                {
                    if (loadedProps.Contains(metadataField.Name)) continue;
                    var iFieldHandlerWithInit = _owner._relationInfoResolver.FieldHandlerFactory.CreateFromType(
                        metadataField.Type,
                        FieldHandlerOptions.None) as IFieldHandlerWithInit;
                    if (iFieldHandlerWithInit == null) continue;
                    if (!iFieldHandlerWithInit.NeedInit()) continue;
                    var init = iFieldHandlerWithInit.Init();
                    anyNeedsCtx |= ((IFieldHandler)iFieldHandlerWithInit).NeedsCtx();
                    if (metadataField.PropRefSetter == null)
                    {
                        var offset = metadataField.ByteOffset!.Value;
                        loaders.Add((obj, ref _, ctx) => { init(ctx, ref RawData.Ref(obj, offset)); });
                        continue;
                    }

                    var propRefSetter = metadataField.PropRefSetter;
                    if (!metadataField.Type.IsValueType)
                    {
                        loaders.Add((obj, ref _, ctx) =>
                        {
                            object? value = null;
                            init(ctx, ref Unsafe.As<object, byte>(ref value));
                            propRefSetter(obj, ref Unsafe.As<object, byte>(ref value));
                        });
                        continue;
                    }

                    if (RawData.FitsInInt128(metadataField.Type))
                    {
                        loaders.Add((obj, ref _, ctx) =>
                        {
                            Int128 value = 0;
                            init(ctx, ref Unsafe.As<Int128, byte>(ref value));
                            propRefSetter(obj, ref Unsafe.As<Int128, byte>(ref value));
                        });
                        continue;
                    }

                    var stackAllocator = ReflectionMetadata.FindStackAllocatorByType(metadataField.Type);
                    loaders.Add((obj, ref _, ctx) =>
                    {
                        var fieldLoaderCtx = new FieldLoaderCtx
                        {
                            Object = obj,
                            Init = init,
                            Setter = propRefSetter,
                            Ctx = ctx
                        };

                        stackAllocator(ref Unsafe.As<FieldLoaderCtx, byte>(ref fieldLoaderCtx),
                            ref fieldLoaderCtx.StoragePtr, &Nested);

                        static void Nested(ref byte value)
                        {
                            ref var context = ref Unsafe.As<byte, FieldLoaderCtx>(ref value);
                            context.Init(context.Ctx, ref Unsafe.AsRef<byte>((void*)context.StoragePtr));
                            context.Setter(context.Object, ref Unsafe.AsRef<byte>((void*)context.StoragePtr));
                        }
                    });
                }

                var loadersArray = loaders.ToArray();
                if (anyNeedsCtx)
                {
                    return (transaction, ref reader, value) =>
                    {
                        var ctx = new DBReaderCtx(transaction);
                        foreach (var loader in loadersArray)
                        {
                            loader(value, ref reader, ctx);
                        }
                    };
                }

                return (_, ref reader, value) =>
                {
                    foreach (var t in loadersArray)
                    {
                        t(value, ref reader, null);
                    }
                };
            }
            else
            {
                var method = ILBuilder.Instance.NewMethod<RelationLoader>(loaderName);
                var ilGenerator = method.Generator;
                ilGenerator.DeclareLocal(instanceType);
                ilGenerator
                    .Ldarg(2)
                    .Castclass(instanceType)
                    .Stloc(0);

                var instanceTableFieldInfos = new StructList<TableFieldInfo>();
                var loadInstructions =
                    new StructList<(IFieldHandler, Action<IILGen>?, MethodInfo?, bool Init, Type ToType)>();
                var props = instanceType.GetVisibleInstanceProperties();
                var persistentNameToPropertyInfo = new RefDictionary<string, PropertyInfo>();

                var publicFields = instanceType.GetFields(BindingFlags.Public | BindingFlags.Instance);
                foreach (var field in publicFields)
                {
                    if (field.GetCustomAttribute<NotStoredAttribute>(true) != null) continue;
                    throw new BTDBException(
                        $"Public field {instanceType.ToSimpleName()}.{field.Name} must have NotStoredAttribute. It is just intermittent, until they can start to be supported.");
                }

                foreach (var pi in props)
                {
                    if (Attribute.IsDefined(pi, typeof(NotStoredAttribute), true)) continue;
                    if (pi.GetIndexParameters().Length != 0) continue;
                    var tfi = TableFieldInfo.Build(_owner.Name, pi, _owner._relationInfoResolver.FieldHandlerFactory,
                        FieldHandlerOptions.None, false);
                    instanceTableFieldInfos.Add(tfi);
                    persistentNameToPropertyInfo.GetOrAddValueRef(tfi.Name) = pi;
                }

                foreach (var srcFieldInfo in fields)
                {
                    var fieldInfo = persistentNameToPropertyInfo.GetOrFakeValueRef(srcFieldInfo.Name);
                    if (fieldInfo != null)
                    {
                        foreach (var pkField in _pkFields.Span)
                        {
                            if (pkField.Name != srcFieldInfo.Name) continue;
                            fieldInfo = null;
                            break;
                        }
                    }

                    if (fieldInfo != null)
                    {
                        var setterMethod = fieldInfo.GetAnySetMethod();
                        var fieldType = setterMethod!.GetParameters()[0].ParameterType;
                        var specializedSrcHandler =
                            srcFieldInfo.Handler!.SpecializeLoadForType(fieldType, null,
                                _owner._relationInfoResolver.FieldHandlerLogger);
                        var willLoad = specializedSrcHandler.HandledType();
                        var converterGenerator =
                            _owner._relationInfoResolver.TypeConvertorGenerator
                                .GenerateConversion(willLoad!, fieldType);
                        if (converterGenerator != null)
                        {
                            for (var i = 0; i < instanceTableFieldInfos.Count; i++)
                            {
                                if (instanceTableFieldInfos[i].Name != srcFieldInfo.Name) continue;
                                instanceTableFieldInfos.RemoveAt(i);
                                break;
                            }

                            loadInstructions.Add(
                                (specializedSrcHandler, converterGenerator, setterMethod, false, fieldType));
                            continue;
                        }

                        ReportTypeIncompatibility(specializedSrcHandler, fieldType);
                    }

                    loadInstructions.Add((srcFieldInfo.Handler!, null, null, false, null));
                }

                // Remove useless skips from end
                while (loadInstructions is { Count: > 0, Last.Item2: null })
                {
                    loadInstructions.RemoveAt(^1);
                }

                foreach (var srcFieldInfo in instanceTableFieldInfos)
                {
                    var iFieldHandlerWithInit = srcFieldInfo.Handler as IFieldHandlerWithInit;
                    if (iFieldHandlerWithInit == null) continue;
                    var specializedSrcHandler = srcFieldInfo.Handler;
                    var willLoad = specializedSrcHandler.HandledType();
                    var fieldInfo = persistentNameToPropertyInfo.GetOrFakeValueRef(srcFieldInfo.Name);
                    var setterMethod = fieldInfo.GetAnySetMethod();
                    var toType = setterMethod!.GetParameters()[0].ParameterType;
                    var converterGenerator =
                        _owner._relationInfoResolver.TypeConvertorGenerator.GenerateConversion(willLoad!,
                            toType);
                    if (converterGenerator == null) continue;
                    if (!iFieldHandlerWithInit.NeedInit()) continue;
                    loadInstructions.Add((specializedSrcHandler, converterGenerator, setterMethod, true, toType));
                }

                var anyNeedsCtx = false;
                for (var i = 0; i < loadInstructions.Count; i++)
                {
                    if (!loadInstructions[i].Item1.NeedsCtx()) continue;
                    anyNeedsCtx = true;
                    break;
                }

                if (anyNeedsCtx)
                {
                    ilGenerator.DeclareLocal(typeof(IReaderCtx));
                    ilGenerator
                        .Ldarg(0)
                        .Newobj(() => new DBReaderCtx(null))
                        .Stloc(1);
                }

                for (var i = 0; i < loadInstructions.Count; i++)
                {
                    ref var loadInstruction = ref loadInstructions[i];
                    var readerOrCtx = loadInstruction.Item1.NeedsCtx() ? (Action<IILGen>?)(il => il.Ldloc(1)) : null;
                    if (loadInstruction.Item2 != null)
                    {
                        var loc = ilGenerator.DeclareLocal(loadInstruction.ToType);
                        if (loadInstruction.Init)
                        {
                            ((IFieldHandlerWithInit)loadInstruction.Item1).Init(ilGenerator, readerOrCtx);
                        }
                        else
                        {
                            loadInstruction.Item1.Load(ilGenerator, il => il.Ldarg(1), readerOrCtx);
                        }

                        loadInstruction.Item2(ilGenerator);
                        ilGenerator
                            .Stloc(loc)
                            .Ldloc(0)
                            .Ldloc(loc)
                            .Call(loadInstruction.Item3!);
                        continue;
                    }

                    loadInstruction.Item1.Skip(ilGenerator, il => il.Ldarg(1), readerOrCtx);
                }

                ilGenerator.Ret();
                return method.Create();
            }
        }
#pragma warning restore CS0162 // Unreachable code detected
    }

    FreeContentFun?[] _valueIDictFinders = Array.Empty<FreeContentFun?>();

    RelationSaver[] _secondaryKeysSavers; //secondary key idx => sk key saver

    internal delegate void SecondaryKeyConvertSaver(IInternalObjectDBTransaction tr, ref MemWriter writer,
        ref MemReader keyReader, ref MemReader valueReader, object emptyValue);

    readonly ConcurrentDictionary<ulong, SecondaryKeyConvertSaver> _secondaryKeysConvertSavers = new();

    public delegate void SecondaryKeyValueToPKLoader(ref MemReader readerKey, ref MemWriter writer);

    readonly ConcurrentDictionary<ulong, SecondaryKeyValueToPKLoader> _secondaryKeyValueToPKLoader = new();

    public readonly struct SimpleLoaderType : IEquatable<SimpleLoaderType>
    {
        public IFieldHandler FieldHandler { get; }

        public Type RealType { get; }

        public SimpleLoaderType(IFieldHandler fieldHandler, Type realType)
        {
            FieldHandler = fieldHandler;
            RealType = realType;
        }

        public bool Equals(SimpleLoaderType other)
        {
            return FieldHandler == other.FieldHandler && RealType == other.RealType;
        }
    }

    readonly ConcurrentDictionary<SimpleLoaderType, RefReaderFun> _simpleLoader = new();

    internal readonly List<ulong> FreeContentOldDict = new();
    internal readonly List<ulong> FreeContentNewDict = new();
    public byte[] Prefix;
    internal byte[] PrefixSecondary;

    bool? _needImplementFreeContent;
    internal byte[]? PrimeSK2Real;

    // ReSharper disable once NotNullMemberIsNotInitialized - not true
    public RelationInfo(uint id, string name, IRelationBuilder builder, IInternalObjectDBTransaction tr)
        : this(id, name, builder, tr, true)
    {
    }

    internal RelationInfo(uint id, string name, IRelationBuilder builder, IInternalObjectDBTransaction tr,
        bool initialize)
    {
        _id = id;
        _name = name;
        _relationInfoResolver = builder.RelationInfoResolver;
        _interfaceType = builder.InterfaceType;
        _clientType = builder.ItemType;
        _defaultClientObject = builder.PristineItemInstance;

        CalculatePrefix();
        LoadUnresolvedVersionInfos(tr.KeyValueDBTransaction);
        ResolveVersionInfos();
        ClientRelationVersionInfo = CreateVersionInfoFromPrime(builder.ClientRelationVersionInfo);
        _hasInKeyValue = false;
        ClientVersionNeedsCtx = ClientRelationVersionInfo.NeedsCtx();
        ClientVersionValueHandlers = new IFieldHandler[ClientRelationVersionInfo.Fields.Length];
        for (int i = 0; i < ClientVersionValueHandlers.Length; i++)
        {
            ClientVersionValueHandlers[i] = ClientRelationVersionInfo.Fields.Span[i].Handler!;
        }

        foreach (var fieldInfo in ClientRelationVersionInfo.PrimaryKeyFields.Span)
        {
            if (!fieldInfo.InKeyValue) continue;
            _hasInKeyValue = true;
            break;
        }

        Extensions.RegisterFieldHandlers(ClientRelationVersionInfo.GetAllFields().ToArray().Select(a => a.Handler),
            tr.Owner);
        foreach (var loadType in builder.LoadTypes)
        {
            ItemLoaderInfos.Add(new(this, loadType));
        }

        if (LastPersistedVersion > 0 &&
            RelationVersionInfo.Equal(_relationVersions[LastPersistedVersion]!, ClientRelationVersionInfo))
        {
            _relationVersions[LastPersistedVersion] = ClientRelationVersionInfo;
            ClientTypeVersion = LastPersistedVersion;
        }
        else
        {
            ClientTypeVersion = LastPersistedVersion + 1;
            _relationVersions[ClientTypeVersion] = ClientRelationVersionInfo;
        }

        CreateCreatorLoadersAndSavers(tr.Owner.ActualOptions.Container);
        if (initialize) Initialize(tr);
    }

    internal bool DeferredInitialization;

    internal bool NeedsInitialization(IInternalObjectDBTransaction tr)
    {
        if (ClientTypeVersion != LastPersistedVersion) return true;
        var count = GetRelationCount(tr);
        foreach (var index in ClientRelationVersionInfo.SecondaryKeys.Keys)
            if (WrongCountInSecondaryKey(tr.KeyValueDBTransaction, count, index)) return true;
        return false;
    }

    internal void Initialize(IInternalObjectDBTransaction tr)
    {
        if (ClientTypeVersion == LastPersistedVersion)
        {
            CheckSecondaryKeys(tr, ClientRelationVersionInfo);
        }
        else
        {
            WriteRelationMetadata(tr);
            if (LastPersistedVersion == 0) WriteRelationName(tr);
            if (LastPersistedVersion > 0)
            {
                CheckThatPrimaryKeyHasNotChanged(tr, _name, ClientRelationVersionInfo,
                    _relationVersions[LastPersistedVersion]!);
                UpdateSecondaryKeys(tr, ClientRelationVersionInfo, _relationVersions[LastPersistedVersion]!);
            }
        }
    }

    void WriteRelationName(IInternalObjectDBTransaction tr)
    {
        Span<byte> buffer = stackalloc byte[256];
        var writer = MemWriter.CreateFromStackAllocatedSpan(buffer);
        writer.WriteBlock(ObjectDB.RelationNamesPrefix);
        writer.WriteString(_name);
        using var cursor = tr.KeyValueDBTransaction.CreateCursor();
        Span<byte> idBuffer = stackalloc byte[8];
        var idWriter = MemWriter.CreateFromStackAllocatedSpan(idBuffer);
        idWriter.WriteVUInt32(_id);
        cursor.CreateOrUpdateKeyValue(writer.GetSpan(), idWriter.GetSpan());
    }

    [SkipLocalsInit]
    void WriteRelationMetadata(IObjectDBTransaction tr)
    {
        Span<byte> buffer = stackalloc byte[16];
        var writerKey = MemWriter.CreateFromStackAllocatedSpan(buffer);
        writerKey.WriteByteArrayRaw(ObjectDB.RelationVersionsPrefix);
        writerKey.WriteVUInt32(_id);
        writerKey.WriteVUInt32(ClientTypeVersion);
        Span<byte> buffer2 = stackalloc byte[4096];
        var writerValue = MemWriter.CreateFromStackAllocatedSpan(buffer2);
        ClientRelationVersionInfo.Save(ref writerValue);
        using var cursor = tr.KeyValueDBTransaction.CreateCursor();
        cursor.CreateOrUpdateKeyValue(writerKey.GetSpan(), writerValue.GetSpan());
    }

    void CheckThatPrimaryKeyHasNotChanged(IInternalObjectDBTransaction tr, string name,
        RelationVersionInfo info, RelationVersionInfo previousInfo)
    {
        var db = tr.Owner;
        var pkFields = info.PrimaryKeyFields;
        var prevPkFields = previousInfo.PrimaryKeyFields;
        var pkFieldsUnique = CountNonInKeyValues(pkFields);
        var prevPkFieldsUnique = CountNonInKeyValues(prevPkFields);

        if (pkFieldsUnique != prevPkFieldsUnique)
        {
            if (db.ActualOptions.SelfHealing)
            {
                db.Logger?.ReportIncompatiblePrimaryKey(name, $"{pkFields.Length}!={prevPkFields.Length}");
                ClearRelationData(tr, previousInfo);
                return;
            }

            throw new BTDBException(
                $"Change of primary key in relation '{name}' is not allowed. Field count {pkFields.Length} != {prevPkFields.Length}.");
        }

        for (var i = 0; i < pkFieldsUnique; i++)
        {
            if (ArePrimaryKeyFieldsCompatible(pkFields.Span[i].Handler!, prevPkFields.Span[i].Handler!)) continue;
            db.Logger?.ReportIncompatiblePrimaryKey(name, pkFields.Span[i].Name);
            if (db.ActualOptions.SelfHealing)
            {
                ClearRelationData(tr, previousInfo);
                return;
            }

            throw new BTDBException(
                $"Change of primary key in relation '{name}' is not allowed. Field '{pkFields.Span[i].Name}' is not compatible.");
        }

        if (pkFields.Length == prevPkFields.Length)
        {
            for (int i = pkFieldsUnique; i < pkFields.Length; i++)
            {
                if (!ArePrimaryKeyFieldsCompatible(pkFields.Span[i].Handler!, prevPkFields.Span[i].Handler!) ||
                    IsMoved(i))
                    goto NeedRebuild;
            }

            return;
        }

        NeedRebuild:

        // Content of fields moved from the key exists only there, so it must be stored into the value as well
        var valueNeedsRewrite = false;
        for (var i = prevPkFieldsUnique; i < prevPkFields.Length; i++)
        {
            valueNeedsRewrite |= HasStoredField(info.Fields, prevPkFields.Span[i].Name);
        }

        ItemLoaderInfos.Add(new(this, _clientType, prevPkFields));
        var enumeratorType = typeof(RelationEnumerator<>).MakeGenericType(_clientType);
        using var cursor = tr.KeyValueDBTransaction.CreateCursor();
        var keyWriter = new MemWriter();
        var valueWriter = new MemWriter();

        foreach (var obj in (IEnumerable)Activator.CreateInstance(enumeratorType, tr, this, Prefix,
                     (int)ItemLoaderInfos.Count - 1)!)
        {
            keyWriter.WriteBlock(Prefix);
            var lenOfPkWoInKeyValues = PrimaryKeysSaver(tr, ref keyWriter, obj);
            var keyBytes = keyWriter.GetSpan();
            // Without any InKeyValue field the whole new key is the unique part of the old one
            if (lenOfPkWoInKeyValues == 0) lenOfPkWoInKeyValues = keyBytes.Length;
            var updateResult = cursor.UpdateKeySuffix(keyBytes, (uint)lenOfPkWoInKeyValues);
            if (valueNeedsRewrite && updateResult is UpdateKeySuffixResult.Updated or UpdateKeySuffixResult.NothingToDo)
            {
                RewriteValue(tr, cursor, keyBytes, ref valueWriter, obj);
            }

            keyWriter.Reset();
        }

        ItemLoaderInfos.RemoveAt(^1);
        return;

        // Same named field elsewhere in the other version means that content moved, otherwise it is just a rename
        bool IsMoved(int index)
        {
            var newName = pkFields.Span[index].Name;
            var prevName = prevPkFields.Span[index].Name;
            return newName != prevName &&
                   (HasStoredField(pkFields, prevName) || HasStoredField(info.Fields, prevName) ||
                    HasStoredField(prevPkFields, newName) || HasStoredField(previousInfo.Fields, newName));
        }

        static bool HasStoredField(ReadOnlyMemory<TableFieldInfo> fields, string name)
        {
            foreach (var field in fields.Span)
            {
                if (!field.Computed && field.Name == name) return true;
            }

            return false;
        }

        int CountNonInKeyValues(ReadOnlyMemory<TableFieldInfo> fields)
        {
            var res = 0;
            foreach (var field in fields.Span)
            {
                if (field.InKeyValue) continue;
                res++;
            }

            return res;
        }
    }

    void RewriteValue(IInternalObjectDBTransaction tr, IKeyValueDBCursor cursor, ReadOnlySpan<byte> keyBytes,
        ref MemWriter valueWriter, object obj)
    {
        valueWriter.WriteVUInt32(ClientTypeVersion);
        ValueSaver(tr, ref valueWriter, obj);
        var valueBytes = valueWriter.GetSpan();
        var buffer = Span<byte>.Empty;
        var oldValueBytes = cursor.GetValueSpan(ref buffer, true);
        cursor.CreateOrUpdateKeyValue(keyBytes, valueBytes);

        FreeContentOldDict.Clear();
        FindUsedObjectsToFree(tr, oldValueBytes, FreeContentOldDict);
        if (FreeContentOldDict.Count > 0)
        {
            FreeContentNewDict.Clear();
            FindUsedObjectsToFree(tr, valueBytes, FreeContentNewDict);
            foreach (var dictId in FreeContentOldDict)
            {
                if (!FreeContentNewDict.Contains(dictId)) FreeIDictionary(tr, dictId);
            }
        }

        valueWriter.Reset();
    }

    static bool ArePrimaryKeyFieldsCompatible(IFieldHandler newHandler, IFieldHandler previousHandler)
    {
        // Same handler with same configuration stores keys in the same format, for example Tuple and ValueTuple
        if (newHandler.Name == previousHandler.Name &&
            newHandler.Configuration.AsSpan().SequenceEqual(previousHandler.Configuration))
            return true;
        var newHandledType = newHandler.HandledType();
        var previousHandledType = previousHandler.HandledType();
        if (newHandledType == previousHandledType)
            return true;
        if (newHandledType!.IsEnum && previousHandledType!.IsEnum)
        {
            return true;
        }

        return false;
    }

    public bool NeedImplementFreeContent()
    {
        if (!_needImplementFreeContent.HasValue)
        {
            CalcNeedImplementFreeContent();
        }

        return _needImplementFreeContent!.Value;
    }

    void CalcNeedImplementFreeContent()
    {
        for (var i = 0; i < _relationVersions.Length; i++)
        {
            if (_relationVersions[i] == null) continue;
            GetIDictFinder((uint)i);
            if (_needImplementFreeContent.HasValue)
                return;
        }

        _needImplementFreeContent = false;
    }

    void CheckSecondaryKeys(IInternalObjectDBTransaction tr, RelationVersionInfo info)
    {
        var count = GetRelationCount(tr);
        var secKeysToAdd = new StructList<KeyValuePair<uint, SecondaryKeyInfo>>();
        foreach (var sk in info.SecondaryKeys)
        {
            if (WrongCountInSecondaryKey(tr.KeyValueDBTransaction, count, sk.Key))
            {
                DeleteSecondaryKey(tr.KeyValueDBTransaction, sk.Key);
                secKeysToAdd.Add(sk);
            }
        }

        if (secKeysToAdd.Count > 0)
            CalculateSecondaryKey(tr, secKeysToAdd);
    }

    long GetRelationCount(IInternalObjectDBTransaction tr)
    {
        using var cursor = tr.KeyValueDBTransaction.CreateCursor();
        return cursor.GetKeyValueCount(Prefix);
    }

    void UpdateSecondaryKeys(IInternalObjectDBTransaction tr, RelationVersionInfo info,
        RelationVersionInfo previousInfo)
    {
        var count = GetRelationCount(tr);
        foreach (var prevIdx in previousInfo.SecondaryKeys.Keys)
        {
            if (!info.SecondaryKeys.ContainsKey(prevIdx))
                DeleteSecondaryKey(tr.KeyValueDBTransaction, prevIdx);
        }

        var secKeysToAdd = new StructList<KeyValuePair<uint, SecondaryKeyInfo>>();
        foreach (var sk in info.SecondaryKeys)
        {
            if (!previousInfo.SecondaryKeys.ContainsKey(sk.Key))
            {
                secKeysToAdd.Add(sk);
            }
            else if (WrongCountInSecondaryKey(tr.KeyValueDBTransaction, count, sk.Key))
            {
                DeleteSecondaryKey(tr.KeyValueDBTransaction, sk.Key);
                secKeysToAdd.Add(sk);
            }
        }

        if (secKeysToAdd.Count > 0)
            CalculateSecondaryKey(tr, secKeysToAdd);
    }

    bool WrongCountInSecondaryKey(IKeyValueDBTransaction tr, long count, uint index)
    {
        using var cursor = tr.CreateCursor();
        return count != cursor.GetKeyValueCount(GetPrefixToSecondaryKey(index, stackalloc byte[8]));
    }

    void ClearRelationData(IInternalObjectDBTransaction tr, RelationVersionInfo info)
    {
        foreach (var prevIdx in info.SecondaryKeys.Keys)
        {
            DeleteSecondaryKey(tr.KeyValueDBTransaction, prevIdx);
        }

        var writer = MemWriter.CreateFromStackAllocatedSpan(stackalloc byte[8]);
        writer.WriteBlock(ObjectDB.AllRelationsPKPrefix);
        writer.WriteVUInt32(Id);

        using var cursor = tr.KeyValueDBTransaction.CreateCursor();
        cursor.EraseAll(writer.GetSpan());
    }

    void DeleteSecondaryKey(IKeyValueDBTransaction keyValueTr, uint index)
    {
        using var cursor = keyValueTr.CreateCursor();
        cursor.EraseAll(GetPrefixToSecondaryKey(index, stackalloc byte[8]));
    }

    ReadOnlySpan<byte> GetPrefixToSecondaryKey(uint index, Span<byte> buf)
    {
        var writer = MemWriter.CreateFromStackAllocatedSpan(buf);
        writer.WriteBlock(PrefixSecondary);
        writer.WriteUInt8((byte)index);
        return writer.GetSpan();
    }

    void CalculateSecondaryKey(IInternalObjectDBTransaction tr,
        ReadOnlySpan<KeyValuePair<uint, SecondaryKeyInfo>> indexes)
    {
        var enumeratorType = typeof(RelationEnumerator<>).MakeGenericType(_clientType);

        var keySavers = new RelationSaver[indexes.Length];

        for (var i = 0; i < indexes.Length; i++)
        {
            keySavers[i] = CreateSaver(ClientRelationVersionInfo.GetSecondaryKeyFields(indexes[i].Key),
                $"Relation_{Name}_Upgrade_SK_{indexes[i].Value.Name}_KeySaver", false);
        }

        var keyWriter = new MemWriter();
        using var cursor = tr.KeyValueDBTransaction.CreateCursor();

        foreach (var obj in (IEnumerable)Activator.CreateInstance(enumeratorType, tr, this, Prefix, 0)!)
        {
            for (var i = 0; i < indexes.Length; i++)
            {
                keyWriter.WriteBlock(PrefixSecondary);
                keyWriter.WriteUInt8((byte)indexes[i].Key);
                keySavers[i](tr, ref keyWriter, obj!);
                var keyBytes = keyWriter.GetSpanAndReset();

                if (!cursor.CreateOrUpdateKeyValue(keyBytes, new()))
                    throw new BTDBException("Internal error, secondary key bytes must be always unique.");
            }
        }
    }

    [SkipLocalsInit]
    unsafe void LoadUnresolvedVersionInfos(IKeyValueDBTransaction tr)
    {
        LastPersistedVersion = 0;
        Span<byte> buf = stackalloc byte[8];
        var writer = MemWriter.CreateFromStackAllocatedSpan(buf);
        writer.WriteByteArrayRaw(ObjectDB.RelationVersionsPrefix);
        writer.WriteVUInt32(_id);
        var prefix = writer.GetSpan();
        var relationVersions = new Dictionary<uint, RelationVersionInfo>();
        using var cursor = tr.CreateCursor();
        Span<byte> keyBuffer = stackalloc byte[16];
        Span<byte> valueBuffer = stackalloc byte[4096];
        while (cursor.FindNextKey(prefix))
        {
            var valueSpan = cursor.GetValueSpan(ref valueBuffer);
            fixed (void* _ = valueSpan)
            {
                var valueReader = MemReader.CreateFromPinnedSpan(valueSpan);
                LastPersistedVersion = (uint)PackUnpack.UnpackVUInt(cursor.GetKeySpan(ref keyBuffer)[prefix.Length..]);
                var relationVersionInfo = RelationVersionInfo.LoadUnresolved(ref valueReader, _name);
                relationVersions[LastPersistedVersion] = relationVersionInfo;
            }
        }

        _relationVersions = new RelationVersionInfo[LastPersistedVersion + 2];
        foreach (var (key, value) in relationVersions)
        {
            _relationVersions[key] = value;
        }

        _valueIDictFinders = new FreeContentFun?[_relationVersions.Length];
    }

    void ResolveVersionInfos()
    {
        foreach (var versionInfo in _relationVersions)
        {
            versionInfo?.ResolveFieldHandlers(_relationInfoResolver.FieldHandlerFactory);
        }
    }

    internal uint Id => _id;

    internal string Name => _name;

    internal Type ClientType => _clientType;

    internal Type? InterfaceType => _interfaceType;

    internal object DefaultClientObject => _defaultClientObject;

    internal RelationVersionInfo ClientRelationVersionInfo { get; }

    internal IEnumerable<(uint Version, RelationVersionInfo Info)> RelationVersions
    {
        get
        {
            for (var version = 0u; version < _relationVersions.Length; version++)
                if (_relationVersions[version] != null)
                    yield return (version, _relationVersions[version]!);
        }
    }

    internal ITypeConverterFactory TypeConverterFactory => _relationInfoResolver.TypeConverterFactory;

    RelationQueryCache? _queryCache;

    /// Templates of Query&lt;T&gt;() expressions, rebuilt when the relation's versions change.
    internal RelationQueryCache QueryCache
    {
        get
        {
            var cache = _queryCache;
            if (cache != null && ReferenceEquals(cache.VersionStamp, _relationVersions)) return cache;
            return _queryCache = new(_relationVersions);
        }
    }

    internal uint LastPersistedVersion { get; set; }

    internal uint ClientTypeVersion { get; }

    void CreateCreatorLoadersAndSavers(IContainer? container)
    {
        StructList<TableFieldInfo> filteredFields = new();
        foreach (var tableFieldInfo in ClientRelationVersionInfo.Fields.Span)
        {
            if (tableFieldInfo.Computed) continue;
            filteredFields.Add(tableFieldInfo);
        }

        _valueSaver = CreateSaver(filteredFields, $"RelationValueSaver_{Name}", false);
        _primaryKeysSaver = CreateSaver(ClientRelationVersionInfo.PrimaryKeyFields.Span,
            $"RelationKeySaver_{Name}", true);
        _beforeRemove = CreateBeforeRemove(container);
        if (ClientRelationVersionInfo.SecondaryKeys.Count > 0)
        {
            _secondaryKeysSavers = new RelationSaver[ClientRelationVersionInfo.SecondaryKeys.Keys.Max() + 1];
            foreach (var (idx, secondaryKeyInfo) in ClientRelationVersionInfo.SecondaryKeys)
            {
                _secondaryKeysSavers[idx] = CreateSaver(
                    ClientRelationVersionInfo.GetSecondaryKeyFields(idx),
                    $"Relation_{Name}_SK_{secondaryKeyInfo.Name}_KeySaver", false);
            }
        }
    }

    internal RelationSaver ValueSaver => _valueSaver;

    internal RelationSaver PrimaryKeysSaver => _primaryKeysSaver;

    internal RelationBeforeRemove? BeforeRemove => _beforeRemove;
    internal bool HasInKeyValue => _hasInKeyValue;

    unsafe void CreateSaverItems(ref StructList<RelationSaverItem> saveInstructions, ClassMetadata metadata,
        ReadOnlySpan<TableFieldInfo> fields, bool forPrimaryKey)
    {
        var wasInKeyValueField = false;
        foreach (var field in fields)
        {
            if (field.InKeyValue && forPrimaryKey)
            {
                if (!wasInKeyValueField)
                {
                    wasInKeyValueField = true;
                    saveInstructions.Add((ref writer, _, _, ref keyValue) =>
                        {
                            keyValue = (int)writer.NoControllerGetCurrentPosition();
                        }
                    );
                }
            }

            var fieldInfo = metadata.Fields.First(f => f.Name == field.Name);
            var saver = field.Handler!.Save(fieldInfo.Type, _relationInfoResolver.TypeConverterFactory);
            var propRefGetter = fieldInfo.PropRefGetter;
            if (propRefGetter != null)
            {
                var fieldType = fieldInfo.Type;
                if (!fieldType.IsValueType)
                {
                    saveInstructions.Add((ref writer, ctx, value, ref _) =>
                    {
                        object? val = null;
                        propRefGetter(value, ref Unsafe.As<object, byte>(ref val));
                        saver(ref writer, ctx, ref Unsafe.As<object, byte>(ref val));
                    });
                }
                else if (RawData.FitsInInt128(fieldType))
                {
                    saveInstructions.Add((ref writer, ctx, value, ref _) =>
                    {
                        Int128 val = default;
                        propRefGetter(value, ref Unsafe.As<Int128, byte>(ref val));
                        saver(ref writer, ctx, ref Unsafe.As<Int128, byte>(ref val));
                    });
                }
                else
                {
                    var stackAllocator = ReflectionMetadata.FindStackAllocatorByType(fieldType);
                    saveInstructions.Add((ref writer, ctx, value, ref _) =>
                    {
                        var fieldSaverCtx = new FieldSaverCtx
                        {
                            Object = value!,
                            Saver = saver,
                            Getter = propRefGetter,
                            Ctx = ctx,
                            Writer = ref writer
                        };

                        stackAllocator(ref Unsafe.As<FieldSaverCtx, byte>(ref fieldSaverCtx),
                            ref fieldSaverCtx.StoragePtr, &Nested);

                        static void Nested(ref byte value)
                        {
                            ref var context = ref Unsafe.As<byte, FieldSaverCtx>(ref value);
                            context.Getter(context.Object, ref Unsafe.AsRef<byte>((void*)context.StoragePtr));
                            context.Saver(ref context.Writer, context.Ctx,
                                ref Unsafe.AsRef<byte>((void*)context.StoragePtr));
                        }
                    });
                }
            }
            else
            {
                var offset = fieldInfo.ByteOffset!.Value;
                saveInstructions.Add((ref writer, ctx, value, ref _) =>
                {
                    saver(ref writer, ctx, ref RawData.Ref(value, offset));
                });
            }
        }
    }

    void CreateSaverIl(IILGen ilGen, ReadOnlySpan<TableFieldInfo> fields,
        Action<IILGen> pushInstance,
        Action<IILGen> pushWriter, Action<IILGen> pushTransaction, Action<IILGen>? pushLenOfKey)
    {
        var writerCtxLocal = CreateWriterCtx(ilGen, fields, pushTransaction);
        var props = ClientType.GetVisibleInstanceProperties();
        var wasInKeyValueField = false;
        foreach (var field in fields)
        {
            if (field.InKeyValue && pushLenOfKey != null)
            {
                if (!wasInKeyValueField)
                {
                    wasInKeyValueField = true;
                    pushWriter(ilGen);
                    ilGen.Call(typeof(MemWriter).GetMethod(nameof(MemWriter.NoControllerGetCurrentPosition))!);
                    ilGen.ConvI4();
                    pushLenOfKey(ilGen);
                }
            }

            var getter = props.First(p => GetPersistentName(p) == field.Name).GetAnyGetMethod();
            var handler = field.Handler!.SpecializeSaveForType(getter!.ReturnType);
            handler.Save(ilGen, pushWriter, il => il.Ldloc(writerCtxLocal!), il =>
            {
                il.Do(pushInstance);
                il.Callvirt(getter);
                _relationInfoResolver.TypeConvertorGenerator.GenerateConversion(getter.ReturnType,
                    handler.HandledType()!)!(il);
            });
        }
    }

    static IILLocal? CreateWriterCtx(IILGen ilGenerator, ReadOnlySpan<TableFieldInfo> fields,
        Action<IILGen> pushTransaction)
    {
        var anyNeedsCtx = false;
        foreach (var field in fields)
        {
            if (field.Handler!.NeedsCtx())
            {
                anyNeedsCtx = true;
                break;
            }
        }

        IILLocal writerCtxLocal = null;
        if (anyNeedsCtx)
        {
            writerCtxLocal = ilGenerator.DeclareLocal(typeof(IWriterCtx));
            ilGenerator
                .Do(pushTransaction)
                .Newobj(() => new DBWriterCtx(null))
                .Stloc(writerCtxLocal);
        }

        return writerCtxLocal;
    }

    static void StoreNthArgumentOfTypeIntoLoc(IILGen il, ushort argIdx, Type type, ushort locIdx)
    {
        il
            .Ldarg(argIdx)
            .Castclass(type)
            .Stloc(locIdx);
    }

    struct LocalAndHandler
    {
        public IILLocal Local;
        public IFieldHandler Handler;
    }

    ref struct BytesToSKSaverCtx
    {
        public IInternalObjectDBTransaction Transaction;
        public ref MemWriter Writer;
        public MemReader KeyReader;
        public MemReader ValueReader;
        public object EmptyObject;
        public IReaderCtx ReaderCtx;
        public IWriterCtx WriterCtx;
        public MemWriter TempWriter;
        public Span<(uint FromOfs, uint ToOfs)> TempStorageOffsets;
        public nint StoragePtr;
        public FieldHandlerLoad Loader;
        public FieldHandlerSave Saver;
        public int StorageIndex;
        public unsafe delegate*<object, ref byte, void> Getter;
    }

    delegate void BytesToSKSaverAction(ref BytesToSKSaverCtx ctx);

    unsafe SecondaryKeyConvertSaver CreateBytesToSKSaver(uint version, uint secondaryKeyIndex, string saverName)
    {
        var pks = ClientRelationVersionInfo.PrimaryKeyFields.Span;
        var skFieldIds = ClientRelationVersionInfo.SecondaryKeys[secondaryKeyIndex].Fields;
        var skFields = ClientRelationVersionInfo.GetSecondaryKeyFields(secondaryKeyIndex).ToArray();
        var valueFields = _relationVersions[version]!.Fields.Span;

        if (IFieldHandler.UseNoEmitForRelations)
        {
            var processedKeyFields = 0;
            var processedValueFields = 0;
            var needsReaderCtx = false;
            var needsWriterCtx = false;
            var outOfOrderCount = 0;
            var actions = new StructList<BytesToSKSaverAction>();
            var outOfOrderSkParts = new Dictionary<int, (bool IsFromPrimaryKey, int StorageIdx)>();
            for (var skFieldIdx = 0; skFieldIdx < skFieldIds.Count; skFieldIdx++)
            {
                if (outOfOrderSkParts.TryGetValue(skFieldIdx, out var saveLocalInfo))
                {
                    var storageIdx = saveLocalInfo.StorageIdx;
                    if (saveLocalInfo.IsFromPrimaryKey)
                    {
                        actions.Add((ref ctx) =>
                        {
                            var (fromOfs, toOfs) = ctx.TempStorageOffsets[storageIdx];
                            ctx.KeyReader.CopyAbsoluteToWriter(fromOfs, toOfs - fromOfs, ref ctx.Writer);
                        });
                    }
                    else
                    {
                        actions.Add((ref ctx) =>
                        {
                            var (fromOfs, toOfs) = ctx.TempStorageOffsets[storageIdx];
                            ctx.TempWriter.CopyAbsoluteToWriter(fromOfs, toOfs - fromOfs, ref ctx.Writer);
                        });
                    }

                    continue;
                }

                var skf = skFieldIds[skFieldIdx];
                if (skf.IsFromPrimaryKey)
                {
                    for (var pkIdx = processedKeyFields; pkIdx < skf.Index; pkIdx++)
                    {
                        //all PK parts are contained in SK
                        FindPosition(pkIdx, skFieldIds, out var skFieldIdxForPk);
                        outOfOrderSkParts[skFieldIdxForPk] = (true, outOfOrderCount);
                        var handler2 = pks[pkIdx].Handler!;
                        Debug.Assert(handler2.Name == skFields[skFieldIdxForPk].Handler.Name);
                        needsReaderCtx |= handler2.NeedsCtx();
                        var storageIndex = outOfOrderCount;
                        actions.Add((ref ctx) =>
                        {
                            ctx.TempStorageOffsets[storageIndex].FromOfs =
                                (uint)ctx.KeyReader.GetCurrentPositionWithoutController();
                            handler2.Skip(ref ctx.KeyReader, ctx.ReaderCtx);
                            ctx.TempStorageOffsets[storageIndex].ToOfs =
                                (uint)ctx.KeyReader.GetCurrentPositionWithoutController();
                        });
                        outOfOrderCount++;
                    }

                    var handler = pks[(int)skf.Index].Handler!;
                    Debug.Assert(handler.Name == skFields[skFieldIdx].Handler.Name);
                    needsReaderCtx |= handler.NeedsCtx();
                    actions.Add((ref ctx) =>
                    {
                        var fromOfs = (uint)ctx.KeyReader.GetCurrentPositionWithoutController();
                        handler.Skip(ref ctx.KeyReader, ctx.ReaderCtx);
                        var toOfs = (uint)ctx.KeyReader.GetCurrentPositionWithoutController();
                        ctx.KeyReader.CopyAbsoluteToWriter(fromOfs, toOfs - fromOfs, ref ctx.Writer);
                    });
                    processedKeyFields = (int)skf.Index + 1;
                }
                else
                {
                    var valueFieldIdx = -1;
                    for (var i = 0; i < valueFields.Length; i++)
                    {
                        if (valueFields[i].Name == skFields[skFieldIdx].Name)
                        {
                            valueFieldIdx = i;
                            break;
                        }
                    }

                    if (valueFieldIdx >= 0)
                    {
                        for (var valueIdx = processedValueFields; valueIdx < valueFieldIdx; valueIdx++)
                        {
                            var valueField = valueFields[valueIdx];
                            var storeForSkIndex = -1;
                            for (var i = 0; i < skFields.Length; i++)
                            {
                                if (skFields[i].Name == valueField.Name)
                                {
                                    storeForSkIndex = i;
                                    break;
                                }
                            }

                            var handler3 = valueField.Handler!;
                            needsReaderCtx |= handler3.NeedsCtx();
                            if (storeForSkIndex == -1)
                            {
                                actions.Add((ref ctx) => { handler3.Skip(ref ctx.ValueReader, ctx.ReaderCtx); });
                            }
                            else
                            {
                                outOfOrderSkParts[storeForSkIndex] = (false, outOfOrderCount);
                                var storageIndex = outOfOrderCount;
                                var handlerTo3 = skFields[storeForSkIndex].Handler!;
                                needsWriterCtx |= handlerTo3.NeedsCtx();
                                if (GetSerializedFieldCopy(handler3, handlerTo3).Copy is { } copyToTemp)
                                {
                                    actions.Add((ref ctx) =>
                                    {
                                        ctx.TempStorageOffsets[storageIndex].FromOfs =
                                            ctx.TempWriter.NoControllerGetCurrentPosition();
                                        copyToTemp(ref ctx.ValueReader, ref ctx.TempWriter);
                                        ctx.TempStorageOffsets[storageIndex].ToOfs =
                                            ctx.TempWriter.NoControllerGetCurrentPosition();
                                    });
                                    outOfOrderCount++;
                                    continue;
                                }

                                var fieldType3 = handlerTo3.HandledType()!;
                                var loader3 = handler3.Load(fieldType3,
                                    _relationInfoResolver.TypeConverterFactory);
                                var saver3 = handlerTo3.Save(fieldType3,
                                    _relationInfoResolver.TypeConverterFactory);
                                if (RawData.FitsInInt128(fieldType3))
                                {
                                    actions.Add((ref ctx) =>
                                    {
                                        UInt128 value = default;
                                        loader3(ref ctx.ValueReader, ctx.ReaderCtx,
                                            ref Unsafe.As<UInt128, byte>(ref value));
                                        ctx.TempStorageOffsets[storageIndex].FromOfs =
                                            ctx.TempWriter.NoControllerGetCurrentPosition();
                                        saver3(ref ctx.TempWriter, ctx.WriterCtx,
                                            ref Unsafe.As<UInt128, byte>(ref value));
                                        ctx.TempStorageOffsets[storageIndex].ToOfs =
                                            ctx.TempWriter.NoControllerGetCurrentPosition();
                                    });
                                }
                                else if (!fieldType3.IsValueType)
                                {
                                    actions.Add((ref ctx) =>
                                    {
                                        object value = null!;
                                        loader3(ref ctx.ValueReader, ctx.ReaderCtx,
                                            ref Unsafe.As<object, byte>(ref value));
                                        ctx.TempStorageOffsets[storageIndex].FromOfs =
                                            ctx.TempWriter.NoControllerGetCurrentPosition();
                                        saver3(ref ctx.TempWriter, ctx.WriterCtx,
                                            ref Unsafe.As<object, byte>(ref value));
                                        ctx.TempStorageOffsets[storageIndex].ToOfs =
                                            ctx.TempWriter.NoControllerGetCurrentPosition();
                                    });
                                }
                                else
                                {
                                    var stackAllocator = ReflectionMetadata.FindStackAllocatorByType(fieldType3);
                                    actions.Add((ref ctx) =>
                                    {
                                        ctx.Loader = loader3;
                                        ctx.Saver = saver3;
                                        ctx.StorageIndex = storageIndex;
                                        stackAllocator(ref Unsafe.As<BytesToSKSaverCtx, byte>(ref ctx),
                                            ref ctx.StoragePtr, &Nested);

                                        static void Nested(ref byte value)
                                        {
                                            ref var context = ref Unsafe.As<byte, BytesToSKSaverCtx>(ref value);
                                            context.Loader(ref context.ValueReader, context.ReaderCtx,
                                                ref Unsafe.AsRef<byte>((void*)context.StoragePtr));
                                            context.TempStorageOffsets[context.StorageIndex].FromOfs =
                                                context.TempWriter.NoControllerGetCurrentPosition();
                                            context.Saver(ref context.TempWriter, context.WriterCtx,
                                                ref Unsafe.AsRef<byte>((void*)context.StoragePtr));
                                            context.TempStorageOffsets[context.StorageIndex].ToOfs =
                                                context.TempWriter.NoControllerGetCurrentPosition();
                                        }
                                    });
                                }

                                outOfOrderCount++;
                            }
                        }

                        var handler = valueFields[valueFieldIdx].Handler!;
                        needsReaderCtx |= handler.NeedsCtx();
                        var handlerTo = skFields[skFieldIdx].Handler!;
                        needsWriterCtx |= handlerTo.NeedsCtx();
                        if (GetSerializedFieldCopy(handler, handlerTo).Copy is { } copyToOutput)
                        {
                            actions.Add((ref ctx) => copyToOutput(ref ctx.ValueReader, ref ctx.Writer));
                            processedValueFields = valueFieldIdx + 1;
                            continue;
                        }

                        var fieldType = handlerTo.HandledType()!;
                        var loader = handler.Load(fieldType,
                            _relationInfoResolver.TypeConverterFactory);
                        var saver = handlerTo.Save(fieldType,
                            _relationInfoResolver.TypeConverterFactory);

                        if (RawData.FitsInInt128(fieldType))
                        {
                            actions.Add((ref ctx) =>
                            {
                                UInt128 value = default;
                                loader(ref ctx.ValueReader, ctx.ReaderCtx,
                                    ref Unsafe.As<UInt128, byte>(ref value));
                                saver(ref ctx.Writer, ctx.WriterCtx,
                                    ref Unsafe.As<UInt128, byte>(ref value));
                            });
                        }
                        else if (!fieldType.IsValueType)
                        {
                            actions.Add((ref ctx) =>
                            {
                                object value = null!;
                                loader(ref ctx.ValueReader, ctx.ReaderCtx,
                                    ref Unsafe.As<object, byte>(ref value));
                                saver(ref ctx.Writer, ctx.WriterCtx,
                                    ref Unsafe.As<object, byte>(ref value));
                            });
                        }
                        else
                        {
                            var stackAllocator = ReflectionMetadata.FindStackAllocatorByType(fieldType);
                            actions.Add((ref ctx) =>
                            {
                                ctx.Loader = loader;
                                ctx.Saver = saver;
                                stackAllocator(ref Unsafe.As<BytesToSKSaverCtx, byte>(ref ctx),
                                    ref ctx.StoragePtr, &Nested);

                                static void Nested(ref byte value)
                                {
                                    ref var context = ref Unsafe.As<byte, BytesToSKSaverCtx>(ref value);
                                    context.Loader(ref context.ValueReader, context.ReaderCtx,
                                        ref Unsafe.AsRef<byte>((void*)context.StoragePtr));
                                    context.Saver(ref context.Writer, context.WriterCtx,
                                        ref Unsafe.AsRef<byte>((void*)context.StoragePtr));
                                }
                            });
                        }

                        processedValueFields = valueFieldIdx + 1;
                    }
                    else
                    {
                        //the older version of value does not contain sk field - store field from default value (can be initialized in constructor)
                        var metadata = ReflectionMetadata.FindByType(ClientType);
                        FieldMetadata? fieldMeta = null;
                        foreach (var fieldMetadata in metadata.Fields)
                        {
                            if (fieldMetadata.Name == skFields[skFieldIdx].Name)
                            {
                                fieldMeta = fieldMetadata;
                            }
                        }

                        if (fieldMeta == null)
                        {
                            throw new BTDBException(
                                $"Cannot find field metadata for field {skFields[skFieldIdx].Name} in type {ClientType}");
                        }

                        var handlerTo = skFields[skFieldIdx].Handler!;
                        needsWriterCtx |= handlerTo.NeedsCtx();
                        var fieldType = fieldMeta.Type;
                        var saver = handlerTo.Save(fieldType,
                            _relationInfoResolver.TypeConverterFactory);
                        var getter = fieldMeta.PropRefGetter;
                        if (getter != null)
                        {
                            if (RawData.FitsInInt128(fieldType))
                            {
                                actions.Add((ref ctx) =>
                                {
                                    UInt128 value = default;
                                    getter(ctx.EmptyObject, ref Unsafe.As<UInt128, byte>(ref value));
                                    saver(ref ctx.Writer, ctx.WriterCtx,
                                        ref Unsafe.As<UInt128, byte>(ref value));
                                });
                            }
                            else if (!fieldType.IsValueType)
                            {
                                actions.Add((ref ctx) =>
                                {
                                    object value = null!;
                                    getter(ctx.EmptyObject, ref Unsafe.As<object, byte>(ref value));
                                    saver(ref ctx.Writer, ctx.WriterCtx,
                                        ref Unsafe.As<object, byte>(ref value));
                                });
                            }
                            else
                            {
                                var stackAllocator = ReflectionMetadata.FindStackAllocatorByType(fieldType);
                                actions.Add((ref ctx) =>
                                {
                                    ctx.Getter = getter;
                                    ctx.Saver = saver;
                                    stackAllocator(ref Unsafe.As<BytesToSKSaverCtx, byte>(ref ctx),
                                        ref ctx.StoragePtr, &Nested);

                                    static void Nested(ref byte value)
                                    {
                                        ref var context = ref Unsafe.As<byte, BytesToSKSaverCtx>(ref value);
                                        context.Getter(context.EmptyObject,
                                            ref Unsafe.AsRef<byte>((void*)context.StoragePtr));
                                        context.Saver(ref context.Writer, context.WriterCtx,
                                            ref Unsafe.AsRef<byte>((void*)context.StoragePtr));
                                    }
                                });
                            }

                            continue;
                        }

                        var fieldOffset = fieldMeta.ByteOffset.Value;
                        actions.Add((ref ctx) =>
                        {
                            saver(ref ctx.Writer, ctx.WriterCtx, ref RawData.Ref(ctx.EmptyObject, fieldOffset));
                        });
                    }
                }
            }

            if (needsReaderCtx)
            {
                actions.Insert(0) = (ref ctx) => { ctx.ReaderCtx = new DBReaderCtx(ctx.Transaction); };
            }

            if (needsWriterCtx)
            {
                actions.Insert(0) = (ref ctx) => { ctx.WriterCtx = new DBWriterCtx(ctx.Transaction); };
            }

            var actionsArray = actions.ToArray();
            if (outOfOrderCount > 0)
            {
                return (tr, ref writer, ref keyReader, ref valueReader, emptyValue) =>
                {
                    BytesToSKSaverCtx ctx = default;
                    ctx.Transaction = tr;
#pragma warning disable CS9093 // This ref-assigns a value that can only escape the current method through a return statement.
                    ctx.Writer = ref writer;
#pragma warning restore CS9093 // This ref-assigns a value that can only escape the current method through a return statement.
                    ctx.KeyReader = keyReader;
                    ctx.ValueReader = valueReader;
                    ctx.EmptyObject = emptyValue;
                    ctx.KeyReader.Skip1Byte(); // Skip PrimaryKey prefix
                    ctx.KeyReader.SkipVUInt64();
                    ctx.ValueReader.SkipVUInt64(); // Skip version
                    Span<(uint FromOfs, uint ToOfs)> tempStorageOffsets = stackalloc (uint, uint)[outOfOrderCount];
#pragma warning disable CS9080 // Use of variable in this context may expose referenced variables outside of their declaration scope
                    ctx.TempStorageOffsets = tempStorageOffsets;
#pragma warning restore CS9080 // Use of variable in this context may expose referenced variables outside of their declaration scope
                    ctx.TempWriter = MemWriter.CreateFromStackAllocatedSpan(stackalloc byte[4096]);
                    foreach (var action in actionsArray)
                    {
                        action(ref ctx);
                    }
                };
            }

            return (tr, ref writer, ref keyReader, ref valueReader, emptyValue) =>
            {
                BytesToSKSaverCtx ctx = default;
                ctx.Transaction = tr;
#pragma warning disable CS9093 // This ref-assigns a value that can only escape the current method through a return statement.
                ctx.Writer = ref writer;
#pragma warning restore CS9093 // This ref-assigns a value that can only escape the current method through a return statement.
                ctx.KeyReader = keyReader;
                ctx.ValueReader = valueReader;
                ctx.EmptyObject = emptyValue;
                ctx.KeyReader.Skip1Byte(); // Skip PrimaryKey prefix
                ctx.KeyReader.SkipVUInt64();
                ctx.ValueReader.SkipVUInt64(); // Skip version
                foreach (var action in actionsArray)
                {
                    action(ref ctx);
                }
            };
        }
        else
        {
            var method = ILBuilder.Instance.NewMethod<SecondaryKeyConvertSaver>(saverName);
            var ilGenerator = method.Generator;
            IILLocal defaultObjectLoc = null;
            static void PushWriter(IILGen il) => il.Ldarg(1);

            var firstBuffer = new BufferInfo(); //pk's
            var secondBuffer = new BufferInfo(); //values
            var outOfOrderSkParts = new Dictionary<int, LocalAndHandler>(); //local and specialized saver

            var writerCtxLocal = CreateWriterCtx(ilGenerator, skFields, il => il.Ldarg(0));
            for (var skFieldIdx = 0; skFieldIdx < skFieldIds.Count; skFieldIdx++)
            {
                if (outOfOrderSkParts.TryGetValue(skFieldIdx, out var saveLocalInfo))
                {
                    var pushCtx = WriterOrContextForHandler(writerCtxLocal);
                    saveLocalInfo.Handler.Save(ilGenerator, PushWriter, pushCtx, il => il.Ldloc(saveLocalInfo.Local));
                    continue;
                }

                var skf = skFieldIds[skFieldIdx];
                if (skf.IsFromPrimaryKey)
                {
                    InitializeBuffer(2, ref firstBuffer, ilGenerator, pks, true);
                    //firstBuffer.ActualFieldIdx == number of processed PK's
                    for (var pkIdx = firstBuffer.ActualFieldIdx; pkIdx < skf.Index; pkIdx++)
                    {
                        //all PK parts are contained in SK
                        FindPosition(pkIdx, skFieldIds, out var skFieldIdxForPk);
                        StoreIntoLocal(ilGenerator, pks[pkIdx].Handler!, firstBuffer, outOfOrderSkParts,
                            skFieldIdxForPk,
                            skFields[skFieldIdxForPk].Handler!);
                    }

                    CopyToOutput(ilGenerator, pks[(int)skf.Index].Handler!, writerCtxLocal!, PushWriter,
                        skFields[skFieldIdx].Handler!, firstBuffer);
                    firstBuffer.ActualFieldIdx = (int)skf.Index + 1;
                }
                else
                {
                    InitializeBuffer(3, ref secondBuffer, ilGenerator, valueFields, false);

                    var valueFieldIdx = -1;
                    for (var i = 0; i < valueFields.Length; i++)
                    {
                        if (valueFields[i].Name == skFields[skFieldIdx].Name)
                        {
                            valueFieldIdx = i;
                            break;
                        }
                    }

                    if (valueFieldIdx >= 0)
                    {
                        for (var valueIdx = secondBuffer.ActualFieldIdx; valueIdx < valueFieldIdx; valueIdx++)
                        {
                            var valueField = valueFields[valueIdx];
                            var storeForSkIndex = -1;
                            for (var i = 0; i < skFields.Length; i++)
                            {
                                if (skFields[i].Name == valueField.Name)
                                {
                                    storeForSkIndex = i;
                                    break;
                                }
                            }

                            if (storeForSkIndex == -1)
                                valueField.Handler!.Skip(ilGenerator, secondBuffer.PushReader, secondBuffer.PushCtx);
                            else
                                StoreIntoLocal(ilGenerator, valueField.Handler!, secondBuffer, outOfOrderSkParts,
                                    storeForSkIndex, skFields[storeForSkIndex].Handler!);
                        }

                        CopyToOutput(ilGenerator, valueFields[valueFieldIdx].Handler!, writerCtxLocal!, PushWriter,
                            skFields[skFieldIdx].Handler!, secondBuffer);
                        secondBuffer.ActualFieldIdx = valueFieldIdx + 1;
                    }
                    else
                    {
                        //older version of value does not contain sk field - store field from default value (can be initialized in constructor)
                        if (defaultObjectLoc == null)
                        {
                            defaultObjectLoc = ilGenerator.DeclareLocal(ClientType);
                            ilGenerator.Ldarg(4)
                                .Castclass(ClientType)
                                .Stloc(defaultObjectLoc);
                        }

                        var loc = defaultObjectLoc;
                        CreateSaverIl(ilGenerator,
                            new[] { ClientRelationVersionInfo.GetSecondaryKeyField((int)skf.Index) },
                            il => il.Ldloc(loc), PushWriter, il => il.Ldarg(0), null);
                    }
                }
            }

            ilGenerator.Ret();
            return method.Create();
        }
    }

    static void CopyToOutput(IILGen ilGenerator, IFieldHandler valueHandler, IILLocal writerCtxLocal,
        Action<IILGen> pushWriter,
        IFieldHandler skHandler, BufferInfo buffer)

    {
        if (GetSerializedFieldCopy(valueHandler, skHandler).MethodName is { } copyMethod)
        {
            buffer.PushReader(ilGenerator);
            pushWriter(ilGenerator);
            ilGenerator.Call(typeof(MemReader).GetMethod(copyMethod)!);
            return;
        }

        var pushCtx = WriterOrContextForHandler(writerCtxLocal);
        var sourceType = valueHandler.HandledType()!;
        // A value stored before its secondary key field became nullable is converted below, a nullable handler cannot
        // be specialized for it.
        var specializedHandler = skHandler is NullableFieldHandler && !NullableFieldHandler.IsCompatibleWith(sourceType)
            ? skHandler
            : skHandler.SpecializeSaveForType(sourceType);
        if (specializedHandler.HandledType() == sourceType)
        {
            specializedHandler.Save(ilGenerator, pushWriter, pushCtx,
                il => { valueHandler.Load(il, buffer.PushReader, buffer.PushCtx); });
            return;
        }

        var targetType = skHandler.HandledType()!;
        if (sourceType == targetType)
            skHandler.Save(ilGenerator, pushWriter, pushCtx,
                il => { valueHandler.Load(il, buffer.PushReader, buffer.PushCtx); });
        else
        {
            var converter = DefaultTypeConvertorGenerator.Instance.GenerateConversion(sourceType, targetType);
            if (converter == null)
                throw new BTDBException($"Cannot convert {sourceType.ToSimpleName()} to {targetType.ToSimpleName()}");
            skHandler.Save(ilGenerator, pushWriter, pushCtx,
                il =>
                {
                    valueHandler.Load(il, buffer.PushReader, buffer.PushCtx);
                    il.Do(converter);
                });
        }
    }

    static void StoreIntoLocal(IILGen ilGenerator, IFieldHandler valueHandler, BufferInfo bufferInfo,
        Dictionary<int, LocalAndHandler> outOfOrderSkParts, int skFieldIdx, IFieldHandler skFieldHandler)
    {
        var local = ilGenerator.DeclareLocal(valueHandler.HandledType()!);
        valueHandler.Load(ilGenerator, bufferInfo.PushReader, bufferInfo.PushCtx);
        ilGenerator.Stloc(local);
        outOfOrderSkParts[skFieldIdx] = new LocalAndHandler
        {
            Handler = skFieldHandler.SpecializeSaveForType(valueHandler.HandledType()!),
            Local = local
        };
    }

    static Action<IILGen> WriterOrContextForHandler(IILLocal? writerCtxLocal)
    {
        return il => il.Ldloc(writerCtxLocal!);
    }

    static void InitializeBuffer(ushort bufferArgIdx, ref BufferInfo bufferInfo, IILGen ilGenerator,
        ReadOnlySpan<TableFieldInfo> fields, bool skipAllRelationsPKPrefix)
    {
        if (bufferInfo.ReaderCreated) return;
        bufferInfo.ReaderCreated = true;
        bufferInfo.PushReader = il => il.Ldarg(bufferArgIdx);

        if (skipAllRelationsPKPrefix)
            ilGenerator
                .Do(bufferInfo.PushReader)
                .Call(typeof(MemReader).GetMethod(nameof(MemReader.Skip1Byte))!); //ObjectDB.AllRelationsPKPrefix
        ilGenerator
            .Do(bufferInfo.PushReader).Call(typeof(MemReader).GetMethod(nameof(MemReader.SkipVUInt64))!);

        var anyNeedsCtx = false;
        foreach (var fieldInfo in fields)
        {
            if (fieldInfo.Handler!.NeedsCtx())
            {
                anyNeedsCtx = true;
                break;
            }
        }

        if (anyNeedsCtx)
        {
            var readerCtxLocal = ilGenerator.DeclareLocal(typeof(IReaderCtx));
            ilGenerator
                .Ldarg(0) // tr
                .Newobj(() => new DBReaderCtx(null))
                .Stloc(readerCtxLocal);
            bufferInfo.PushCtx = il => il.Ldloc(readerCtxLocal);
        }
    }

    /// The instance methods of a type and its base types, private ones of base types included, which GetMethods does not
    /// return; an override is returned once, as the most derived method.
    internal static IEnumerable<MethodInfo> InstanceMethodsWithBases(Type type)
    {
        var seen = new HashSet<MethodInfo>();
        for (var t = type; t != null && t != typeof(object); t = t.BaseType)
        {
            foreach (var method in t.GetMethods(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic |
                                                BindingFlags.DeclaredOnly))
            {
                if (seen.Add(method.GetBaseDefinition())) yield return method;
            }
        }
    }

    RelationBeforeRemove? CreateBeforeRemove(IContainer? container)
    {
        if (!IFieldHandler.UseNoEmitForRelations)
            return CreateBeforeRemoveByReflection(container, $"RelationBeforeRemove_{Name}");

        var metadata = ReflectionMetadata.FindByType(ClientType);
        if (metadata == null) throw new BTDBException($"Cannot find metadata for {ClientType.FullName}");
        return metadata.OnBeforeRemoveFactory?.Invoke(container);
    }

    RelationBeforeRemove? CreateBeforeRemoveByReflection(IContainer? container, string functionName)
    {
        var hasBeforeRemove = false;
        foreach (var methodInfo in InstanceMethodsWithBases(ClientType))
        {
            if (methodInfo.GetCustomAttribute<OnBeforeRemoveAttribute>() == null) continue;
            if (methodInfo.ReturnType != typeof(void) && methodInfo.ReturnType != typeof(bool))
                throw new BTDBException("OnBeforeRemove method " + ClientType.ToSimpleName() + "." + methodInfo.Name +
                                        " must return void or bool.");
            hasBeforeRemove = true;
        }

        if (!hasBeforeRemove) return null;
        var method = ILBuilder.Instance.NewMethod<RelationBeforeRemoveWithContainer>(functionName);
        var ilGenerator = method.Generator;
        var clientTypeLoc = ilGenerator.DeclareLocal(ClientType);
        var resultLoc = ilGenerator.DeclareLocal(typeof(bool));
        StoreNthArgumentOfTypeIntoLoc(ilGenerator, 2, ClientType, (ushort)clientTypeLoc.Index);
        ilGenerator
            .LdcI4(0)
            .Stloc(resultLoc);
        foreach (var methodInfo in InstanceMethodsWithBases(ClientType))
        {
            if (methodInfo.GetCustomAttribute<OnBeforeRemoveAttribute>() == null) continue;
            var parameters = methodInfo.GetParameters();
            var paramLocs = new IILLocal[parameters.Length];
            for (var i = 0; i < parameters.Length; i++)
            {
                var parameter = parameters[i];
                if (parameter.ParameterType == typeof(IObjectDBTransaction)) continue;
                if (container == null)
                    throw new BTDBException("OnBeforeRemove method " + ClientType.ToSimpleName() + "." +
                                            methodInfo.Name + " requires container to resolve parameter " +
                                            parameter.Name + ".");
                paramLocs[i] = ilGenerator.DeclareLocal(parameter.ParameterType);
                ilGenerator.Ldarg(1);
                ilGenerator.Ldstr(parameter.Name!);
                ilGenerator.Ldtoken(parameter.ParameterType);
                ilGenerator.Call(() => Type.GetTypeFromHandle(new()));
                ilGenerator.Callvirt(() => default(IContainer).ResolveNamed("", null));
                ilGenerator.UnboxAny(parameter.ParameterType);
                ilGenerator.Stloc(paramLocs[i]);
            }

            var withBoolResult = methodInfo.ReturnType == typeof(bool);
            if (withBoolResult)
            {
                ilGenerator
                    .Ldloc(resultLoc);
            }

            ilGenerator
                .Ldloc(clientTypeLoc);
            for (var i = 0; i < parameters.Length; i++)
            {
                var parameter = parameters[i];
                if (parameter.ParameterType == typeof(IObjectDBTransaction))
                {
                    ilGenerator.Ldarg(0).Castclass(typeof(IObjectDBTransaction));
                    continue;
                }

                ilGenerator.Ldloc(paramLocs[i]);
            }

            ilGenerator
                .Call(methodInfo);
            if (withBoolResult)
            {
                ilGenerator.Or().Stloc(resultLoc);
            }
        }

        ilGenerator
            .Ldloc(resultLoc)
            .Ret();
        var withContainer = method.Create();
        return (transaction, value) => withContainer(transaction, container, value);
    }

    unsafe RelationSaver CreateSaver(ReadOnlySpan<TableFieldInfo> fields, string saverName, bool forPrimaryKey)
    {
        if (!IFieldHandler.UseNoEmitForRelations)
        {
            var method = ILBuilder.Instance.NewMethod<RelationSaver>(saverName);
            var ilGenerator = method.Generator;
            var clientTypeLocal = ilGenerator.DeclareLocal(ClientType);
            StoreNthArgumentOfTypeIntoLoc(ilGenerator, 2, ClientType, (ushort)clientTypeLocal.Index);
            IILLocal? offsetInKeyValue = null;
            if (forPrimaryKey)
            {
                offsetInKeyValue = ilGenerator.DeclareLocal(typeof(int));
                ilGenerator
                    .LdcI4(0)
                    .Stloc(offsetInKeyValue);
                foreach (var methodInfo in InstanceMethodsWithBases(ClientType))
                {
                    if (methodInfo.GetCustomAttribute<OnSerializeAttribute>() == null) continue;
                    if (methodInfo.GetParameters().Length != 0)
                        throw new BTDBException("OnSerialize method " + ClientType.ToSimpleName() + "." +
                                                methodInfo.Name + " must have zero parameters.");
                    if (methodInfo.ReturnType != typeof(void))
                        throw new BTDBException("OnSerialize method " + ClientType.ToSimpleName() + "." +
                                                methodInfo.Name + " must return void.");
                    ilGenerator.Ldloc(clientTypeLocal).Callvirt(methodInfo);
                }
            }

            CreateSaverIl(ilGenerator, fields,
                il => il.Ldloc(clientTypeLocal),
                il => il.Ldarg(1),
                il => il.Ldarg(0),
                offsetInKeyValue == null ? null : il => il.Stloc(offsetInKeyValue));

            if (offsetInKeyValue != null)
                ilGenerator.Ldloc(offsetInKeyValue);
            else
                ilGenerator.LdcI4(0);
            ilGenerator.Ret();

            return method.Create();
        }

        var metadata = ReflectionMetadata.FindByType(ClientType);
        if (metadata == null)
            throw new BTDBException($"Cannot find metadata for type {ClientType.ToSimpleName()}");

        var onSerialize = forPrimaryKey ? metadata.OnSerialize : null;

        var anyNeedsCtx = false;
        foreach (var field in fields)
        {
            if (field.Handler!.NeedsCtx())
            {
                anyNeedsCtx = true;
                break;
            }
        }

        StructList<RelationSaverItem> saveInstructions = new();
        CreateSaverItems(ref saveInstructions, metadata, fields, forPrimaryKey);
        var saveInstructionsArray = saveInstructions.ToArray();
        return (transaction, ref writer, value) =>
        {
            var result = 0;
            if (onSerialize != null)
            {
                onSerialize(value);
            }

            IWriterCtx? writerCtx = null;
            if (anyNeedsCtx)
            {
                writerCtx = new DBWriterCtx(transaction);
            }

            foreach (var relationSaverItem in saveInstructionsArray)
            {
                relationSaverItem(ref writer, writerCtx, value, ref result);
            }

            return result;
        };
    }

    static bool SecondaryIndexHasSameDefinition(ReadOnlySpan<TableFieldInfo> currFields,
        ReadOnlySpan<TableFieldInfo> prevFields)
    {
        if (currFields.Length != prevFields.Length)
            return false;
        for (var i = 0; i < currFields.Length; i++)
        {
            if (!TableFieldInfo.Equal(currFields[i], prevFields[i]))
                return false;
        }

        return true;
    }

    RelationVersionInfo CreateVersionInfoFromPrime(RelationVersionInfo prime)
    {
        var secondaryKeys = new Dictionary<uint, SecondaryKeyInfo>();
        PrimeSK2Real = new byte[prime.SecondaryKeys.Count];
        if (LastPersistedVersion > 0)
        {
            var prevVersion = _relationVersions[LastPersistedVersion];
            foreach (var primeSecondaryKey in prime.SecondaryKeys)
            {
                if (prevVersion!.SecondaryKeysNames.TryGetValue(primeSecondaryKey.Value.Name, out var index))
                {
                    var prevFields = prevVersion.GetSecondaryKeyFields(index);
                    var currFields = prime.GetSecondaryKeyFields(primeSecondaryKey.Key);
                    if (SecondaryIndexHasSameDefinition(currFields, prevFields))
                        goto existing;
                }

                while (prevVersion.SecondaryKeys.ContainsKey(index) || secondaryKeys.ContainsKey(index))
                    index++;
                existing:
                PrimeSK2Real[primeSecondaryKey.Key] = (byte)index;
                secondaryKeys.Add(index, primeSecondaryKey.Value);
            }
        }
        else
        {
            foreach (var primeSecondaryKey in prime.SecondaryKeys)
            {
                PrimeSK2Real[primeSecondaryKey.Key] = (byte)primeSecondaryKey.Key;
                secondaryKeys.Add(primeSecondaryKey.Key, primeSecondaryKey.Value);
            }
        }

        return new(prime.PrimaryKeyFields, secondaryKeys, prime.SecondaryKeyFields, prime.Fields);
    }

    static bool IsIgnoredType(Type type)
    {
        if (type.IsGenericType)
        {
            var genericTypeDefinition = type.GetGenericTypeDefinition();
            if (genericTypeDefinition == typeof(IEnumerable<>) ||
                genericTypeDefinition == typeof(IReadOnlyCollection<>))
                return true;
        }
        else
        {
            if (type == typeof(IEnumerable))
                return true;
        }

        return false;
    }

    public static IEnumerable<MethodInfo> GetMethods(Type interfaceType)
    {
        if (IsIgnoredType(interfaceType)) yield break;
        foreach (var methodInfo in GetAbstractMethods(interfaceType)) yield return methodInfo;
        foreach (var iface in interfaceType.GetInterfaces())
        {
            if (IsIgnoredType(iface)) continue;
            foreach (var methodInfo in GetAbstractMethods(iface)) yield return methodInfo;
        }

        static IEnumerable<MethodInfo> GetAbstractMethods(Type type)
        {
            return type.GetMethods().Where(x => x.IsAbstract);
        }
    }

    FreeContentFun GetIDictFinder(uint version)
    {
        FreeContentFun? res;
        do
        {
            res = _valueIDictFinders[version];
            if (res != null) return res;
            res = CreateIDictFinder(version);
        } while (Interlocked.CompareExchange(ref _valueIDictFinders[version], res, null) != null);

        return res;
    }

    internal RelationSaver GetSecondaryKeysKeySaver(uint secondaryKeyIndex)
    {
        return _secondaryKeysSavers[secondaryKeyIndex];
    }

    internal SecondaryKeyConvertSaver GetPKValToSKMerger(uint version, uint secondaryKeyIndex)
    {
        var h = secondaryKeyIndex + version * 10000ul;
        return _secondaryKeysConvertSavers.GetOrAdd(h,
            (_, ver, secKeyIndex, relationInfo) => CreateBytesToSKSaver(ver, secKeyIndex,
                $"Relation_{relationInfo.Name}_PkVal_to_SK_{relationInfo.ClientRelationVersionInfo.SecondaryKeys[secKeyIndex].Name}_v{ver}"),
            version, secondaryKeyIndex, this);
    }

    //takes secondaryKey key and restores primary key bytes
    public SecondaryKeyValueToPKLoader GetSKKeyValueToPKMerger(uint secondaryKeyIndex)
    {
        return _secondaryKeyValueToPKLoader.GetOrAdd(secondaryKeyIndex,
            (_, secKeyIndex, relationInfo) => relationInfo.CreatePrimaryKeyFromSKDataMerger(
                secKeyIndex,
                $"Relation_SK_to_PK_{relationInfo.ClientRelationVersionInfo.SecondaryKeys[secKeyIndex].Name}"),
            secondaryKeyIndex, this);
    }

    struct MemorizedPositionWithLength
    {
        public IILLocal Pos { get; set; } // IMemorizedPosition
        public IILLocal Length { get; set; } // int
    }

    struct BufferInfo
    {
        public bool ReaderCreated;
        public Action<IILGen> PushReader;
        public Action<IILGen> PushCtx;
        public int ActualFieldIdx;
    }

    ref struct PrimaryKeyFromSKDataMergerCtx
    {
        public MemReader Reader;
        public ref MemWriter Writer;
        public IReaderCtx ReaderCtx;
        public Span<(uint FromOfs, uint ToOfs)> TempStorageOffsets;
    }

    delegate void PrimaryKeyFromSKDataMerger(ref PrimaryKeyFromSKDataMergerCtx ctx);

    unsafe SecondaryKeyValueToPKLoader CreatePrimaryKeyFromSKDataMerger(uint secondaryKeyIndex, string mergerName)
    {
        var skFields = ClientRelationVersionInfo.SecondaryKeys[secondaryKeyIndex].Fields;
        var pks = ClientRelationVersionInfo.PrimaryKeyFields.Span;
        if (IFieldHandler.UseNoEmitForRelations)
        {
            var actions = new StructList<PrimaryKeyFromSKDataMerger>();
            var outOfOrderPKParts = new Dictionary<int, int>();
            var outOfOrderCount = 0;
            var processedKeyIndex = 0;
            var needsReaderCtx = false;
            for (var pkIdx = 0; pkIdx < pks.Length; pkIdx++)
            {
                if (pks[pkIdx].InKeyValue) break;
                if (outOfOrderPKParts.TryGetValue(pkIdx, out var memo))
                {
                    actions.Add((ref ctx) =>
                    {
                        var (from, to) = ctx.TempStorageOffsets[memo];
                        ctx.Reader.CopyAbsoluteToWriter(from, to - from, ref ctx.Writer);
                    });
                    continue;
                }

                FindPosition(pkIdx, skFields, out var skFieldIdx);
                for (var idx = processedKeyIndex; idx < skFieldIdx; idx++)
                {
                    var field = skFields[idx];
                    if (field.IsFromPrimaryKey && !pks[(int)field.Index].InKeyValue)
                    {
                        var handlerSkip = pks[(int)field.Index].Handler!;
                        needsReaderCtx |= handlerSkip.NeedsCtx();
                        var storageIndex = outOfOrderCount++;
                        outOfOrderPKParts[(int)field.Index] = storageIndex;
                        actions.Add((ref ctx) =>
                        {
                            ctx.TempStorageOffsets[storageIndex].FromOfs =
                                (uint)ctx.Reader.GetCurrentPositionWithoutController();
                            handlerSkip.Skip(ref ctx.Reader, ctx.ReaderCtx);
                            ctx.TempStorageOffsets[storageIndex].ToOfs =
                                (uint)ctx.Reader.GetCurrentPositionWithoutController();
                        });
                    }
                    else
                    {
                        var f = ClientRelationVersionInfo.GetSecondaryKeyField((int)field.Index);
                        var handlerSkip = f.Handler!;
                        needsReaderCtx |= handlerSkip.NeedsCtx();
                        actions.Add((ref ctx) => { handlerSkip.Skip(ref ctx.Reader, ctx.ReaderCtx); });
                    }
                }

                var skField = skFields[skFieldIdx];
                var handler = pks[(int)skField.Index].Handler!;
                needsReaderCtx |= handler.NeedsCtx();
                actions.Add((ref ctx) =>
                {
                    var fromOfs = (uint)ctx.Reader.GetCurrentPositionWithoutController();
                    handler.Skip(ref ctx.Reader, ctx.ReaderCtx);
                    var toOfs = (uint)ctx.Reader.GetCurrentPositionWithoutController();
                    ctx.Reader.CopyAbsoluteToWriter(fromOfs, toOfs - fromOfs, ref ctx.Writer);
                });
                processedKeyIndex = skFieldIdx + 1;
            }

            if (needsReaderCtx)
            {
                actions.Insert(0) = (ref ctx) => { ctx.ReaderCtx = new DBReaderCtx(null); };
            }

            var actionsArray = actions.ToArray();
            if (outOfOrderCount > 0)
            {
                return (ref key, ref writer) =>
                {
                    PrimaryKeyFromSKDataMergerCtx ctx = default;
                    key.Skip1Byte(); // Skip SK prefix
                    key.SkipVUInt64(); // Skip relation id
                    key.Skip1Byte(); // Skip SK index
                    ctx.Reader = key;
#pragma warning disable CS9093 // This ref-assigns a value that can only escape the current method through a return statement.
                    ctx.Writer = ref writer;
#pragma warning restore CS9093 // This ref-assigns a value that can only escape the current method through a return statement.
                    Span<(uint FromOfs, uint ToOfs)> tempStorageOffsets = stackalloc (uint, uint)[outOfOrderCount];
#pragma warning disable CS9080 // Use of variable in this context may expose referenced variables outside of their declaration scope
                    ctx.TempStorageOffsets = tempStorageOffsets;
#pragma warning restore CS9080 // Use of variable in this context may expose referenced variables outside of their declaration scope
                    foreach (var action in actionsArray)
                    {
                        action(ref ctx);
                    }
                };
            }

            return (ref key, ref writer) =>
            {
                PrimaryKeyFromSKDataMergerCtx ctx = default;
                key.Skip1Byte(); // Skip SK prefix
                key.SkipVUInt64(); // Skip relation id
                key.Skip1Byte(); // Skip SK index
                ctx.Reader = key;
#pragma warning disable CS9093 // This ref-assigns a value that can only escape the current method through a return statement.
                ctx.Writer = ref writer;
#pragma warning restore CS9093 // This ref-assigns a value that can only escape the current method through a return statement.
                foreach (var action in actionsArray)
                {
                    action(ref ctx);
                }
            };
        }
        else
        {
            var method = ILBuilder.Instance.NewMethod<SecondaryKeyValueToPKLoader>(mergerName);
            var ilGenerator = method.Generator;

            void PushWriter(IILGen il) => il.Ldarg(1);

            var memoPositionLoc = ilGenerator.DeclareLocal(typeof(uint));

            var bufferInfo = new BufferInfo();
            var outOfOrderPKParts =
                new Dictionary<int, MemorizedPositionWithLength>(); //index -> bufferIdx, pos, length

            for (var pkIdx = 0; pkIdx < pks.Length; pkIdx++)
            {
                if (pks[pkIdx].InKeyValue) break;
                if (outOfOrderPKParts.TryGetValue(pkIdx, out var memo))
                {
                    CopyFromMemorizedPosition(ilGenerator, bufferInfo.PushReader, PushWriter, memo);
                    continue;
                }

                FindPosition(pkIdx, skFields, out var skFieldIdx);
                MergerInitializeBufferReader(ilGenerator, ref bufferInfo,
                    ClientRelationVersionInfo.GetSecondaryKeyFields(secondaryKeyIndex));
                for (var idx = bufferInfo.ActualFieldIdx; idx < skFieldIdx; idx++)
                {
                    var field = skFields[idx];
                    if (field.IsFromPrimaryKey && !pks[(int)field.Index].InKeyValue)
                    {
                        outOfOrderPKParts[(int)field.Index] = SkipWithMemorizing(ilGenerator, bufferInfo.PushReader,
                            pks[(int)field.Index].Handler!);
                    }
                    else
                    {
                        var f = ClientRelationVersionInfo.GetSecondaryKeyField((int)field.Index);
                        f.Handler!.Skip(ilGenerator, bufferInfo.PushReader, bufferInfo.PushCtx);
                    }
                }

                var skField = skFields[skFieldIdx];
                GenerateCopyFieldFromByteBufferToWriterIl(ilGenerator, pks[(int)skField.Index].Handler!,
                    bufferInfo.PushReader,
                    PushWriter, memoPositionLoc);

                bufferInfo.ActualFieldIdx = skFieldIdx + 1;
            }

            ilGenerator.Ret();
            return method.Create();
        }
    }

    static void FindPosition(int pkIdx, IList<FieldId> skFields, out int skFieldIdx)
    {
        for (var i = 0; i < skFields.Count; i++)
        {
            var field = skFields[i];
            if (!field.IsFromPrimaryKey) continue;
            if (field.Index != pkIdx) continue;
            skFieldIdx = i;
            return;
        }

        throw new BTDBException("Secondary key relation processing error.");
    }

    void MergerInitializeBufferReader(IILGen ilGenerator, ref BufferInfo bi,
        in ReadOnlySpan<TableFieldInfo> tableSecondaryKeyFields)
    {
        if (bi.ReaderCreated)
            return;
        bi.ReaderCreated = true;
        bi.PushReader = il => il.Ldarg(0);

        ilGenerator
            //skip all relations
            .Do(bi.PushReader)
            .Call(typeof(MemReader).GetMethod(nameof(MemReader.Skip1Byte))!) // ObjectDB.AllRelationsSKPrefix
            //skip relation id (it is just 32bit, but 64bit skip is faster)
            .Do(bi.PushReader).Call(typeof(MemReader).GetMethod(nameof(MemReader.SkipVUInt64))!)
            //skip secondary key index
            .Do(bi.PushReader).Call(typeof(MemReader).GetMethod(nameof(MemReader.Skip1Byte))!);

        var anyNeedsCtx = false;
        foreach (var fieldInfo in tableSecondaryKeyFields)
        {
            if (fieldInfo.Handler!.NeedsCtx())
            {
                anyNeedsCtx = true;
                break;
            }
        }

        if (anyNeedsCtx)
        {
            var readerCtxLocal = ilGenerator.DeclareLocal(typeof(IReaderCtx));
            ilGenerator
                .Ldnull() // ctx is needed only for skipping encrypted strings, so it does not need valid transaction
                .Newobj(() => new DBReaderCtx(null))
                .Stloc(readerCtxLocal);
            bi.PushCtx = il => il.Ldloc(readerCtxLocal);
        }
    }

    static MemorizedPositionWithLength SkipWithMemorizing(IILGen ilGenerator, Action<IILGen> pushReader,
        IFieldHandler handler)
    {
        var memoPos = ilGenerator.DeclareLocal(typeof(uint));
        var memoLen = ilGenerator.DeclareLocal(typeof(uint));
        var position = new MemorizedPositionWithLength
            { Pos = memoPos, Length = memoLen };
        MemorizeCurrentPosition(ilGenerator, pushReader, memoPos);
        handler.Skip(ilGenerator, pushReader, null);
        ilGenerator
            .Do(pushReader) //[VR]
            .Call(typeof(MemReader).GetMethod(nameof(MemReader
                .GetCurrentPositionWithoutController))!) //[posNew(ulong)]
            .ConvU4() //[posNew(uint)]
            .Ldloc(memoPos) //[posNew(uint), posOld(uint)]
            .Sub() //[readLen(uint)]
            .Stloc(memoLen); //[]
        return position;
    }

    static void CopyFromMemorizedPosition(IILGen ilGenerator, Action<IILGen> pushReader, Action<IILGen> pushWriter,
        MemorizedPositionWithLength memo)
    {
        ilGenerator
            .Do(pushReader) //[reader]
            .Ldloc(memo.Pos) //[reader, pos]
            .Ldloc(memo.Length) //[reader, pos, readLen]
            .Do(pushWriter) //[reader, pos, readLen, writer]
            .Call(typeof(MemReader).GetMethod(nameof(MemReader.CopyAbsoluteToWriter))!); //[]
    }

    public static void CopyFromPos(IILGen ilGenerator, Action<IILGen> pushReader, IILLocal posLocal,
        Action<IILGen> pushWriter)
    {
        ilGenerator
            .Do(pushReader) //[reader]
            .Ldloc(posLocal) //[reader, pos]
            .Do(pushWriter) //[reader, pos, writer]
            .Call(typeof(MemReader).GetMethod(nameof(MemReader.CopyFromPosToWriter))!); //[]
    }

    public static void MemorizeCurrentPosition(IILGen ilGenerator, Action<IILGen> pushReader, IILLocal memoPositionLoc)
    {
        ilGenerator
            .Do(pushReader)
            .Call(typeof(MemReader).GetMethod(nameof(MemReader.GetCurrentPositionWithoutController))!)
            .ConvU4()
            .Stloc(memoPositionLoc);
    }

    void GenerateCopyFieldFromByteBufferToWriterIl(IILGen ilGenerator, IFieldHandler handler,
        Action<IILGen> pushReader,
        Action<IILGen> pushWriter, IILLocal memoPositionLoc)
    {
        MemorizeCurrentPosition(ilGenerator, pushReader, memoPositionLoc);

        handler.Skip(ilGenerator, pushReader, null);

        CopyFromPos(ilGenerator, pushReader, memoPositionLoc, pushWriter);
    }

    public RefReaderFun GetSimpleLoader(SimpleLoaderType handler)
    {
        return _simpleLoader.GetOrAdd(handler, CreateSimpleLoader);
    }

    RefReaderFun CreateSimpleLoader(SimpleLoaderType loaderType)
    {
        var loader = loaderType.FieldHandler.Load(loaderType.RealType, _relationInfoResolver.TypeConverterFactory);
        if (loaderType.FieldHandler.NeedsCtx())
        {
            return (ref reader, transaction, ref value) =>
            {
                loader(ref reader, new DBReaderCtx(transaction), ref value);
            };
        }

        return (ref reader, _, ref value) => { loader(ref reader, null, ref value); };
    }

    static string GetPersistentName(PropertyInfo p)
    {
        var a = p.GetCustomAttribute<PersistedNameAttribute>();
        return a != null ? a.Name : p.Name;
    }

    internal static string GetPersistentName(string name, PropertyInfo[] properties)
    {
        foreach (var prop in properties)
        {
            if (prop.Name == name)
                return GetPersistentName(prop);
        }

        return name;
    }

    public void FreeContent(IInternalObjectDBTransaction tr, in ReadOnlySpan<byte> valueBytes)
    {
        FreeContentOldDict.Clear();
        FindUsedObjectsToFree(tr, valueBytes, FreeContentOldDict);

        foreach (var dictId in FreeContentOldDict)
        {
            FreeIDictionary(tr, dictId);
        }
    }

    internal static void FreeIDictionary(IInternalObjectDBTransaction tr, ulong dictId)
    {
        var len = PackUnpack.LengthVUInt(dictId);
        Span<byte> prefix = stackalloc byte[1 + (int)len];
        prefix[0] = ObjectDB.AllDictionariesPrefixByte;
        PackUnpack.UnsafePackVUInt(ref MemoryMarshal.GetReference(prefix[1..]), dictId, len);
        using var cursor = tr.KeyValueDBTransaction.CreateCursor();
        cursor.EraseAll(prefix);
    }

    public unsafe void FindUsedObjectsToFree(IInternalObjectDBTransaction tr, in ReadOnlySpan<byte> valueBytes,
        IList<ulong> dictionaries)
    {
        fixed (void* _ = valueBytes)
        {
            var valueReader = MemReader.CreateFromPinnedSpan(valueBytes);
            var version = valueReader.ReadVUInt32();
            GetIDictFinder(version).Invoke(tr, ref valueReader, dictionaries);
        }
    }

    FreeContentFun CreateIDictFinder(uint version)
    {
        var relationVersionInfo = _relationVersions[version];
        var needGenerateFreeFor = 0;
        var valueFields = relationVersionInfo!.Fields.ToArray();
        var visitedTypes = new HashSet<Type>();
        for (var i = 0; i < valueFields.Length; i++)
        {
            if (valueFields[i].Computed) continue;
            if (valueFields[i].Handler!.DoesNeedFreeContent(visitedTypes))
            {
                needGenerateFreeFor = i + 1;
            }
        }

        if (needGenerateFreeFor == 0)
        {
            return (_, ref _, _) => { };
        }

        _needImplementFreeContent = true;

        var handlers = valueFields.Take(needGenerateFreeFor).Where(tfi => !tfi.Computed).Select(tfi => tfi.Handler)
            .ToArray();

        return (transaction, ref reader, ids) =>
        {
            var ctx = new DBReaderWithFreeInfoCtx(transaction, ids, reuseInlineObjectReferencesInNestedFreeContent: true);
            foreach (var handler in handlers)
            {
                handler.FreeContent(ref reader, ctx);
            }
        };
    }

    void CalculatePrefix()
    {
        var len = PackUnpack.LengthVUInt(Id);
        var prefix = new byte[1 + len];
        prefix[0] = ObjectDB.AllRelationsPKPrefixByte;
        PackUnpack.UnsafePackVUInt(ref prefix[1], Id, len);
        Prefix = prefix;
        prefix = new byte[1 + len];
        prefix[0] = ObjectDB.AllRelationsSKPrefixByte;
        PackUnpack.UnsafePackVUInt(ref prefix[1], Id, len);
        PrefixSecondary = prefix;
    }

    public override string ToString()
    {
        return $"{Name} {ClientType} Id:{Id}";
    }
}

public class DBReaderWithFreeInfoCtx : DBReaderCtx
{
    readonly IList<ulong> _freeDictionaries;
    readonly HashSet<ulong> _registeredDictionaries;
    HashSet<int>? _seenObjects;

    public DBReaderWithFreeInfoCtx(IInternalObjectDBTransaction transaction, IList<ulong> freeDictionaries,
        bool reuseInlineObjectReferencesInNestedFreeContent = false)
        : this(transaction, freeDictionaries, [.. freeDictionaries], reuseInlineObjectReferencesInNestedFreeContent)
    {
    }

    DBReaderWithFreeInfoCtx(IInternalObjectDBTransaction transaction, IList<ulong> freeDictionaries,
        HashSet<ulong> registeredDictionaries, bool reuseInlineObjectReferencesInNestedFreeContent)
        : base(transaction)
    {
        _freeDictionaries = freeDictionaries;
        _registeredDictionaries = registeredDictionaries;
        ReuseInlineObjectReferencesInNestedFreeContent = reuseInlineObjectReferencesInNestedFreeContent;
    }

    public IList<ulong> DictIds => _freeDictionaries;

    internal bool ReuseInlineObjectReferencesInNestedFreeContent { get; }

    internal DBReaderWithFreeInfoCtx CreateNestedContext(
        bool reuseInlineObjectReferencesInNestedFreeContent = false)
    {
        return new DBReaderWithFreeInfoCtx(Transaction!, _freeDictionaries, _registeredDictionaries,
            reuseInlineObjectReferencesInNestedFreeContent);
    }

    public override void RegisterDict(ulong dictId)
    {
        TryRegisterDict(dictId);
    }

    /// Registers a dictionary to free; false when it was registered already.
    internal bool TryRegisterDict(ulong dictId)
    {
        if (!_registeredDictionaries.Add(dictId)) return false;
        _freeDictionaries.Add(dictId);
        return true;
    }

    public override bool SkipObject(ref MemReader reader)
    {
        var id = reader.ReadVInt64();
        if (id == 0)
        {
            return false;
        }

        if (id is <= int.MinValue or > 0)
        {
            return false;
        }

        var ido = (int)-id - 1;
        return (_seenObjects ??= []).Add(ido);
    }

    [SkipLocalsInit]
    public override unsafe void FreeContentInNativeObject(ref MemReader outsideReader)
    {
        var id = outsideReader.ReadVInt64();
        if (id == 0)
        {
        }
        else if (id is <= int.MinValue or > 0)
        {
            using var cursor = Transaction!.KeyValueDBTransaction.CreateCursor();
            if (!cursor.FindExactKey(
                    ObjectDBTransaction.BuildKeyFromOidWithAllObjectsPrefix((ulong)id, stackalloc byte[10])))
                return;
            Span<byte> buffer = stackalloc byte[2048];
            var valueSpan = cursor.GetValueSpan(ref buffer);
            fixed (void* _ = valueSpan)
            {
                var reader = MemReader.CreateFromPinnedSpan(valueSpan);
                var tableId = reader.ReadVUInt32();
                var objectDb = (ObjectDB)Transaction.Owner;
                var tableInfo = objectDb.TablesInfo.FindById(tableId);
                if (tableInfo == null)
                    return;
                var tableVersion = reader.ReadVUInt32();
                var freeContentTuple = tableInfo.GetFreeContent(tableVersion);
                if (freeContentTuple.Item1)
                {
                    freeContentTuple.Item2(Transaction, null, ref reader, _freeDictionaries,
                        CreateNestedContext(reuseInlineObjectReferencesInNestedFreeContent: true));
                }
            }
        }
        else
        {
            var ido = (int)-id - 1;
            if ((_seenObjects ??= []).Add(ido))
                Transaction!.FreeContentInNativeObject(ref outsideReader, CreateNestedContext());
        }
    }
}
