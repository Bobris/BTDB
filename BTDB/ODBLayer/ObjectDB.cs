using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using BTDB.Buffer;
using BTDB.Encrypted;
using BTDB.FieldHandler;
using BTDB.IL;
using BTDB.IOC;
using BTDB.KVDBLayer;
using BTDB.Serialization;
using BTDB.StreamLayer;

namespace BTDB.ODBLayer;

public class ObjectDB : IObjectDB
{
    IKeyValueDB _keyValueDB;
    internal ISymmetricCipher SymmetricCipher;
    IType2NameRegistry _type2Name;
    IPolymorphicTypesRegistry _polymorphicTypesRegistry;
    TablesInfo _tablesInfo;
    RelationsInfo _relationsInfo;

    internal Dictionary<Type, Func<IObjectDBTransaction, IRelation>> RelationFactories =
        new Dictionary<Type, Func<IObjectDBTransaction, IRelation>>();

    bool _dispose;
    internal static readonly byte[] TableNamesPrefix = [0, 0]; // Index Table => Name
    const int TableNamesPrefixLen = 2;
    internal static readonly byte[] TableVersionsPrefix = [0, 1]; // Index Table, Version => TableVersionInfo
    const uint TableVersionsPrefixLen = 2;
    internal static readonly byte[] TableSingletonsPrefix = [0, 2]; // Index Table => singleton oid
    internal const uint TableSingletonsPrefixLen = 2;

    internal static readonly byte[]
        LastDictIdKey =
            [0, 3]; //  => Last Dictionary Index - only for backward compatibility newly stored in Ulong[1]

    internal static readonly byte[] RelationNamesPrefix = [0, 4]; // Name => Index Relation
    const int RelationNamesPrefixLen = 2;
    internal static readonly byte[] RelationVersionsPrefix = [0, 5]; // Index Relation, version number => metadata
    internal static readonly byte[] RelationLastAllocatedIdPrefix = [0, 6]; // Index Relation => last allocated id
    internal static readonly byte[] ApplicationGenerationKey = [0, 7]; // => application generation (VUInt)
    internal static readonly byte[] AllObjectsPrefix = [1]; // oid => Index Table, version number, Value
    internal const int AllObjectsPrefixLen = 1;
    internal static readonly byte[] AllDictionariesPrefix = [2]; // Index Dictionary, Key => Value
    internal const int AllDictionariesPrefixLen = 1;

    internal static readonly byte[]
        AllRelationsPKPrefix = [3]; // Index Relation, Primary Key => version number, Value (without primary key)

    internal static readonly byte[]
        AllRelationsSKPrefix =
        [
            4
        ]; // Index Relation, Secondary Key Index, Secondary Key, primary key fields not present in secondary key => {}

    internal const byte AllObjectsPrefixByte = 1;
    internal const byte AllDictionariesPrefixByte = 2;
    internal const byte AllRelationsPKPrefixByte = 3;
    internal const byte AllRelationsSKPrefixByte = 4;
    ITableInfoResolver _tableInfoResolver;
    IRelationInfoResolver _relationsInfoResolver;
    long _lastObjId;
    long _lastDictId;
    BTreeKeyValueDB? _compactionMaintenanceKeyValueDB;
    int _compactionLeakCleanupCounter;

    internal long CompactorLeakCleanupMaxKeyBytes { get; set; } = 100L * 1024 * 1024;

    // ReSharper disable once NotNullMemberIsNotInitialized
    public ObjectDB()
    {
        FieldHandlerFactory = new DefaultODBFieldHandlerFactory(this);
        TypeConvertorGenerator = DefaultTypeConvertorGenerator.Instance;
        TypeConverterFactory = new DefaultTypeConverterFactory();
    }

    /// Use only for tests of upgrade compatibility in same process, never use in production code
    public static void ResetAllMetadataCaches()
    {
        RelationBuilder.Reset();
        ODBDictionaryConfiguration.Reset();
    }

    internal IType2NameRegistry Type2NameRegistry => _type2Name;

    public bool AutoRegisterTypes { get; set; }
    public bool AutoRegisterRelations { get; set; }
    public bool AutoSkipUnknownTypes { get; set; }
    public DBOptions ActualOptions { get; private set; }

    public TablesInfo TablesInfo => _tablesInfo;

    public RelationsInfo RelationsInfo => _relationsInfo;
    internal IRelationInfoResolver RelationInfoResolver => _relationsInfoResolver;

    public void Open(IKeyValueDB keyValueDB, bool dispose)
    {
        Open(keyValueDB, dispose, new DBOptions());
    }

    public void Open(IKeyValueDB keyValueDB, bool dispose, DBOptions options)
    {
        UnregisterCompactionMaintenance();
        _keyValueDB = keyValueDB ?? throw new ArgumentNullException(nameof(keyValueDB));
        _dispose = dispose;
        _compactionLeakCleanupCounter = 0;
        _type2Name = options.CustomType2NameRegistry ?? new Type2NameRegistry();
        _polymorphicTypesRegistry = new PolymorphicTypesRegistry();
        AutoRegisterTypes = options.AutoRegisterType;
        AllowAutoRegistrationOfRelations = options.AutoRegisterRelations;
        AutoSkipUnknownTypes = options.AutoSkipUnknownTypes;
        ActualOptions = options;
        SymmetricCipher = options.SymmetricCipher ?? new InvalidSymmetricCipher();
        FieldHandlerLogger = options.FieldHandlerLogger;
        Logger = options.Logger ?? Logger;

        _tableInfoResolver = new TableInfoResolver(keyValueDB, this);
        _tablesInfo = new TablesInfo(_tableInfoResolver);
        _relationsInfoResolver = new RelationInfoResolver(this);
        _relationsInfo = new RelationsInfo(_relationsInfoResolver);

        using var tr = _keyValueDB.StartReadOnlyTransaction();
        _lastObjId = (long)tr.GetUlong(0);
        _lastDictId = (long)tr.GetUlong(1);
        Span<byte> stackBuffer = stackalloc byte[16];
        var buf = stackBuffer;
        if (_lastObjId == 0)
        {
            using var cursor = tr.CreateCursor();
            if (cursor.FindLastKey(AllObjectsPrefix))
            {
                _lastObjId = (long)PackUnpack.UnpackVUInt(cursor.GetKeySpan(ref buf)[AllObjectsPrefixLen..]);
            }
        }

        _tablesInfo.LoadTables(LoadTablesEnum(tr));
        _relationsInfo.LoadRelations(LoadRelationNamesEnum(tr));
        if (_lastDictId == 0)
        {
            using var cursor = tr.CreateCursor();
            if (cursor.FindExactKey(LastDictIdKey))
            {
                _lastDictId = (long)PackUnpack.UnpackVUInt(cursor.GetValueSpan(ref buf));
            }
        }

        RegisterCompactionMaintenance();
    }

    internal void CommitLastObjIdAndDictId(IKeyValueDBTransaction tr)
    {
        var lastOid = GetLastAllocatedOid();
        if (tr.GetUlong(0) < lastOid)
        {
            tr.SetUlong(0, lastOid);
        }

        var lastDistId = GetLastAllocatedDictId();
        if (tr.GetUlong(1) < lastDistId)
        {
            tr.SetUlong(1, lastDistId);
        }
    }

    internal static IEnumerable<KeyValuePair<uint, string>> LoadTablesEnum(IKeyValueDBTransaction tr)
    {
        using var cursor = tr.CreateCursor();
        while (cursor.FindNextKey(TableNamesPrefix))
        {
            yield return ReadTableNameFromCursor(cursor);
        }
    }

    [SkipLocalsInit]
    static unsafe KeyValuePair<uint, string> ReadTableNameFromCursor(IKeyValueDBCursor cursor)
    {
        Span<byte> buf = stackalloc byte[4096];
        var valueSpan = cursor.GetValueSpan(ref buf);
        string name;
        fixed (void* ptr = valueSpan)
        {
            name = new MemReader(ptr, valueSpan.Length).ReadString()!;
        }

        var tableId = (uint)PackUnpack.UnpackVUInt(cursor.GetKeySpan(ref buf)[TableNamesPrefixLen..]);
        return new(tableId, name);
    }

    internal static IEnumerable<KeyValuePair<uint, string>> LoadRelationNamesEnum(IKeyValueDBTransaction tr)
    {
        using var cursor = tr.CreateCursor();
        while (cursor.FindNextKey(RelationNamesPrefix))
        {
            [SkipLocalsInit]
            unsafe string ReadName()
            {
                Span<byte> buf = stackalloc byte[4096];
                var bufName = cursor.GetKeySpan(ref buf)[RelationNamesPrefixLen..];
                fixed (void* bufPtr = bufName)
                {
                    return new MemReader(bufPtr, bufName.Length).ReadString()!;
                }
            }

            [SkipLocalsInit]
            unsafe uint ReadId()
            {
                Span<byte> buf = stackalloc byte[16];
                var bufId = cursor.GetValueSpan(ref buf);
                return (uint)PackUnpack.UnpackVUInt(bufId);
            }

            yield return new(ReadId(), ReadName());
        }
    }

    public IObjectDBTransaction StartTransaction()
    {
        return new ObjectDBTransaction(this, _keyValueDB.StartTransaction(), false);
    }

    public IObjectDBTransaction StartReadOnlyTransaction()
    {
        return new ObjectDBTransaction(this, _keyValueDB.StartReadOnlyTransaction(), true);
    }

    public async ValueTask<IObjectDBTransaction> StartWritingTransaction(bool inBatch = false)
    {
        return new ObjectDBTransaction(this, await _keyValueDB.StartWritingTransaction(inBatch), false);
    }

    public async ValueTask<IObjectDBTransaction> StartWritingTransaction(ulong eventId, bool inBatch = false)
    {
        return new ObjectDBTransaction(this,
            await _keyValueDB.StartWritingTransaction(eventId, inBatch).ConfigureAwait(false), false);
    }

    public void FinishTransactionBatchAfterCurrentTransaction()
    {
        _keyValueDB.FinishTransactionBatchAfterCurrentTransaction();
    }

    public string RegisterType(Type type)
    {
        return RegisterType(type, true);
    }

    public string RegisterType(Type type, string withName)
    {
        return RegisterType(type, withName, true);
    }

    internal string RegisterType(Type type, bool manualRegistration)
    {
        if (type == null) throw new ArgumentNullException(nameof(type));
        var name = Type2NameRegistry.FindNameByType(type);
        if (name != null) return name;

        // An interface is never stored, so it may share its implementation's name without the leading I. A generic
        // argument keeps it: Wrapper<IShape> is stored, and differs from Wrapper<Shape>.
        static string NiceName(Type type1, bool dropInterfacePrefix, bool dropInArguments)
        {
            var niceName = type1.Name;
            if (dropInterfacePrefix && type1.IsInterface && niceName.StartsWith('I'))
                niceName = niceName[1..];

            if (!type1.IsGenericType) return niceName;
            var genericTypes = type1.GenericTypeArguments;
            var arguments = genericTypes.Select(t => NiceName(t, dropInArguments, dropInArguments));
            niceName = $"{niceName.Split('`')[0]}<{string.Join(",", arguments)}>";
            return niceName;
        }

        name = RegisterType(type, NiceName(type, true, false), manualRegistration);
        // Earlier versions dropped the I of generic arguments too, so objects stored under that name load as this type,
        // unless a type registered under that name is stored there.
        var oldName = NiceName(type, true, true);
        if (oldName != name && !type.IsInterface && !type.IsAbstract)
            Type2NameRegistry.RegisterAlias(type, oldName);
        return name;
    }

    public bool RegisterTypeAlias(Type type, string alias)
    {
        return Type2NameRegistry.RegisterAlias(type, alias);
    }

    string RegisterType(Type type, string asName, bool manualRegistration)
    {
        // Named first: a type refused for a taken name must not become a candidate for polymorphic fields.
        var name = Type2NameRegistry.RegisterType(type, asName);
        if (manualRegistration)
            _polymorphicTypesRegistry.RegisterPolymorphicType(type);
        return name;
    }

    public IEnumerable<Type> GetPolymorphicTypes(Type baseType)
    {
        return _polymorphicTypesRegistry.GetPolymorphicTypes(baseType);
    }

    public Type? TypeByName(string name)
    {
        return Type2NameRegistry.FindTypeByName(name);
    }

    public IObjectDBLogger? Logger { get; set; }

    public ISymmetricCipher GetSymmetricCipher() => SymmetricCipher;

    public ValueTask InitializeRelations(IEnumerable<Type> relationTypes) =>
        InitializeRelationsCore(relationTypes, null, null);

    public ValueTask InitializeRelations(IEnumerable<Type> relationTypes, ulong generation,
        Action<IObjectDBTransaction, ulong> upgrade)
    {
        ArgumentNullException.ThrowIfNull(upgrade);
        return InitializeRelationsCore(relationTypes, generation, upgrade);
    }

    async ValueTask InitializeRelationsCore(IEnumerable<Type> relationTypes, ulong? generation,
        Action<IObjectDBTransaction, ulong>? upgrade)
    {
        ArgumentNullException.ThrowIfNull(relationTypes);
        var types = relationTypes.ToArray();
        // Calls run one at a time; InitRelation does not take this lock, so waiting for the writer cannot deadlock.
        await _initializeRelationsLock.WaitAsync().ConfigureAwait(false);
        try
        {
            while (await TryInitializeRelations(types, true, generation, upgrade).ConfigureAwait(false) != true)
            {
            }
        }
        finally
        {
            _initializeRelationsLock.Release();
        }
    }

    public ValueTask<bool> TryInitializeRelationsWithoutWriting(IEnumerable<Type> relationTypes) =>
        TryInitializeRelationsWithoutWritingCore(relationTypes, null);

    public ValueTask<bool> TryInitializeRelationsWithoutWriting(IEnumerable<Type> relationTypes, ulong generation) =>
        TryInitializeRelationsWithoutWritingCore(relationTypes, generation);

    async ValueTask<bool> TryInitializeRelationsWithoutWritingCore(IEnumerable<Type> relationTypes, ulong? generation)
    {
        ArgumentNullException.ThrowIfNull(relationTypes);
        var types = relationTypes.ToArray();
        await _initializeRelationsLock.WaitAsync().ConfigureAwait(false);
        try
        {
            while (true)
            {
                switch (await TryInitializeRelations(types, false, generation, null).ConfigureAwait(false))
                {
                    case null: return false;
                    case true: return true;
                }
            }
        }
        finally
        {
            _initializeRelationsLock.Release();
        }
    }

    internal static ulong? ReadApplicationGeneration(IKeyValueDBTransaction transaction)
    {
        using var cursor = transaction.CreateCursor();
        if (!cursor.FindExactKey(ApplicationGenerationKey)) return null;
        Span<byte> buffer = stackalloc byte[16];
        return PackUnpack.UnpackVUInt(cursor.GetValueSpan(ref buffer));
    }

    static void WriteApplicationGeneration(IKeyValueDBTransaction transaction, ulong generation)
    {
        Span<byte> buffer = stackalloc byte[16];
        var writer = MemWriter.CreateFromStackAllocatedSpan(buffer);
        writer.WriteVUInt64(generation);
        using var cursor = transaction.CreateCursor();
        cursor.CreateOrUpdateKeyValue(ApplicationGenerationKey, writer.GetSpan());
    }

    // Stored generation, or null for a database without any ObjectDB schema yet, which has nothing to upgrade.
    ulong? CheckApplicationGeneration(IKeyValueDBTransaction transaction, ulong generation)
    {
        var stored = ReadApplicationGeneration(transaction);
        if (stored > generation)
            ActualOptions.ThrowBTDBException("Database holds application generation " + stored +
                                            ", newer than requested generation " + generation);
        if (stored != null) return stored;
        using var cursor = transaction.CreateCursor();
        return cursor.FindFirstKey(RelationNamesPrefix) || cursor.FindFirstKey(TableNamesPrefix) ? 0ul : null;
    }

    readonly SemaphoreSlim _initializeRelationsLock = new(1, 1);

    /// False when relations or factories registered meanwhile, by InitRelation or RegisterCustomRelation, changed
    /// what this call copied; publishing its copy would drop them, so it starts again. Null when writing is not
    /// allowed and the database needs a schema or index change; nothing is registered then.
    async ValueTask<bool?> TryInitializeRelations(Type[] relationTypes, bool allowWriting, ulong? generation,
        Action<IObjectDBTransaction, ulong>? upgrade)
    {
        var previousRelations = _relationsInfo;
        var previousFactories = RelationFactories;
        var relations = new RelationsInfo(previousRelations, out var version);
        var factories = new Dictionary<Type, Func<IObjectDBTransaction, IRelation>>(previousFactories);
        var prepared = new List<RelationInfo>();
        var needsWriting = false;
        using (var read = (IInternalObjectDBTransaction)StartReadOnlyTransaction())
        {
            foreach (var type in relationTypes)
            {
                ArgumentNullException.ThrowIfNull(type);
                if (factories.ContainsKey(type)) continue;
                if (!type.IsInterface || type.ContainsGenericParameters ||
                    type.SpecializationOf(typeof(ICovariantRelation<>)) == null)
                    ActualOptions.ThrowBTDBException("Relation type " + type.ToSimpleName() +
                                                    " must be a closed interface implementing ICovariantRelation<>");
                var name = type.GetCustomAttribute<PersistedNameAttribute>()?.Name ?? type.ToSimpleName();
                var builder = RelationBuilder.GetFromCache(type, RelationInfoResolver);
                var relation = relations.CreateByName(read, name, type, builder, false)!;
                factories.Add(type, (Func<IObjectDBTransaction, IRelation>)builder.DelegateCreator(relation));
                prepared.Add(relation);
                needsWriting |= relation.NeedsInitialization(read);
            }

            if (generation is { } requested)
                needsWriting |= CheckApplicationGeneration(read.KeyValueDBTransaction, requested) != requested;
        }

        if (!needsWriting)
            return TryPublishRelations(previousRelations, version, previousFactories, relations, factories);
        if (!allowWriting)
        {
            relations.Retire(); // an unpublished copy; the current registry stays as it was
            return null;
        }

        using var write = (IInternalObjectDBTransaction)await StartWritingTransaction().ConfigureAwait(false);
        // Publish all factories together so OnCreate can access any relation in this registration set.
        if (!TryPublishRelations(previousRelations, version, previousFactories, relations, factories)) return false;
        try
        {
            // Read before relations write their names: a database without any schema is created at the generation.
            var upgradeFrom = generation is { } target
                ? CheckApplicationGeneration(write.KeyValueDBTransaction, target)
                : null;
            foreach (var relation in prepared) relation.Initialize(write);
            foreach (var relation in prepared)
            {
                if (relation.LastPersistedVersion != 0) continue;
                var onCreate = ActualOptions.Container?.ResolveOptional(
                    typeof(IRelationOnCreate<>).MakeGenericType(relation.InterfaceType!));
                if (onCreate is IInternalRelationOnCreate callback)
                    callback.InternalOnCreate(write, write.GetRelation(relation.InterfaceType!));
            }

            if (generation is { } newGeneration)
            {
                if (upgradeFrom is null) WriteApplicationGeneration(write.KeyValueDBTransaction, newGeneration);
                // Each step sees the generation it upgrades from, also through GetApplicationGeneration.
                for (var from = upgradeFrom ?? newGeneration; from < newGeneration; from++)
                {
                    upgrade!(write, from);
                    WriteApplicationGeneration(write.KeyValueDBTransaction, from + 1);
                }
            }

            write.Commit();
        }
        catch
        {
            relations.Retire();
            _relationsInfo = previousRelations;
            RelationFactories = previousFactories;
            previousRelations.Unretire();
            throw;
        }

        return true;
    }

    bool TryPublishRelations(RelationsInfo previousRelations, long version,
        Dictionary<Type, Func<IObjectDBTransaction, IRelation>> previousFactories, RelationsInfo relations,
        Dictionary<Type, Func<IObjectDBTransaction, IRelation>> factories)
    {
        if (!previousRelations.TryRetire(version)) return false;
        if (Interlocked.CompareExchange(ref RelationFactories, factories, previousFactories) != previousFactories)
        {
            previousRelations.Unretire();
            return false;
        }

        _relationsInfo = relations;
        return true;
    }

    internal void UnregisterRelation(Type type)
    {
        while (true)
        {
            var current = Volatile.Read(ref RelationFactories);
            if (!current.ContainsKey(type)) return;
            var updated = new Dictionary<Type, Func<IObjectDBTransaction, IRelation>>(current);
            updated.Remove(type);
            if (Interlocked.CompareExchange(ref RelationFactories, updated, current) == current) return;
        }
    }

    public void RegisterCustomRelation(Type type, Func<IObjectDBTransaction, IRelation> factory)
    {
        while (true)
        {
            var currentRelationFactories = Volatile.Read(ref RelationFactories);
            if (currentRelationFactories!.ContainsKey(type)) return;
            var newRelationFactories =
                new Dictionary<Type, Func<IObjectDBTransaction, IRelation>>(currentRelationFactories)
                {
                    { type, factory }
                };
            if (Interlocked.CompareExchange(ref RelationFactories, newRelationFactories,
                    currentRelationFactories) == currentRelationFactories)
                return;
        }
    }

    public bool AllowAutoRegistrationOfRelations { get; set; } = true;

    public void Dispose()
    {
        UnregisterCompactionMaintenance();
        if (_dispose)
        {
            _keyValueDB.Dispose();
            _dispose = false;
        }
    }

    void RegisterCompactionMaintenance()
    {
        if (ActualOptions.CompactorLeakDetectorMode == CompactorLeakDetectorMode.Off) return;
        if (_keyValueDB is not BTreeKeyValueDB keyValueDB) return;
        // Replicas consume the same application-owned exact-key event; independent compactor scans must not erase.
        if (keyValueDB.IsReplication) return;
        _compactionMaintenanceKeyValueDB = keyValueDB;
        keyValueDB.CompactorStartAction = CompactionMaintenance;
    }

    void UnregisterCompactionMaintenance()
    {
        if (_compactionMaintenanceKeyValueDB == null) return;
        _compactionMaintenanceKeyValueDB.CompactorStartAction = null;
        _compactionMaintenanceKeyValueDB = null;
    }

    async ValueTask CompactionMaintenance(CancellationToken cancellation)
    {
        var count = Interlocked.Increment(ref _compactionLeakCleanupCounter);
        if (count < 5 || (count - 5) % 20 != 0) return;

        var stopwatch = Stopwatch.StartNew();
        var detector = FindLeaks(cancellation);

        if (detector.KeyCountToDelete == 0) return;

        if (ActualOptions.CompactorLeakDetectorMode == CompactorLeakDetectorMode.DetectOnly)
        {
            Logger?.CompactorDetectedLeaks(detector.LeakedObjectTypeNames, detector.KeyCountToDelete,
                stopwatch.Elapsed);
            return;
        }

        var removed = await RemoveLeaks(detector, cancellation).ConfigureAwait(false);

        if (removed > 0)
            Logger?.CompactorRemovedLeaks(detector.LeakedObjectTypeNames, removed, stopwatch.Elapsed);
    }

    public async ValueTask<LeakRemovalResult> RunLeakRemovalAsync(CancellationToken cancellation = default)
    {
        var detector = FindLeaks(cancellation);
        if (detector.KeyCountToDelete == 0)
            return new(0, 0, detector.LeakedObjectTypeNames);

        var removed = await RemoveLeaks(detector, cancellation).ConfigureAwait(false);
        return new(detector.KeyCountToDelete, removed, detector.LeakedObjectTypeNames);
    }

    public LeakDetectionResult RunLeakDetection(CancellationToken cancellation = default)
    {
        var detector = FindLeaks(cancellation);
        return new(detector.KeyCountToDelete, detector.LeakedObjectTypeNames);
    }

    public LeakRemovalCandidates CollectLeakRemovalCandidates(CancellationToken cancellation = default)
    {
        var detector = FindLeaks(cancellation);
        return new(detector.KeysToDelete, detector.KeyCountToDelete);
    }

    CompactorLeakDetector FindLeaks(CancellationToken cancellation)
    {
        using var tr = StartReadOnlyTransaction();
        var detector = new CompactorLeakDetector(tr, CompactorLeakCleanupMaxKeyBytes);
        detector.FindLeaks(cancellation);
        return detector;
    }

    async ValueTask<ulong> RemoveLeaks(CompactorLeakDetector detector, CancellationToken cancellation)
    {
        using var tr = await StartWritingTransaction().ConfigureAwait(false);
        var removed = new LeakRemovalCandidates(detector.KeysToDelete, detector.KeyCountToDelete).ApplyTo(tr, cancellation);

        if (removed > 0) tr.Commit();
        return removed;
    }

    class TableInfoResolver : ITableInfoResolver
    {
        readonly IKeyValueDB _keyValueDB;
        readonly ObjectDB _objectDB;

        internal TableInfoResolver(IKeyValueDB keyValueDB, ObjectDB objectDB)
        {
            _keyValueDB = keyValueDB;
            _objectDB = objectDB;
        }

        uint ITableInfoResolver.GetLastPersistedVersion(uint id)
        {
            using var tr = _keyValueDB.StartReadOnlyTransaction();
            using var cursor = tr.CreateCursor();
            var key = TableInfo.BuildKeyForTableVersions(id, 0);
            var ofs = PackUnpack.LengthVUInt(id);
            if (!cursor.FindLastKey(key.AsSpan()[..(int)(TableVersionsPrefixLen + ofs)]))
                return 0;
            Span<byte> buf = stackalloc byte[16];
            var key2 = cursor.GetKeySpan(ref buf)[(int)(TableVersionsPrefixLen + ofs)..];
            return checked((uint)PackUnpack.UnpackVUInt(key2));
        }

        [SkipLocalsInit]
        unsafe TableVersionInfo ITableInfoResolver.LoadTableVersionInfo(uint id, uint version, string tableName)
        {
            using var tr = _keyValueDB.StartReadOnlyTransaction();
            using var cursor = tr.CreateCursor();
            var key = TableInfo.BuildKeyForTableVersions(id, version);
            if (!cursor.FindExactKey(key))
                _objectDB.ActualOptions.ThrowBTDBException(
                    $"Missing TableVersionInfo Id: {id} Version: {version} TableName: {tableName}");
            Span<byte> buffer = stackalloc byte[4096];
            var valueSpan = cursor.GetValueSpan(ref buffer);
            fixed (void* ptr = valueSpan)
            {
                var reader = new MemReader(ptr, valueSpan.Length);
                return TableVersionInfo.Load(ref reader, _objectDB.FieldHandlerFactory, tableName);
            }
        }

        public long GetSingletonOid(uint id)
        {
            using var tr = _keyValueDB.StartReadOnlyTransaction();
            using var cursor = tr.CreateCursor();
            var len = PackUnpack.LengthVUInt(id);
            Span<byte> buf = stackalloc byte[16];
            Span<byte> key = buf[..(int)(TableSingletonsPrefixLen + len)];
            TableSingletonsPrefix.CopyTo(key);
            PackUnpack.UnsafePackVUInt(
                ref Unsafe.AddByteOffset(ref MemoryMarshal.GetReference(key), (IntPtr)TableSingletonsPrefixLen),
                id, len);
            if (cursor.FindExactKey(key))
            {
                return (long)PackUnpack.UnpackVUInt(cursor.GetValueSpan(ref buf));
            }

            return 0;
        }

        public ulong AllocateNewOid()
        {
            return _objectDB.AllocateNewOid();
        }

        public IFieldHandlerFactory FieldHandlerFactory => _objectDB.FieldHandlerFactory;

        public ITypeConvertorGenerator TypeConvertorGenerator => _objectDB.TypeConvertorGenerator;

        public ITypeConverterFactory TypeConverterFactory => _objectDB.TypeConverterFactory;

        public IContainer? Container => _objectDB.ActualOptions.Container;
        public DBOptions ActualOptions => _objectDB.ActualOptions;
        public IFieldHandlerLogger? FieldHandlerLogger => _objectDB.FieldHandlerLogger;
    }

    public ITypeConvertorGenerator TypeConvertorGenerator { get; set; }

    public ITypeConverterFactory TypeConverterFactory { get; set; }

    public IFieldHandlerFactory FieldHandlerFactory { get; set; }
    public IFieldHandlerLogger? FieldHandlerLogger { get; set; }

    internal ulong AllocateNewOid()
    {
        return (ulong)Interlocked.Increment(ref _lastObjId);
    }

    internal ulong GetLastAllocatedOid()
    {
        return (ulong)Interlocked.Read(ref _lastObjId);
    }

    internal ulong AllocateNewDictId()
    {
        return (ulong)Interlocked.Increment(ref _lastDictId) - 1; // It should start at 0
    }

    internal ulong GetLastAllocatedDictId()
    {
        return (ulong)Interlocked.Read(ref _lastDictId);
    }

    internal TableInfo? GetTableInfoFromType(Type type)
    {
        var ti = TablesInfo.FindByType(type);
        if (ti == null)
        {
            var name = Type2NameRegistry.FindNameByType(type);
            if (name == null) return null;
            ti = TablesInfo.LinkType2Name(type, name);
        }

        return ti;
    }
}
