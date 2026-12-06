using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using BTDB.Encrypted;
using BTDB.FieldHandler;
using BTDB.KVDBLayer;
using BTDB.Serialization;

namespace BTDB.ODBLayer;

public interface IObjectDB : IFieldHandlerFactoryProvider, IDisposable
{
    void Open(IKeyValueDB keyValueDB, bool dispose);

    void Open(IKeyValueDB keyValueDB, bool dispose, DBOptions options);

    /// Start a snapshot on the last published BTree; pending batch commits are not published by readers.
    IObjectDBTransaction StartTransaction();

    /// Start a read-only snapshot on the last published BTree without publishing pending batch commits.
    IObjectDBTransaction StartReadOnlyTransaction();

    ValueTask<IObjectDBTransaction> StartWritingTransaction(bool inBatch = false);

    /// Start an application writer and set its CommitUlong to eventId. Rollback discards this change.
    async ValueTask<IObjectDBTransaction> StartWritingTransaction(ulong eventId, bool inBatch = false)
    {
        var transaction = await StartWritingTransaction(inBatch).ConfigureAwait(false);
        try
        {
            transaction.SetCommitUlong(eventId);
            return transaction;
        }
        catch
        {
            transaction.Dispose();
            throw;
        }
    }


    /// <summary>
    /// Finish the current batch immediately if idle, otherwise after the active writer commits or rolls back,
    /// before the next queued writer starts. Returns immediately without committing the active transaction.
    /// </summary>
    void FinishTransactionBatchAfterCurrentTransaction();

    LeakDetectionResult RunLeakDetection(CancellationToken cancellation = default);

    /// <summary>Collect bounded exact keys for an application-owned ordered removal event. Does not erase or commit.</summary>
    LeakRemovalCandidates CollectLeakRemovalCandidates(CancellationToken cancellation = default);

    ValueTask<LeakRemovalResult> RunLeakRemovalAsync(CancellationToken cancellation = default);

    string RegisterType(Type type);

    string RegisterType(Type type, string withName);

    /// Makes objects stored under <paramref name="alias"/>, such as by an earlier name of the type, load as
    /// <paramref name="type"/>, which is still stored under its own name. A type registered under the alias takes
    /// precedence. Returns false when another type has the alias already.
    bool RegisterTypeAlias(Type type, string alias);

    IEnumerable<Type> GetPolymorphicTypes(Type baseType);

    Type TypeByName(string name);

    new ITypeConvertorGenerator TypeConvertorGenerator { get; set; }
    new ITypeConverterFactory TypeConverterFactory { get; set; }

    new IFieldHandlerFactory FieldHandlerFactory { get; set; }

    DBOptions ActualOptions { get; }

    IObjectDBLogger? Logger { get; set; }

    ISymmetricCipher GetSymmetricCipher();

    /// <summary>
    /// Register relation interfaces after Open and before starting application transactions.
    /// Checks schemas and secondary indexes in a read-only transaction, then commits all required changes,
    /// including schemas of new empty relations and OnCreate callbacks, in at most one writing transaction.
    /// Uses PersistedNameAttribute or the interface name. Already registered factories are preserved.
    /// Do not run concurrently with transactions or other relation registration.
    /// </summary>
    ValueTask InitializeRelations(IEnumerable<Type> relationTypes);

    /// <summary>
    /// Like <see cref="InitializeRelations(IEnumerable{Type})"/>, and also brings the database to the application
    /// <paramref name="generation"/>. In the same single writing transaction, after secondary keys are updated, new
    /// relations are created and OnCreate callbacks have run, <paramref name="upgrade"/> is called once for each
    /// generation from the stored one up to <paramref name="generation"/> - 1, with that generation; each call moves the
    /// data to the next generation, which is stored after it returns. The transaction commits once, so a failed upgrade
    /// leaves nothing written. A database without any ObjectDB schema is created at <paramref name="generation"/>
    /// without upgrade calls; an existing database that never stored a generation is at generation 0. Throws when the
    /// database already holds a newer generation. The commit does not change CommitUlong.
    /// </summary>
    ValueTask InitializeRelations(IEnumerable<Type> relationTypes, ulong generation,
        Action<IObjectDBTransaction, ulong> upgrade);

    /// <summary>
    /// Like <see cref="InitializeRelations(IEnumerable{Type})"/>, but never writes: registers the relations and returns true when the
    /// database already holds their schemas and secondary indexes, otherwise registers nothing and returns false.
    /// For a replication follower, whose database may only change by applying the same events as its leader: it can
    /// start applying them once its restored history contains this build's schema (published by a leader running
    /// <see cref="InitializeRelations(IEnumerable{Type})"/>), and must wait or restore again while this returns false.
    /// </summary>
    ValueTask<bool> TryInitializeRelationsWithoutWriting(IEnumerable<Type> relationTypes);

    /// <summary>
    /// Like <see cref="TryInitializeRelationsWithoutWriting(IEnumerable{Type})"/>, and also returns false while the
    /// database holds an older application generation than <paramref name="generation"/>, so a replication follower
    /// waits for the upgrade published by its leader. Throws when the database holds a newer generation.
    /// </summary>
    ValueTask<bool> TryInitializeRelationsWithoutWriting(IEnumerable<Type> relationTypes, ulong generation);

    void RegisterCustomRelation(Type type, Func<IObjectDBTransaction, IRelation> factory);

    bool AllowAutoRegistrationOfRelations { get; set; }

    bool AutoRegisterTypes { get; set; }
}
