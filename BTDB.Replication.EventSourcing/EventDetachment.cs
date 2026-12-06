using BTDB.EventStoreLayer;

namespace BTDB.Replication.EventSourcing;

/// <summary>Stops consumption gracefully on a node whose database replication detached, typically a node of an older
/// application generation after the newer one published its schema. Its local database is no longer canonical, and
/// the newer build publishes events this build may not be able to read. When an event cannot be deserialized (or its
/// handler throws <see cref="UnreadableEventDataException"/>) and the database is detached (or detaches within <see cref="DrainTimeout"/>), the publisher consumes nothing more instead of
/// stopping at once: queries keep working on the local database, every wait for a local consume (pending and later
/// publications, <see cref="EventPublisher.WaitForAppliedAsync"/>) ends with a <see cref="TimeoutException"/>, and
/// after <see cref="DrainTimeout"/> <see cref="EventPublisher.Completion"/> faults with
/// <see cref="EventConsumptionStoppedException"/> so the host restarts or is replaced. Replication readiness already
/// reports a detached node as not ready, so it gets no new requests meanwhile. Without detachment an unreadable event
/// stops the publisher with its deserialization error, as without these options.</summary>
public sealed class EventDetachmentOptions
{
    /// <param name="status">This node's replication status.</param>
    /// <param name="database">The replicated database name the publisher consumes into.</param>
    public EventDetachmentOptions(ReplicationStatus status, string database)
        : this(WaitForDetached(status, database))
    {
    }

    internal EventDetachmentOptions(Func<CancellationToken, Task> waitForDetachedAsync) =>
        WaitForDetachedAsync = waitForDetachedAsync ?? throw new ArgumentNullException(nameof(waitForDetachedAsync));

    /// <summary>How long an unreadable event waits for the database to detach, and then how long requests already
    /// running may finish before <see cref="EventPublisher.Completion"/> faults.</summary>
    public TimeSpan DrainTimeout { get; init; } = TimeSpan.FromSeconds(30);

    internal Func<CancellationToken, Task> WaitForDetachedAsync { get; }

    static Func<CancellationToken, Task> WaitForDetached(ReplicationStatus status, string database)
    {
        ArgumentNullException.ThrowIfNull(status);
        ArgumentException.ThrowIfNullOrWhiteSpace(database);
        return cancellation => status.WaitForDetachedAsync(database, cancellation);
    }
}

/// <summary>A detached node stopped consuming at an event this build cannot read (see
/// <see cref="EventDetachmentOptions"/>). Restart the node: its database restores the canonical history.</summary>
public sealed class EventConsumptionStoppedException(ulong eventId, Exception error)
    : Exception($"The database detached and this node stopped consuming at event {eventId}, which it cannot read.", error)
{
    public ulong EventId { get; } = eventId;
}

/// <summary>Thrown from <c>Consume</c> for an event that deserialized, but whose data names a type this build cannot
/// load: a newer build's type in a field declared as <see cref="object"/> loads as a dynamic stand-in instead of
/// failing. The publisher rolls the event back and treats it as unreadable, like an event whose own type this build
/// cannot load: on a detached node (<see cref="EventDetachmentOptions"/>) consumption stops gracefully at it, otherwise
/// the publisher stops with this exception. Check such fields with <see cref="ThrowIfUnknownType"/>.</summary>
public sealed class UnreadableEventDataException(string message) : Exception(message)
{
    /// <summary>Throws when <paramref name="value"/>, read from an event field declared as <see cref="object"/>, is of a
    /// type this build cannot load.</summary>
    /// <param name="value">The field's value.</param>
    /// <param name="field">The field, for the message.</param>
    public static void ThrowIfUnknownType(object? value, string field)
    {
        // The stand-ins for an unknown object, enum or tuple; the generic collections with a descriptor also hold
        // values of known types.
        if (value is IKnowDescriptor known && !value.GetType().IsGenericType)
            throw new UnreadableEventDataException(
                $"{field} holds type '{known.GetDescriptor().Name}', which this build cannot load.");
    }
}

// Carries the offset of a record whose deserialization failed from the reader to the consumer.
sealed class UnreadableEventException(ulong offset, Exception error) : Exception(error.Message, error)
{
    internal ulong Offset { get; } = offset;
}
