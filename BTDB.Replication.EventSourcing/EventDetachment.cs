using BTDB.EventStoreLayer;

namespace BTDB.Replication.EventSourcing;

/// <summary>Stops consumption gracefully at an event this build cannot read: one that cannot be deserialized, or whose
/// handler throws <see cref="UnreadableEventDataException"/>. A newer build published it, typically after its generation
/// detached this node's database. The publisher then consumes nothing more: queries keep working on the local database
/// for requests already running, <see cref="EventPublisher.ConsumptionStopped"/> is set, so the host sends the node no
/// new ones, and every wait for a local consume (pending and later publications,
/// <see cref="EventPublisher.WaitForAppliedAsync"/>) ends at once with a <see cref="TimeoutException"/>. On a database
/// that is detached, or detaches within <see cref="DrainTimeout"/>, <see cref="EventPublisher.Completion"/> faults after
/// another <see cref="DrainTimeout"/> with <see cref="EventConsumptionStoppedException"/>. On one that does not, as when
/// the newer build has the same generation, it faults after <see cref="DrainTimeout"/> with the deserialization error.
/// Either way the host restarts or is replaced. Without these options an unreadable event stops the publisher with that
/// error at once.</summary>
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

/// <summary>This node stopped consuming at an event its build cannot read (see
/// <see cref="EventDetachmentOptions"/>). Restart the node: its database restores the canonical history.</summary>
public sealed class EventConsumptionStoppedException(ulong eventId, Exception error)
    : Exception($"This node stopped consuming at event {eventId}, which it cannot read.", error)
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
