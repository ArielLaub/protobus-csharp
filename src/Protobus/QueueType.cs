using System;

namespace Protobus;

/// <summary>
/// The RabbitMQ queue type a service declares its durable queues with.
/// </summary>
/// <remarks>
/// RabbitMQ fixes a queue's type at declare time, and a redeclare whose <c>x-queue-type</c> differs
/// from the existing queue's is a 406 PRECONDITION_FAILED ("inequivalent arg 'x-queue-type'"). A
/// declare WITHOUT the argument is compared with the vhost's default queue type, so a service that
/// never names a type cannot start against a quorum queue on a vhost whose default is classic.
/// Naming the type removes that dependency on the vhost.
///
/// Applies to every durable NAMED queue protobus declares for a service: the request queue
/// <c>&lt;Service&gt;</c>, the event queue <c>&lt;Service&gt;.Events</c>, and the retry ladder of
/// each (<c>.Retry</c>, <c>.DLQ</c>). Anonymous queues (RPC replies, stream cancels, anonymous event
/// listeners) are exclusive and auto-delete, which a quorum queue cannot be, so they never carry it.
///
/// Left unset (null, the default), no <c>x-queue-type</c> argument is sent at all, which is
/// byte-identical to every earlier version. See <see cref="MessageServiceOptions.QueueType"/> and
/// <see cref="Config.QueueType"/>.
/// </remarks>
public enum QueueType
{
    /// <summary>A replicated quorum queue. Has no <c>x-max-priority</c>.</summary>
    Quorum,

    /// <summary>A classic queue: RabbitMQ's default type unless the vhost says otherwise.</summary>
    Classic,
}

/// <summary>Parsing and validation of <see cref="QueueType"/>.</summary>
public static class QueueTypes
{
    private const string Allowed = "'quorum', 'classic'";

    /// <summary>The <c>x-queue-type</c> argument value: <c>quorum</c> or <c>classic</c>.</summary>
    public static string ToArgument(this QueueType type) => type switch
    {
        QueueType.Quorum => "quorum",
        QueueType.Classic => "classic",
        _ => throw new InvalidQueueTypeError($"queueType must be one of {Allowed} or unset, got {(int)type}"),
    };

    /// <summary>The type named by <paramref name="value"/> (<c>quorum</c> or <c>classic</c>, exactly).</summary>
    /// <exception cref="InvalidQueueTypeError">For anything else.</exception>
    public static QueueType Parse(string? value) => Parse(value, "queueType");

    private static QueueType Parse(string? value, string label) => value switch
    {
        "quorum" => QueueType.Quorum,
        "classic" => QueueType.Classic,
        _ => throw new InvalidQueueTypeError(
            $"{label} must be one of {Allowed} or unset, got {(value == null ? "null" : "\"" + value + "\"")}"),
    };

    /// <summary>
    /// Validate a configured <see cref="QueueType"/>: an enum can hold any integer, and a cast
    /// value that names no type is refused here rather than sent to the broker.
    /// </summary>
    public static QueueType? Validate(QueueType? value)
    {
        if (value is { } t && !Enum.IsDefined(t))
            throw new InvalidQueueTypeError($"queueType must be one of {Allowed} or unset, got {(int)t}");
        return value;
    }

    /// <summary>
    /// Parse <c>PROTOBUS_QUEUE_TYPE</c>. Unset, empty and <c>off</c> mean "no x-queue-type";
    /// <c>quorum</c> / <c>classic</c> (any case) name the type; anything else is refused, so a typo
    /// fails the service at startup instead of quietly declaring the vhost's default type.
    /// </summary>
    internal static QueueType? FromEnv(string? raw)
    {
        if (raw == null) return null;
        var v = raw.Trim().ToLowerInvariant();
        if (v.Length == 0 || v == "off") return null;
        return Parse(v, "PROTOBUS_QUEUE_TYPE");
    }

    /// <summary>
    /// Quorum queues have no <c>x-max-priority</c>: they carry two built-in levels (a message
    /// priority of 5 or more is high, anything else normal). Asking for both is refused rather than
    /// resolved silently either way: dropping the priority changes ordering the service asked for,
    /// and sending it fails the declare.
    /// </summary>
    internal static void AssertAllowsMaxPriority(QueueType? queueType, int? maxPriority)
    {
        if (queueType == QueueType.Quorum && maxPriority != null)
            throw new InvalidQueueTypeError($"queueType 'quorum' cannot be combined with maxPriority ({maxPriority}): "
                + "a quorum queue does not accept x-max-priority. Quorum queues have two built-in priority levels "
                + "(message priority >= 5 is high). Drop maxPriority, or use queueType 'classic'.");
    }
}
