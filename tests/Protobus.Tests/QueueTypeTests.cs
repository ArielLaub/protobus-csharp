using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Protobus.Amqp;
using Xunit;

namespace Protobus.Tests;

/// <summary>
/// <c>QueueType</c> decides the <c>x-queue-type</c> argument of every DURABLE NAMED queue a
/// service declares: the request queue, <c>&lt;Service&gt;.Events</c>, and the retry ladder of
/// each (<c>.Retry</c>, <c>.DLQ</c>).
/// <list type="bullet">
/// <item>unset, every declaration is byte-identical to before (no <c>x-queue-type</c> key at all),
/// so an upgrade alone never meets a 406 on an existing queue;</item>
/// <item>set, EVERY durable named queue carries it: a service whose main queue is quorum but whose
/// <c>.Retry</c> is declared without a type restarts into exactly the 406 this option prevents;</item>
/// <item>anonymous queues never carry it: they are exclusive, and a quorum queue cannot be.</item>
/// </list>
/// </summary>
public class QueueTypeTests : MemoryBus
{
    private const string Svc = "pbtest.Calc";

    private static readonly string[] Durable =
        { Svc, Svc + ".Retry", Svc + ".DLQ", Svc + ".Events", Svc + ".Events.Retry", Svc + ".Events.DLQ" };

    /// <summary>Every durable queue protobus can declare: request and event retry on.</summary>
    private static MessageServiceOptions EveryQueue(QueueType? type = null) =>
        new() { EventRetry = new EventRetryOptions(MaxRetries: 2), QueueType = type };

    public static TheoryData<QueueType> Types => new() { QueueType.Quorum, QueueType.Classic };

    private static string Value(QueueType t) => t == QueueType.Quorum ? "quorum" : "classic";

    // ---- unset -------------------------------------------------------------------------

    [Fact]
    public async Task UnsetDeclaresEveryDurableQueueWithoutAnXQueueTypeKey()
    {
        await ServeAsync(EveryQueue());
        Assert.Empty(Broker.QueueArguments(Svc)!);
        Assert.Empty(Broker.QueueArguments(Svc + ".DLQ")!);
        Assert.Empty(Broker.QueueArguments(Svc + ".Events")!);
        Assert.Empty(Broker.QueueArguments(Svc + ".Events.DLQ")!);
        var retry = Broker.QueueArguments(Svc + ".Retry")!;
        Assert.Equal(new[] { "x-dead-letter-exchange", "x-message-ttl" }, retry.Keys.OrderBy(k => k, StringComparer.Ordinal));
        Assert.Equal(5000L, retry["x-message-ttl"]);
        Assert.Equal(Config.BusExchangeName, retry["x-dead-letter-exchange"]);
        Assert.Equal(new[] { "x-dead-letter-exchange", "x-message-ttl" },
            Broker.QueueArguments(Svc + ".Events.Retry")!.Keys.OrderBy(k => k, StringComparer.Ordinal));
    }

    [Theory]
    [InlineData("")]
    [InlineData("  ")]
    [InlineData("off")]
    [InlineData("OFF")]
    public async Task AnEmptyOrOffEnvironmentValueIsUnset(string raw)
    {
        Config.Set("PROTOBUS_QUEUE_TYPE", raw);
        Assert.Null(Config.QueueType);
        await ServeAsync(EveryQueue());
        foreach (var name in Durable) Assert.False(Broker.QueueArguments(name)!.ContainsKey("x-queue-type"), name);
    }

    // ---- set ---------------------------------------------------------------------------

    [Theory]
    [MemberData(nameof(Types))]
    public async Task TheOptionStampsEveryDurableNamedQueue(QueueType type)
    {
        await ServeAsync(EveryQueue(type));
        foreach (var name in Durable) Assert.Equal((name, (object?)Value(type)), (name, Broker.QueueArguments(name)!["x-queue-type"]));
    }

    [Theory]
    [MemberData(nameof(Types))]
    public async Task TheOtherArgumentsOfEachQueueAreKept(QueueType type)
    {
        await ServeAsync(EveryQueue(type) with { Retry = new RetryOptions(MessageTtlMs: 60000) });
        var main = Broker.QueueArguments(Svc)!;
        Assert.Equal(2, main.Count);
        Assert.Equal(60000L, main["x-message-ttl"]);
        Assert.Equal(Value(type), main["x-queue-type"]);
        var retry = Broker.QueueArguments(Svc + ".Retry")!;
        Assert.Equal(3, retry.Count);
        Assert.Equal(5000L, retry["x-message-ttl"]);
        Assert.Equal(Config.BusExchangeName, retry["x-dead-letter-exchange"]);
        Assert.Equal(Value(type), retry["x-queue-type"]);
    }

    [Theory]
    [MemberData(nameof(Types))]
    public async Task TheEnvironmentSetsTheProcessWideDefault(QueueType type)
    {
        Config.Set("PROTOBUS_QUEUE_TYPE", Value(type).ToUpperInvariant());
        Assert.Equal(type, Config.QueueType);
        await ServeAsync(EveryQueue());
        foreach (var name in Durable) Assert.Equal((name, (object?)Value(type)), (name, Broker.QueueArguments(name)!["x-queue-type"]));
    }

    [Theory]
    [MemberData(nameof(Types))]
    public async Task EveryQueueIsRedeclaredWithTheSameTypeAfterAReconnection(QueueType type)
    {
        await ServeAsync(EveryQueue(type));
        var reconnected = 0;
        Ctx.Connection.Reconnected += () => Interlocked.Increment(ref reconnected);
        Broker.KillConnections();
        Assert.True(await Eventually(() => Volatile.Read(ref reconnected) == 1));
        Assert.Equal(3, (await Proxy().AddAsync(Add(1, 2))).Result);
        foreach (var name in Durable)
        {
            var declares = Broker.QueueDeclarations(name);
            Assert.True(declares.Count >= 2, $"{name} redeclared: {declares.Count}");
            Assert.Equal(Value(type), declares[^1]["x-queue-type"]);
        }
    }

    [Theory]
    [MemberData(nameof(Types))]
    public async Task AnAnonymousQueueIsNeverStamped(QueueType type)
    {
        await ServeAsync(EveryQueue(type));
        await Proxy().AddAsync(Add(1, 1)); // the callback queue
        var anonymous = new EventListener(Ctx.Connection, new EventRetryOptions(MaxRetries: 2), type);
        await anonymous.InitAsync(null, null);
        var anon = Broker.QueueNames.Where(n => n.StartsWith("amq.gen-", StringComparison.Ordinal)).ToList();
        Assert.True(anon.Count >= 3, "callback, cancel and event queues: " + string.Join(", ", anon));
        foreach (var name in anon)
            foreach (var args in Broker.QueueDeclarations(name))
                Assert.False(args.ContainsKey("x-queue-type"), name);
        await anonymous.CloseAsync();
    }

    [Fact]
    public async Task TheServiceOptionWinsOverTheEnvironment()
    {
        Config.Set("PROTOBUS_QUEUE_TYPE", "quorum");
        await ServeAsync(EveryQueue(QueueType.Classic));
        Assert.Equal("classic", Broker.QueueArguments(Svc)!["x-queue-type"]);
    }

    // ---- refusals, before any broker I/O -----------------------------------------------

    [Fact]
    public void QuorumTogetherWithMaxPriorityIsRefused()
    {
        var e = Assert.Throws<InvalidQueueTypeError>(() =>
            new CalcService(Ctx, new MessageServiceOptions { QueueType = QueueType.Quorum, MaxPriority = 2 }));
        Assert.Contains("quorum", e.Message);
        Assert.Contains("maxPriority", e.Message);
        Assert.False(Broker.QueueExists(Svc));
    }

    [Fact]
    public void QuorumFromTheEnvironmentTogetherWithMaxPriorityIsRefused()
    {
        Config.Set("PROTOBUS_QUEUE_TYPE", "quorum");
        Assert.Throws<InvalidQueueTypeError>(() => new CalcService(Ctx, new MessageServiceOptions { MaxPriority = 2 }));
    }

    [Fact]
    public async Task ClassicTogetherWithMaxPriorityIsAllowed()
    {
        await ServeAsync(new MessageServiceOptions { QueueType = QueueType.Classic, MaxPriority = 2 });
        var args = Broker.QueueArguments(Svc)!;
        Assert.Equal(2, args.Count);
        Assert.Equal(2, args["x-max-priority"]);
        Assert.Equal("classic", args["x-queue-type"]);
    }

    [Fact]
    public void AnUnknownOptionValueIsRefused()
    {
        var e = Assert.Throws<InvalidQueueTypeError>(() =>
            new CalcService(Ctx, new MessageServiceOptions { QueueType = (QueueType)42 }));
        Assert.Contains("'quorum', 'classic'", e.Message);
        Assert.False(Broker.QueueExists(Svc));
        Assert.Throws<InvalidQueueTypeError>(() => QueueTypes.Parse("stream"));
        Assert.Equal(QueueType.Quorum, QueueTypes.Parse("quorum"));
    }

    [Fact]
    public void AnUnknownEnvironmentValueFailsTheServiceAtConstruction()
    {
        Config.Set("PROTOBUS_QUEUE_TYPE", "quorom");
        var e = Assert.Throws<InvalidQueueTypeError>(() => new CalcService(Ctx));
        Assert.Contains("PROTOBUS_QUEUE_TYPE", e.Message);
        Assert.False(Broker.QueueExists(Svc));
    }

    [Fact]
    public void TheErrorIsAProtobusException() =>
        Assert.True(typeof(ProtobusException).IsAssignableFrom(typeof(InvalidQueueTypeError)));

    // ---- the in-memory broker models x-queue-type equivalence --------------------------

    [Fact]
    public async Task ATypelessRestartAgainstQuorumQueuesIs406AndTheOptionFixesIt()
    {
        var first = new CalcService(Ctx, EveryQueue(QueueType.Quorum));
        await first.InitAsync();
        await first.DisposeAsync();
        var plain = new CalcService(Ctx, EveryQueue());
        var e = await Assert.ThrowsAsync<AmqpException>(() => plain.InitAsync());
        Assert.Equal(406, e.ReplyCode);
        Assert.Contains("inequivalent arg 'x-queue-type' for queue 'pbtest.Calc'", e.Message);
        Assert.Contains("received 'classic' but current is 'quorum'", e.Message);
        await ServeAsync(EveryQueue(QueueType.Quorum));
        Assert.Equal(3, (await Proxy().AddAsync(Add(1, 2))).Result);
    }

    [Fact]
    public async Task ATypelessDeclareIsComparedWithTheVhostDefault()
    {
        var ch = await Ctx.Connection.OpenChannelAsync();
        await Ctx.Connection.DeclareQueueAsync(ch, "q.classic", true, false, false);
        // Explicitly classic against a queue created with the (classic) default: equivalent.
        await Ctx.Connection.DeclareQueueAsync(ch, "q.classic", true, false, false,
            new Dictionary<string, object?> { ["x-queue-type"] = "classic" });
        // And a quorum-default vhost refuses the explicit classic.
        Broker.SetDefaultQueueType("quorum");
        await Ctx.Connection.DeclareQueueAsync(ch, "q.quorum", true, false, false);
        Assert.Equal("quorum", Broker.QueueTypeOf("q.quorum"));
        await Ctx.Connection.DeclareQueueAsync(ch, "q.quorum", true, false, false,
            new Dictionary<string, object?> { ["x-queue-type"] = "quorum" });
        var e = await Assert.ThrowsAsync<AmqpException>(() => Ctx.Connection.DeclareQueueAsync(ch, "q.quorum", true,
            false, false, new Dictionary<string, object?> { ["x-queue-type"] = "classic" }));
        Assert.Contains("received 'classic' but current is 'quorum'", e.Message);
    }

    [Theory]
    [InlineData("exclusive", true, true, false, false)]
    [InlineData("non-durable", false, false, false, false)]
    [InlineData("auto-delete", true, false, true, false)]
    [InlineData("x-max-priority", true, false, false, true)]
    public async Task AQuorumQueueRefusesWhatRabbitMqRefuses(string what, bool durable, bool exclusive, bool autoDelete,
        bool priority)
    {
        var args = new Dictionary<string, object?> { ["x-queue-type"] = "quorum" };
        if (priority) args["x-max-priority"] = 2;
        var ch = await Ctx.Connection.OpenChannelAsync();
        var e = await Assert.ThrowsAsync<AmqpException>(() =>
            Ctx.Connection.DeclareQueueAsync(ch, "q." + what, durable, exclusive, autoDelete, args));
        Assert.Equal(406, e.ReplyCode);
        Assert.Contains(what, e.Message);
        Assert.False(Broker.QueueExists("q." + what));
    }
}
