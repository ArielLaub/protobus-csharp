using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net.Http;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Pbtest;
using Protobus.Amqp;
using Xunit;

namespace Protobus.IntegrationTests;

/// <summary>
/// <c>QueueType</c> against a real broker, on a vhost of this suite's own whose default queue type
/// is classic (the RabbitMQ default).
///
/// The regression it pins: queues created quorum, services declaring without <c>x-queue-type</c>,
/// and RabbitMQ refusing every restart with 406 "inequivalent arg 'x-queue-type'". With
/// <c>QueueType.Quorum</c> the same restart redeclares cleanly, and RPC, request retry and event
/// retry keep working on quorum queues.
/// </summary>
public class QueueTypeIntegrationTests : IAsyncLifetime
{
    private static readonly string Vhost = "protobus-csharp-queue-type-" + Environment.ProcessId;
    private const string Svc = "pbtest.Calc.qt";

    private static readonly string[] Durable =
        { Svc, Svc + ".Retry", Svc + ".DLQ", Svc + ".Events", Svc + ".Events.Retry", Svc + ".Events.DLQ" };

    private readonly List<Context> contexts = new();

    /// <summary>Fails <c>fail</c> the first <see cref="FailuresLeft"/> times, then answers.</summary>
    private sealed class Calc : CalcProtobus.Base
    {
        public int FailuresLeft;
        public int EventFailuresLeft;
        public readonly ConcurrentQueue<string> Events = new();

        public Calc(Context c, MessageServiceOptions o) : base(c, o) { }

        public override string ServiceName => Svc;

        /// <summary>The context this service runs on.</summary>
        public Context Bus => Context;

        public override Task<AddResponse> Add(AddRequest r, CallContext ctx) => Task.FromResult(new AddResponse { Result = r.A + r.B });

        public override Task<Nothing> Fail(FailRequest r, CallContext ctx)
        {
            if (Interlocked.Decrement(ref FailuresLeft) >= 0) throw new InvalidOperationException("transient");
            Interlocked.Exchange(ref FailuresLeft, 0);
            return Task.FromResult(new Nothing());
        }
    }

    public async ValueTask InitializeAsync()
    {
        RealBroker.AmqpUrl();
        Config.Reset();
        Config.Set("RPC_CALL_TIMEOUT_MS", "15000");
        Logger.Level = Environment.GetEnvironmentVariable("PROTOBUS_TEST_LOG") == null ? LogLevel.Silent : LogLevel.Debug;
        var vhost = await RealBroker.SendAsync(HttpMethod.Put, "/api/vhosts/" + RealBroker.Escape(Vhost), null);
        Assert.True(vhost.IsSuccessStatusCode, await vhost.Content.ReadAsStringAsync());
        var permissions = await RealBroker.SendAsync(HttpMethod.Put, "/api/permissions/" + RealBroker.Escape(Vhost) + "/guest",
            "{\"configure\":\".*\",\"write\":\".*\",\"read\":\".*\"}");
        Assert.True(permissions.IsSuccessStatusCode, await permissions.Content.ReadAsStringAsync());
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var c in contexts) await c.DisposeAsync();
        await RealBroker.SendAsync(HttpMethod.Delete, "/api/vhosts/" + RealBroker.Escape(Vhost), null);
        Config.Reset();
        Logger.Level = LogLevel.Info;
        GC.SuppressFinalize(this);
    }

    private async Task<Calc> StartAsync(QueueType? type)
    {
        var c = new Context(new ContextOptions { Reconnection = new ReconnectionOptions(InitialDelayMs: 100, MaxDelayMs: 500) });
        await c.InitAsync(RealBroker.AmqpUrl(Vhost));
        contexts.Add(c);
        var s = new Calc(c, new MessageServiceOptions
        {
            QueueType = type,
            Retry = new RetryOptions(MaxRetries: 3, RetryDelayMs: 200),
            EventRetry = new EventRetryOptions(MaxRetries: 2, RetryDelayMs: 200),
        });
        await s.InitAsync();
        await s.SubscribeEventAsync<Ping>((e, _, _) =>
        {
            if (Interlocked.Decrement(ref s.EventFailuresLeft) >= 0) throw new InvalidOperationException("event transient");
            Interlocked.Exchange(ref s.EventFailuresLeft, 0);
            s.Events.Enqueue(e.Id);
            return Task.CompletedTask;
        });
        return s;
    }

    private async Task StopAsync(Calc s)
    {
        await s.DisposeAsync();
        await s.Bus.DisposeAsync();
        contexts.Remove(s.Bus);
    }

    /// <summary>A queue's type and arguments in this suite's vhost.</summary>
    private static async Task<(string Type, Dictionary<string, string> Arguments)> QueueAsync(string name)
    {
        var r = await RealBroker.SendAsync(HttpMethod.Get,
            $"/api/queues/{RealBroker.Escape(Vhost)}/{RealBroker.Escape(name)}?columns=type,arguments", null);
        var body = await r.Content.ReadAsStringAsync();
        Assert.True(r.IsSuccessStatusCode, name + ": " + body);
        using var doc = JsonDocument.Parse(body);
        var args = doc.RootElement.GetProperty("arguments").EnumerateObject().ToDictionary(p => p.Name, p => p.Value.ToString());
        return (doc.RootElement.GetProperty("type").GetString()!, args);
    }

    [Fact]
    public async Task QuorumEveryDurableQueueIsQuorumAndRpcRetryAndEventRetryWork()
    {
        var s = await StartAsync(QueueType.Quorum);
        foreach (var name in Durable)
        {
            var q = await QueueAsync(name);
            Assert.Equal((name, "quorum"), (name, q.Type));
            Assert.Equal("quorum", q.Arguments["x-queue-type"]);
        }

        var client = new CalcProtobus.Proxy(s.Bus, Svc);
        client.Init();
        Assert.Equal(5, (await client.AddAsync(new AddRequest { A = 2, B = 3 })).Result);

        // Two failures climb the .Retry ladder (TTL + dead-letter on a quorum queue) and succeed.
        s.FailuresLeft = 2;
        await client.FailAsync(new FailRequest { Id = "flaky" });
        Assert.Equal(0, s.FailuresLeft);

        s.EventFailuresLeft = 1;
        await s.Bus.PublishEventAsync(new Ping { Id = "hello", N = CustomTypes.Bigint(1) });
        Assert.True(await RealBroker.WaitForAsync(() => Task.FromResult(s.Events.Contains("hello")), TimeSpan.FromSeconds(10)));
        Assert.Equal(0, s.EventFailuresLeft);

        // A restart redeclares every queue without a 406.
        await StopAsync(s);
        var again = await StartAsync(QueueType.Quorum);
        Assert.Equal("quorum", (await QueueAsync(Svc)).Type);
        await StopAsync(again);
    }

    [Fact]
    public async Task ReproducesTheOutageWithoutQueueTypeAndQuorumFixesIt()
    {
        await StopAsync(await StartAsync(QueueType.Quorum));
        // The vhost default is classic: a declare without x-queue-type is refused.
        var e = await Assert.ThrowsAsync<AmqpException>(() => StartAsync(null));
        Assert.Equal(406, e.ReplyCode);
        Assert.Contains("inequivalent arg 'x-queue-type'", e.Message);
        await StopAsync(await StartAsync(QueueType.Quorum));
    }

    [Fact]
    public async Task UnsetTheQueuesAreTheVhostDefaultWithThePreviousArguments()
    {
        var s = await StartAsync(null);
        var main = await QueueAsync(Svc);
        Assert.Equal("classic", main.Type);
        // RabbitMQ 4.x records the vhost default it applied as x-queue-type on the queue; nothing
        // else may be there. What the client SENDS is pinned byte for byte in QueueTypeTests.
        main.Arguments.Remove("x-queue-type");
        Assert.Empty(main.Arguments);
        var dlq = (await QueueAsync(Svc + ".DLQ")).Arguments;
        dlq.Remove("x-queue-type");
        Assert.Empty(dlq);
        await StopAsync(s);
    }
}
