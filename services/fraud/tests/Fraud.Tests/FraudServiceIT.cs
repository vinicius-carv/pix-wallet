using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Npgsql;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;

namespace Fraud.Tests;

public class FraudFixture : IAsyncLifetime
{
    private readonly PostgreSqlContainer pg = new PostgreSqlBuilder("postgres:17").Build();
    private readonly KafkaContainer kafka = new KafkaBuilder("apache/kafka:3.9.1").Build();
    private WebApplicationFactory<Program>? factory;
    public string Bootstrap => kafka.GetBootstrapAddress();
    public string PgConnection => pg.GetConnectionString();

    public async Task InitializeAsync()
    {
        await Task.WhenAll(pg.StartAsync(), kafka.StartAsync());
        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Bootstrap }).Build())
            await admin.CreateTopicsAsync([new TopicSpecification { Name = "fraud.commands", NumPartitions = 6, ReplicationFactor = 1 }]);
        factory = new WebApplicationFactory<Program>().WithWebHostBuilder(b => b.ConfigureAppConfiguration((_, c) =>
            c.AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["ConnectionStrings:Fraud"] = PgConnection,
                ["Kafka:BootstrapServers"] = Bootstrap,
                ["Outbox:IntervalMs"] = "50",
            })));
        _ = factory.Server; // starts the hosted services
    }

    public async Task DisposeAsync()
    {
        if (factory is not null) await factory.DisposeAsync();
        await kafka.DisposeAsync();
        await pg.DisposeAsync();
    }
}

public class FraudServiceIT(FraudFixture fx) : IClassFixture<FraudFixture>
{
    private static string Envelope(string type, Guid saga, object payload) => JsonSerializer.Serialize(new
    {
        eventId = Guid.NewGuid(), type, schemaVersion = 1, aggregateId = saga,
        occurredAt = DateTime.UtcNow.ToString("O"), payload,
    });

    private static string Check(Guid saga, Guid payer, long amount, DateTimeOffset? at = null) => Envelope("FraudCheckRequested", saga, new
    {
        sagaId = saga, kind = "TRANSFER", payerAccountId = payer, payeeAccountId = Guid.NewGuid(),
        amountCents = amount, requestedAt = (at ?? DateTimeOffset.UtcNow).UtcDateTime.ToString("O"),
    });

    private async Task Send(string topic, string key, string value)
    {
        using var p = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = fx.Bootstrap }).Build();
        await p.ProduceAsync(topic, new Message<string, string> { Key = key, Value = value });
    }

    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(60);

    /// Reads a topic from the beginning until `count` messages match.
    private List<ConsumeResult<string, string>> Read(string topic, Func<ConsumeResult<string, string>, bool> match, int count)
    {
        using var c = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = fx.Bootstrap, GroupId = Guid.NewGuid().ToString(), AutoOffsetReset = AutoOffsetReset.Earliest,
        }).Build();
        c.Subscribe(topic);
        var found = new List<ConsumeResult<string, string>>();
        var end = DateTime.UtcNow + Timeout;
        while (found.Count < count && DateTime.UtcNow < end)
        {
            var r = c.Consume(TimeSpan.FromMilliseconds(500));
            if (r is not null && match(r)) found.Add(r);
        }
        Assert.True(found.Count >= count, $"expected {count} message(s) on {topic}, got {found.Count}");
        return found;
    }

    private static JsonElement Root(ConsumeResult<string, string> r) => JsonDocument.Parse(r.Message.Value).RootElement;
    private static Func<ConsumeResult<string, string>, bool> ForSaga(Guid saga) =>
        r => Root(r).GetProperty("aggregateId").GetString() == saga.ToString();

    [Fact]
    public async Task ApprovesSmallTransfer()
    {
        var saga = Guid.NewGuid(); var payer = Guid.NewGuid();
        await Send("fraud.commands", payer.ToString(), Check(saga, payer, 10_000));
        var e = Read("fraud.events", ForSaga(saga), 1).Single();
        Assert.Equal(payer.ToString(), e.Message.Key);
        Assert.Equal("FraudApproved", Root(e).GetProperty("type").GetString());
        Assert.Equal(1, Root(e).GetProperty("schemaVersion").GetInt32());
        Assert.Equal(0, Root(e).GetProperty("payload").GetProperty("score").GetInt32());
    }

    [Fact]
    public async Task RejectsAboveLimit()
    {
        var saga = Guid.NewGuid(); var payer = Guid.NewGuid();
        await Send("fraud.commands", payer.ToString(), Check(saga, payer, 600_000));
        var e = Root(Read("fraud.events", ForSaga(saga), 1).Single());
        Assert.Equal("FraudRejected", e.GetProperty("type").GetString());
        Assert.Contains("AMOUNT_ABOVE_LIMIT", e.GetProperty("payload").GetProperty("reasons").EnumerateArray().Select(x => x.GetString()));
    }

    [Fact]
    public async Task DuplicateRequestReEmitsSameDecision()
    {
        var saga = Guid.NewGuid(); var payer = Guid.NewGuid();
        var cmd = Check(saga, payer, 250_000);
        await Send("fraud.commands", payer.ToString(), cmd);
        await Send("fraud.commands", payer.ToString(), cmd);
        var events = Read("fraud.events", ForSaga(saga), 2).Select(Root).ToList();
        Assert.Equal(events[0].GetProperty("type").GetString(), events[1].GetProperty("type").GetString());
        Assert.Equal(events[0].GetProperty("payload").GetProperty("score").GetInt32(), events[1].GetProperty("payload").GetProperty("score").GetInt32());
        await using var conn = new NpgsqlConnection(fx.PgConnection);
        await conn.OpenAsync();
        await using var cmdSql = new NpgsqlCommand("SELECT count(*) FROM decisions WHERE saga_id = @s", conn);
        cmdSql.Parameters.AddWithValue("s", saga);
        Assert.Equal(1L, await cmdSql.ExecuteScalarAsync());
    }

    [Fact]
    public async Task VelocityCountsPerPayer()
    {
        var a = Guid.NewGuid(); var b = Guid.NewGuid();
        var t0 = DateTimeOffset.UtcNow;
        var sagas = Enumerable.Range(0, 6).Select(_ => Guid.NewGuid()).ToList();
        for (var i = 0; i < 6; i++)
            await Send("fraud.commands", a.ToString(), Check(sagas[i], a, 100, t0.AddSeconds(i)));
        var otherSaga = Guid.NewGuid();
        await Send("fraud.commands", b.ToString(), Check(otherSaga, b, 100, t0.AddSeconds(6)));

        var sixth = Root(Read("fraud.events", ForSaga(sagas[5]), 1).Single());
        Assert.Equal("FraudRejected", sixth.GetProperty("type").GetString());
        Assert.Contains("VELOCITY", sixth.GetProperty("payload").GetProperty("reasons").EnumerateArray().Select(x => x.GetString()));
        var fifth = Root(Read("fraud.events", ForSaga(sagas[4]), 1).Single());
        Assert.Equal("FraudApproved", fifth.GetProperty("type").GetString());
        var other = Root(Read("fraud.events", ForSaga(otherSaga), 1).Single());
        Assert.Equal("FraudApproved", other.GetProperty("type").GetString());
    }

    [Fact]
    public async Task PoisonMessageGoesToDltAndOthersFlow()
    {
        var payer = Guid.NewGuid(); var key = payer.ToString();
        string Bad(object? kind, object at) => Envelope("FraudCheckRequested", Guid.NewGuid(), new
        {
            sagaId = Guid.NewGuid(), kind, payerAccountId = payer, payeeAccountId = Guid.NewGuid(), amountCents = 100, requestedAt = at,
        });
        // all sent with the payer key: one partition, poison strictly before the valid message
        var poison = new[]
        {
            "not json",
            Envelope("FraudCheckRequested", Guid.NewGuid(), new { kind = "TRANSFER", payerAccountId = payer }),
            Bad("TRANSFER", 1e30),
            Bad("TRANSFER", "0001-01-01T00:00:00Z"),
            Bad("TRANS\u0000FER", DateTime.UtcNow.ToString("O")),
        };
        foreach (var m in poison) await Send("fraud.commands", key, m);
        var saga = Guid.NewGuid();
        await Send("fraud.commands", key, Check(saga, payer, 10_000));

        Assert.Equal("FraudApproved", Root(Read("fraud.events", ForSaga(saga), 1).Single()).GetProperty("type").GetString());
        var dlt = Read("fraud.commands.DLT", r => r.Message.Key == key, poison.Length);
        Assert.Equal(poison, dlt.Select(r => r.Message.Value).ToArray());
        Assert.All(dlt, r => Assert.NotNull(r.Message.Headers.FirstOrDefault(h => h.Key == "dlt-reason")));
    }
}
