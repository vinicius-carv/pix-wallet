using System.Reflection;
using System.Text.Json;
using Fraud.Scoring;
using Npgsql;
using NpgsqlTypes;

namespace Fraud.Messaging;

public class DecisionStore(NpgsqlDataSource db, RiskScorer scorer, ILogger<DecisionStore> log)
{
    public const string EventsTopic = "fraud.events";

    /// Decides (once per saga) and queues the answer in the outbox, all in one transaction.
    public async Task<Decision> DecideAsync(CheckRequest req, string? traceparent, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        var decision = await Existing(conn, tx, req.SagaId, ct);
        if (decision is null)
        {
            var recent = await Scalar<long>(conn, tx,
                "SELECT count(*) FROM decisions WHERE payer = @p AND saga_id <> @s AND requested_at >= @from AND requested_at < @at",
                ct, ("p", req.Payer), ("s", req.SagaId), ("from", req.RequestedAt.UtcDateTime.AddSeconds(-60)), ("at", req.RequestedAt.UtcDateTime));
            var known = await Scalar<bool>(conn, tx,
                "SELECT EXISTS (SELECT 1 FROM decisions WHERE payer = @p AND payee = @q AND approved AND saga_id <> @s)",
                ct, ("p", req.Payer), ("q", req.Payee), ("s", req.SagaId));
            var scored = scorer.Score(req, (int)recent, known);

            await using (var ins = new NpgsqlCommand("""
                INSERT INTO decisions (saga_id, payer, payee, kind, amount_cents, approved, score, reasons, requested_at)
                VALUES (@s, @p, @q, @k, @a, @ok, @sc, @r, @at) ON CONFLICT (saga_id) DO NOTHING
                """, conn, tx))
            {
                ins.Parameters.AddWithValue("s", req.SagaId);
                ins.Parameters.AddWithValue("p", req.Payer);
                ins.Parameters.AddWithValue("q", req.Payee);
                ins.Parameters.AddWithValue("k", req.Kind);
                ins.Parameters.AddWithValue("a", req.AmountCents);
                ins.Parameters.AddWithValue("ok", scored.Approved);
                ins.Parameters.AddWithValue("sc", scored.Score);
                ins.Parameters.AddWithValue("r", scored.Reasons.ToArray());
                ins.Parameters.AddWithValue("at", req.RequestedAt.UtcDateTime);
                await ins.ExecuteNonQueryAsync(ct);
            }
            decision = await Existing(conn, tx, req.SagaId, ct) ?? scored;
        }

        var envelope = decision.Approved
            ? Envelope.Build("FraudApproved", req.SagaId, new { sagaId = req.SagaId, score = decision.Score })
            : Envelope.Build("FraudRejected", req.SagaId, new { sagaId = req.SagaId, score = decision.Score, reasons = decision.Reasons });
        var headers = traceparent is null ? "{}" : JsonSerializer.Serialize(new { traceparent });
        await using (var ob = new NpgsqlCommand(
            "INSERT INTO outbox (topic, msg_key, envelope, headers) VALUES (@t, @k, @e, @h)", conn, tx))
        {
            ob.Parameters.AddWithValue("t", EventsTopic);
            ob.Parameters.AddWithValue("k", req.Payer.ToString());
            ob.Parameters.Add(new NpgsqlParameter("e", NpgsqlDbType.Jsonb) { Value = envelope });
            ob.Parameters.Add(new NpgsqlParameter("h", NpgsqlDbType.Jsonb) { Value = headers });
            await ob.ExecuteNonQueryAsync(ct);
        }
        await tx.CommitAsync(ct);

        log.LogInformation("fraud decision saga_id={saga_id} payer={payer} approved={approved} score={score} reasons={reasons}",
            req.SagaId, Mask(req.Payer), decision.Approved, decision.Score, string.Join(",", decision.Reasons));
        return decision;
    }

    public static string Mask(Guid id) => "***" + id.ToString("N")[^4..];

    private static async Task<Decision?> Existing(NpgsqlConnection conn, NpgsqlTransaction tx, Guid saga, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("SELECT approved, score, reasons FROM decisions WHERE saga_id = @s", conn, tx);
        cmd.Parameters.AddWithValue("s", saga);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        return await r.ReadAsync(ct) ? new Decision(r.GetBoolean(0), r.GetInt32(1), r.GetFieldValue<string[]>(2)) : null;
    }

    private static async Task<T> Scalar<T>(NpgsqlConnection conn, NpgsqlTransaction tx, string sql, CancellationToken ct,
        params (string Name, object Value)[] args)
    {
        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        foreach (var (n, v) in args) cmd.Parameters.AddWithValue(n, v);
        return (T)(await cmd.ExecuteScalarAsync(ct))!;
    }
}

/// Creates the schema and the topics this service owns before the consumer starts.
public class Startup(NpgsqlDataSource db, IConfiguration cfg, ILogger<Startup> log) : IHostedService
{
    public async Task StartAsync(CancellationToken ct)
    {
        // shortcut: no migration tool; adopt DbUp when the schema changes twice
        var sql = new StreamReader(Assembly.GetExecutingAssembly().GetManifestResourceStream("Schema.sql")!).ReadToEnd();
        await using (var conn = await db.OpenConnectionAsync(ct))
        {
            await using (var lk = new NpgsqlCommand("SELECT pg_advisory_lock(727001)", conn)) await lk.ExecuteNonQueryAsync(ct);
            try { await using var cmd = new NpgsqlCommand(sql, conn); await cmd.ExecuteNonQueryAsync(ct); }
            finally { await using var ul = new NpgsqlCommand("SELECT pg_advisory_unlock(727001)", conn); await ul.ExecuteNonQueryAsync(CancellationToken.None); }
        }

        using var admin = new Confluent.Kafka.AdminClientBuilder(
            new Confluent.Kafka.AdminClientConfig { BootstrapServers = cfg["Kafka:BootstrapServers"] }).Build();
        try
        {
            await admin.CreateTopicsAsync(new[] { "fraud.commands.DLT", DecisionStore.EventsTopic }.Select(t =>
                new Confluent.Kafka.Admin.TopicSpecification { Name = t, NumPartitions = 6, ReplicationFactor = 1 }));
        }
        catch (Confluent.Kafka.Admin.CreateTopicsException e) when (e.Results.All(r =>
            r.Error.Code is Confluent.Kafka.ErrorCode.NoError or Confluent.Kafka.ErrorCode.TopicAlreadyExists))
        {
            log.LogDebug("topics already exist");
        }
    }

    public Task StopAsync(CancellationToken ct) => Task.CompletedTask;
}
