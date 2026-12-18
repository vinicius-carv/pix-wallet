using System.Text.Json;
using Confluent.Kafka;
using Npgsql;

namespace Fraud.Messaging;

public class OutboxRelay(NpgsqlDataSource db, IProducer<string, string> producer, IConfiguration cfg, ILogger<OutboxRelay> log) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        var interval = TimeSpan.FromMilliseconds(cfg.GetValue("Outbox:IntervalMs", 200));
        while (!ct.IsCancellationRequested)
        {
            try { await RelayBatchAsync(ct); }
            catch (OperationCanceledException) { break; }
            catch (Exception e) { log.LogWarning(e, "outbox relay failed, will retry"); }
            await Task.Delay(interval, ct).ContinueWith(_ => { });
        }
    }

    private async Task RelayBatchAsync(CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        var rows = new List<(long Id, string Topic, string Key, string Envelope, string Headers)>();
        await using (var sel = new NpgsqlCommand("""
            SELECT id, topic, msg_key, envelope::text, headers::text FROM outbox
            WHERE sent_at IS NULL ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 100
            """, conn, tx))
        await using (var rd = await sel.ExecuteReaderAsync(ct))
            while (await rd.ReadAsync(ct)) rows.Add((rd.GetInt64(0), rd.GetString(1), rd.GetString(2), rd.GetString(3), rd.GetString(4)));
        if (rows.Count == 0) return;

        foreach (var row in rows)
        {
            var msg = new Message<string, string> { Key = row.Key, Value = row.Envelope };
            using var h = JsonDocument.Parse(row.Headers);
            if (h.RootElement.TryGetProperty("traceparent", out var tp) && tp.GetString() is { } trace)
                msg.Headers = new Headers { { "traceparent", System.Text.Encoding.UTF8.GetBytes(trace) } };
            await producer.ProduceAsync(row.Topic, msg, ct);
        }
        await using var upd = new NpgsqlCommand("UPDATE outbox SET sent_at = now() WHERE id = ANY(@ids)", conn, tx);
        upd.Parameters.AddWithValue("ids", rows.Select(r => r.Id).ToArray());
        await upd.ExecuteNonQueryAsync(ct);
        await tx.CommitAsync(ct);
    }
}
