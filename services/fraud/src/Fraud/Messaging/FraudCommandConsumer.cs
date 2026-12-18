using Confluent.Kafka;
using Fraud.Scoring;

namespace Fraud.Messaging;

public class FraudCommandConsumer(IConfiguration cfg, DecisionStore store, IProducer<string, string> producer,
    ILogger<FraudCommandConsumer> log) : BackgroundService
{
    public const string CommandsTopic = "fraud.commands";
    public const string DltTopic = "fraud.commands.DLT";

    protected override Task ExecuteAsync(CancellationToken ct) => Task.Run(() => RunAsync(ct), ct);

    private async Task RunAsync(CancellationToken ct)
    {
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = cfg["Kafka:BootstrapServers"],
            GroupId = "fraud",
            EnableAutoCommit = false,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            IsolationLevel = IsolationLevel.ReadCommitted,
        }).Build();
        consumer.Subscribe(CommandsTopic);
        try
        {
            while (!ct.IsCancellationRequested)
            {
                ConsumeResult<string, string>? r;
                try { r = consumer.Consume(ct); }
                catch (OperationCanceledException) { break; }
                catch (ConsumeException e) { log.LogWarning("consume error: {reason}", e.Error.Reason); continue; }
                if (r?.Message is null) continue;

                try { await HandleAsync(r, ct); }
                catch (OperationCanceledException) when (ct.IsCancellationRequested) { break; }
                catch (Exception e) when (IsDataError(e))
                {
                    try { await SendToDltAsync(r, "data error: " + e.GetType().Name, ct); }
                    catch (Exception d) when (d is not OperationCanceledException)
                    {
                        await RetryLaterAsync(consumer, r, d);
                        continue;
                    }
                }
                catch (Exception e)
                {
                    await RetryLaterAsync(consumer, r, e);
                    continue;
                }
                // The decision is already stored; a failed commit only means safe (idempotent) redelivery.
                try { consumer.Commit(r); }
                catch (KafkaException e) { log.LogWarning("commit failed at {tpo}: {reason}", r.TopicPartitionOffset, e.Error.Reason); }
            }
        }
        finally { consumer.Close(); }
    }

    /// Transient failure: rewind to the failed offset and go back to polling, so the consumer stays in the group.
    private async Task RetryLaterAsync(IConsumer<string, string> consumer, ConsumeResult<string, string> r, Exception e)
    {
        log.LogWarning(e, "transient failure at {tpo}, retrying in 1s", r.TopicPartitionOffset);
        await Task.Delay(1000, CancellationToken.None);
        try { consumer.Seek(r.TopicPartitionOffset); }
        catch (KafkaException k) { log.LogWarning("seek failed (partition revoked?): {reason}", k.Error.Reason); } // the new assignment resumes from the committed offset
    }

    private static bool IsDataError(Exception e) =>
        (e is ArgumentException or FormatException or OverflowException)
        || (e is Npgsql.PostgresException { SqlState: { } st } && (st.StartsWith("22") || st.StartsWith("23")));

    private Task SendToDltAsync(ConsumeResult<string, string> r, string reason, CancellationToken ct)
    {
        log.LogWarning("invalid command at {tpo} sent to DLT: {reason}", r.TopicPartitionOffset, reason);
        var headers = new Headers { { "dlt-reason", System.Text.Encoding.UTF8.GetBytes(reason) } };
        return producer.ProduceAsync(DltTopic, new Message<string, string> { Key = r.Message.Key, Value = r.Message.Value, Headers = headers }, ct);
    }

    private async Task HandleAsync(ConsumeResult<string, string> r, CancellationToken ct)
    {
        var (req, error) = Envelope.ParseCheck(r.Message.Value);
        if (req is null)
        {
            await SendToDltAsync(r, error!, ct);
            return;
        }
        var trace = r.Message.Headers.TryGetLastBytes("traceparent", out var b) ? System.Text.Encoding.UTF8.GetString(b) : null;
        await store.DecideAsync(req, trace, ct);
    }
}
