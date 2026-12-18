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

                // Transient DB/Kafka failures retry the same message; only invalid input goes to the DLT.
                while (!ct.IsCancellationRequested)
                {
                    try { await HandleAsync(r, ct); consumer.Commit(r); break; }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested) { break; }
                    catch (Exception e)
                    {
                        log.LogWarning(e, "transient failure at {tpo}, retrying in 1s", r.TopicPartitionOffset);
                        await Task.Delay(1000, CancellationToken.None);
                    }
                }
            }
        }
        finally { consumer.Close(); }
    }

    private async Task HandleAsync(ConsumeResult<string, string> r, CancellationToken ct)
    {
        var (req, error) = Envelope.ParseCheck(r.Message.Value);
        if (req is null)
        {
            log.LogWarning("invalid command at {tpo} sent to DLT: {reason}", r.TopicPartitionOffset, error);
            var headers = new Headers { { "dlt-reason", System.Text.Encoding.UTF8.GetBytes(error!) } };
            await producer.ProduceAsync(DltTopic, new Message<string, string> { Key = r.Message.Key, Value = r.Message.Value, Headers = headers }, ct);
            return;
        }
        var trace = r.Message.Headers.TryGetLastBytes("traceparent", out var b) ? System.Text.Encoding.UTF8.GetString(b) : null;
        await store.DecideAsync(req, trace, ct);
    }
}
