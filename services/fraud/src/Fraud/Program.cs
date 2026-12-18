using Confluent.Kafka;
using Fraud.Messaging;
using Fraud.Scoring;
using Npgsql;

var builder = WebApplication.CreateBuilder(args);
builder.Logging.ClearProviders().AddJsonConsole();

builder.Services.Configure<FraudOptions>(builder.Configuration.GetSection("Fraud"));
builder.Services.AddSingleton<RiskScorer>();
// config is read lazily so test hosts can override it
builder.Services.AddSingleton(sp => NpgsqlDataSource.Create(sp.GetRequiredService<IConfiguration>().GetConnectionString("Fraud")!));
builder.Services.AddSingleton<IProducer<string, string>>(sp => new ProducerBuilder<string, string>(new ProducerConfig
{
    BootstrapServers = sp.GetRequiredService<IConfiguration>()["Kafka:BootstrapServers"],
    Acks = Acks.All,
    EnableIdempotence = true,
}).Build());
builder.Services.AddSingleton<DecisionStore>();
builder.Services.AddHostedService<Startup>();
builder.Services.AddHostedService<FraudCommandConsumer>();
builder.Services.AddHostedService<OutboxRelay>();
builder.Services.AddHealthChecks();

var app = builder.Build();
app.MapHealthChecks("/health");
app.Run();

public partial class Program;
