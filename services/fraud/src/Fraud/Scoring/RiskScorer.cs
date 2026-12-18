using Microsoft.Extensions.Options;

namespace Fraud.Scoring;

public class FraudOptions
{
    public long MaxAmountCents { get; set; } = 500_000;
    public long HighAmountCents { get; set; } = 200_000;
    public int VelocityMaxPerMinute { get; set; } = 5;
    public int VelocityWarnPerMinute { get; set; } = 3;
}

public record CheckRequest(Guid SagaId, string Kind, Guid Payer, Guid Payee, long AmountCents, DateTimeOffset RequestedAt);

public record Decision(bool Approved, int Score, IReadOnlyList<string> Reasons);

public class RiskScorer(IOptions<FraudOptions> options)
{
    private const int RejectAt = 100;
    private readonly FraudOptions o = options.Value;

    public Decision Score(CheckRequest req, int recentCount, bool knownPayee)
    {
        var score = 0;
        var reasons = new List<string>();
        void Add(int points, string reason) { score += points; reasons.Add(reason); }

        if (req.AmountCents > o.MaxAmountCents) Add(100, "AMOUNT_ABOVE_LIMIT");
        else if (req.AmountCents > o.HighAmountCents) Add(40, "HIGH_AMOUNT");

        if (recentCount >= o.VelocityMaxPerMinute) Add(100, "VELOCITY");
        else if (recentCount >= o.VelocityWarnPerMinute) Add(40, "VELOCITY_WARN");

        if (!knownPayee && req.AmountCents > o.HighAmountCents) Add(30, "NEW_PAYEE");

        return new Decision(score < RejectAt, score, reasons);
    }
}
