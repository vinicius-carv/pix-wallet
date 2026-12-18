using Fraud.Scoring;
using Microsoft.Extensions.Options;

namespace Fraud.Tests;

public class RiskScorerTests
{
    private readonly RiskScorer scorer = new(Options.Create(new FraudOptions()));

    private static CheckRequest Req(long amount) =>
        new(Guid.NewGuid(), "TRANSFER", Guid.NewGuid(), Guid.NewGuid(), amount, DateTimeOffset.UtcNow);

    [Fact]
    public void SmallAmountIsApproved()
    {
        var d = scorer.Score(Req(10_000), 0, false);
        Assert.True(d.Approved);
        Assert.Equal(0, d.Score);
    }

    [Fact]
    public void AboveLimitIsRejected()
    {
        var d = scorer.Score(Req(500_001), 0, true);
        Assert.False(d.Approved);
        Assert.Contains("AMOUNT_ABOVE_LIMIT", d.Reasons);
    }

    [Fact]
    public void HighAmountNewPayeeWithVelocityWarnIsRejected()
    {
        var d = scorer.Score(Req(250_000), 3, false);
        Assert.Equal(110, d.Score);
        Assert.False(d.Approved);
    }

    [Fact]
    public void HighAmountKnownPayeeIsApproved()
    {
        var d = scorer.Score(Req(250_000), 0, true);
        Assert.Equal(40, d.Score);
        Assert.True(d.Approved);
    }

    [Fact]
    public void VelocityIsRejected()
    {
        var d = scorer.Score(Req(100), 5, false);
        Assert.False(d.Approved);
        Assert.Contains("VELOCITY", d.Reasons);
    }

    [Fact]
    public void ExactlyAtThresholdsIsNotAbove()
    {
        var d = scorer.Score(Req(200_000), 2, false);
        Assert.Equal(0, d.Score);
    }
}
