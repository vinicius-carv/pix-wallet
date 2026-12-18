using System.Globalization;
using System.Text.Json;
using Fraud.Scoring;

namespace Fraud.Messaging;

/// Wire format shared with the Java services: {eventId, type, schemaVersion, aggregateId, occurredAt, payload}.
public static class Envelope
{
    public const string CheckType = "FraudCheckRequested";

    public static string Build(string type, Guid sagaId, object payload) => JsonSerializer.Serialize(new
    {
        eventId = Guid.NewGuid(),
        type,
        schemaVersion = 1,
        aggregateId = sagaId,
        occurredAt = DateTime.UtcNow.ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff'Z'", CultureInfo.InvariantCulture),
        payload,
    });

    /// Returns the request, or an error text when the command is invalid (-> DLT).
    public static (CheckRequest? Request, string? Error) ParseCheck(string? json)
    {
        if (string.IsNullOrWhiteSpace(json)) return (null, "empty value");
        try
        {
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object) return (null, "not an object");
            if (Str(root, "type") != CheckType) return (null, "unexpected type");
            if (!root.TryGetProperty("payload", out var p) || p.ValueKind != JsonValueKind.Object) return (null, "missing payload");

            if (!Guid.TryParse(Str(p, "sagaId"), out var saga)) return (null, "invalid sagaId");
            if (!Guid.TryParse(Str(p, "payerAccountId"), out var payer)) return (null, "invalid payerAccountId");
            if (!Guid.TryParse(Str(p, "payeeAccountId"), out var payee)) return (null, "invalid payeeAccountId");
            var kind = Str(p, "kind");
            if (string.IsNullOrWhiteSpace(kind) || kind.Length > 64 || kind.Any(char.IsControl)) return (null, "invalid kind");
            if (!p.TryGetProperty("amountCents", out var a) || !a.TryGetInt64(out var amount) || amount <= 0) return (null, "invalid amountCents");
            if (!TryInstant(p, "requestedAt", out var at) || at < MinInstant || at > MaxInstant) return (null, "invalid requestedAt");
            return (new CheckRequest(saga, kind, payer, payee, amount, at), null);
        }
        catch (JsonException e)
        {
            return (null, "malformed json: " + e.Message);
        }
    }

    private static readonly DateTimeOffset MinInstant = new(2000, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset MaxInstant = new(2100, 1, 1, 0, 0, 0, TimeSpan.Zero);

    private static string? Str(JsonElement e, string name) =>
        e.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

    // Jackson may write an Instant as an ISO string or as epoch seconds.
    private static bool TryInstant(JsonElement e, string name, out DateTimeOffset at)
    {
        at = default;
        if (!e.TryGetProperty(name, out var v)) return false;
        if (v.ValueKind == JsonValueKind.Number && v.TryGetDouble(out var secs) && Math.Abs(secs) < 1e11)
        {
            at = DateTimeOffset.UnixEpoch.AddSeconds(secs);
            return true;
        }
        if (v.ValueKind == JsonValueKind.Number) return false;
        return v.ValueKind == JsonValueKind.String &&
               DateTimeOffset.TryParse(v.GetString(), CultureInfo.InvariantCulture,
                   DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out at);
    }
}
