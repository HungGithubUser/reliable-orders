using System.Text.Json;
using Anthropic;
using Anthropic.Models.Messages;
using Microsoft.Extensions.AI;

namespace NoJson;

/// <summary>"required" makes System.Text.Json throw when a key is missing, instead of leaving 0.</summary>
public sealed class StrictOrder
{
    public required string Customer { get; init; }
    public required int Quantity { get; init; }
    public required decimal UnitPrice { get; init; }
}

public enum Kind
{
    Ok,
    SchemaFailed,
    Refused,
    CutOff,
    Other,
}

/// <summary>Value is set only when Kind is Ok. StopReason and Detail are for the log or a person.</summary>
public sealed record Answer(Kind Kind, StrictOrder? Value, string StopReason, string? Detail, int Attempts);

/// <summary>
/// Part 3: the smallest handling of each case. The rule from the documentation: parse the JSON only
/// when the stop reason is end_turn; at schema_enforcement_failed discard the answer and send the
/// request again from your own code; if it fails again, hand it to a person.
/// </summary>
public static class Handling
{
    static readonly JsonSerializerOptions Web = new(JsonSerializerDefaults.Web);

    public static async Task<Answer> WithSdk(AnthropicClient client, string prompt, int maxAttempts = 2)
    {
        for (var attempt = 1; ; attempt++)
        {
            var response = await client.Messages.Create(Common.OrderRequest(prompt));
            var stop = response.StopReason?.Raw() ?? "";
            switch (stop)
            {
                case "end_turn":
                    var text = response.Content.Select(block => block.Value).OfType<TextBlock>().Last().Text;
                    return new(Kind.Ok, JsonSerializer.Deserialize<StrictOrder>(text, Web), stop, null, attempt);
                case "schema_enforcement_failed" when attempt < maxAttempts:
                    continue;
                case "schema_enforcement_failed":
                    return new(Kind.SchemaFailed, null, stop, "no matching answer; needs a person", attempt);
                case "refusal":
                    var details = response.StopDetails;
                    return new(Kind.Refused, null, stop, details?.Category?.Raw() + ": " + details?.Explanation, attempt);
                case "max_tokens":
                    return new(Kind.CutOff, null, stop, "raise MaxTokens", attempt);
                default:
                    return new(Kind.Other, null, stop, null, attempt);
            }
        }
    }

    public static async Task<Answer> WithChatClient(IChatClient chat, string prompt, int maxAttempts = 2)
    {
        for (var attempt = 1; ; attempt++)
        {
            ChatResponse<StrictOrder> response = await chat.GetResponseAsync<StrictOrder>(prompt);
            var finish = response.FinishReason;
            var stop = finish?.Value ?? "";

            if (finish == ChatFinishReason.Stop)
                return new(Kind.Ok, response.Result, stop, null, attempt);
            if (stop == "schema_enforcement_failed" && attempt < maxAttempts)
                continue;
            if (stop == "schema_enforcement_failed")
                return new(Kind.SchemaFailed, null, stop, "no matching answer; needs a person", attempt);
            if (finish == ChatFinishReason.ContentFilter)
            {
                var details = (response.RawRepresentation as Message)?.StopDetails;
                return new(Kind.Refused, null, stop, details?.Category?.Raw() + ": " + details?.Explanation, attempt);
            }
            if (finish == ChatFinishReason.Length)
                return new(Kind.CutOff, null, stop, "raise MaxOutputTokens", attempt);
            return new(Kind.Other, null, stop, null, attempt);
        }
    }
}
