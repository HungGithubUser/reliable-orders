using System.Globalization;
using System.Text.Json;
using Anthropic;
using Anthropic.Models.Messages;

namespace NoJson;

/// <summary>An ordinary class, as most code has it: a missing key leaves the default value.</summary>
public class Order
{
    public string Customer { get; set; } = "";
    public int Quantity { get; set; }
    public decimal UnitPrice { get; set; }
}

public static class Common
{
    public const string Prompt = "Extract the order: Jan Smit orders 40 boxes at 12.50 each.";
    public const string ExpectedValid = "object Customer='Jan Smit' Quantity=40 UnitPrice=12.5";

    public static readonly JsonSerializerOptions Web = new(JsonSerializerDefaults.Web);

    public static AnthropicClient Client(FakeClaude server) =>
        new() { BaseUrl = server.Url, ApiKey = "test-key" };

    /// <summary>The request of the documentation's C# example, with an order schema.</summary>
    public static MessageCreateParams OrderRequest(string prompt) =>
        new()
        {
            Model = "claude-opus-5-6",
            MaxTokens = 1024,
            Messages = [new UserMessageParam { Content = prompt }],
            OutputConfig = new OutputConfig
            {
                Format = new JsonOutputFormat
                {
                    Schema = new Dictionary<string, JsonElement>
                    {
                        ["type"] = JsonSerializer.SerializeToElement("object"),
                        ["properties"] = JsonSerializer.SerializeToElement(
                            new
                            {
                                customer = new { type = "string" },
                                quantity = new { type = "integer" },
                                unitPrice = new { type = "number" },
                            }
                        ),
                        ["required"] = JsonSerializer.SerializeToElement(
                            new[] { "customer", "quantity", "unitPrice" }
                        ),
                        ["additionalProperties"] = JsonSerializer.SerializeToElement(false),
                    },
                },
            },
        };

    public static string Show(Order? order) =>
        order is null
            ? "null"
            : "object Customer='" + order.Customer + "' Quantity=" + order.Quantity
                + " UnitPrice=" + order.UnitPrice.ToString(CultureInfo.InvariantCulture);

    public static string Show(Exception e)
    {
        var text = "exception " + e.GetType().FullName + ": " + OneLine(e.Message);
        if (e.InnerException is { } inner)
            text += " <- " + inner.GetType().FullName;
        return text;
    }

    public static string Reason(Message message)
    {
        var text = "StopReason=" + (message.StopReason?.Raw() ?? "null");
        if (message.StopDetails is { } details)
            text += " StopDetails=" + (details.Category?.Raw() ?? "null") + " / " + details.Explanation;
        else
            text += " StopDetails=null";
        return text;
    }

    static string OneLine(string text)
    {
        text = text.Replace('\r', ' ').Replace('\n', ' ');
        return text.Length > 140 ? text[..140] + "..." : text;
    }
}
