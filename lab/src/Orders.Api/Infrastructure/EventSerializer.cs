using System.Text.Json;
using Orders.Api.Domain;

namespace Orders.Api.Infrastructure;

public static class EventSerializer
{
    private static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web);

    private static readonly Dictionary<string, Type> Types =
        new[] { typeof(OrderPlaced), typeof(OrderPaid), typeof(OrderCancelled) }.ToDictionary(t => t.Name);

    public static string TypeName(OrderEvent e) => e.GetType().Name;

    public static string Serialize(OrderEvent e) => JsonSerializer.Serialize(e, e.GetType(), Options);

    public static OrderEvent Deserialize(string type, string json) =>
        Types.TryGetValue(type, out var t)
            ? (OrderEvent)JsonSerializer.Deserialize(json, t, Options)!
            : throw new InvalidOperationException($"Unknown event type '{type}'");
}
