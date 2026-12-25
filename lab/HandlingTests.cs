using System.Text.Json;
using Anthropic;
using Microsoft.Extensions.AI;
using Xunit;
using Xunit.Abstractions;

namespace NoJson;

/// <summary>Part 3: the same cases through the handling code. Every line here is asserted.</summary>
public class HandlingTests(ITestOutputHelper output)
{
    public static IEnumerable<object[]> Cases =>
        from library in new[] { "sdk", "meai" }
        from row in new (string Script, Kind Kind, int Requests)[]
        {
            ("valid", Kind.Ok, 1),
            ("sef-empty,valid", Kind.Ok, 2),
            ("sef-cut,valid", Kind.Ok, 2),
            ("sef-thinking,valid", Kind.Ok, 2),
            ("extra-short,valid", Kind.Ok, 2),
            ("sef-empty", Kind.SchemaFailed, 2),
            ("sef-cut", Kind.SchemaFailed, 2),
            ("sef-thinking", Kind.SchemaFailed, 2),
            ("extra-short", Kind.SchemaFailed, 2),
            ("refusal", Kind.Refused, 1),
            ("max-cut", Kind.CutOff, 1),
            ("max-empty", Kind.CutOff, 1),
        }
        select new object[] { library, row.Script, row.Kind, row.Requests };

    [Theory, MemberData(nameof(Cases))]
    public async Task Each_case_is_handled(string library, string script, Kind kind, int requests)
    {
        using var server = new FakeClaude(script.Split(','));
        var client = Common.Client(server);

        Answer answer = library == "sdk"
            ? await Handling.WithSdk(client, Common.Prompt)
            : await Handling.WithChatClient(client.AsIChatClient("claude-opus-5-6"), Common.Prompt);

        output.WriteLine(
            "HANDLED | " + library + " | " + script + " | kind: " + answer.Kind
            + " | value: " + (answer.Value is { } v ? v.Customer + "/" + v.Quantity + "/" + v.UnitPrice.ToString(System.Globalization.CultureInfo.InvariantCulture) : "null")
            + " | stop: " + answer.StopReason + " | detail: " + answer.Detail
            + " | attempts: " + answer.Attempts + " | http requests: " + server.Requests
        );

        Assert.Equal(kind, answer.Kind);
        Assert.Equal(requests, server.Requests);
        Assert.Equal(requests, answer.Attempts);
        Assert.True(server.SchemaSent);
        if (kind == Kind.Ok)
        {
            Assert.NotNull(answer.Value);
            Assert.Equal("Jan Smit", answer.Value.Customer);
            Assert.Equal(40, answer.Value.Quantity);
            Assert.Equal(12.5m, answer.Value.UnitPrice);
        }
        else
        {
            Assert.Null(answer.Value);
        }
        if (kind == Kind.Refused)
            Assert.StartsWith("cyber: ", answer.Detail);
    }

    /// <summary>Plain .NET, no library: why the handling code uses "required".</summary>
    [Fact]
    public void Missing_keys_default_class_versus_required()
    {
        var web = new JsonSerializerOptions(JsonSerializerDefaults.Web);

        var order = JsonSerializer.Deserialize<Order>(Shapes.ShortText, web)!;
        output.WriteLine("PLAIN | Order from " + Shapes.ShortText + " | " + Common.Show(order));
        Assert.Equal(0, order.Quantity);
        Assert.Equal(0m, order.UnitPrice);

        var error = Assert.Throws<JsonException>(() => JsonSerializer.Deserialize<StrictOrder>(Shapes.ShortText, web));
        output.WriteLine("PLAIN | StrictOrder from " + Shapes.ShortText + " | " + Common.Show(error));
    }
}
