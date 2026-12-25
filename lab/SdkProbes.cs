using System.Text.Json;
using Anthropic.Models.Messages;
using Anthropic.Services;
using Xunit;
using Xunit.Abstractions;

namespace NoJson;

/// <summary>
/// Part 2a: the official C# SDK. Each test reads the answer WITHOUT checking the stop reason first,
/// and writes down what the caller gets. Only the control ("valid") is asserted.
/// </summary>
public class SdkProbes(ITestOutputHelper output)
{
    [Theory, MemberData(nameof(Shapes.All), MemberType = typeof(Shapes))]
    public async Task Create_then_own_JsonSerializer(string shape)
    {
        using var server = new FakeClaude(shape);
        var client = Common.Client(server);
        string got, reason;
        try
        {
            var response = await client.Messages.Create(Common.OrderRequest(Common.Prompt));
            reason = Common.Reason(response);
            try
            {
                // The documentation's example, without its "if (response.StopReason == "end_turn")".
                var textBlock = response.Content.Select(block => block.Value).OfType<TextBlock>().Last();
                got = Common.Show(JsonSerializer.Deserialize<Order>(textBlock.Text, Common.Web));
            }
            catch (Exception e) { got = Common.Show(e); }
        }
        catch (Exception e)
        {
            got = "the call itself: " + Common.Show(e);
            reason = "none (no response object)";
        }

        Cell(shape, "sdk-create", got, reason, server);
        if (shape == "valid") Assert.Equal(Common.ExpectedValid, got);
    }

    [Theory, MemberData(nameof(Shapes.All), MemberType = typeof(Shapes))]
    public async Task CreateT_then_Parsed(string shape)
    {
        using var server = new FakeClaude(shape);
        var client = Common.Client(server);
        string got, reason;
        try
        {
            var response = await client.Messages.Create<Order>(
                new MessageCreateParams
                {
                    Model = "claude-opus-5-6",
                    MaxTokens = 1024,
                    Messages = [new UserMessageParam { Content = Common.Prompt }],
                }
            );
            reason = Common.Reason(response.Message);
            try
            {
                // As in the SDK's own StructuredOutputExample: Content[^1].Parsed().
                got = Common.Show(response.Content[^1].Parsed());
            }
            catch (Exception e) { got = Common.Show(e); }
        }
        catch (Exception e)
        {
            got = "the call itself: " + Common.Show(e);
            reason = "none (no response object)";
        }

        Cell(shape, "sdk-create-t", got, reason, server);
        if (shape == "valid") Assert.Equal(Common.ExpectedValid, got);
    }

    void Cell(string shape, string library, string got, string reason, FakeClaude server) =>
        output.WriteLine(
            "CELL | " + shape + " | " + library + " | got: " + got + " | caller can read: " + reason
            + " | http requests: " + server.Requests + " | schema sent: " + server.SchemaSent
        );
}
