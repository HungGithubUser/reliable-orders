using System.Reflection;
using System.Text.Json;
using Anthropic;
using Microsoft.Extensions.AI;
using Xunit;
using Xunit.Abstractions;

namespace NoJson;

/// <summary>
/// Part 2b: Microsoft.Extensions.AI on top of the SDK's own IChatClient. Again the answer is read
/// WITHOUT checking the finish reason first. Only the control ("valid") is asserted.
/// </summary>
public class MeaiProbes(ITestOutputHelper output)
{
    [Theory, MemberData(nameof(Shapes.All), MemberType = typeof(Shapes))]
    public async Task Typed_GetResponseAsync_Result(string shape)
    {
        using var server = new FakeClaude(shape);
        IChatClient chat = Common.Client(server).AsIChatClient("claude-opus-5-6");
        string got, tryGet, reason;
        try
        {
            ChatResponse<Order> response = await chat.GetResponseAsync<Order>(Common.Prompt);
            reason = Reason(response);
            try { got = Common.Show(response.Result); }
            catch (Exception e) { got = Common.Show(e); }
            try
            {
                tryGet = response.TryGetResult(out var order)
                    ? "true, " + Common.Show(order)
                    : "false";
            }
            catch (Exception e) { tryGet = Common.Show(e); }
        }
        catch (Exception e)
        {
            got = "the call itself: " + Common.Show(e);
            tryGet = "not reached";
            reason = "none (no response object)";
        }

        Cell(shape, "meai-typed", got + " | TryGetResult: " + tryGet, reason, server);
        if (shape == "valid") Assert.StartsWith(Common.ExpectedValid + " | TryGetResult: true", got + " | TryGetResult: " + tryGet);
    }

    [Theory, MemberData(nameof(Shapes.All), MemberType = typeof(Shapes))]
    public async Task ResponseFormat_then_own_JsonSerializer(string shape)
    {
        using var server = new FakeClaude(shape);
        IChatClient chat = Common.Client(server).AsIChatClient("claude-opus-5-6");
        string got, reason;
        try
        {
            ChatResponse response = await chat.GetResponseAsync(
                Common.Prompt,
                new ChatOptions { ResponseFormat = ChatResponseFormat.ForJsonSchema<Order>() }
            );
            reason = Reason(response);
            try { got = Common.Show(JsonSerializer.Deserialize<Order>(response.Text, Common.Web)); }
            catch (Exception e) { got = Common.Show(e); }
        }
        catch (Exception e)
        {
            got = "the call itself: " + Common.Show(e);
            reason = "none (no response object)";
        }

        Cell(shape, "meai-text", got, reason, server);
        if (shape == "valid") Assert.Equal(Common.ExpectedValid, got);
    }

    [Fact]
    public void Versions()
    {
        foreach (var type in new[] { typeof(AnthropicClient), typeof(ChatClientBuilder), typeof(IChatClient), typeof(JsonSerializer) })
        {
            var assembly = type.Assembly;
            var version = assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;
            output.WriteLine("VERSION | " + assembly.GetName().Name + " | " + version);
        }
        output.WriteLine("VERSION | runtime | " + System.Runtime.InteropServices.RuntimeInformation.FrameworkDescription);
    }

    static string Reason(ChatResponse response)
    {
        var text = "FinishReason=" + (response.FinishReason?.Value ?? "null");
        text += response.RawRepresentation is Anthropic.Models.Messages.Message message
            ? " | RawRepresentation: " + Common.Reason(message)
            : " | RawRepresentation: " + (response.RawRepresentation?.GetType().FullName ?? "null");
        return text;
    }

    void Cell(string shape, string library, string got, string reason, FakeClaude server) =>
        output.WriteLine(
            "CELL | " + shape + " | " + library + " | got: " + got + " | caller can read: " + reason
            + " | http requests: " + server.Requests + " | schema sent: " + server.SchemaSent
        );
}
