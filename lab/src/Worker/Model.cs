using System.Diagnostics;
using System.Text.Json;

namespace OrderEmails;

public class ModelFailed(string message) : Exception(message);

public interface IModel
{
    Task<string> ReadAsync(Email email, CancellationToken stop);
}

/// Runs a command, gives it the email on standard input and takes what it prints. model/ask-model.sh is the real one.
public class CommandModel(string command, TimeSpan timeLimit) : IModel
{
    public async Task<string> ReadAsync(Email email, CancellationToken stop)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(stop);
        limit.CancelAfter(timeLimit);
        using var process = Process.Start(new ProcessStartInfo("bash", ["-c", command]) { RedirectStandardInput = true, RedirectStandardOutput = true })!;
        try
        {
            var output = process.StandardOutput.ReadToEndAsync(stop);
            try
            {
                await process.StandardInput.WriteAsync($"Subject: {email.Subject}\n\n{email.Body}\n".AsMemory(), limit.Token);
                process.StandardInput.Close();
            }
            catch (IOException) { /* the command stopped before it read the email; its exit code tells the rest */ }
            var answer = await output.WaitAsync(limit.Token);
            await process.WaitForExitAsync(limit.Token);
            return process.ExitCode == 0 ? answer : throw new ModelFailed($"The model command stopped with code {process.ExitCode}.");
        }
        catch (OperationCanceledException) when (!stop.IsCancellationRequested)
        {
            throw new ModelFailed("The model did not answer in time.");
        }
        finally
        {
            if (!process.HasExited) process.Kill(entireProcessTree: true);
        }
    }
}

/// Answers that a real model gave before, so that anybody can repeat a run without a key.
public class SavedAnswers(string file) : IModel
{
    private readonly Dictionary<string, string> _answers = JsonDocument.Parse(File.ReadAllText(file)).RootElement
        .GetProperty("answers").EnumerateArray().ToDictionary(a => a.GetProperty("email").GetString()!, a => a.GetProperty("answer").GetString()!);

    public Task<string> ReadAsync(Email email, CancellationToken stop) =>
        _answers.TryGetValue(email.MessageId, out var answer) ? Task.FromResult(answer) : throw new ModelFailed("There is no saved answer for this email.");
}

public static class ModelAnswer
{
    private static readonly JsonSerializerOptions Options = new() { PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower, RespectNullableAnnotations = true, RespectRequiredConstructorParameters = true };

    public static Answer Parse(string text)
    {
        // Models like to put JSON in a code block. That is the only extra we accept.
        text = text.Trim();
        if (text.StartsWith("```")) text = text[(text.IndexOf('\n') + 1)..].TrimEnd('`', '\n', '\r', ' ');
        Answer? answer = null;
        try { answer = JsonSerializer.Deserialize<Answer>(text, Options); }
        catch (JsonException) { /* handled below */ }
        var complete = answer is not null && answer.Orders.All(o => o is not null && o.Lines.All(l => l is not null));
        return complete ? answer! : throw new ModelFailed("The model did not answer in the agreed form.");
    }
}
