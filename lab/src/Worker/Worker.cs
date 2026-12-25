namespace OrderEmails;

/// Step 1: read a new email and decide. Step 2: enter the saved orders in the old system.
public class Worker(Settings settings, IModel model, Checks checks)
{
    private const int MaxTries = 3;

    public async Task RunAsync(CancellationToken stop)
    {
        // One connection for everything: if it breaks, this worker can no longer write to the database and stops.
        // An order that it was sending at that moment can still arrive. The next worker may look too early and send it again.
        await using var connection = await Database.OpenAsync(settings.Database);
        using var oldSystem = new OldSystemClient(settings.OldSystem, settings.OldSystemTimeout);
        var database = new Database(connection);

        // Two workers could both find an order missing in the old system and both send it. So only one works, the others wait.
        while (!await database.TryBecomeTheOnlyWorkerAsync()) await Task.Delay(200, stop);

        while (!stop.IsCancellationRequested)
        {
            var didRead = await ReadOneEmailAsync(database, stop);
            await EnterOrdersAsync(database, oldSystem, stop);
            if (!didRead) await Task.Delay(200, stop);
        }
    }

    private async Task<bool> ReadOneEmailAsync(Database database, CancellationToken stop)
    {
        if (await database.NextNewEmailAsync() is not { } saved) return false;
        string? text = null;
        try
        {
            text = await model.ReadAsync(saved.Email, stop);
            var answer = ModelAnswer.Parse(text);
            var decision = checks.Decide(saved.Email, answer);
            if (decision.Reason is null) await database.SaveOrdersAsync(saved.Id, checks.CustomerOf(saved.Email)!.Number, decision.Orders, text);
            else await database.GiveToPersonAsync(saved.Id, decision.Reason, text);
        }
        catch (ModelFailed problem)
        {
            // The email stays "new" and gets another try. After the last try a person gets it.
            if (saved.Tries + 1 < MaxTries) await database.TryLaterAsync(saved.Id, settings.ModelRetryAfter);
            else await database.GiveToPersonAsync(saved.Id, $"{problem.Message} Tried {MaxTries} times.", text);
        }
        return true;
    }

    private static async Task EnterOrdersAsync(Database database, OldSystemClient oldSystem, CancellationToken stop)
    {
        foreach (var order in await database.OpenOrdersAsync())
        {
            try
            {
                // "sending" means that we tried before and do not know how it ended. The old system has no request key, so look first.
                var number = order.Status == "sending" ? await oldSystem.FindAsync(order.Customer, order.Reference, stop) : null;
                if (number is null)
                {
                    await database.SetStatusAsync(order, "sending");
                    number = await oldSystem.SendAsync(OldSystemClient.Record(order.Customer, order.Reference, order.Lines), stop);
                }
                await database.SetEnteredAsync(order, number);
            }
            catch (Refused refusal)
            {
                var lines = string.Join(", ", order.Lines.Select(l => $"{l.Quantity} x {l.Code}"));
                await database.RefuseAsync(order, $"The old system refused order {order.Reference} ({lines}): {refusal.Message}. Other orders in this email are not affected.");
            }
            catch (Exception problem) when (problem is HttpRequestException or TaskCanceledException && !stop.IsCancellationRequested)
            {
                // Down, or no answer in time. The order stays "sending" and the next round looks it up.
                Console.WriteLine($"{order.Reference}: no answer from the old system, will look it up.");
            }
        }
    }
}
