using System.Text.Json;

// Stand-in for an old order system. We wrote it and chose its faults:
//   1. orders are text records in which every field has a fixed width
//   2. product codes are cut at 8 characters; if two products then look the same, the first one is taken
//   3. a quantity has no unit: for one product "1" is a piece, for another a box
//   4. there is no request key: the same record sent twice becomes two orders
//   5. sometimes it saves an order and then never answers (here: every 5th request)
//   6. it can answer "OK" with an error behind it, and save nothing (only used in the test of this fault)
// Orders live in memory: a restart empties it.
await using var system = await OldSystem.StartAsync(args.FirstOrDefault() ?? "http://localhost:5080", n => n % 5 == 0 ? Fault.SaveThenHang : Fault.None);
Console.WriteLine($"Old order system on {system.Address}. All orders: {system.Address}/orders");
await Task.Delay(Timeout.Infinite);

public enum Fault { None, SaveThenHang, OkWithErrorInside }
public record EnteredLine(string Code, int Quantity, string CountedIn);
public record EnteredOrder(int Number, string Customer, string Reference, List<EnteredLine> Lines);

public class OldSystem : IAsyncDisposable
{
    private record Product(string Code, string CountedIn);

    private readonly List<EnteredOrder> _orders = [];
    private int _requests;
    private readonly WebApplication _app;
    private readonly List<Product> _products = JsonSerializer.Deserialize<List<Product>>(
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "data", "products.json")), JsonSerializerOptions.Web)!;

    public string Address { get; }
    public List<EnteredOrder> Orders { get { lock (_orders) return [.. _orders]; } }

    /// fault gets the number of the request (1, 2, 3 ...) and says what goes wrong with it.
    public static async Task<OldSystem> StartAsync(string address, Func<int, Fault>? fault = null, TimeSpan delay = default)
    {
        var system = new OldSystem(address, fault ?? (_ => Fault.None), delay);
        await system._app.StartAsync();
        return system;
    }

    private OldSystem(string address, Func<int, Fault> fault, TimeSpan delay)
    {
        Address = address;
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls(address);
        _app = builder.Build();

        _app.MapPost("/orders", async (HttpRequest request, CancellationToken gone) =>
        {
            var record = await new StreamReader(request.Body).ReadToEndAsync(gone);
            var trouble = fault(Interlocked.Increment(ref _requests));
            if (trouble == Fault.OkWithErrorInside) return "OK 000000 ERROR 17 NOT SAVED";
            var (number, problem) = Save(record);
            if (problem is not null) return "ERR " + problem;
            if (trouble == Fault.SaveThenHang) await Task.Delay(Timeout.Infinite, gone);
            await Task.Delay(delay, gone);
            return $"OK {number:000000}";
        });

        // One line per order: number (6), customer (6), reference (12).
        _app.MapGet("/orders/{customer}", async (string customer) =>
        {
            await Task.Delay(delay);
            return string.Concat(Orders.Where(o => o.Customer == customer).Select(o => $"{o.Number:000000}{o.Customer,-6}{o.Reference,-12}\n"));
        });

        _app.MapGet("/orders", () => string.Concat(Orders.Select(o =>
            $"{o.Number:000000}  customer {o.Customer}  {o.Reference}\n" + string.Concat(o.Lines.Select(l => $"        {l.Quantity} x {l.CountedIn}  {l.Code}\n")))));
    }

    private (int Number, string? Problem) Save(string record)
    {
        var rows = record.Split('\n', StringSplitOptions.RemoveEmptyEntries);
        if (rows.Length < 2 || rows[0].Length != 19 || rows[0][0] != 'H') return (0, "BAD HEADER");
        var lines = new List<EnteredLine>();
        foreach (var row in rows[1..])
        {
            if (row.Length != 14 || row[0] != 'L' || !int.TryParse(row[9..14], out var quantity)) return (0, "BAD LINE");
            var product = _products.FirstOrDefault(p => p.Code.PadRight(8)[..8] == row[1..9]);
            if (product is null) return (0, "UNKNOWN PRODUCT");
            lines.Add(new(product.Code, quantity, product.CountedIn));
        }
        lock (_orders)
        {
            _orders.Add(new(_orders.Count + 1, rows[0][1..7].Trim(), rows[0][7..19].Trim(), lines));
            return (_orders.Count, null);
        }
    }

    public ValueTask DisposeAsync() => _app.DisposeAsync();
}
