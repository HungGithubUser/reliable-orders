using System.Text.RegularExpressions;

namespace OrderEmails;

public class Refused(string message) : Exception(message);

/// Speaks the language of the old system: text records in which every field has a fixed width.
public class OldSystemClient(string address, TimeSpan timeLimit) : IDisposable
{
    private readonly HttpClient _http = new() { BaseAddress = new Uri(address), Timeout = timeLimit };

    // H, customer (6), our reference (12). Then for each line: L, product (8), quantity (5).
    public static string Record(string customer, string reference, IEnumerable<OrderLine> lines) =>
        $"H{customer,-6}{reference,-12}\n" + string.Concat(lines.Select(l => $"L{Checks.Cut(l.Code),-8}{l.Quantity:00000}\n"));

    /// Returns the order number of the old system.
    public async Task<string> SendAsync(string record, CancellationToken stop)
    {
        using var response = await _http.PostAsync("/orders", new StringContent(record), stop);
        response.EnsureSuccessStatusCode();
        var answer = await response.Content.ReadAsStringAsync(stop);
        // "OK" alone is not enough: this system can say OK and put an error behind it.
        var entered = Regex.Match(answer.Trim(), "^OK ([0-9]{6})$");
        return entered.Success ? entered.Groups[1].Value : throw new Refused(answer.Trim());
    }

    /// Looks in the customer's list for an order with our reference. One line per order: number (6), customer (6), reference (12).
    public async Task<string?> FindAsync(string customer, string reference, CancellationToken stop)
    {
        var list = await _http.GetStringAsync($"/orders/{customer}", stop);
        var line = list.Split('\n').FirstOrDefault(l => l.Length >= 24 && l.Substring(12, 12).Trim() == reference);
        return line?[..6];
    }

    public void Dispose() => _http.Dispose();
}
