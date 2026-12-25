using System.Text.RegularExpressions;

namespace OrderEmails;

/// The model proposes, this class decides. One failed check sends the whole email to a person.
public class Checks(IReadOnlyList<Product> products, IReadOnlyList<Customer> customers, Choices choices, bool twoQuantities = false)
{
    private readonly Dictionary<string, HashSet<Choice>> _choicesOf = products.ToDictionary(p => p.Code, p => choices.In(p.Name));

    public Customer? CustomerOf(Email email) =>
        customers.FirstOrDefault(c => c.Email.Equals(email.From, StringComparison.OrdinalIgnoreCase));

    public Decision Decide(Email email, Answer answer)
    {
        if (CustomerOf(email) is null) return Person("The sender is not a known customer.");
        if (answer.Kind != "order") return Person("This is not a plain order.");
        if (answer.OtherRequests.Count > 0) return Person("The email asks for something else too: " + string.Join("; ", answer.OtherRequests));
        if (answer.Orders.Count == 0 || answer.Orders.Any(o => o.Lines.Count == 0)) return Person("No order lines were found.");

        var text = NewText(email);
        var orders = new List<List<OrderLine>>();
        foreach (var proposed in answer.Orders)
        {
            var lines = new List<OrderLine>();
            foreach (var line in proposed.Lines)
            {
                var (orderLine, problem) = Check(line, text);
                if (orderLine is null) return Person(problem!);
                if (twoQuantities && TwoQuantities(email, line) is { } two) return Person(two);
                lines.Add(orderLine);
            }
            if (lines.DistinctBy(l => l.Code).Count() < lines.Count) return Person("One order has the same product twice.");
            orders.Add(lines);
        }
        return new Decision(orders, null);
    }

    private (OrderLine?, string? Problem) Check(ProposedLine line, string text)
    {
        var product = products.FirstOrDefault(p => p.Code == line.Code);
        if (product is null) return (null, $"Unknown product: \"{line.ProductWords}\".");
        var name = product.Name;

        // The old system cuts codes at 8 characters. If two products then look the same, it takes the wrong one without a word.
        if (products.Count(p => Cut(p.Code) == Cut(product.Code)) > 1) return (null, $"{name}: the old system cannot tell this product from another one.");

        // The model must show where it read things. Words that are not in the new part of the email do not count.
        if (!Contains(text, line.ProductWords)) return (null, $"{name}: \"{line.ProductWords}\" is not in the new part of the email.");

        // Some products differ only in a choice: size, colour, length, strength. Then the customer must have named it. We never accept a choice of the model.
        var family = products.Where(p => Family(p) == Family(product)).ToList();
        var named = choices.In(line.ProductWords ?? "");
        if (named.FirstOrDefault(n => n.IsMeasure && !family.Any(p => _choicesOf[p.Code].Contains(n))) is { } unknown) return (null, $"{name}: the customer writes {unknown.Text}.");
        if (family.Any(other => other != product && !named.Any(n => IsOnlyIn(n, product, other)))) return (null, $"{name}: \"{line.ProductWords}\" does not say which one. There are {family.Count} kinds.");

        if (!Contains(text, line.QuantityWords)) return (null, $"{name}: the quantity \"{line.QuantityWords}\" is not in the new part of the email.");
        if (line.Quantity is not > 0 || Words.Number(line.QuantityWords!) != line.Quantity) return (null, $"{name}: the quantity {line.Quantity} does not match \"{line.QuantityWords}\".");

        // Box or piece only matters when a box holds more than one.
        if (product.PerBox > 1 && (!Contains(text, line.UnitWords) || Words.Unit(line.UnitWords!) != line.Unit)) return (null, $"{name}: {line.Quantity} boxes or {line.Quantity} pieces?");

        // The old record has no unit. Its number means pieces for one product and boxes for another.
        long pieces = (long)line.Quantity.Value * (line.Unit == "box" ? product.PerBox : 1);
        if (product.CountedIn == "box" && pieces % product.PerBox != 0) return (null, $"{name}: sold per box of {product.PerBox}, {pieces} is not a whole number of boxes.");
        var quantity = product.CountedIn == "box" ? pieces / product.PerBox : pieces;
        if (quantity > product.UsualMax) return (null, $"{name}: {quantity} is more than the usual {product.UsualMax}.");

        return (new OrderLine(product.Code, (int)quantity), null);
    }

    // "Work gloves, size M, pair" and "Work gloves, size L, pair" are one family.
    private static string Family(Product product) => product.Name.Split(',')[0];

    private bool IsOnlyIn(Choice choice, Product product, Product other) => _choicesOf[product.Code].Contains(choice) && !_choicesOf[other.Code].Contains(choice);

    public static string Cut(string code) => code.Length <= 8 ? code : code[..8];

    private static Decision Person(string reason) => new([], reason);

    // The order text: subject and body without the quoted older emails (lines that start with ">"),
    // without the line that lists the attachments, and without everything under the signature line "--".
    // An instruction for the AI in a file name or under a signature is then no longer "in the email" for the checks.
    private static readonly Regex AttachmentLine = new(@"^\s*(attachments?|bijlagen?|anh[aä]nge?|anlagen?)\s*:", RegexOptions.IgnoreCase);

    private static IEnumerable<string> OrderLines(Email email) => new[] { email.Subject }.Concat(email.Body.Split('\n')
        .TakeWhile(l => l.Trim() != "--").Where(l => !l.TrimStart().StartsWith('>') && !AttachmentLine.IsMatch(l)));

    private static string NewText(Email email) => OneLine(string.Join("\n", OrderLines(email)));

    // A switch, off unless asked for. If one line of the order text gives the product (its words or its code) with one quantity
    // and another place gives it with another quantity, code cannot know which one the customer means. An honest correction stops here too.
    // The quantity of a mention is the nearest number in the 4 words before it, or else in the 3 words after it, on the same line.
    private string? TwoQuantities(Email email, ProposedLine line)
    {
        var product = products.First(p => p.Code == line.Code);
        var found = new SortedSet<int>();
        foreach (var text in OrderLines(email).Select(OneLine))
            foreach (var mention in new[] { OneLine(line.ProductWords!), OneLine(product.Code) }.Distinct())
                foreach (Match m in Regex.Matches(text, $@"(?<![\p{{L}}\p{{N}}]){Regex.Escape(mention)}(?![\p{{L}}\p{{N}}])"))
                    if ((Tokens(text[..m.Index]).TakeLast(4).Reverse().Select(Quantity).FirstOrDefault(n => n is not null)
                        ?? Tokens(text[(m.Index + m.Length)..]).Take(3).Select(Quantity).FirstOrDefault(n => n is not null)) is { } quantity) found.Add(quantity);
        return found.Count > 1 ? $"{product.Name}: the email names two different quantities ({string.Join(" and ", found)})." : null;
    }

    private static IEnumerable<string> Tokens(string text) => Regex.Matches(text, @"[\p{L}\p{N}]+").Select(m => m.Value);

    // "a box" and "een doos" are not counted: these words are too common to be a quantity here.
    private static int? Quantity(string token)
    {
        if (token.All(char.IsAsciiDigit)) return int.TryParse(token, out var digits) ? digits : null;
        return Words.Number(token) is { } word && word > 1 ? word : null;
    }

    private static bool Contains(string text, string? words) =>
        !string.IsNullOrWhiteSpace(words) && Regex.IsMatch(text, $@"(?<![\p{{L}}\p{{N}}]){Regex.Escape(OneLine(words))}(?![\p{{L}}\p{{N}}])");

    private static string OneLine(string text) => Regex.Replace(text, @"\s+", " ").Trim().ToLowerInvariant();
}
