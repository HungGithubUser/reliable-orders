using System.Globalization;
using System.Text.RegularExpressions;

namespace OrderEmails;

/// The other ways to write a unit or a choice, in English, Dutch and German: data/choices.json.
public record ChoiceWords(Dictionary<string, string[]> Units, Dictionary<string, string[]> Words);

/// One thing that tells products apart: "size M", "black", or a measure such as "50 mm".
public record Choice(string Text, bool IsMeasure);

/// Reads the choices in a product name and in the words of a customer in the same way, so that code can compare them.
public class Choices(ChoiceWords known)
{
    private const string Start = @"(?<![\p{L}\p{N}'’])", NumberStart = @"(?<![\p{L}\p{N}.,])", End = @"(?![\p{L}\p{N}])";

    private readonly Regex _size = new($@"{NumberStart}(\d+)\s*[x×]\s*(\d+)\s*[x×]\s*(\d+)(?:\s*(?:{Units(known)}))?{End}", RegexOptions.IgnoreCase);
    private readonly Regex _measure = new($@"{NumberStart}(?:(\d+(?:[.,]\d+)?)[\s-]*|(\p{{L}}+)[\s-]+)({Units(known)}){End}", RegexOptions.IgnoreCase);

    // The longest first: "extra large" is not "large".
    private readonly List<(string Choice, Regex Pattern)> _words = known.Words
        .SelectMany(c => c.Value.Select(word => (c.Key, word))).OrderByDescending(w => w.word.Length)
        .Select(w => (w.Key, new Regex(Start + Regex.Escape(w.word).Replace(@"\ ", @"[\s-]+") + End, RegexOptions.IgnoreCase))).ToList();

    private static string Units(ChoiceWords known) => string.Join("|", known.Units.Values.SelectMany(u => u));

    public HashSet<Choice> In(string text)
    {
        var found = new HashSet<Choice>();

        // 40 x 30 x 20 cm
        text = Replace(text, _size, m => new($"{m.Groups[1]} x {m.Groups[2]} x {m.Groups[3]}", true));

        // 50 mm, 5-litre, five litres. A number without a unit is no measure: "10 ropes" does not say 10 m.
        text = Replace(text, _measure, m =>
        {
            decimal? number = m.Groups[1].Success ? decimal.Parse(m.Groups[1].Value.Replace(',', '.'), CultureInfo.InvariantCulture) : Words.Number(m.Groups[2].Value);
            var unit = known.Units.First(u => u.Value.Contains(m.Groups[3].Value, StringComparer.OrdinalIgnoreCase)).Key;
            return number is null ? null : new(string.Create(CultureInfo.InvariantCulture, $"{number:0.###} {unit}"), true);
        });

        foreach (var (choice, pattern) in _words) text = Replace(text, pattern, _ => new(choice, false));
        return found;

        // What is found is taken out of the text, so that nothing counts twice: the L in "5 L" is no size.
        string Replace(string from, Regex pattern, Func<Match, Choice?> read) => pattern.Replace(from, m =>
        {
            if (read(m) is not { } choice) return m.Value;
            found.Add(choice);
            return " | ";
        });
    }
}
