using System.Text.RegularExpressions;

namespace OrderEmails;

/// The few number and unit words we accept, in English, Dutch and German. Anything else goes to a person.
public static class Words
{
    private static readonly string[][] Numbers =
    [
        ["one", "a", "an", "een", "één", "ein", "eine", "einen"],
        ["two", "twee", "zwei"], ["three", "drie", "drei"], ["four", "vier"], ["five", "vijf", "fünf"], ["six", "zes", "sechs"],
        ["seven", "zeven", "sieben"], ["eight", "acht"], ["nine", "negen", "neun"], ["ten", "tien", "zehn"],
        ["eleven", "elf"], ["twelve", "twaalf", "zwölf"]
    ];

    private static readonly HashSet<string> Box = [
        "box", "boxes", "carton", "cartons", "case", "cases", "doos", "dozen", "karton", "kartons", "kiste", "kisten"];

    private static readonly HashSet<string> Piece = [
        "piece", "pieces", "pcs", "pc", "roll", "rolls", "pair", "pairs", "bottle", "bottles", "can", "cans", "pack", "packs",
        "stuk", "stuks", "rol", "rollen", "paar", "fles", "flessen", "pak", "pakken",
        "stück", "rolle", "flasche", "flaschen", "kanister", "packung", "packungen"];

    public static int? Number(string words)
    {
        var tokens = Tokens(words);
        var digits = tokens.Where(t => t.All(char.IsAsciiDigit)).ToList();
        if (digits.Count == 1 && int.TryParse(digits[0], out var number)) return number;
        if (digits.Count > 1) return null;
        var found = tokens.Select(t => Array.FindIndex(Numbers, n => n.Contains(t)) + 1).Where(n => n > 0).ToList();
        return found.Count == 1 ? found[0] : null;
    }

    public static string? Unit(string words)
    {
        var tokens = Tokens(words);
        var box = tokens.Any(Box.Contains);
        var piece = tokens.Any(Piece.Contains);
        return box == piece ? null : box ? "box" : "piece";
    }

    private static List<string> Tokens(string words) => Regex.Matches(words.ToLowerInvariant(), @"[\p{L}\p{N}]+").Select(m => m.Value).ToList();
}
