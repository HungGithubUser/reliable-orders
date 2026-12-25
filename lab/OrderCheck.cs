record Product(string[] Units, int LargestNormalOrder);
record ProposedLine(string ProductCode, int Quantity, string Unit);

static class OrderCheck
{
    // null means: our code may enter this line. Anything else goes to a person.
    public static string? ReasonForPerson(
        ProposedLine line, IReadOnlyDictionary<string, Product> catalogue)
    {
        // A field missing from the model's JSON can arrive here as null.
        if (line.ProductCode is null || !catalogue.TryGetValue(line.ProductCode, out var product))
            return $"Unknown product: {line.ProductCode}";
        if (!product.Units.Contains(line.Unit))
            return $"Unclear unit: {line.Unit}";
        if (line.Quantity < 1 || line.Quantity > product.LargestNormalOrder)
            return $"Unusual quantity: {line.Quantity}";
        return null;
    }
}
