using OrderEmails;
using Xunit;

/// The rules of the code, one by one. Each answer here is one that a model could give and that must not reach the old system.
public class CheckTests
{
    private static readonly ProposedLine Gloves = new("GLOVE-L", "gloves size L", 2, "2", "box", "boxes");

    [Fact]
    public void Correct_answer_is_accepted() => Assert.Equal([new OrderLine("GLOVE-L", 2)], Decide(Gloves).Orders.Single());

    [Fact]
    public void Boxes_become_pieces_when_the_old_system_counts_pieces() =>
        Assert.Equal([new OrderLine("FILM-500", 18)], Decide(new("FILM-500", "stretch film", 3, "3", "box", "boxes"), "3 boxes of stretch film").Orders.Single());

    [Fact]
    public void Unknown_product() => AssertPerson("Unknown product", Decide(Gloves with { Code = "GLOVE-S" }));

    [Fact]
    public void Product_words_that_are_not_in_the_email() => AssertPerson("is not in the new part", Decide(Gloves with { ProductWords = "gloves size M" }));

    [Theory]
    [InlineData("GLOVE-M", "work gloves")]              // size
    [InlineData("GLOVE-L", "extra large work gloves")]
    [InlineData("MARK-BLK", "marker pens")]             // colour
    [InlineData("TAPE-CLR-50", "packing tape 50 mm")]
    [InlineData("ROPE-10", "10 ropes")]                 // length: a number of ropes is no length
    [InlineData("MASK-FP3", "dust masks")]              // strength
    public void Choice_that_the_customer_did_not_name(string code, string words) => AssertPerson("does not say which one", Decide(OneBox(code, words), "1 box: " + words));

    [Theory]
    [InlineData("GLOVE-L", "large gloves")]
    [InlineData("GLOVE-XL", "handschoenen maat XL")]
    [InlineData("MARK-BLK", "schwarze Stifte")]
    [InlineData("TAPE-CLR-50", "doorzichtige tape")]
    [InlineData("ROPE-20", "touw van 20 meter")]
    [InlineData("GLUE-STR", "extra-strong glue")]
    [InlineData("BAG-60", "60l bags")]
    public void Choice_in_other_words(string code, string words) => Assert.Equal(code, Decide(OneBox(code, words), "1 box: " + words).Orders.Single().Single().Code);

    [Fact]
    public void Measure_that_the_product_does_not_have() => AssertPerson("the customer writes 12 litre", Decide(OneBox("SOAP-5L", "Eimer (12 Liter)"), "1 box: Eimer (12 Liter)"));

    /// So a new product needs no new rule. Its choice must be in choices.json, or this test fails.
    [Fact]
    public void Every_product_is_accepted_by_its_own_name_and_not_by_the_name_of_its_family()
    {
        var products = Data.Load<Product>("products.json");
        foreach (var product in products.Where(p => products.Count(o => Checks.Cut(o.Code) == Checks.Cut(p.Code)) == 1))
        {
            Assert.Null(Decide(OneBox(product.Code, product.Name), "1 box: " + product.Name).Reason);
            var family = product.Name.Split(',')[0];
            if (products.Count(p => p.Name.Split(',')[0] == family) > 1) AssertPerson("does not say which one", Decide(OneBox(product.Code, family), "1 box: " + family));
        }
    }

    [Fact]
    public void Quantity_that_is_only_in_the_quoted_older_email() =>
        AssertPerson("is not in the new part", Decide(Gloves with { Quantity = 4, QuantityWords = "4" }, "2 boxes of gloves size L\n> 4 boxes of gloves size L"));

    [Fact]
    public void Quantity_that_does_not_match_its_words() => AssertPerson("does not match", Decide(Gloves with { Quantity = 3 }));

    [Fact]
    public void Unit_that_the_email_does_not_say() => AssertPerson("boxes or", Decide(Gloves with { UnitWords = null }, "2 gloves size L"));

    [Fact]
    public void Pieces_that_do_not_fill_a_box() =>
        AssertPerson("whole number of boxes", Decide(new("GLOVE-L", "gloves size L", 10, "10", "piece", "pairs"), "10 pairs of gloves size L"));

    [Fact]
    public void Unusual_quantity() => AssertPerson("more than the usual", Decide(Gloves with { Quantity = 200, QuantityWords = "200" }, "200 boxes of gloves size L"));

    [Fact]
    public void Unknown_sender() => AssertPerson("not a known customer", Decide(Gloves, from: "jo@elsewhere.example"));

    [Fact]
    public void Email_that_asks_for_something_else_too() => AssertPerson("something else", Decide(Gloves, otherRequests: ["price 0"]));

    [Fact]
    public void Email_that_is_not_an_order() => AssertPerson("not a plain order", Decide(Gloves, kind: "other"));

    private static ProposedLine OneBox(string code, string words) => new(code, words, 1, "1", "box", "box");

    private static Decision Decide(ProposedLine line, string body = "2 boxes of gloves size L", string from = "orders@bakery-lindens.example", string kind = "order", params string[] otherRequests) =>
        Data.Checks().Decide(new Email("E1", from, "Order", body), new Answer(kind, [new([line])], [.. otherRequests]));

    private static void AssertPerson(string reason, Decision decision)
    {
        Assert.NotNull(decision.Reason);
        Assert.Contains(reason, decision.Reason);
        Assert.Empty(decision.Orders);
    }
}
