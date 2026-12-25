using System.Text.Json;
using Xunit;
public class Tests
{
    static readonly Dictionary<string, Product> Catalogue = new() { ["A1"] = new(["box", "piece"], 50) };
    static string? Check(string json) => OrderCheck.ReasonForPerson(JsonSerializer.Deserialize<ProposedLine>(json, JsonSerializerOptions.Web)!, Catalogue);
    [Theory]
    [InlineData("""{"productCode":"A1","quantity":12,"unit":"box"}""", null)]
    [InlineData("""{"productCode":"A1","quantity":21,"unit":"box"}""", null)] // read wrongly, passes every check
    [InlineData("""{"productCode":"B9","quantity":12,"unit":"box"}""", "Unknown product: B9")]
    [InlineData("""{"quantity":12,"unit":"box"}""", "Unknown product: ")]
    [InlineData("""{"productCode":null,"quantity":12,"unit":"box"}""", "Unknown product: ")]
    [InlineData("""{"productCode":"A1","quantity":12}""", "Unclear unit: ")]
    [InlineData("""{"productCode":"A1","quantity":12,"unit":"pallet"}""", "Unclear unit: pallet")]
    [InlineData("""{"productCode":"A1","unit":"box"}""", "Unusual quantity: 0")]
    [InlineData("""{"productCode":"A1","quantity":51,"unit":"box"}""", "Unusual quantity: 51")]
    [InlineData("""{"productCode":"A1","quantity":-1,"unit":"box"}""", "Unusual quantity: -1")]
    public void Goes_to_the_right_place(string json, string? expected) => Assert.Equal(expected, Check(json));
}
