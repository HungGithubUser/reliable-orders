using Microsoft.EntityFrameworkCore;

namespace Proofs;

// Two layers of one request each look up and store the same request key, each on its own connection.
// The outer layer commits only after the inner layer has returned.
[Collection("sql")]
public class RequestKeyTests(SqlFixture sql)
{
    [Fact]
    public async Task Inner_layer_can_store_the_key_while_the_outer_layer_waits_for_it()
    {
        var error = await RunAsync(outerStoresKey: true);
        Assert.True(error is null, $"The inner layer failed: {error?.GetBaseException().Message}");
    }

    [Fact]
    public async Task Control_only_the_inner_layer_stores_the_key()
        => Assert.Null(await RunAsync(outerStoresKey: false));

    async Task<Exception?> RunAsync(bool outerStoresKey)
    {
        var cs = await sql.NewDatabaseAsync();
        await using var outer = new ShopDb(cs, commandTimeout: 5);
        await using var transaction = await outer.Database.BeginTransactionAsync();
        if (outerStoresKey)
        {
            outer.RequestKeys.Add(new RequestKey { Key = "k-1" });
            await outer.SaveChangesAsync();
        }

        await using var inner = new ShopDb(cs, commandTimeout: 5);
        return await Record.ExceptionAsync(async () =>
        {
            if (await inner.RequestKeys.AnyAsync(x => x.Key == "k-1")) return;
            inner.RequestKeys.Add(new RequestKey { Key = "k-1" });
            await inner.SaveChangesAsync();
        });
    }
}
