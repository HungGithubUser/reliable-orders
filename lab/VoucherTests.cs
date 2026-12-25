using Microsoft.EntityFrameworkCore;

namespace Proofs;

// The parent row has a row version, the child row does not. Spending a voucher only changes the child.
[Collection("sql")]
public class VoucherTests(SqlFixture sql)
{
    [Fact]
    public async Task Voucher_of_100_cannot_be_spent_twice_by_two_requests_at_once()
    {
        var (spent, rejected) = await SpendTwiceAsync(versionedVoucher: false);
        Assert.True(spent <= 100, $"A voucher of 100 paid for {spent}; requests rejected: {rejected}");
    }

    [Fact]
    public async Task Control_voucher_with_a_concurrency_check_is_spent_once()
    {
        var (spent, rejected) = await SpendTwiceAsync(versionedVoucher: true);
        Assert.Equal((100m, 1), (spent, rejected));
    }

    [Fact]
    public async Task Control_balance_on_the_versioned_parent_is_spent_once()
    {
        var cs = await sql.NewDatabaseAsync();
        await SeedAsync(cs);
        await using var a = new ShopDb(cs);
        await using var b = new ShopDb(cs);
        (await a.Accounts.SingleAsync()).Balance -= 100;
        (await b.Accounts.SingleAsync()).Balance -= 100;
        await a.SaveChangesAsync();
        await Assert.ThrowsAsync<DbUpdateConcurrencyException>(() => b.SaveChangesAsync());
    }

    async Task<(decimal Spent, int Rejected)> SpendTwiceAsync(bool versionedVoucher)
    {
        var cs = await sql.NewDatabaseAsync();
        await SeedAsync(cs);
        await using var a = new ShopDb(cs, versionedVoucher);
        await using var b = new ShopDb(cs, versionedVoucher);

        // Both requests read before either one saves.
        var first = await a.Accounts.Include(x => x.Vouchers).SingleAsync();
        var second = await b.Accounts.Include(x => x.Vouchers).SingleAsync();
        var rejected = 0;
        foreach (var (db, account) in new[] { (a, first), (b, second) })
        {
            var voucher = account.Vouchers.Single();
            Assert.True(voucher.Remaining >= 100);
            voucher.Remaining -= 100;
            db.Spends.Add(new Spend { AccountId = account.Id, Amount = 100 });
            try { await db.SaveChangesAsync(); }
            catch (DbUpdateConcurrencyException) { rejected++; }
        }

        await using var check = new ShopDb(cs);
        return (await check.Spends.SumAsync(x => x.Amount), rejected);
    }

    static async Task SeedAsync(string cs)
    {
        await using var db = new ShopDb(cs);
        db.Accounts.Add(new Account { Balance = 100, Vouchers = [new Voucher { Remaining = 100 }] });
        await db.SaveChangesAsync();
    }
}
