using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

public class MigA(DbContextOptions<MigA> o) : DbContext(o);
public class MigB(DbContextOptions<MigB> o) : DbContext(o);
public class MigC(DbContextOptions<MigC> o) : DbContext(o);

// what IsCreatedConcurrently() puts in a generated migration
[DbContext(typeof(MigA)), Migration("20260101000001_CustomerIndex")]
public class CustomerIndex : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder) =>
        migrationBuilder.CreateIndex("ix_orders_customer_id_created_at", "orders", ["customer_id", "created_at"])
            .Annotation("Npgsql:CreatedConcurrently", true);
}
// raw SQL
[DbContext(typeof(MigB)), Migration("20260101000002_CustomerIndexSql")]
public class CustomerIndexSql : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(
            "CREATE INDEX CONCURRENTLY ix_orders_customer_id_created_at ON orders (customer_id, created_at DESC, id DESC);",
            suppressTransaction: true);
    }
}
// mistake: raw SQL without suppressTransaction
[DbContext(typeof(MigC)), Migration("20260101000003_CustomerIndexBad")]
public class CustomerIndexBad : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder) =>
        migrationBuilder.Sql("CREATE INDEX CONCURRENTLY ix_orders_customer_id_created_at ON orders (customer_id, created_at DESC, id DESC);");
}
// the model side: dotnet ef then writes the annotation of CustomerIndex above
public class IdxDb(DbContextOptions options) : LabDb(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        base.OnModelCreating(modelBuilder);
        modelBuilder.Entity<Order>()
            .HasIndex(o => new { o.CustomerId, o.CreatedAt, o.Id })
            .IsCreatedConcurrently();
    }
}
