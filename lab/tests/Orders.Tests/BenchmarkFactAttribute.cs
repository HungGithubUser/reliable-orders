namespace Orders.Tests;

/// <summary>A measurement, not a check: reported as skipped (not as passed) unless ORDERS_BENCH=1.</summary>
public sealed class BenchmarkFactAttribute : FactAttribute
{
    public BenchmarkFactAttribute()
    {
        if (Environment.GetEnvironmentVariable("ORDERS_BENCH") != "1") Skip = "Benchmark: set ORDERS_BENCH=1 to run it";
    }
}
