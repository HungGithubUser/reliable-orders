using Testcontainers.Kafka;

namespace KafkaStaticMembership.Tests;

/// <summary>One Kafka broker per test class, so the classes can run side by side.</summary>
public abstract class KafkaTestBase : IAsyncLifetime
{
    KafkaContainer _kafka = null!;
    protected string Bootstrap { get; private set; } = "";

    public async Task InitializeAsync()
    {
        _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
        await _kafka.StartAsync();
        Bootstrap = _kafka.GetBootstrapAddress();
    }

    public async Task DisposeAsync() => await _kafka.DisposeAsync();
}
