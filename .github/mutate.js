// Makes the claim of one test false on purpose. The test must then fail.
const fs = require('fs');
const M = {
  'poison-plugin': ['tests/MassTransitOutbox.Tests/MassTransitPoisonMessageRetryTests.cs', '? brokers.Plain : brokers.WithPlugin', '? brokers.WithPlugin : brokers.WithPlugin'],
  'poison-noredelivery': ['tests/MassTransitOutbox.Tests/MassTransitPoisonMessageRetryTests.cs', 'case Config.DelayedRedeliveryWithoutPlugin:\n                            e.UseDelayed', 'case Config.DelayedRedeliveryWithoutPlugin when config != Config.DelayedRedeliveryWithoutPlugin:\n                            e.UseDelayed'],
  'fatal': ['src/Orders.Api/Messaging/Kafka.cs', '                await PublishAsync(m, ct);\n                confirmed.Add(m.Id);', '                confirmed.Add(m.Id);\n                await PublishAsync(m, ct);'],
  'memory': ['tests/KafkaConsumerMemory.Tests/Probe.cs', 'MaxPartitionFetchBytes = o.MaxPartitionFetchBytes,', 'MaxPartitionFetchBytes = null,'],
  'sigkill': ['tests/KafkaShutdown.Tests/Program.cs', 'Thread.Sleep(TimeSpan.FromSeconds(s.HandlerSeconds));', 'Thread.Sleep(TimeSpan.FromSeconds(s.HandlerSeconds / 2.0));'],
  'sigterm': ['tests/KafkaShutdown.Tests/Program.cs', 'Thread.Sleep(TimeSpan.FromSeconds(s.HandlerSeconds));', 'stoppingToken.WaitHandle.WaitOne(TimeSpan.FromSeconds(s.HandlerSeconds));'],
  'restart': ['tests/EfConcurrency.Tests/PostgresRestartPoolTests.cs', 'if (retry) o.EnableRetryOnFailure();', ''],
  'outage': ['src/Orders.Api/Messaging/OrderEventsConsumer.cs', 'DateTime.UtcNow - slowSince > options.ParkSlowMessageAfter', 'DateTime.UtcNow - slowSince > TimeSpan.FromDays(1)'],
  'relay': ['src/Orders.Api/Messaging/OutboxRelay.cs', 'await _listener.WaitAsync(idle, ct);', 'await Task.Delay(idle, ct);'],
}[process.argv[2]];
if (!M) throw new Error('unknown mutant');
const s = fs.readFileSync(M[0], 'utf8').replace(/\r/g, '');
if (s.split(M[1]).length !== 2) throw new Error('text not found once');
fs.writeFileSync(M[0], s.replace(M[1], () => M[2]));
