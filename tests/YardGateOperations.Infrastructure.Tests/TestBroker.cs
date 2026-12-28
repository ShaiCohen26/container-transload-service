using Confluent.Kafka;
using Confluent.Kafka.Admin;
using YardGateOperations.Infrastructure.Kafka;

namespace YardGateOperations.Infrastructure.Tests;

// The fake broker inside the Kafka client, so the tests need no Kafka.
// Set KAFKA_BOOTSTRAP_SERVERS to run them against a real one.
public sealed class TestBroker : IDisposable
{
	private readonly IProducer<string, byte[]>? _fake;

	public ClientConfig Connection { get; }
	public IProducer<string, byte[]> Producer { get; }

	public TestBroker()
	{
		var servers = Environment.GetEnvironmentVariable("KAFKA_BOOTSTRAP_SERVERS");
		if (servers is null)
		{
			var config = new ProducerConfig { BootstrapServers = "replaced-by-the-fake" };
			config.Set("test.mock.num.brokers", "1");
			_fake = new ProducerBuilder<string, byte[]>(config).Build();
			using var admin = new DependentAdminClientBuilder(_fake.Handle).Build();
			var broker = admin.GetMetadata(TimeSpan.FromSeconds(10)).Brokers.Single();
			servers = $"{broker.Host}:{broker.Port}";
		}

		Connection = new ClientConfig { BootstrapServers = servers };
		Producer = new ProducerBuilder<string, byte[]>(new ProducerConfig(Connection.ToDictionary())).Build();
	}

	// Two partitions or more. The fake creates a topic when it is first written to, a real broker is asked to.
	public async Task<TopicName> CreateTopic()
	{
		var topic = new TopicName($"test-{Guid.NewGuid():N}");
		if (_fake is null)
		{
			using var admin = new DependentAdminClientBuilder(Producer.Handle).Build();
			await admin.CreateTopicsAsync([new TopicSpecification { Name = topic.Value, NumPartitions = 2, ReplicationFactor = 1 }]);
		}

		return topic;
	}

	public void Dispose()
	{
		Producer.Dispose();
		_fake?.Dispose();
	}
}
