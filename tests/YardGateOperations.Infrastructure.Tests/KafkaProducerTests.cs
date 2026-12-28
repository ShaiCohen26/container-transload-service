using System.Text;
using Confluent.Kafka;
using YardGateOperations.Domain;
using YardGateOperations.Domain.Events;
using YardGateOperations.Infrastructure.Kafka;
using Xunit;

namespace YardGateOperations.Infrastructure.Tests;

public class KafkaProducerTests(TestBroker broker) : IClassFixture<TestBroker>
{
	private readonly TestEvent _event = new(MessageId.New(), ShipmentId.Create("SH-1042").Value, "gate in");

	[Fact]
	public async Task An_event_is_stored_as_json_under_its_shipment_id()
	{
		var topic = await broker.CreateTopic();

		var result = await new TestProducer(broker.Producer, topic).Publish(_event, TestContext.Current.CancellationToken);

		Assert.True(result.IsSuccess);
		var message = ReadOne(topic);
		Assert.Equal("SH-1042", message.Key);
		Assert.Equal($$"""{"eventId":"{{_event.EventId}}","shipmentId":"SH-1042","step":"gate in"}""", Encoding.UTF8.GetString(message.Value));
	}

	[Fact]
	public async Task An_event_that_is_too_large_can_never_be_published()
	{
		var tooLarge = _event with { Step = new string('x', 2_000_000) };

		var result = await new TestProducer(broker.Producer, new TopicName("any")).Publish(tooLarge, TestContext.Current.CancellationToken);

		Assert.False(result.Error!.IsTransient);
	}

	[Fact]
	public async Task When_kafka_is_down_the_event_can_be_published_later()
	{
		using var nobodyThere = new ProducerBuilder<string, byte[]>(
			new ProducerConfig { BootstrapServers = "localhost:1", MessageTimeoutMs = 500 }).SetLogHandler((_, _) => { }).Build();

		var result = await new TestProducer(nobodyThere, new TopicName("any")).Publish(_event, TestContext.Current.CancellationToken);

		Assert.True(result.Error!.IsTransient);
	}

	private Message<string, byte[]> ReadOne(TopicName topic)
	{
		using var consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig(broker.Connection.ToDictionary())
		{
			GroupId = topic.Value,
			AutoOffsetReset = AutoOffsetReset.Earliest
		}).Build();
		consumer.Subscribe(topic.Value);
		return consumer.Consume(TimeSpan.FromSeconds(30)).Message;
	}

	private record TestEvent(MessageId EventId, ShipmentId ShipmentId, string Step) : IEvent;

	private class TestProducer(IProducer<string, byte[]> kafka, TopicName topic) : KafkaProducer<TestEvent>(kafka)
	{
		protected override TopicName Topic => topic;
	}
}
