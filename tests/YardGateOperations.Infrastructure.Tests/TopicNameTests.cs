using YardGateOperations.Infrastructure.Kafka;
using Xunit;

namespace YardGateOperations.Infrastructure.Tests;

public class TopicNameTests
{
	[Theory]
	[InlineData("")]
	[InlineData("gate in")]
	[InlineData("gate-in\n")]
	[InlineData("..")]
	public void A_name_kafka_would_refuse_throws(string name) =>
		Assert.Throws<ArgumentException>(() => new TopicName(name));
}
