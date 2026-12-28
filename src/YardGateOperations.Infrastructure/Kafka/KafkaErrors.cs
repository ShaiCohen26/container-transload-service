using YardGateOperations.Domain;

namespace YardGateOperations.Infrastructure.Kafka;

public static class KafkaErrors
{
	public static readonly ErrorCode PublishFailed = new("kafka-publish-failed");
	public static readonly ErrorCode UnreadableMessage = new("unreadable-message");
}
