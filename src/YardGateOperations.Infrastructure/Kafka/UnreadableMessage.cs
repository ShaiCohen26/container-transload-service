using YardGateOperations.Application.Commands;
using YardGateOperations.Domain;

namespace YardGateOperations.Infrastructure.Kafka;

// Stands in for the command when a message can't be turned into one. It goes through the same pipeline and always fails,
// so the message is dead-lettered and its shipment parked, like any other message that can never work.
// Its own id could not be read, so MessageId is a new one. ShipmentId comes from the message's key and is null if the key is missing.
public sealed record UnreadableMessage(
	MessageId MessageId, ShipmentId? ShipmentId, TopicName Topic, int Partition, long Offset, byte[]? Value, string Reason) : ICommand;

class UnreadableMessageHandler : ICommandHandler<UnreadableMessage>
{
	public Task<Result> Handle(UnreadableMessage message, CancellationToken cancellation) =>
		Task.FromResult(Result.Failure(new Error(KafkaErrors.UnreadableMessage,
			$"{message.Topic} [{message.Partition}] @{message.Offset}: {message.Reason}")));
}
