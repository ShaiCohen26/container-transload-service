using Confluent.Kafka;
using YardGateOperations.Domain;
using YardGateOperations.Domain.Events;
using Error = YardGateOperations.Domain.Error;
using ErrorCode = Confluent.Kafka.ErrorCode;

namespace YardGateOperations.Infrastructure.Kafka;

// The work every producer shares: turn the event into a message, send it, say whether Kafka has it.
// A concrete producer only names its topic. They all share one Kafka connection.
public abstract class KafkaProducer<TEvent>(IProducer<string, byte[]> kafka) where TEvent : IEvent
{
	protected abstract TopicName Topic { get; }

	// Succeeds once Kafka has stored the event. To keep a shipment's events in order, wait for each one before sending the next.
	public async Task<Result> Publish(TEvent @event, CancellationToken cancellation)
	{
		var message = new Message<string, byte[]>
		{
			// Messages with the same key go to the same partition, and Kafka keeps order inside a partition.
			Key = @event.ShipmentId.Value,
			Value = KafkaJson.Write(@event)
		};

		try
		{
			await kafka.ProduceAsync(Topic.Value, message, cancellation);
			return Result.Success();
		}
		catch (KafkaException ex)
		{
			return Result.Failure(new Error(KafkaErrors.PublishFailed, $"{Topic}: {ex.Error.Reason}", IsTransient: !CanNeverWork(ex.Error.Code)));
		}
	}

	// Kafka refused the message itself. Anything else, such as a broker that is down, can work later.
	private static bool CanNeverWork(ErrorCode code) => code is
		ErrorCode.MsgSizeTooLarge or
		ErrorCode.RecordListTooLarge or
		ErrorCode.InvalidRecord or
		ErrorCode.TopicException;
}
