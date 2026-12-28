namespace YardGateOperations.Domain.Events;

// Something that happened, told to other services over Kafka.
public interface IEvent
{
	// Given when the event is created, so every copy of it carries the same id. The reader's duplicate check uses it.
	MessageId EventId { get; }

	// The container visit this event is about. Order matters within one shipment.
	ShipmentId ShipmentId { get; }
}
