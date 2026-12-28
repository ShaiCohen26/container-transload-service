using YardGateOperations.Domain;

namespace YardGateOperations.Application.Commands;

public interface ICommand
{
	// The id of the message this command came from. The duplicate check uses it.
	MessageId MessageId { get; }

	// The container visit this command is about. Order matters within one shipment.
	// Null only for a message that never said which shipment it was about.
	ShipmentId? ShipmentId { get; }
}
