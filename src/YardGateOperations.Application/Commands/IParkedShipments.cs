using YardGateOperations.Domain;

namespace YardGateOperations.Application.Commands;

// The shipments with a message stuck in the dead-letter topic.
public interface IParkedShipments
{
	Task<Result<bool>> Contains(ShipmentId shipmentId, CancellationToken cancellation);

	// Parking a shipment that is already parked changes nothing.
	Task<Result> Park(ShipmentId shipmentId, CancellationToken cancellation);
}
