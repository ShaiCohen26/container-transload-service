using YardGateOperations.Domain;

namespace YardGateOperations.Application.Commands;

// The errors the pipeline itself can return.
public static class PipelineErrors
{
	public static readonly ErrorCode ShipmentParked = new("shipment-parked");
	public static readonly ErrorCode DeadLetterFailed = new("dead-letter-failed");
	public static readonly ErrorCode ParkingFailed = new("parking-failed");
}
