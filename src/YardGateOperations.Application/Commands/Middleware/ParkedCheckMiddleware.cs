using YardGateOperations.Domain;

namespace YardGateOperations.Application.Commands.Middleware;

// Keeps a shipment's messages in order. While an earlier one is stuck, this one fails too,
// so the dead-letter step around it puts it behind the first. Other shipments keep moving.
class ParkedCheckMiddleware<TCommand>(IParkedShipments parkedShipments) : ICommandMiddleware<TCommand>
	where TCommand : ICommand
{
	public async Task<Result> Handle(TCommand command, Func<TCommand, CancellationToken, Task<Result>> next, CancellationToken cancellation)
	{
		if (command.ShipmentId is not { } shipmentId)
			return await next(command, cancellation);

		var parked = await parkedShipments.Contains(shipmentId, cancellation);
		if (!parked.IsSuccess)
			return parked;

		return parked.Value
			? Result.Failure(new Error(PipelineErrors.ShipmentParked, $"An earlier message for shipment {shipmentId} is stuck."))
			: await next(command, cancellation);
	}
}
