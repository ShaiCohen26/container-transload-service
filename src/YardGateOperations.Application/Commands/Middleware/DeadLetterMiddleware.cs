using YardGateOperations.Domain;
using Microsoft.Extensions.Logging;

namespace YardGateOperations.Application.Commands.Middleware;

// Looks at the result on the way out. A command that failed for good goes to the dead-letter topic, and its shipment
// is parked. A transient failure goes back to the caller untouched, so the message can wait and be tried again.
class DeadLetterMiddleware<TCommand>(
	IDeadLetterTopic deadLetters,
	IParkedShipments parkedShipments,
	ILogger<DeadLetterMiddleware<TCommand>> logger) : ICommandMiddleware<TCommand>
	where TCommand : ICommand
{
	public async Task<Result> Handle(TCommand command, Func<TCommand, CancellationToken, Task<Result>> next, CancellationToken cancellation)
	{
		var result = await next(command, cancellation);
		if (result.Error is not { IsTransient: false } error)
			return result;

		// Send before parking. If parking came first and sending failed, the next attempt would find the shipment
		// parked by its own message, and the original error would be lost.
		var sent = await deadLetters.Send(command, error, cancellation);
		if (sent.Error is { } sendError)
			return NotSafeYet(PipelineErrors.DeadLetterFailed, error, sendError);

		if (command.ShipmentId is { } shipmentId)
		{
			var parked = await parkedShipments.Park(shipmentId, cancellation);
			if (parked.Error is { } parkError)
				return NotSafeYet(PipelineErrors.ParkingFailed, error, parkError);
		}

		logger.LogWarning("Sent {Command} to the dead-letter topic", typeof(TCommand).Name);
		return result;
	}

	// Transient, so the caller keeps the message instead of counting it as done.
	private static Result NotSafeYet(ErrorCode code, Error original, Error cause) =>
		Result.Failure(new Error(code, $"{cause.Message} The command had failed with: {original.Message}", IsTransient: true));
}
