using YardGateOperations.Domain;
using Microsoft.Extensions.Logging;

namespace YardGateOperations.Application.Commands.Middleware;

// Kafka can deliver a message more than once. The second time, its command is skipped and counts as a success.
class DuplicateCheckMiddleware<TCommand>(IProcessedMessages processedMessages, ILogger<DuplicateCheckMiddleware<TCommand>> logger)
	: ICommandMiddleware<TCommand>
	where TCommand : ICommand
{
	public async Task<Result> Handle(TCommand command, Func<TCommand, CancellationToken, Task<Result>> next, CancellationToken cancellation)
	{
		// The markers are kept per shipment, so without one there is nothing to look up.
		if (command.ShipmentId is not { } shipmentId)
			return await next(command, cancellation);

		var processed = await processedMessages.Contains(shipmentId, command.MessageId, cancellation);
		if (!processed.IsSuccess)
			return processed;

		if (!processed.Value)
			return await next(command, cancellation);

		logger.LogInformation("Skipped {Command}, already processed", typeof(TCommand).Name);
		return Result.Success();
	}
}
