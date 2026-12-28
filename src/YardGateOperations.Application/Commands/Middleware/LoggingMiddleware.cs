using System.Diagnostics;
using YardGateOperations.Domain;
using Microsoft.Extensions.Logging;

namespace YardGateOperations.Application.Commands.Middleware;

// Records what ran. The log scope and the trace both carry the message id, so they lead back to the original message.
class LoggingMiddleware<TCommand>(ILogger<LoggingMiddleware<TCommand>> logger) : ICommandMiddleware<TCommand>
	where TCommand : ICommand
{
	public async Task<Result> Handle(TCommand command, Func<TCommand, CancellationToken, Task<Result>> next, CancellationToken cancellation)
	{
		var name = typeof(TCommand).Name;

		using var activity = CommandTracing.Source.StartActivity(name);
		activity?.SetTag("message.id", command.MessageId.Value);
		activity?.SetTag("shipment.id", command.ShipmentId?.Value);
		using var scope = logger.BeginScope("Message {MessageId}, shipment {ShipmentId}", command.MessageId, command.ShipmentId);

		logger.LogInformation("Handling {Command}", name);
		var result = await next(command, cancellation);

		if (result.Error is { } error)
		{
			activity?.SetStatus(ActivityStatusCode.Error, error.Code.Value);
			logger.LogError("{Command} failed with {ErrorCode}: {ErrorMessage}", name, error.Code, error.Message);
		}
		else
		{
			logger.LogInformation("Handled {Command}", name);
		}

		return result;
	}
}
