using System.Diagnostics;
using YardGateOperations.Application.Commands;
using YardGateOperations.Domain;
using Microsoft.Extensions.Logging;

namespace YardGateOperations.Application.Tests;

class InMemoryProcessedMessages : IProcessedMessages
{
	private readonly HashSet<(ShipmentId, MessageId)> _messages = [];

	public Error? Failure { get; set; }

	public void Add(ShipmentId shipmentId, MessageId messageId) => _messages.Add((shipmentId, messageId));

	public Task<Result<bool>> Contains(ShipmentId shipmentId, MessageId messageId, CancellationToken cancellation) =>
		Task.FromResult(Failure is null ? Result<bool>.Success(_messages.Contains((shipmentId, messageId))) : Result<bool>.Failure(Failure));
}

class InMemoryParkedShipments : IParkedShipments
{
	private readonly HashSet<ShipmentId> _shipments = [];

	public Error? ReadFailure { get; set; }
	public Error? ParkFailure { get; set; }

	public bool IsParked(ShipmentId shipmentId) => _shipments.Contains(shipmentId);

	public Task<Result<bool>> Contains(ShipmentId shipmentId, CancellationToken cancellation) =>
		Task.FromResult(ReadFailure is null ? Result<bool>.Success(IsParked(shipmentId)) : Result<bool>.Failure(ReadFailure));

	public Task<Result> Park(ShipmentId shipmentId, CancellationToken cancellation)
	{
		if (ParkFailure is not null)
			return Task.FromResult(Result.Failure(ParkFailure));

		_shipments.Add(shipmentId);
		return Task.FromResult(Result.Success());
	}
}

class InMemoryDeadLetterTopic : IDeadLetterTopic
{
	public List<(ICommand Command, Error Error)> Messages { get; } = [];
	public Error? Failure { get; set; }

	public Task<Result> Send<TCommand>(TCommand command, Error error, CancellationToken cancellation) where TCommand : ICommand
	{
		if (Failure is not null)
			return Task.FromResult(Result.Failure(Failure));

		Messages.Add((command, error));
		return Task.FromResult(Result.Success());
	}
}

class RecordingLogger : ILoggerProvider, ILogger
{
	public List<string> Messages { get; } = [];
	public List<string> Scopes { get; } = [];

	public ILogger CreateLogger(string categoryName) => this;

	public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
		Messages.Add(formatter(state, exception));

	public bool IsEnabled(LogLevel logLevel) => true;

	public IDisposable? BeginScope<TState>(TState state) where TState : notnull
	{
		Scopes.Add(state.ToString()!);
		return null;
	}

	public void Dispose() { }
}

sealed class RecordingTracer : IDisposable
{
	private readonly ActivityListener _listener;

	public List<Activity> Activities { get; } = [];

	public RecordingTracer()
	{
		_listener = new ActivityListener
		{
			ShouldListenTo = source => source.Name == CommandTracing.SourceName,
			Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
			ActivityStopped = Activities.Add
		};
		ActivitySource.AddActivityListener(_listener);
	}

	public void Dispose() => _listener.Dispose();
}
