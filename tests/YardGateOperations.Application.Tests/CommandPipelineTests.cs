using System.Diagnostics;
using YardGateOperations.Application.Commands;
using YardGateOperations.Domain;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace YardGateOperations.Application.Tests;

public class CommandPipelineTests
{
	private static readonly Error Permanent = new(new("bad-command"), "It can never work.");
	private static readonly Error Transient = new(new("busy"), "Try again later.", IsTransient: true);

	private static readonly ShipmentId Shipment1042 = ShipmentId.Create("SH-1042").Value;
	private static readonly ShipmentId Shipment2000 = ShipmentId.Create("SH-2000").Value;

	private readonly TestCommand _command = new(MessageId.New(), Shipment1042, "gate in");
	private readonly List<string> _calls = [];
	private readonly InMemoryProcessedMessages _processedMessages = new();
	private readonly InMemoryParkedShipments _parkedShipments = new();
	private readonly InMemoryDeadLetterTopic _deadLetters = new();
	private readonly RecordingLogger _logs = new();
	private Result _handlerResult = Result.Success();

	// The chain

	[Fact]
	public async Task Middlewares_wrap_the_handler_in_registration_order()
	{
		await Dispatch(_command, services => services
			.AddTransient<ICommandMiddleware<TestCommand>>(_ => new RecordingMiddleware("first", _calls))
			.AddTransient<ICommandMiddleware<TestCommand>>(_ => new RecordingMiddleware("second", _calls)));

		Assert.Equal(["first in", "second in", "gate in", "second out", "first out"], _calls);
	}

	[Fact]
	public async Task A_middleware_can_stop_the_command_with_its_own_result()
	{
		var result = await Dispatch(_command, services => services
			.AddTransient<ICommandMiddleware<TestCommand>, StoppingMiddleware>());

		Assert.Equal(Transient, result.Error);
		Assert.Empty(_calls);
	}

	[Fact]
	public async Task The_callers_cancellation_token_reaches_the_handler()
	{
		await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
			Dispatch(_command, canceled: true));
	}

	[Fact]
	public async Task A_command_without_a_handler_throws()
	{
		var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
			Dispatch(new UnhandledCommand(MessageId.New(), Shipment1042)));

		Assert.Contains("ICommandHandler", error.Message);
	}

	// Dead letter

	[Fact]
	public async Task A_command_that_failed_for_good_is_dead_lettered_and_its_shipment_parked()
	{
		_handlerResult = Result.Failure(Permanent);

		var result = await Dispatch(_command);

		Assert.Equal(Permanent, result.Error);
		Assert.Equal((_command, Permanent), Assert.Single(_deadLetters.Messages));
		Assert.True(_parkedShipments.IsParked(Shipment1042));
	}

	[Fact]
	public async Task A_transient_failure_goes_back_to_the_caller_and_nothing_is_parked()
	{
		_handlerResult = Result.Failure(Transient);

		var result = await Dispatch(_command);

		Assert.Equal(Transient, result.Error);
		Assert.Empty(_deadLetters.Messages);
		Assert.False(_parkedShipments.IsParked(Shipment1042));
	}

	[Fact]
	public async Task If_dead_lettering_fails_the_caller_keeps_the_message_and_nothing_is_parked()
	{
		_handlerResult = Result.Failure(Permanent);
		_deadLetters.Failure = new Error(new("no-broker"), "The broker is down.");

		var result = await Dispatch(_command);

		Assert.True(result.Error!.IsTransient);
		Assert.False(_parkedShipments.IsParked(Shipment1042));
	}

	[Fact]
	public async Task If_parking_fails_the_caller_keeps_the_message()
	{
		_handlerResult = Result.Failure(Permanent);
		_parkedShipments.ParkFailure = new Error(new("no-database"), "The database is down.");

		var result = await Dispatch(_command);

		Assert.True(result.Error!.IsTransient);
	}

	// Parked check

	[Fact]
	public async Task Later_messages_of_a_parked_shipment_line_up_behind_the_stuck_one()
	{
		var unloaded = new TestCommand(MessageId.New(), Shipment1042, "unload");
		_handlerResult = Result.Failure(Permanent);
		await Dispatch(_command);
		_handlerResult = Result.Success();

		var result = await Dispatch(unloaded);

		Assert.Equal(PipelineErrors.ShipmentParked, result.Error!.Code);
		Assert.Equal(["gate in"], _calls);
		Assert.Equal([_command, unloaded], _deadLetters.Messages.Select(message => message.Command));
	}

	[Fact]
	public async Task Other_shipments_keep_moving()
	{
		await _parkedShipments.Park(Shipment1042, TestContext.Current.CancellationToken);

		var result = await Dispatch(new TestCommand(MessageId.New(), Shipment2000, "gate in"));

		Assert.True(result.IsSuccess);
		Assert.Equal(["gate in"], _calls);
	}

	[Fact]
	public async Task The_parked_check_comes_before_the_duplicate_check()
	{
		await _parkedShipments.Park(Shipment1042, TestContext.Current.CancellationToken);
		_processedMessages.Add(Shipment1042, _command.MessageId);

		var result = await Dispatch(_command);

		Assert.Equal(PipelineErrors.ShipmentParked, result.Error!.Code);
	}

	[Fact]
	public async Task If_the_parked_check_fails_the_handler_does_not_run()
	{
		_parkedShipments.ReadFailure = Transient;

		var result = await Dispatch(_command);

		Assert.Equal(Transient, result.Error);
		Assert.Empty(_calls);
	}

	// Duplicate check

	[Fact]
	public async Task A_message_that_was_already_processed_is_skipped_and_succeeds()
	{
		_processedMessages.Add(Shipment1042, _command.MessageId);

		var result = await Dispatch(_command);

		Assert.True(result.IsSuccess);
		Assert.Empty(_calls);
	}

	[Fact]
	public async Task Marking_a_message_as_processed_is_left_to_the_handler()
	{
		await Dispatch(_command);
		await Dispatch(_command);

		Assert.Equal(["gate in", "gate in"], _calls);
	}

	[Fact]
	public async Task If_the_duplicate_check_fails_the_handler_does_not_run()
	{
		_processedMessages.Failure = Transient;

		var result = await Dispatch(_command);

		Assert.Equal(Transient, result.Error);
		Assert.Empty(_calls);
	}

	// No shipment

	[Fact]
	public async Task A_command_without_a_shipment_is_dead_lettered_and_parks_nothing()
	{
		_handlerResult = Result.Failure(Permanent);
		_parkedShipments.ParkFailure = Permanent;

		var result = await Dispatch(_command with { ShipmentId = null });

		Assert.Equal(Permanent, result.Error);
		Assert.Single(_deadLetters.Messages);
	}

	// Logging and tracing

	[Fact]
	public async Task A_handled_command_is_logged()
	{
		await Dispatch(_command);

		Assert.Equal(["Handling TestCommand", "Handled TestCommand"], _logs.Messages);
	}

	[Fact]
	public async Task A_failed_command_is_logged_as_failed()
	{
		_handlerResult = Result.Failure(Transient);

		await Dispatch(_command);

		Assert.Equal(["Handling TestCommand", "TestCommand failed with busy: Try again later."], _logs.Messages);
	}

	[Fact]
	public async Task Logs_and_trace_lead_back_to_the_message()
	{
		_handlerResult = Result.Failure(Transient);
		using var tracer = new RecordingTracer();

		await Dispatch(_command);

		Assert.Equal($"Message {_command.MessageId}, shipment SH-1042", Assert.Single(_logs.Scopes));
		var activity = Assert.Single(tracer.Activities);
		Assert.Equal(_command.MessageId.Value, activity.GetTagItem("message.id"));
		Assert.Equal(ActivityStatusCode.Error, activity.Status);
	}

	private async Task<Result> Dispatch<TCommand>(TCommand command, Action<IServiceCollection>? configure = null, bool canceled = false)
		where TCommand : ICommand
	{
		var services = new ServiceCollection()
			.AddLogging(logging => logging.AddProvider(_logs))
			.AddCommandPipeline()
			.AddCommandHandler<TestCommand, TestHandler>()
			.AddSingleton<IProcessedMessages>(_processedMessages)
			.AddSingleton<IParkedShipments>(_parkedShipments)
			.AddSingleton<IDeadLetterTopic>(_deadLetters)
			.AddSingleton(this);
		configure?.Invoke(services);
		var cancellation = canceled ? new CancellationToken(canceled: true) : TestContext.Current.CancellationToken;

		await using var provider = services.BuildServiceProvider();
		return await provider.GetRequiredService<ICommandDispatcher>().Dispatch(command, cancellation);
	}

	private record TestCommand(MessageId MessageId, ShipmentId? ShipmentId, string Step) : ICommand;

	private record UnhandledCommand(MessageId MessageId, ShipmentId ShipmentId) : ICommand;

	private class TestHandler(CommandPipelineTests test) : ICommandHandler<TestCommand>
	{
		public Task<Result> Handle(TestCommand command, CancellationToken cancellation)
		{
			cancellation.ThrowIfCancellationRequested();
			test._calls.Add(command.Step);
			return Task.FromResult(test._handlerResult);
		}
	}

	private class RecordingMiddleware(string name, List<string> calls) : ICommandMiddleware<TestCommand>
	{
		public async Task<Result> Handle(TestCommand command, Func<TestCommand, CancellationToken, Task<Result>> next, CancellationToken cancellation)
		{
			calls.Add($"{name} in");
			var result = await next(command, cancellation);
			calls.Add($"{name} out");
			return result;
		}
	}

	private class StoppingMiddleware : ICommandMiddleware<TestCommand>
	{
		public Task<Result> Handle(TestCommand command, Func<TestCommand, CancellationToken, Task<Result>> next, CancellationToken cancellation) =>
			Task.FromResult(Result.Failure(Transient));
	}
}
