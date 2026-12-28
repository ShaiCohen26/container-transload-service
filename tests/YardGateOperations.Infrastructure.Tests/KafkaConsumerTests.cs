using System.Diagnostics;
using System.Text;
using System.Threading.Channels;
using Confluent.Kafka;
using YardGateOperations.Application.Commands;
using YardGateOperations.Application.Tests;
using YardGateOperations.Domain;
using YardGateOperations.Infrastructure.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit;
using Error = YardGateOperations.Domain.Error;

namespace YardGateOperations.Infrastructure.Tests;

// Real messages, the real pipeline, and a handler that does what the test tells it to.
public class KafkaConsumerTests(TestBroker broker) : IClassFixture<TestBroker>
{
	private static readonly Error Permanent = new(new("bad-command"), "It can never work.");
	private static readonly Error Transient = new(new("busy"), "Try again later.", IsTransient: true);

	private static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(1);

	private static readonly ShipmentId Shipment1042 = ShipmentId.Create("SH-1042").Value;
	private static readonly ShipmentId Shipment2000 = ShipmentId.Create("SH-2000").Value;

	private readonly Channel<TestCommand> _handled = Channel.CreateUnbounded<TestCommand>();
	private readonly InMemoryDeadLetterTopic _deadLetters = new();
	private readonly InMemoryParkedShipments _parkedShipments = new();
	private Func<TestCommand, Result> _handle = _ => Result.Success();

	[Fact]
	public async Task A_message_becomes_a_command()
	{
		var topic = await broker.CreateTopic();
		var id = MessageId.New();
		await Send(topic, Shipment1042, "gate in", id: id);

		using var service = await StartService(topic);

		Assert.Equal(new TestCommand(id, Shipment1042, "gate in"), await NextHandled());
	}

	[Fact]
	public async Task A_restarted_service_continues_after_the_last_finished_message()
	{
		var topic = await broker.CreateTopic();
		await Send(topic, Shipment1042, "gate in");
		using (var service = await StartService(topic))
		{
			Assert.Equal("gate in", (await NextHandled()).Step);
			await service.StopAsync(TestContext.Current.CancellationToken);
		}
		await Send(topic, Shipment1042, "unload");

		using var restarted = await StartService(topic);

		Assert.Equal("unload", (await NextHandled()).Step);
	}

	[Fact]
	public async Task A_message_that_was_not_finished_is_delivered_again_after_a_restart()
	{
		var topic = await broker.CreateTopic();
		await Send(topic, Shipment1042, "gate in");
		_handle = _ => Result.Failure(Transient);
		using (var service = await StartService(topic))
		{
			await NextHandled();
			await service.StopAsync(TestContext.Current.CancellationToken);
		}
		while (_handled.Reader.TryRead(out _)) { }

		using var restarted = await StartService(topic);

		Assert.Equal("gate in", (await NextHandled()).Step);
	}

	[Fact]
	public async Task After_a_transient_failure_the_message_is_tried_again_before_the_ones_behind_it()
	{
		var topic = await broker.CreateTopic();
		await Send(topic, Shipment1042, "gate in");
		await Send(topic, Shipment1042, "unload");
		await Send(topic, Shipment1042, "gate out");
		FailTwice("unload", () => Result.Failure(Transient));

		using var service = await StartService(topic);

		Assert.Equal(["gate in", "unload"], await NextSteps(2));
		var firstFailure = Stopwatch.StartNew();
		Assert.Equal(["unload", "unload", "gate out"], await NextSteps(3));
		Assert.True(firstFailure.Elapsed > 1.8 * RetryDelay, "It did not wait between tries.");
		Assert.Empty(_deadLetters.Messages);
	}

	[Fact]
	public async Task When_a_handler_throws_the_message_is_tried_again()
	{
		var topic = await broker.CreateTopic();
		await Send(topic, Shipment1042, "gate in");
		await Send(topic, Shipment1042, "unload");
		FailTwice("gate in", () => throw new InvalidOperationException("A bug."));

		using var service = await StartService(topic);

		Assert.Equal(["gate in", "gate in", "gate in", "unload"], await NextSteps(4));
	}

	[Fact]
	public async Task While_one_partition_waits_the_others_carry_on()
	{
		var topic = await broker.CreateTopic();
		await Send(topic, Shipment1042, "stuck", partition: 0);
		_handle = command => command.Step == "stuck" ? Result.Failure(Transient) : Result.Success();
		using var service = await StartService(topic);
		Assert.Equal("stuck", (await NextHandled()).Step);

		await Send(topic, Shipment2000, "gate in", partition: 1);

		while ((await NextHandled()).Step == "stuck") { }
	}

	[Fact]
	public async Task A_message_that_failed_for_good_is_dead_lettered_and_the_next_one_is_handled()
	{
		var topic = await broker.CreateTopic();
		await Send(topic, Shipment1042, "gate in");
		await Send(topic, Shipment2000, "gate in");
		_handle = command => command.ShipmentId == Shipment1042 ? Result.Failure(Permanent) : Result.Success();

		using var service = await StartService(topic);

		Assert.Equal(Shipment1042, (await NextHandled()).ShipmentId);
		Assert.Equal(Shipment2000, (await NextHandled()).ShipmentId);
		Assert.Equal(Permanent, Assert.Single(_deadLetters.Messages).Error);
	}

	[Theory]
	[InlineData("not json")]
	[InlineData("null")]
	[InlineData("""{"shipmentId":"SH-1042","step":"no event id"}""")]
	[InlineData("""{"eventId":"00000000-0000-0000-0000-000000000000","shipmentId":"SH-1042","step":"empty event id"}""")]
	[InlineData("""{"eventId":"5e0ef0ee-0c4b-4a4e-8f0e-1c8d1f1d7f3a","shipmentId":"","step":"empty shipment id"}""")]
	[InlineData("""{"eventId":"5e0ef0ee-0c4b-4a4e-8f0e-1c8d1f1d7f3a","shipmentId":"SH-1042","step":"unknown step"}""")]
	public async Task A_message_that_cannot_become_a_command_is_dead_lettered_whole_and_its_shipment_parked(string json)
	{
		var topic = await broker.CreateTopic();
		await Send(topic, Shipment1042, json: json);
		await Send(topic, Shipment2000, "gate in");

		using var service = await StartService(topic);

		Assert.Equal(Shipment2000, (await NextHandled()).ShipmentId);
		var (command, error) = Assert.Single(_deadLetters.Messages);
		Assert.Equal(json, Encoding.UTF8.GetString(Assert.IsType<UnreadableMessage>(command).Value!));
		Assert.Equal(KafkaErrors.UnreadableMessage, error.Code);
		Assert.True(_parkedShipments.IsParked(Shipment1042));
	}

	[Fact]
	public async Task An_unreadable_message_without_a_shipment_is_dead_lettered_and_parks_nothing()
	{
		var topic = await broker.CreateTopic();
		await Send(topic, null, json: "not json");
		await Send(topic, Shipment2000, "gate in");

		using var service = await StartService(topic);

		Assert.Equal(Shipment2000, (await NextHandled()).ShipmentId);
		Assert.Null(Assert.Single(_deadLetters.Messages).Command.ShipmentId);
	}

	private Task Send(TopicName topic, ShipmentId? shipmentId, string step = "", int partition = 0, MessageId? id = null, string? json = null)
	{
		json ??= $$"""{"eventId":"{{id ?? MessageId.New()}}","shipmentId":"{{shipmentId}}","step":"{{step}}"}""";
		return broker.Producer.ProduceAsync(new TopicPartition(topic.Value, partition),
			new Message<string, byte[]> { Key = shipmentId?.Value!, Value = Encoding.UTF8.GetBytes(json) }, TestContext.Current.CancellationToken);
	}

	private void FailTwice(string step, Func<Result> fail)
	{
		var failures = 0;
		_handle = command => command.Step == step && failures++ < 2 ? fail() : Result.Success();
	}

	private async Task<TestCommand> NextHandled()
	{
		using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
		timeout.CancelAfter(TimeSpan.FromSeconds(30));
		return await _handled.Reader.ReadAsync(timeout.Token);
	}

	private async Task<List<string>> NextSteps(int count)
	{
		var steps = new List<string>();
		while (steps.Count < count)
			steps.Add((await NextHandled()).Step);
		return steps;
	}

	private async Task<IHost> StartService(TopicName topic)
	{
		var builder = Host.CreateEmptyApplicationBuilder(null);
		builder.Services
			.AddLogging()
			.AddCommandPipeline()
			.AddCommandHandler<TestCommand, TestHandler>()
			.AddSingleton<IDeadLetterTopic>(_deadLetters)
			.AddSingleton<IParkedShipments>(_parkedShipments)
			.AddSingleton<IProcessedMessages, InMemoryProcessedMessages>()
			.AddSingleton(this)
			.AddSingleton(topic)
			.AddKafka(broker.Connection, new ConsumerGroup(topic.Value))
			.AddKafkaConsumer<TestConsumer>();

		var host = builder.Build();
		await host.StartAsync(TestContext.Current.CancellationToken);
		return host;
	}

	private record TestEvent(MessageId EventId, ShipmentId ShipmentId, string Step);

	private record TestCommand(MessageId MessageId, ShipmentId ShipmentId, string Step) : ICommand;

	private class TestConsumer(TopicName topic, ConsumerConfig config, IServiceScopeFactory scopes, ILogger<TestConsumer> logger)
		: KafkaConsumer<TestEvent, TestCommand>(Quick(config), scopes, logger)
	{
		protected override TopicName Topic => topic;

		protected override TimeSpan RetryDelay => KafkaConsumerTests.RetryDelay;

		protected override TestCommand ToCommand(TestEvent @event) => @event.Step == "unknown step"
			? throw new ArgumentException("Unknown step.")
			: new(@event.EventId, @event.ShipmentId, @event.Step);

		// The fake broker notices that a consumer left only when its session runs out, which takes 45 seconds by default.
		private static ConsumerConfig Quick(ConsumerConfig config) => new(config.ToDictionary()) { SessionTimeoutMs = 6000 };
	}

	private class TestHandler(KafkaConsumerTests test) : ICommandHandler<TestCommand>
	{
		public Task<Result> Handle(TestCommand command, CancellationToken cancellation)
		{
			test._handled.Writer.TryWrite(command);
			return Task.FromResult(test._handle(command));
		}
	}
}
