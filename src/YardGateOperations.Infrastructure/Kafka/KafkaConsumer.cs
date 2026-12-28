using Confluent.Kafka;
using YardGateOperations.Application.Commands;
using YardGateOperations.Domain;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace YardGateOperations.Infrastructure.Kafka;

// The loop every consumer shares: read a message, turn it into a command, send it through the pipeline, tell Kafka it is done.
// A concrete consumer only names its topic and turns its event into a command.
public abstract class KafkaConsumer<TEvent, TCommand>(ConsumerConfig config, IServiceScopeFactory scopes, ILogger logger) : BackgroundService
	where TEvent : class
	where TCommand : ICommand
{
	private static readonly TimeSpan PollTime = TimeSpan.FromMilliseconds(100);

	// Partitions whose next message failed for now, and when to try it again (Environment.TickCount64).
	private readonly Dictionary<TopicPartition, long> _waiting = [];

	protected abstract TopicName Topic { get; }

	protected virtual TimeSpan RetryDelay => TimeSpan.FromSeconds(5);

	protected abstract TCommand ToCommand(TEvent @event);

	protected override async Task ExecuteAsync(CancellationToken stopping)
	{
		// Auto-commit could tell Kafka a message is done while its command is still running.
		var ownConfig = new ConsumerConfig(config.ToDictionary()) { EnableAutoCommit = false };

		using var kafka = new ConsumerBuilder<string, byte[]>(ownConfig)
			// The partition moved to another instance, which starts from the last commit.
			.SetPartitionsRevokedHandler((_, revoked) => revoked.ForEach(partition => _waiting.Remove(partition.TopicPartition)))
			.Build();
		kafka.Subscribe(Topic.Value);

		try
		{
			while (!stopping.IsCancellationRequested)
			{
				ResumeDuePartitions(kafka);

				if (Read(kafka) is not { } message)
					continue;

				if (await IsDone(message, stopping))
					Commit(kafka, message);
				else
					TryAgainLater(kafka, message);
			}
		}
		finally
		{
			kafka.Close(); // leaves the group, so another instance takes over right away
		}
	}

	private ConsumeResult<string, byte[]>? Read(IConsumer<string, byte[]> kafka)
	{
		try
		{
			return kafka.Consume(PollTime);
		}
		catch (ConsumeException ex) when (!ex.Error.IsFatal) // the client recovers from these by itself
		{
			logger.LogWarning(ex, "Could not read from {Topic}", Topic);
			return null;
		}
	}

	// A command that failed for good is done too: the pipeline has put it in the dead-letter topic.
	private async Task<bool> IsDone(ConsumeResult<string, byte[]> message, CancellationToken cancellation)
	{
		try
		{
			var result = await Dispatch(message, cancellation);
			return result.Error is not { IsTransient: true };
		}
		catch (Exception ex) when (!cancellation.IsCancellationRequested)
		{
			// Nobody dead-lettered this one, so moving on would lose it.
			logger.LogError(ex, "{Position} threw", message.TopicPartitionOffset);
			return false;
		}
	}

	private async Task<Result> Dispatch(ConsumeResult<string, byte[]> message, CancellationToken cancellation)
	{
		// The consumer lives as long as the service, so each message gets its own scope.
		await using var scope = scopes.CreateAsyncScope();
		var pipeline = scope.ServiceProvider.GetRequiredService<ICommandDispatcher>();

		TCommand command;
		try
		{
			command = ToCommand(KafkaJson.Read<TEvent>(message.Message.Value));
		}
		catch (Exception ex)
		{
			return await pipeline.Dispatch(Unreadable(message, ex.Message), cancellation);
		}

		return await pipeline.Dispatch(command, cancellation);
	}

	// The key is the shipment id. Without a usable one, the message is dead-lettered and no shipment is parked.
	private static UnreadableMessage Unreadable(ConsumeResult<string, byte[]> message, string reason) => new(
		MessageId.New(), ShipmentId.Create(message.Message.Key) is { IsSuccess: true } key ? key.Value : null,
		new TopicName(message.Topic), message.Partition, message.Offset, message.Message.Value, reason);

	private void Commit(IConsumer<string, byte[]> kafka, ConsumeResult<string, byte[]> message)
	{
		try
		{
			kafka.Commit(message);
		}
		catch (KafkaException ex) when (!ex.Error.IsFatal)
		{
			// The next commit covers this message too. If it is delivered again first, the duplicate check skips it.
			logger.LogWarning(ex, "Could not commit {Position}", message.TopicPartitionOffset);
		}
	}

	// Goes back to the message and pauses its partition, so nothing behind it can overtake. The other partitions carry on.
	// The loop keeps polling meanwhile. If it slept instead, Kafka could assume this instance had died.
	private void TryAgainLater(IConsumer<string, byte[]> kafka, ConsumeResult<string, byte[]> message)
	{
		logger.LogWarning("Keeping {Position}, trying again in {Delay}", message.TopicPartitionOffset, RetryDelay);
		kafka.Seek(message.TopicPartitionOffset);
		kafka.Pause([message.TopicPartition]);
		_waiting[message.TopicPartition] = Environment.TickCount64 + (long)RetryDelay.TotalMilliseconds;
	}

	private void ResumeDuePartitions(IConsumer<string, byte[]> kafka)
	{
		foreach (var partition in _waiting.Where(wait => wait.Value <= Environment.TickCount64).Select(wait => wait.Key).ToList())
		{
			kafka.Resume([partition]);
			_waiting.Remove(partition);
		}
	}
}
