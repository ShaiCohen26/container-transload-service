using Confluent.Kafka;
using YardGateOperations.Application.Commands;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace YardGateOperations.Infrastructure.Kafka;

public static class KafkaRegistration
{
	// What the producers and consumers share. The consumers also need the command pipeline.
	public static IServiceCollection AddKafka(this IServiceCollection services, ClientConfig connection, ConsumerGroup consumerGroup) => services
		.AddSingleton(_ => new ProducerBuilder<string, byte[]>(new ProducerConfig(connection.ToDictionary())
		{
			EnableIdempotence = true, // the client's own retries can't duplicate or reorder messages
			MessageTimeoutMs = 30_000 // then the caller hears that Kafka is down
		}).Build())
		.AddSingleton(new ConsumerConfig(connection.ToDictionary())
		{
			GroupId = consumerGroup.Value,
			AutoOffsetReset = AutoOffsetReset.Earliest // a new group starts with the oldest message
		})
		.AddCommandHandler<UnreadableMessage, UnreadableMessageHandler>();

	public static IServiceCollection AddKafkaProducer<TProducer>(this IServiceCollection services) where TProducer : class =>
		services.AddSingleton<TProducer>();

	// The host starts the consumer with the service and stops it with the service.
	public static IServiceCollection AddKafkaConsumer<TConsumer>(this IServiceCollection services) where TConsumer : class, IHostedService =>
		services.AddHostedService<TConsumer>();
}
