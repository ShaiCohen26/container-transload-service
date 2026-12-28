using System.Text.Json;
using YardGateOperations.Domain;

namespace YardGateOperations.Infrastructure.Kafka;

// The message format, in one place: producers write it and consumers read it.
static class KafkaJson
{
	private static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web)
	{
		// Without these two, an event with a missing field would be read as if the field were there and empty.
		RespectRequiredConstructorParameters = true,
		RespectNullableAnnotations = true,

		Converters =
		{
			new ValueObjectConverter<ShipmentId, string>(ShipmentId.Create, id => id.Value),
			new ValueObjectConverter<MessageId, Guid>(MessageId.Create, id => id.Value)
		}
	};

	public static byte[] Write<T>(T value) => JsonSerializer.SerializeToUtf8Bytes(value, Options);

	public static T Read<T>(byte[]? json) => JsonSerializer.Deserialize<T>(json, Options) ?? throw new JsonException("The message is empty.");
}
