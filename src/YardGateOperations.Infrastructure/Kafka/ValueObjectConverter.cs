using System.Text.Json;
using System.Text.Json.Serialization;
using YardGateOperations.Domain;

namespace YardGateOperations.Infrastructure.Kafka;

// Writes a value object as the plain value inside it, and refuses a bad value when reading.
// The Domain project knows nothing about JSON, so this lives here.
class ValueObjectConverter<T, TValue>(Func<TValue, Result<T>> create, Func<T, TValue> valueOf) : JsonConverter<T> where T : class
{
	public override T Read(ref Utf8JsonReader reader, Type type, JsonSerializerOptions options)
	{
		var created = create(JsonSerializer.Deserialize<TValue>(ref reader, options)!);
		return created.Error is { } error ? throw new JsonException(error.Message) : created.Value;
	}

	public override void Write(Utf8JsonWriter writer, T value, JsonSerializerOptions options) =>
		JsonSerializer.Serialize(writer, valueOf(value), options);
}
