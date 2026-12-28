namespace YardGateOperations.Infrastructure.Kafka;

// Instances of a service with the same group split the partitions between them.
public sealed record ConsumerGroup
{
	public string Value { get; }

	public ConsumerGroup(string value)
	{
		ArgumentException.ThrowIfNullOrWhiteSpace(value);
		Value = value;
	}

	public override string ToString() => Value;
}
