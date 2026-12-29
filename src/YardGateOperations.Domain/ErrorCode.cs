namespace YardGateOperations.Domain;

// Names a kind of error, such as "shipment-parked". Codes are written in the code itself, so an empty one is a bug and throws.
public sealed record ErrorCode
{
	public string Value { get; }

	public ErrorCode(string value)
	{
		ArgumentException.ThrowIfNullOrWhiteSpace(value);
		Value = value;
	}

	public override string ToString() => Value;
}
