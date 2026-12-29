namespace YardGateOperations.Domain;

// One container's visit to the yard. If the container comes back later, that visit has its own id.
public sealed record ShipmentId
{
	public static readonly ErrorCode Invalid = new("invalid-shipment-id");

	public string Value { get; }

	private ShipmentId(string value) => Value = value;

	public static Result<ShipmentId> Create(string? value) => string.IsNullOrWhiteSpace(value)
		? Result<ShipmentId>.Failure(new Error(Invalid, "A shipment id can't be empty."))
		: Result<ShipmentId>.Success(new ShipmentId(value));

	public override string ToString() => Value;
}
