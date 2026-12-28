namespace YardGateOperations.Domain;

// Every copy of a message carries the same id, which is how a second copy is recognized.
// An event's id becomes the message id of the command it leads to.
public sealed record MessageId
{
	public static readonly ErrorCode Invalid = new("invalid-message-id");

	public Guid Value { get; }

	private MessageId(Guid value) => Value = value;

	public static MessageId New() => new(Guid.NewGuid());

	public static Result<MessageId> Create(Guid value) => value == Guid.Empty
		? Result<MessageId>.Failure(new Error(Invalid, "A message id can't be empty."))
		: Result<MessageId>.Success(new MessageId(value));

	public override string ToString() => Value.ToString();
}
