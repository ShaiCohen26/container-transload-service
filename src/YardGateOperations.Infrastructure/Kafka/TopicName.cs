using System.Text.RegularExpressions;

namespace YardGateOperations.Infrastructure.Kafka;

// A Kafka topic, with the rules Kafka has for its name. Names are written in code or settings, so a bad one throws at startup.
public sealed partial record TopicName
{
	public string Value { get; }

	public TopicName(string value)
	{
		if (!Allowed().IsMatch(value) || value is "." or "..")
			throw new ArgumentException($"'{value}' can't be a topic name.", nameof(value));

		Value = value;
	}

	public override string ToString() => Value;

	[GeneratedRegex(@"\A[a-zA-Z0-9._-]{1,249}\z")]
	private static partial Regex Allowed();
}
