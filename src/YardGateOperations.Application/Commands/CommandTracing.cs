using System.Diagnostics;

namespace YardGateOperations.Application.Commands;

public static class CommandTracing
{
	public const string SourceName = "YardGateOperations.Commands";

	internal static readonly ActivitySource Source = new(SourceName);
}
