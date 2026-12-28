using YardGateOperations.Domain;

namespace YardGateOperations.Application.Commands;

// Where a command goes when trying it again would not help.
public interface IDeadLetterTopic
{
	Task<Result> Send<TCommand>(TCommand command, Error error, CancellationToken cancellation) where TCommand : ICommand;
}
