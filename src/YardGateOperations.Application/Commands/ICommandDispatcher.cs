using YardGateOperations.Domain;

namespace YardGateOperations.Application.Commands;

public interface ICommandDispatcher
{
	Task<Result> Dispatch<TCommand>(TCommand command, CancellationToken cancellation) where TCommand : ICommand;
}
