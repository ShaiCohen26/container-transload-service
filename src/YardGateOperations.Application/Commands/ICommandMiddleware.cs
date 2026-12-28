using YardGateOperations.Domain;

namespace YardGateOperations.Application.Commands;

public interface ICommandMiddleware<TCommand> where TCommand : ICommand
{
	Task<Result> Handle(TCommand command, Func<TCommand, CancellationToken, Task<Result>> next, CancellationToken cancellation);
}
