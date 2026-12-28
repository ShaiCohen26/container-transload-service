using YardGateOperations.Domain;

namespace YardGateOperations.Application.Commands;

public interface ICommandHandler<in TCommand> where TCommand : ICommand
{
	Task<Result> Handle(TCommand command, CancellationToken cancellation);
}
