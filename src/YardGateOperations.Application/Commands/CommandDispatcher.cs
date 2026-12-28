using YardGateOperations.Domain;
using Microsoft.Extensions.DependencyInjection;

namespace YardGateOperations.Application.Commands;

// Wraps the registered middlewares around the command's one handler. The first one registered is the outermost.
class CommandDispatcher(IServiceProvider services) : ICommandDispatcher
{
	public Task<Result> Dispatch<TCommand>(TCommand command, CancellationToken cancellation) where TCommand : ICommand
	{
		Func<TCommand, CancellationToken, Task<Result>> next = services.GetRequiredService<ICommandHandler<TCommand>>().Handle;

		foreach (var middleware in services.GetServices<ICommandMiddleware<TCommand>>().Reverse())
		{
			var inner = next;
			next = (cmd, token) => middleware.Handle(cmd, inner, token);
		}

		return next(command, cancellation);
	}
}
