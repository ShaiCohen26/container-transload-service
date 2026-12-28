using Microsoft.Extensions.DependencyInjection;
using YardGateOperations.Application.Commands.Middleware;

namespace YardGateOperations.Application.Commands;

public static class CommandPipelineRegistration
{
	// The dispatcher and the middlewares that wrap every command, outermost first.
	// The caller also registers an IDeadLetterTopic, an IParkedShipments and an IProcessedMessages.
	public static IServiceCollection AddCommandPipeline(this IServiceCollection services) => services
		.AddTransient<ICommandDispatcher, CommandDispatcher>()
		.AddTransient(typeof(ICommandMiddleware<>), typeof(LoggingMiddleware<>))
		.AddTransient(typeof(ICommandMiddleware<>), typeof(DeadLetterMiddleware<>))
		.AddTransient(typeof(ICommandMiddleware<>), typeof(ParkedCheckMiddleware<>))
		.AddTransient(typeof(ICommandMiddleware<>), typeof(DuplicateCheckMiddleware<>));

	public static IServiceCollection AddCommandHandler<TCommand, THandler>(this IServiceCollection services)
		where TCommand : ICommand
		where THandler : class, ICommandHandler<TCommand> =>
		services.AddTransient<ICommandHandler<TCommand>, THandler>();
}
