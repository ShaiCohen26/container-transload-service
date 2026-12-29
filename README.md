# Yard Gate Operations

A service that looks after a shipping container from the moment it enters the yard until it leaves. I am rebuilding it piece by piece, as my own code, in event-driven .NET with Kafka and Cosmos DB.

[MiddlewarePOC](https://github.com/ShaiCohen26/MiddlewarePOC) is the earlier prototype.

## The layers

The service follows domain-driven design in an onion architecture. Each layer is its own project, and a project can only use the ones further in.

| Project | What belongs in it | Uses |
| --- | --- | --- |
| `YardGateOperations.Domain` | The business rules and the language of the yard: value objects, events and aggregates | Nothing |
| `YardGateOperations.Application` | What the service can do: commands, their handlers and the pipeline around them | Domain |
| `YardGateOperations.Infrastructure` | The outside world: Kafka, the database and other systems | Application, Domain |

## Build and test

You need the .NET 11 SDK.

```
dotnet build
```
