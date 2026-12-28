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

## The invariants

An invariant is a rule that is always true. Ids and names are small types that check their own rule when they are created, so a bad one can't exist and no other code has to check again. They also can't be mixed up, as two strings could.

| Type | Layer | Rule |
| --- | --- | --- |
| `ShipmentId` | Domain | Never empty |
| `MessageId` | Domain | Never an empty Guid |
| `ErrorCode` | Domain | Never empty |
| `TopicName` | Infrastructure | A name Kafka accepts |
| `ConsumerGroup` | Infrastructure | Never empty |

The two ids arrive from outside, so a bad one is an expected failure: `ShipmentId.Create("")` returns a `Result` with an error. The other three are written in code or settings, so a bad one is a mistake and throws.

## The command pipeline

A command asks the service to change something, such as recording that a container came through the gate. Every command needs the same work around it, so the pipeline does that once and a handler holds only business steps. A command passes through these steps, from the outside in:

1. **Logging and tracing** records what ran and links it to the message the command came from.
2. **Dead letter** looks at the result on the way out. A command that failed for good goes to the dead-letter topic, and its shipment is parked. A transient failure goes back to the caller, so the message can wait and be tried again.
3. **Parked check** keeps a shipment's messages in order. While an earlier one is stuck, later ones line up behind it. Other shipments keep moving.
4. **Duplicate check** skips a message that was already processed.
5. **The handler** does the work and saves it.

Handlers and middlewares return a `Result` instead of throwing. Retries belong to each outgoing client, because running a whole command again would repeat work that had already succeeded.

```csharp
services.AddCommandPipeline();
services.AddCommandHandler<RecordGateInCommand, RecordGateInCommandHandler>();
```

## Build and test

You need the .NET 11 SDK.

```
dotnet test
```
