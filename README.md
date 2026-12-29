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

## Build and test

You need the .NET 11 SDK.

```
dotnet test
```
