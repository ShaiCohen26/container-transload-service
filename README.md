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

## Kafka producers and consumers

An event says that something happened. Events travel between services over Kafka, and two base classes do the work around that, so a concrete class only names its topic.

`KafkaProducer<TEvent>` publishes one kind of event. It uses the shipment id as the key, so a shipment's events share a partition and stay in order.

`KafkaConsumer<TEvent, TCommand>` runs in the background for as long as the service does. It reads a message, turns it into a command, sends it through the pipeline, and then acts on the result:

| Result | What the consumer does |
| --- | --- |
| It worked, or it failed for good | Tells Kafka the message is done. The pipeline has dead-lettered the ones that failed. |
| Transient failure, or the handler threw | Keeps the message, pauses its partition and tries again after 5 seconds. Other partitions carry on. |
| The message can't be read | Sends it through the pipeline as an `UnreadableMessage`, which dead-letters it and parks its shipment, if the message key says which one. |

```csharp
class GateInConsumer(ConsumerConfig config, IServiceScopeFactory scopes, ILogger<GateInConsumer> logger)
	: KafkaConsumer<GateIn, RecordGateInCommand>(config, scopes, logger)
{
	protected override TopicName Topic => new("gate-in");

	protected override RecordGateInCommand ToCommand(GateIn gateIn) => new(gateIn.EventId, gateIn.ShipmentId);
}
```

```csharp
services.AddKafka(new ClientConfig { BootstrapServers = "localhost:9092" }, new ConsumerGroup("yard-service"));
services.AddKafkaConsumer<GateInConsumer>();
```

## Build and test

You need the .NET 11 SDK.

```
dotnet test
```

The Kafka tests use the fake broker inside the Kafka client, so they need no Kafka. To run them against a real one, set `KAFKA_BOOTSTRAP_SERVERS`.
