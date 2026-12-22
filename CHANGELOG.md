# Changelog

## 2.1.0 (unreleased)

### Added

- **`MessageServiceOptions.QueueType` (`QueueType.Quorum` / `QueueType.Classic`)**
  for a service's queues, or process-wide through `PROTOBUS_QUEUE_TYPE`
  (`quorum`, `classic`; unset, empty or `off` for none; the option wins). Set,
  every durable named queue the service declares (`<Service>`,
  `<Service>.Events`, and the `.Retry` / `.DLQ` of each) is declared with that
  `x-queue-type`, on first declare and after every reconnection. Without it, a
  service could not restart against quorum queues on a vhost whose default
  type is classic: RabbitMQ compares a type-less declare with the vhost
  default and refuses it with 406 "inequivalent arg 'x-queue-type'".
  Anonymous (exclusive) queues never carry it. Unset, the declarations are
  byte-identical to 2.0.0. `Quorum` together with `MaxPriority` throws the new
  `InvalidQueueTypeError` at construction (quorum queues have no
  `x-max-priority`; their built-in high level is priority >= 5), as does an
  unknown value in the option (a cast integer) or in `PROTOBUS_QUEUE_TYPE`.
  Ported from TypeScript protobus 2.7.0. See [Queue Type](docs/queue-type.md).
- `MemoryBroker` models queue types: a declare without `x-queue-type` takes the
  broker's default (`SetDefaultQueueType`), a redeclare of another type is the
  same 406 RabbitMQ answers, and a quorum queue refuses `exclusive`,
  `auto-delete`, transient and `x-max-priority`. `QueueTypeOf(name)` and
  `QueueDeclarations(name)` report a queue's type and the arguments of every
  declare.

### Security

- Dependencies audited (`dotnet list package --vulnerable --include-transitive`
  and the OSV database): Google.Protobuf 3.36.2, RabbitMQ.Client 7.2.2,
  Grpc.Tools 2.84.0 and the test dependencies have no known advisory. The
  protobufjs advisories that TypeScript protobus 2.7.0 fixed
  (GHSA-vr58-973w-rrxh, GHSA-85hq-9rm8-3w8q, GHSA-v773-3wx6-qc35) are in the
  JavaScript runtime only and do not apply here. No upgrade was needed.

## 2.0.0

The first version of the C# port, numbered with the other ports' 2.x line,
whose wire protocol it speaks; its runtime is at feature parity with
TypeScript protobus 2.5. Not published to NuGet.
