# Contracts, operations and typed clients

[Project overview](README.md) · [Quick start](README.md#try-it-locally) · [CLI](README.md#command-line)

[Choose an entry point](#choose-an-entry-point) · [Validate on both sides](#validate-on-both-sides) · [CloudEvents and brokers](#cloudevents-and-brokers) · [CLI](#cli) · [Compatibility](#compatibility)

## Choose an entry point

| Entry point | Result |
| --- | --- |
| `parseAsyncApi(input)` | A copied document checked against the AsyncAPI 3.0.0 or 3.1.0 document schema |
| `validateAsyncApi(input)` | Path diagnostics for the executable document, including operation references and parameter declarations |
| `compileAsyncApi(input)` | Reusable message validators and channel matchers |
| `generateClient(input)` | TypeScript source for typed operations backed by the same runtime |

Inputs can be a YAML or JSON string or a plain object. A failed parse, compilation or message check throws `AsyncApiError` with a `diagnostics` list. Each entry provides a JSON Pointer path and a message. Compile once when a service loads the contract. Use the resulting operations for its lifetime.

## Validate on both sides

```ts
const queued = []
await api.publish('publishOrder', { parameters: { region: 'eu' }, payload },
  message => queued.push(message))
const count = await api.consume('readOrder', queued, async message => {
  await save(message.payload, message.correlationId)
})
```

The delivery callback receives the resolved address, parameters, message ID, payload, application headers and any content type and correlation ID. Consumers match the actual address, including repeated parameters. The runtime accepts messages that match exactly one channel schema and belong to the operation's selected subset. An explicit `messageId` provides an extra assertion. Correlation expressions can select a value from `$message.header` or `$message.payload` using JSON Pointer syntax.

For a channel such as `moves.{city}.{station}`, declare an enum on either parameter when a value includes the separator. With `station` limited to `Mühle` and `東口`, the address `moves.St.Gallen.Mühle` resolves to city `St.Gallen` and station `Mühle`. Repeated names must capture the same value. When several splits satisfy the contract, the matcher takes the shortest valid prefix and the producer checks that the address recovers the supplied values.

The consumer awaits the handler before reading the next message. Handler failures propagate to the caller and close an active iterator. Your adapter decides when to confirm a delivery, retry a failed batch or write a checkpoint. For IDs wider than JavaScript's safe integer range, declare a string with a decimal pattern, as in the orders example.

## CloudEvents and brokers

Call `bind(codec)` in a generated module or `api.bind(codec)` on a compiled contract. A codec implements `encode(message)` and `decode(record)`. The client validates outgoing messages before encoding and incoming messages after decoding. `publish` returns the delivery result. `consume` awaits each handler and closes the source iterator on errors.

With the current [CloudEvents bindings](https://github.com/Lakehouse-Typescript/cloudevents-typescript/blob/main/GUIDE.md#route-a-structured-envelope), the logical payload is a structured envelope. The address, event subject and application headers have separate fields.

```ts
import { headers } from '@nats-io/transport-node'
import { kafkaBinding, natsBinding } from 'cloudevents-typescript'
import { bind } from './orders.mjs'

const nats = bind(natsBinding({ headers, mode: 'structured' }))
const kafka = bind(kafkaBinding({ key: event => event.id }))
const packet = nats.send('publishOrder', {
  parameters: { region: 'eu' },
  headers: { trace: 'checkout-42' },
  payload: {
    specversion: '1.0', id: '42', source: '/checkout', type: 'com.example.order.created',
    data: { orderId: '9007199254740993', totalCents: 2499 },
  },
})
const order = nats.receive('readOrder', packet)
const record = kafka.send('publishOrder', order)
console.log(record.topic, record.key, order.correlationId)
```

Publish a NATS packet with `nc.publish(packet.subject, packet.data, { headers: packet.headers })`. Pass a Kafka consumer's records directly to `kafka.consume('readOrder', records, handle)`. The [Camel example](https://github.com/Lakehouse-Typescript/camel-typescript/blob/main/GUIDE.md#route-an-asyncapi-message) edits a payload between these two operations.

The broker example alternates structured and binary modes over NATS and sends each delivery over Kafka in the other mode. Each record carries a decimal-string order ID, a typed extension, a Unicode subject and an independent Kafka key. Increase the batch locally with `ORDERS=4096 npm run test:brokers`.

## CLI

```sh
asyncapi-ts validate examples/orders.yaml --json
asyncapi-ts list examples/orders.yaml --json
asyncapi-ts generate examples/orders.yaml -o orders.mts
asyncapi-ts send examples/orders.yaml publishOrder input.json > message.json
asyncapi-ts receive examples/orders.yaml readOrder message.json
```

For `send`, provide a JSON object with `payload`, optional `headers` and `parameters` matching the template. For `receive`, include the concrete `address` and `payload`. Use `-` for one input on stdin. The CLI returns 0 for success, 1 for a contract or message violation, and 2 for input and usage errors.

## Compatibility

The document validator uses [AsyncAPI's JSON schemas](https://github.com/asyncapi/spec-json-schemas). The runtime focuses on executable send and receive operations with channel messages, local JSON Pointers, message and operation trait defaults, application headers, parameter defaults and enums. Set the address at send time for a channel with an unknown address. Use separated template parameters for unambiguous matching.

Payload and header validation uses [Ajv](https://ajv.js.org/) for AsyncAPI Schema Objects and JSON Schema Draft 7, including references to `#/components/schemas`, nested objects, arrays, unions, formats and recursive data. Bundle external references into the document first. Use JSON-compatible schemas for execution and handle Avro, Protobuf and other codecs in transport adapters. Server configuration, authentication, protocol-specific bindings and request/reply scheduling belong to the application.

Generated types cover common JSON structures, named component schemas, literals, enum values, unions, intersections and arrays. The generator follows nested component pointers and Draft 7 `#/definitions/...` references, including recursive types. Headers and payloads each use their own definitions. Numeric limits, patterns and other constraints stay in runtime validation. The upstream [AsyncAPI parser](https://github.com/asyncapi/parser-js) serves as an independent reference for the example contracts.
