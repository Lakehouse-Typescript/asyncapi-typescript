# AsyncAPI TypeScript

Turn an [AsyncAPI 3](https://www.asyncapi.com/docs/reference/specification/v3.0.0) document into typed producers and consumers. Resolve local references, build channel addresses and check message payloads and headers before delivery. Use the library with any transport that can carry a message.

Node.js 22.15+ · ESM · [Guide and compatibility](GUIDE.md) · [Apache 2.0](LICENSE)

## Try it locally

```sh
npm ci
npm run demo
node dist/cli.js list examples/orders.yaml
node dist/cli.js generate examples/orders.yaml --output orders.mts
```

The [orders contract](examples/orders.yaml) defines two operations on `orders.{region}.created`. The [demo](examples/orders.mjs) validates the producer input, delivers an order to the EU channel and reads its correlation ID.

```text
orders.eu.created order-9007199254740993 2499
```

## Use the generated client

Save this as `checkout.mts` next to `orders.mts`. Compile both with TypeScript in NodeNext mode. The generated module imports `asyncapi-typescript` and contains the original contract.

```ts
import { send, receive } from './orders.mjs'

const message = send('publishOrder', {
  parameters: { region: 'eu' },
  payload: {
    specversion: '1.0',
    id: 'order-42',
    source: '/checkout',
    type: 'com.example.order.created',
    data: { orderId: '9007199254740993', totalCents: 2499 },
  },
})

const received = receive('readOrder', message)
console.log(received.parameters.region, received.payload.data.totalCents)
```

The compiler checks the operation name, permitted regions and payload fields. Runtime validation checks incoming messages, including patterns, numeric ranges and exact channel membership.

## Use the runtime directly

```ts
import { readFileSync } from 'node:fs'
import { compileAsyncApi } from 'asyncapi-typescript'

const api = compileAsyncApi(readFileSync('examples/orders.yaml', 'utf8'))
console.log(api.operations)
```

Use `api.send` or `api.receive` to validate one message. `api.publish` calls your delivery function after validation. `api.consume` awaits the handler for each message in an iterable or async iterable.

## Verify the integrations

`npm test` runs the upstream parser comparison, typed client compilation, CLI checks and runtime cases. `npm run test:package` installs the packed library in a temporary project and compiles a strict consumer.

For live loopback transport checks, build sibling checkouts of `cloudevents-typescript`, `nats-typescript` and `kafka-platform`. Run `npm run test:brokers` here. The [broker example](scripts/brokers.mjs) sends messages through the generated producer, NATS and Kafka, then checks the generated consumer's decoded orders before committing offsets.
