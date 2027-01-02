# AsyncAPI TypeScript - Turn AsyncAPI 3 specs into typed messaging clients

Turn an [AsyncAPI 3](https://www.asyncapi.com/docs/reference/specification/v3.0.0) document into typed producers and consumers. Resolve local references, build channel addresses and check message payloads and headers before delivery. Use the library with any transport that can carry a message.

Node.js 22.15+ · ESM · [Quick start](#try-it-locally) · [Install from source](#install-from-source) · [CLI](#command-line) · [Guide and compatibility](https://github.com/Lakehouse-Typescript/asyncapi-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Try it locally

Run these commands from the repository root.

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

Use `api.bind(codec)` or the generated [`bind` helper](GUIDE.md#cloudevents-and-brokers) to send and receive native broker records. The contract checks the logical headers and payload on both sides.

## Verify the integrations

`npm test` runs the upstream parser comparison, typed client compilation, CLI checks and runtime cases. `npm run test:package` installs the packed library in a temporary project and compiles a strict consumer.

For live loopback transport checks, build sibling checkouts of `cloudevents-typescript`, `nats-typescript` and `kafka-platform`. Run `npm run test:brokers` here. The [broker example](scripts/brokers.mjs) sends messages through the generated producer, NATS and Kafka, then checks the generated consumer's decoded orders before committing offsets.

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `asyncapi-ts`.

Run `node dist/cli.js validate examples/orders.yaml --json` before generating the client. The `valid` field tells a script when to proceed. The [CloudEvents example](https://github.com/Lakehouse-Typescript/cloudevents-typescript) takes an order envelope through three transports.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `asyncapi-ts`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `asyncapi-ts` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/asyncapi-ts" --version
```
