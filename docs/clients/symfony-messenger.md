---
title: "LessorMQ for Symfony Messenger"
description: "A Messenger transport on LessorMQ, built on lessormq/client."
---

# LessorMQ for Symfony Messenger

A Messenger transport on [LessorMQ](https://lessormq.dev/), built on
[lessormq/client](php.md). The queue decides what happens to a failed message
(retries, backoff, the dead-letter set); the transport only claims, acks and fails.
Symfony 7.2+ and PHP 8.2+. Package `lessormq/messenger`.

## Install

```sh
composer require lessormq/messenger
```

With Flex the bundle registers itself; otherwise add
`LessorMQ\Messenger\LessorMQMessengerBundle::class => ['all' => true]` to
`config/bundles.php`. Each transport discovers a PSR-18 client of its own rather than
using the app's, because `--keepalive` extends the lease from a signal handler while your
handler may be in the middle of a request on the app's client, which Symfony HttpClient
does not allow. `symfony/http-client` is all it needs, the PSR-7 messages come with
lessormq/client.

## Configure

```yaml
# config/packages/messenger.yaml
framework:
    messenger:
        transports:
            mail:
                dsn: 'lessormq://%env(LESSORMQ_KEY)%@mq.example.com/mail'
                # Required: retries are the queue's, not Messenger's.
                retry_strategy:
                    max_retries: 0
        routing:
            App\Message\SendMail: mail
```

`lessormq://` speaks HTTPS; `lessormq+http://` plain HTTP, for a server inside the
same cluster. Options, in the DSN query or under `options:`:

| Option | Default | |
|---|---|---|
| `queue` | DSN path | the queue |
| `api_key` | DSN user | a key with the publish and/or consume scope |
| `wait_seconds` | 0 | how long a claim waits for a message (at most 20); see below |
| `lease_seconds` | the queue's | lease per claim, and per keepalive |
| `consumer` | host:pid | shown to administrators, in the server's list of workers |
| `route` | none | the path this worker runs jobs through (VPN, proxy, account) |
| `route_file` | none | a file holding the route, read on every claim |
| `route_required` | false | skip claiming while there is no route |
| `http_retries` | 3 | retries after network errors, 5xx and 429 |

There is no option for retries, delays or dead-lettering: set those on the queue
(`PATCH /v1/queues/{queue}`).

`wait_seconds` is 0 by default: a claim answers at once, and when no transport had a
message the worker sleeps (`messenger:consume --sleep`, 1 second by default) before it
asks again. Set it (up to 20) only for a worker that consumes this transport alone, to
get a message the moment it is published with fewer requests. A worker on several
transports (`messenger:consume mail events`) asks them in turn and starts again at the
first after every message it handled, so a wait on an empty transport holds up the
others: with 5 seconds, every message on `events` waits 5 seconds for an empty `mail`,
and a transport after a busy one is hardly reached.

## Dispatch

Dispatch as always; the routing above sends the message to the queue.

```php
use LessorMQ\Messenger\DedupKeyStamp;
use LessorMQ\Messenger\MaxAttemptsStamp;
use Symfony\Component\Messenger\Stamp\DelayStamp;

$bus->dispatch(new SendMail('ada@example.com'), [
    new DedupKeyStamp('welcome-ada'), // at most one open message per key
    new DelayStamp(60_000),           // the message's delay
    new MaxAttemptsStamp(3),          // fewer or more attempts than the queue's default
]);
```

A JSON body (the Symfony serializer) is stored as JSON, so messages can be read in the
queue; any other body travels as a string.

## Run workers

```sh
bin/console messenger:consume mail --keepalive
```

With `--keepalive` the lease is renewed (for `lease_seconds`, or the queue's lease) every
few seconds while a handler runs; use it for handlers that can take longer than the
lease. A failed renewal is logged and tried again at the next one; it does not fail the
message. `messenger:stats` shows the queue's ready plus delayed messages.

When a worker stops (at `--time-limit`, say), the bundle cancels the alarm `--keepalive`
left pending. Symfony Console puts the default SIGALRM handler back once the command
returns, so without this a worker that is slow to shut down is killed by that alarm
(exit 142) instead of exiting cleanly.

## How it behaves

- A handler that succeeds: the message is acked.
- A handler that throws: the message is failed with the exception's class and message.
  `UnrecoverableMessageHandlingException` (anything implementing
  `UnrecoverableExceptionInterface`) and `LessorMQ\PermanentFailure` are reported as
  permanent; a message that cannot be decoded too. What follows is the queue's
  decision.
- Messenger's own retry is refused with an exception: it would publish a copy and ack
  the original, so the queue would never count the attempt. Hence `max_retries: 0`.
- A failure transport is not needed: failed messages stay in the queue's dead-letter
  set, where they can be inspected and replayed.
- `DelayStamp` is the message's delay, `MaxAttemptsStamp` its `max_attempts`,
  `DedupKeyStamp` its dedup key.

## Moving from another queue

- Let the queue decide about retries: set the transport's `retry_strategy.max_retries`
  to 0 and the queue's `max_attempts` (and `backoff`) to what the retry strategy did.
  The transport refuses Messenger's own redelivery, so a message is never tried twice
  for one failure.
- A `failed` transport is not needed: messages that ran out of attempts stay in the
  queue's dead-letter set, where an administrator can look at and replay them.
- Deduplication is a `DedupKeyStamp` on dispatch.
- Workers on different network paths (VPN exits, proxies) pass theirs as `route`, or
  `route_file` when it can change while the worker runs; see [routes](../concepts.md#routes).
- Run the old and the new transport side by side and move one message class at a time
  in `framework.messenger.routing`.

## Development

```sh
cd clients/symfony-messenger
composer install
vendor/bin/phpunit
```

The transport uses lessormq/client from `../php` (a path repository), so a change there
is tested here at once.

_From [clients/symfony-messenger/README.md](https://github.com/gsid-nl/lessormq/blob/main/clients/symfony-messenger/README.md)._
