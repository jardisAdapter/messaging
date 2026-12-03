<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Consumer;

use Closure;
use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;
use JardisAdapter\Messaging\Data\DatabaseDialect;
use JardisAdapter\Messaging\Data\DialectCapabilities;
use JardisAdapter\Messaging\Handler\Database\DetectDialect;
use JardisAdapter\Messaging\Handler\Database\FetchEvents;
use JardisAdapter\Messaging\Handler\Database\FetchGroupEvents;
use JardisAdapter\Messaging\Handler\Database\IncrementEventAttempts;
use JardisAdapter\Messaging\Handler\Database\IncrementGroupAttempts;
use JardisAdapter\Messaging\Handler\Database\InvokeHandler;
use JardisAdapter\Messaging\Handler\Database\MarkEventProcessed;
use JardisAdapter\Messaging\Handler\Database\MarkGroupEventProcessed;
use JardisAdapter\Messaging\Handler\Database\ProcessEvent;
use JardisAdapter\Messaging\Handler\Database\RecordFailedAttempt;
use JardisAdapter\Messaging\Handler\Database\SelectDialectStrategy;
use JardisAdapter\Messaging\Handler\Database\UpsertSubscription;
use JardisSupport\Contract\Connection\ConnectionInterface;
use JardisSupport\Contract\Messaging\ConsumerInterface;
use JardisSupport\Contract\Messaging\Exception\ConnectionException;
use JardisSupport\Contract\Messaging\Exception\ConsumerException;
use PDO;
use PDOException;

/**
 * Database message consumer
 *
 * Polls a database table for unprocessed messages using PDO.
 * Supports two modes:
 *
 * - **Point-to-Point**: No consumer group — processed_at directly on domain_events.
 *   One consumer per event.
 * - **Fan-Out**: Consumer group specified via options — each group tracks its own
 *   processing status in a subscription table. Multiple groups process the same event.
 *
 * Failure handling (both modes): a handler returning `false` or throwing counts as a
 * failed attempt for that event only — `attempts` + 1, `last_error` recorded, the loop
 * continues with the next event. Events with `attempts >= maxAttempts` are no longer fetched.
 *
 * With `handlerInTransaction` (PostgreSQL/MySQL/MariaDB) each event is processed in a worker
 * transaction under a row lock (FOR UPDATE SKIP LOCKED), the handler in a savepoint: per
 * group exactly one worker processes an event, a failed handler is rolled back before the
 * attempt is counted, and a crashed worker holds nothing. Without the option (default) on
 * PostgreSQL/MySQL/MariaDB each event is processed under a session lock (pg_try_advisory_lock /
 * GET_LOCK) and without a worker transaction: per group exactly one worker processes an event,
 * the handler may use its own transaction, one it leaves open is rolled back and counted as a
 * failed attempt. On SQLite events are processed without a transaction and without a lock.
 *
 * Orchestrator: the SQL and the event flow live in the closures under Handler/Database. The
 * SQL dialect is determined once, on the first consume() — an unsupported PDO driver throws a
 * ConnectionException there, never in the constructor. When no handler ran in a round
 * (nothing fetched, or every fetched event skipped), the loop waits between two rounds — on PostgreSQL
 * until a notification of the topic (LISTEN/NOTIFY, see DatabasePublisher), at most `pollingIntervalMs`;
 * on MySQL/MariaDB and SQLite `pollingIntervalMs`. With and without `handlerInTransaction` the wait sits
 * at the same place; with a transaction of the caller open on the PDO, PostgreSQL also polls.
 *
 * Usage:
 * ```php
 * // Point-to-Point (one consumer)
 * $consumer->consume('InvoiceCreated', $handler);
 *
 * // Fan-Out (multiple consumer groups)
 * $consumer->consume('InvoiceCreated', $handler, ['group' => 'email-service']);
 * ```
 */
class DatabaseConsumer implements ConsumerInterface
{
    private bool $running = false;

    private ?DialectCapabilities $capabilities = null;

    /** @var Closure(PDO): DatabaseDialect */
    private readonly Closure $detectDialect;
    /** @var Closure(DatabaseDialect): DialectCapabilities */
    private readonly Closure $selectDialectStrategy;
    /** @var Closure(string): array<int, array<string, mixed>> */
    private readonly Closure $fetchEvents;
    /** @var Closure(string, string): array<int, array<string, mixed>> */
    private readonly Closure $fetchGroupEvents;
    /** @var Closure(array<string, mixed>, callable, ?string, DialectCapabilities): bool */
    private readonly Closure $processEvent;

    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
        private readonly DatabaseTransportOptions $options = new DatabaseTransportOptions(),
    ) {
        $this->detectDialect = (new DetectDialect())->__invoke(...);
        $this->selectDialectStrategy = (new SelectDialectStrategy($connection, $options))->__invoke(...);
        $this->fetchEvents = (new FetchEvents($connection, $options))->__invoke(...);
        $this->fetchGroupEvents = (new FetchGroupEvents($connection, $options))->__invoke(...);
        $this->processEvent = (new ProcessEvent(
            (new InvokeHandler())->__invoke(...),
            (new MarkEventProcessed($connection, $options))->__invoke(...),
            (new MarkGroupEventProcessed((new UpsertSubscription($connection))->__invoke(...)))->__invoke(...),
            (new RecordFailedAttempt(
                (new IncrementEventAttempts($connection, $options))->__invoke(...),
                (new IncrementGroupAttempts($connection))->__invoke(...),
            ))->__invoke(...),
        ))->__invoke(...);
    }

    /**
     * Consume messages from the database
     *
     * @param string $topic The topic/event name to consume
     * @param callable $callback Message handler: function(string $message, array $metadata): bool
     * @param array<string, mixed> $options Options:
     *                                       - 'group': Consumer group name for fan-out mode
     * @throws ConnectionException if the connection fails or its PDO driver is not supported
     * @throws ConsumerException if a database error ends the loop
     */
    public function consume(string $topic, callable $callback, array $options = []): void
    {
        if (!$this->connection->isConnected()) {
            $this->connection->connect();
        }

        $capabilities = $this->capabilities ??= ($this->selectDialectStrategy)(
            ($this->detectDialect)($this->connection->getClient()),
        );

        $this->running = true;
        $group = isset($options['group']) && is_string($options['group']) ? $options['group'] : null;

        try {
            ($capabilities->wait)(
                $topic,
                function (Closure $wait) use ($topic, $callback, $group, $capabilities): void {
                    $this->loop($topic, $callback, $group, $capabilities, $wait);
                }
            );
        } catch (PDOException $e) {
            throw new ConsumerException("Failed to consume from database: {$e->getMessage()}", previous: $e);
        }
    }

    /**
     * @param Closure(): void $wait Wait step between two rounds
     * @throws ConsumerException if a database error ends the loop
     */
    private function loop(
        string $topic,
        callable $callback,
        ?string $group,
        DialectCapabilities $capabilities,
        Closure $wait,
    ): void {
        while ($this->running) {
            try {
                $events = $group !== null
                    ? ($this->fetchGroupEvents)($topic, $group)
                    : ($this->fetchEvents)($topic);

                $handled = false;
                foreach ($events as $event) {
                    if (!$this->running) {
                        break;
                    }

                    if (($this->processEvent)($event, $callback, $group, $capabilities)) {
                        $handled = true;
                    }
                }

                if (!$handled && $this->running) {
                    $wait();
                }
            } catch (PDOException $e) {
                // @phpstan-ignore-next-line - $this->running can be changed externally
                if ($this->running) {
                    throw new ConsumerException(
                        "Failed to consume from database: {$e->getMessage()}",
                        previous: $e
                    );
                }
            }
        }
    }

    /**
     * @inheritDoc
     */
    public function stop(): void
    {
        $this->running = false;
    }

    public function getConnection(): ConnectionInterface
    {
        return $this->connection;
    }
}
