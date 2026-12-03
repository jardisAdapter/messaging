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
use JardisAdapter\Messaging\Handler\Database\MarkEventProcessed;
use JardisAdapter\Messaging\Handler\Database\MarkGroupEventProcessed;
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
 * Orchestrator: the SQL lives in the closures under Handler/Database. The SQL dialect is
 * determined once, on the first consume() — an unsupported PDO driver throws a
 * ConnectionException there, never in the constructor.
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
    /** @var Closure(DatabaseDialect, string): DialectCapabilities */
    private readonly Closure $selectDialectStrategy;
    /** @var Closure(string): array<int, array<string, mixed>> */
    private readonly Closure $fetchEvents;
    /** @var Closure(string, string): array<int, array<string, mixed>> */
    private readonly Closure $fetchGroupEvents;
    /** @var Closure(int): void */
    private readonly Closure $markEventProcessed;
    /** @var Closure(string, int, string): void */
    private readonly Closure $markGroupEventProcessed;
    /** @var Closure(int, string): void */
    private readonly Closure $incrementEventAttempts;
    /** @var Closure(string, int, string, string): void */
    private readonly Closure $incrementGroupAttempts;

    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
        private readonly DatabaseTransportOptions $options = new DatabaseTransportOptions(),
    ) {
        $this->detectDialect = (new DetectDialect())->__invoke(...);
        $this->selectDialectStrategy = (new SelectDialectStrategy())->__invoke(...);
        $this->fetchEvents = (new FetchEvents($connection, $options))->__invoke(...);
        $this->fetchGroupEvents = (new FetchGroupEvents($connection, $options))->__invoke(...);
        $this->markEventProcessed = (new MarkEventProcessed($connection, $options))->__invoke(...);
        $this->markGroupEventProcessed = (new MarkGroupEventProcessed(
            (new UpsertSubscription($connection))->__invoke(...)
        ))->__invoke(...);
        $this->incrementEventAttempts = (new IncrementEventAttempts($connection, $options))->__invoke(...);
        $this->incrementGroupAttempts = (new IncrementGroupAttempts($connection))->__invoke(...);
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
            $this->options->subscriptionTable,
        );

        $this->running = true;
        $group = isset($options['group']) && is_string($options['group']) ? $options['group'] : null;

        while ($this->running) {
            try {
                $events = $group !== null
                    ? ($this->fetchGroupEvents)($topic, $group)
                    : ($this->fetchEvents)($topic);

                foreach ($events as $event) {
                    if (!$this->running) {
                        break;
                    }

                    $this->processEvent($event, $callback, $group, $capabilities);
                }

                if (empty($events) && $this->running) {
                    usleep($this->options->pollingIntervalMs * 1000);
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

    // -------------------------------------------------------------------------
    // Event processing (both modes)
    // -------------------------------------------------------------------------

    /**
     * Process a single event through the callback
     *
     * A handler failure (`false` or a thrown exception) concerns only this event:
     * the attempt counter is incremented, `last_error` is recorded and the loop
     * continues with the next event. The event is retried on a later poll until
     * `attempts` reaches `maxAttempts`, after which it is no longer fetched.
     *
     * Database errors while marking an event as processed propagate as
     * `PDOException` and end the loop (wrapped into `ConsumerException` by consume()).
     *
     * @param array<string, mixed> $event
     * @param callable $callback
     * @param string|null $group Consumer group (null = Point-to-Point)
     * @throws ConsumerException If the failed attempt cannot be recorded
     */
    private function processEvent(
        array $event,
        callable $callback,
        ?string $group,
        DialectCapabilities $capabilities,
    ): void {
        $eventId = (int) $event['id'];

        $metadata = [
            'id' => $eventId,
            'topic' => $event['topic'],
            'created_at' => $event['created_at'],
            'attempts' => (int) $event['attempts'],
            'transport' => 'database',
        ];

        if ($group !== null) {
            $metadata['group'] = $group;
        }

        try {
            $result = $callback($event['payload'], $metadata);
        } catch (\Throwable $e) {
            $this->recordFailedAttempt($eventId, $group, $e->getMessage(), $capabilities);
            return;
        }

        if (!$result) {
            $this->recordFailedAttempt($eventId, $group, 'Handler returned false', $capabilities);
            return;
        }

        $group !== null
            ? ($this->markGroupEventProcessed)($capabilities->subscriptionUpsertSql, $eventId, $group)
            : ($this->markEventProcessed)($eventId);
    }

    /**
     * Record a failed handler attempt (attempts + 1, last_error)
     *
     * If the attempt cannot be recorded, continuing would hand the same event to
     * the handler again without counting it — the maxAttempts bound would no longer
     * hold. The loop therefore ends with a ConsumerException that names both the
     * database error and the handler error.
     *
     * @throws ConsumerException
     */
    private function recordFailedAttempt(
        int $eventId,
        ?string $group,
        string $error,
        DialectCapabilities $capabilities,
    ): void {
        try {
            $group !== null
                ? ($this->incrementGroupAttempts)($capabilities->attemptUpsertSql, $eventId, $group, $error)
                : ($this->incrementEventAttempts)($eventId, $error);
        } catch (PDOException $e) {
            throw new ConsumerException(
                "Failed to record failed attempt for event {$eventId}: {$e->getMessage()} "
                . "(handler error: {$error})",
                previous: $e
            );
        }
    }
}
