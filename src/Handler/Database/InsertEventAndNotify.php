<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use Closure;
use DateTimeImmutable;
use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;

/**
 * Stores one event and notifies the consumers waiting on its topic (PostgreSQL) — in ONE statement.
 *
 * The INSERT and `pg_notify` run as one statement (data-modifying CTE), so there is no event without its
 * notification and no notification without its event. PostgreSQL delivers the notification with the COMMIT
 * of the writer's transaction: inside an open transaction of the caller, neither the event nor the
 * notification is visible before the COMMIT, and after a ROLLBACK there is neither. The payload of the
 * notification is the event id; consumers only use the notification to wake up.
 */
final class InsertEventAndNotify
{
    /**
     * @param Closure(string): string $buildNotifyChannel Notification channel of a topic
     */
    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
        private readonly DatabaseTransportOptions $options,
        private readonly Closure $buildNotifyChannel,
    ) {
    }

    /**
     * @return bool Result of the statement (false only when PDO does not throw on errors)
     */
    public function __invoke(string $topic, string $payload): bool
    {
        $stmt = $this->connection->getClient()->prepare(
            "WITH inserted AS ("
            . "INSERT INTO {$this->options->table} (topic, payload, created_at) "
            . "VALUES (:topic, :payload, :created_at) RETURNING id"
            . ") SELECT pg_notify(:channel, CAST(id AS text)) FROM inserted"
        );

        return $stmt->execute([
            'topic' => $topic,
            'payload' => $payload,
            'created_at' => (new DateTimeImmutable())->format('Y-m-d H:i:s.u'),
            'channel' => ($this->buildNotifyChannel)($topic),
        ]);
    }
}
