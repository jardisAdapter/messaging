<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use DateTimeImmutable;
use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;

/**
 * Stores one event in the events table (MySQL/MariaDB, SQLite) — consumers find it on their next poll.
 */
final class InsertEvent
{
    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
        private readonly DatabaseTransportOptions $options,
    ) {
    }

    /**
     * @return bool Result of the statement (false only when PDO does not throw on errors)
     */
    public function __invoke(string $topic, string $payload): bool
    {
        $stmt = $this->connection->getClient()->prepare(
            "INSERT INTO {$this->options->table} (topic, payload, created_at) VALUES (:topic, :payload, :created_at)"
        );

        return $stmt->execute([
            'topic' => $topic,
            'payload' => $payload,
            'created_at' => (new DateTimeImmutable())->format('Y-m-d H:i:s.u'),
        ]);
    }
}
