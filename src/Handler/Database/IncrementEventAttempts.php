<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;
use PDO;

/**
 * Records a failed attempt on the event row (Point-to-Point): `attempts` + 1, `last_error`.
 */
final class IncrementEventAttempts
{
    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
        private readonly DatabaseTransportOptions $options,
    ) {
    }

    public function __invoke(int $eventId, string $error): void
    {
        $stmt = $this->connection->getClient()->prepare(
            "UPDATE {$this->options->table} SET attempts = attempts + 1, last_error = :error WHERE id = :id"
        );

        $stmt->bindValue('error', $error);
        $stmt->bindValue('id', $eventId, PDO::PARAM_INT);
        $stmt->execute();
    }
}
