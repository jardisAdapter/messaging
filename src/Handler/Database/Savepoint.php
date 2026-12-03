<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;

/**
 * Runs one savepoint statement on the handler savepoint of the worker transaction.
 *
 * The three statements are the same in PostgreSQL and MySQL/MariaDB; the name is constant
 * because there is exactly one handler savepoint per worker transaction.
 */
final class Savepoint
{
    public const NAME = 'jardis_messaging_handler';

    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
    ) {
    }

    /**
     * @param 'SAVEPOINT'|'ROLLBACK TO SAVEPOINT'|'RELEASE SAVEPOINT' $statement
     */
    public function __invoke(string $statement): void
    {
        $this->connection->getClient()->exec($statement . ' ' . self::NAME);
    }
}
