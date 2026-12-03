<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use Closure;
use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;
use PDOException;

/**
 * Runs the handler call in a savepoint of the worker transaction (`handlerInTransaction`).
 *
 * - Handler failed (error message): `ROLLBACK TO SAVEPOINT` — the handler's writes are gone and the
 *   transaction is usable again, so the failed attempt can be counted afterwards.
 * - Handler succeeded: `RELEASE SAVEPOINT`. On PostgreSQL this fails when the handler left the
 *   transaction aborted (e.g. swallowed a PDOException and returned true, SQLSTATE 25P02); then
 *   `ROLLBACK TO SAVEPOINT` and the outcome is a failed attempt.
 * - Transaction lost (the handler called commit()/rollBack(), or MariaDB committed implicitly on
 *   DDL): no savepoint statement; the outcome is booked in autocommit, a statement of its own.
 *   A successful handler is then marked processed although its lock is gone (at-least-once).
 */
final class IsolateHandler
{
    /**
     * @param Closure('SAVEPOINT'|'ROLLBACK TO SAVEPOINT'|'RELEASE SAVEPOINT'): void $savepoint
     */
    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
        private readonly Closure $savepoint,
    ) {
    }

    /**
     * @param Closure(): ?string $handler Calls the handler; returns its error message, null on success
     * @return string|null Error message of the failed attempt, null on success
     */
    public function __invoke(Closure $handler): ?string
    {
        ($this->savepoint)('SAVEPOINT');

        $error = $handler();

        if (!$this->connection->getClient()->inTransaction()) {
            return $error;
        }

        if ($error !== null) {
            ($this->savepoint)('ROLLBACK TO SAVEPOINT');
            return $error;
        }

        try {
            ($this->savepoint)('RELEASE SAVEPOINT');
        } catch (PDOException $e) {
            ($this->savepoint)('ROLLBACK TO SAVEPOINT');
            return "Handler left the transaction unusable: {$e->getMessage()}";
        }

        return null;
    }
}
