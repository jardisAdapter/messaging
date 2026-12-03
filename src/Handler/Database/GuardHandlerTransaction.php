<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use Closure;
use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;

/**
 * Runs the handler call without a transaction of the worker (session lock, option `handlerInTransaction` off).
 *
 * The handler may open and end its own transaction. A transaction it leaves open — none was open before,
 * one is open after — is rolled back (its writes are gone) and the outcome is a failed attempt, so the
 * outcome is booked in autocommit and the session lock can be released. A transaction that was already
 * open before the handler (the caller's) is left as it is.
 */
final class GuardHandlerTransaction
{
    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
    ) {
    }

    /**
     * @param Closure(): ?string $handler Calls the handler; returns its error message, null on success
     * @return string|null Error message of the failed attempt, null on success
     */
    public function __invoke(Closure $handler): ?string
    {
        $pdo = $this->connection->getClient();
        $openBefore = $pdo->inTransaction();

        $error = $handler();

        if ($openBefore || !$pdo->inTransaction()) {
            return $error;
        }

        $pdo->rollBack();

        return 'Handler left its transaction open; rolled back' . ($error !== null ? ": {$error}" : '');
    }
}
