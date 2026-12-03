<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Tests\Support\Database;

use Closure;
use PDO;
use Throwable;

/**
 * Local stand-in for jardissupport/repository RunInTransaction (src/Handler/Transaction/RunInTransaction.php:63-71),
 * on a raw PDO — the package is no dependency of messaging (D16).
 *
 * Open transaction → the work runs in a savepoint: success releases it, a throw rolls back to it, releases it
 * and rethrows. No open transaction → own transaction: commit on success, rollback on a throw.
 */
final class FakeRunInTransaction
{
    public function __construct(
        private readonly PDO $pdo,
    ) {
    }

    /**
     * @param Closure(): mixed $work
     */
    public function __invoke(string $savepoint, Closure $work): mixed
    {
        if ($this->pdo->inTransaction()) {
            $this->pdo->exec("SAVEPOINT {$savepoint}");
            try {
                $result = $work();
            } catch (Throwable $cause) {
                $this->pdo->exec("ROLLBACK TO SAVEPOINT {$savepoint}");
                $this->pdo->exec("RELEASE SAVEPOINT {$savepoint}");
                throw $cause;
            }
            $this->pdo->exec("RELEASE SAVEPOINT {$savepoint}");

            return $result;
        }

        $this->pdo->beginTransaction();
        try {
            $result = $work();
            $this->pdo->commit();
        } catch (Throwable $cause) {
            if ($this->pdo->inTransaction()) {
                $this->pdo->rollBack();
            }
            throw $cause;
        }

        return $result;
    }
}
