<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use JardisAdapter\Messaging\Data\DatabaseDialect;
use JardisSupport\Contract\Messaging\Exception\ConnectionException;
use PDO;

/**
 * Determines the SQL dialect from the PDO driver.
 *
 * The only place in the package that asks PDO for its driver name.
 */
final class DetectDialect
{
    /**
     * @throws ConnectionException if the PDO driver is not supported by the database transport
     */
    public function __invoke(PDO $pdo): DatabaseDialect
    {
        $driver = $pdo->getAttribute(PDO::ATTR_DRIVER_NAME);
        $dialect = is_string($driver) ? DatabaseDialect::tryFrom($driver) : null;

        if ($dialect === null) {
            $name = is_scalar($driver) ? (string) $driver : get_debug_type($driver);

            throw new ConnectionException(
                "Unsupported PDO driver '{$name}' for the database transport "
                . '(supported: pgsql, mysql, sqlite)'
            );
        }

        return $dialect;
    }
}
