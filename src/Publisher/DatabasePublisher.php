<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Publisher;

use Closure;
use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;
use JardisAdapter\Messaging\Data\DatabaseDialect;
use JardisAdapter\Messaging\Data\DialectCapabilities;
use JardisAdapter\Messaging\Handler\Database\DetectDialect;
use JardisAdapter\Messaging\Handler\Database\SelectDialectStrategy;
use JardisSupport\Contract\Connection\ConnectionInterface;
use JardisSupport\Contract\Messaging\Exception\ConnectionException;
use JardisSupport\Contract\Messaging\Exception\PublishException;
use JardisSupport\Contract\Messaging\PublisherInterface;
use PDO;
use PDOException;

/**
 * Database message publisher
 *
 * Stores messages in a database table using PDO.
 * Implements the Transactional Outbox pattern — messages are persisted
 * in the same database as the domain data, eliminating the need
 * for an external message broker.
 *
 * On PostgreSQL the event is stored and the waiting consumers of its topic are notified (`pg_notify`) in one
 * statement; the notification goes out with the COMMIT of the writer's transaction. On MySQL/MariaDB and
 * SQLite the event is stored only; consumers find it by polling.
 *
 * Orchestrator: the SQL lives in the closures under Handler/Database. The SQL dialect is determined once, on the
 * first publish() — an unsupported PDO driver throws a ConnectionException there (a MessagePublisher then tries
 * its next layer), never in the constructor.
 */
class DatabasePublisher implements PublisherInterface
{
    private ?DialectCapabilities $capabilities = null;

    /** @var Closure(PDO): DatabaseDialect */
    private readonly Closure $detectDialect;
    /** @var Closure(DatabaseDialect): DialectCapabilities */
    private readonly Closure $selectDialectStrategy;

    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
        private readonly DatabaseTransportOptions $options = new DatabaseTransportOptions(),
    ) {
        $this->detectDialect = (new DetectDialect())->__invoke(...);
        $this->selectDialectStrategy = (new SelectDialectStrategy($connection, $options))->__invoke(...);
    }

    /**
     * @inheritDoc
     * @throws ConnectionException if the connection fails or its PDO driver is not supported
     * @throws PublishException if the database rejects the event
     */
    public function publish(string $topic, string $message, array $options = []): bool
    {
        if (!$this->connection->isConnected()) {
            $this->connection->connect();
        }

        $capabilities = $this->capabilities ??= ($this->selectDialectStrategy)(
            ($this->detectDialect)($this->connection->getClient()),
        );

        try {
            return ($capabilities->notify)($topic, $message);
        } catch (PDOException $e) {
            throw new PublishException(
                "Failed to publish message to database: {$e->getMessage()}",
                previous: $e
            );
        }
    }

    public function getConnection(): ConnectionInterface
    {
        return $this->connection;
    }
}
