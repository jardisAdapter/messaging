<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Tests\Unit\Publisher;

use JardisAdapter\Messaging\Connection\ExternalDatabaseConnection;
use JardisAdapter\Messaging\MessagePublisher;
use JardisAdapter\Messaging\Publisher\DatabasePublisher;
use JardisAdapter\Messaging\Publisher\InMemoryPublisher;
use JardisAdapter\Messaging\Transport\InMemoryTransport;
use JardisSupport\Contract\Messaging\Exception\ConnectionException;
use PDO;
use PHPUnit\Framework\TestCase;

/**
 * DatabasePublisher determines the SQL dialect lazily, on the first publish(): an unsupported PDO driver throws a
 * ConnectionException — a MessageException, so a MessagePublisher falls back to its next layer.
 */
class DatabasePublisherDialectTest extends TestCase
{
    public function testUnknownDriverThrowsConnectionException(): void
    {
        $publisher = new DatabasePublisher(new ExternalDatabaseConnection($this->pdoReporting('oci')));

        $this->expectException(ConnectionException::class);
        $this->expectExceptionMessageMatches("/Unsupported PDO driver 'oci'/");

        $publisher->publish('OrderCreated', '{"id": 1}');
    }

    public function testConstructorDoesNotAskForTheDriver(): void
    {
        $pdo = $this->pdoReporting('oci');

        new DatabasePublisher(new ExternalDatabaseConnection($pdo));

        $this->assertSame(0, $pdo->driverQueries);
    }

    public function testMessagePublisherFallsBackToTheNextLayer(): void
    {
        $transport = new InMemoryTransport();
        $publisher = new MessagePublisher(
            new DatabasePublisher(new ExternalDatabaseConnection($this->pdoReporting('oci'))),
            new InMemoryPublisher($transport),
        );

        $this->assertTrue($publisher->publish('OrderCreated', ['id' => 1]));
        $this->assertSame(1, $transport->getMessageCount('OrderCreated'));
    }

    /**
     * SQLite in-memory PDO that reports the given driver name.
     */
    private function pdoReporting(string $driver): PDO
    {
        return new class ($driver) extends PDO {
            public int $driverQueries = 0;

            public function __construct(private readonly string $driver)
            {
                parent::__construct('sqlite::memory:');
            }

            public function getAttribute(int $attribute): mixed
            {
                if ($attribute === PDO::ATTR_DRIVER_NAME) {
                    $this->driverQueries++;

                    return $this->driver;
                }

                return parent::getAttribute($attribute);
            }
        };
    }
}
