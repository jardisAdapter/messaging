<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Tests\Unit\Handler\Database;

use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\ExternalDatabaseConnection;
use JardisAdapter\Messaging\Consumer\DatabaseConsumer;
use JardisAdapter\Messaging\Data\DatabaseDialect;
use JardisAdapter\Messaging\Handler\Database\DetectDialect;
use JardisSupport\Contract\Messaging\Exception\ConnectionException;
use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

class DetectDialectTest extends TestCase
{
    /**
     * @return array<string, array{0: string, 1: DatabaseDialect}>
     */
    public static function supportedDrivers(): array
    {
        return [
            'pgsql' => ['pgsql', DatabaseDialect::Pgsql],
            'mysql (MySQL/MariaDB)' => ['mysql', DatabaseDialect::Mysql],
            'sqlite' => ['sqlite', DatabaseDialect::Sqlite],
        ];
    }

    #[DataProvider('supportedDrivers')]
    public function testSupportedDriverMapsToDialect(string $driver, DatabaseDialect $expected): void
    {
        $this->assertSame($expected, (new DetectDialect())($this->pdoReporting($driver)));
    }

    public function testRealSqlitePdoIsSqliteDialect(): void
    {
        $this->assertSame(DatabaseDialect::Sqlite, (new DetectDialect())(new PDO('sqlite::memory:')));
    }

    public function testUnknownDriverThrowsConnectionExceptionNamingTheDriver(): void
    {
        $this->expectException(ConnectionException::class);
        $this->expectExceptionMessageMatches("/Unsupported PDO driver 'oci'/");

        (new DetectDialect())($this->pdoReporting('oci'));
    }

    public function testUnknownDriverReachesConsumerAsConnectionException(): void
    {
        $consumer = new DatabaseConsumer(
            new ExternalDatabaseConnection($this->pdoReporting('oci')),
            new DatabaseTransportOptions(pollingIntervalMs: 0),
        );

        $this->expectException(ConnectionException::class);
        $this->expectExceptionMessageMatches("/Unsupported PDO driver 'oci'/");

        $consumer->consume('OrderCreated', static fn (): bool => true);
    }

    public function testConstructorDoesNotAskForTheDriver(): void
    {
        $pdo = $this->pdoReporting('oci');

        new DatabaseConsumer(new ExternalDatabaseConnection($pdo));

        $this->assertSame(0, $pdo->driverQueries);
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
