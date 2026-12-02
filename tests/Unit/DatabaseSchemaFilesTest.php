<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Tests\Unit;

use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\ExternalDatabaseConnection;
use JardisAdapter\Messaging\Consumer\DatabaseConsumer;
use JardisAdapter\Messaging\Publisher\DatabasePublisher;
use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * The schema files live under resources/sql/<driver>.sql (driver = PDO driver family:
 * mysql, pgsql, sqlite). The SQLite file runs here against a real in-memory database;
 * the PostgreSQL file is exercised by tests/Integration/Consumer/DatabasePostgresConsumerTest.php.
 */
class DatabaseSchemaFilesTest extends TestCase
{
    private const SQL_DIR = __DIR__ . '/../../resources/sql/';

    /**
     * @return array<string, array{string}>
     */
    public static function driverFiles(): array
    {
        return ['mysql' => ['mysql'], 'pgsql' => ['pgsql'], 'sqlite' => ['sqlite']];
    }

    #[DataProvider('driverFiles')]
    public function testEveryDriverFileDefinesBothTables(string $driver): void
    {
        $sql = file_get_contents(self::SQL_DIR . $driver . '.sql');

        $this->assertIsString($sql);
        $this->assertStringContainsString('CREATE TABLE IF NOT EXISTS domain_events', $sql);
        $this->assertStringContainsString('CREATE TABLE IF NOT EXISTS domain_event_subscriptions', $sql);
    }

    public function testSqliteSchemaIsIdempotentAndCarriesPointToPointAndFanOut(): void
    {
        $pdo = new PDO('sqlite::memory:');
        $pdo->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);
        $sql = file_get_contents(self::SQL_DIR . 'sqlite.sql');
        $this->assertIsString($sql);
        $pdo->exec($sql);
        $pdo->exec($sql);

        $connection = new ExternalDatabaseConnection($pdo);
        $options = new DatabaseTransportOptions(pollingIntervalMs: 0);
        (new DatabasePublisher($connection, $options))->publish('Topic', '{"n":1}');

        $consumer = new DatabaseConsumer($connection, $options);
        $seen = [];
        foreach ([[], ['group' => 'audit']] as $consumeOptions) {
            $consumer->consume('Topic', function (string $message) use (&$seen, $consumer): bool {
                $seen[] = $message;
                $consumer->stop();
                return true;
            }, $consumeOptions);
        }

        $this->assertSame(['{"n":1}', '{"n":1}'], $seen);
        $this->assertNotNull($pdo->query('SELECT processed_at FROM domain_events WHERE id = 1')->fetchColumn());
        $this->assertSame(
            '1',
            (string) $pdo->query('SELECT COUNT(*) FROM domain_event_subscriptions WHERE processed_at IS NOT NULL')->fetchColumn(),
        );
    }
}
