<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Tests\Support\Database;

use PDO;
use RuntimeException;

/**
 * Connection data and schema of the PostgreSQL and MariaDB test services (support/docker-compose.yml).
 */
final class TransportDatabase
{
    private const SQL_DIR = __DIR__ . '/../../../resources/sql/';

    /**
     * @return array{dsn: string, user: string, password: string, schema: string}
     */
    public static function config(string $database): array
    {
        $env = static fn (string $key, string $default): string => $_ENV[$key] ?? (getenv($key) ?: $default);

        if ($database === 'pgsql') {
            return [
                'dsn' => sprintf(
                    'pgsql:host=%s;port=5432;dbname=%s',
                    $env('POSTGRES_HOST', 'postgres'),
                    $env('POSTGRES_DB', 'messaging')
                ),
                'user' => $env('POSTGRES_USER', 'messaging'),
                'password' => $env('POSTGRES_PASSWORD', 'messaging'),
                'schema' => self::SQL_DIR . 'pgsql.sql',
            ];
        }

        return [
            'dsn' => sprintf(
                'mysql:host=%s;port=3306;dbname=%s;charset=utf8mb4',
                $env('MARIADB_HOST', 'mariadb'),
                $env('MARIADB_DATABASE', 'messaging')
            ),
            'user' => $env('MARIADB_USER', 'messaging'),
            'password' => $env('MARIADB_PASSWORD', 'messaging'),
            'schema' => self::SQL_DIR . 'mysql.sql',
        ];
    }

    /**
     * Drops and creates the shipped schema under the given table names.
     */
    public static function createTables(PDO $pdo, string $database, string $events, string $subscriptions): void
    {
        self::dropTables($pdo, $subscriptions, $events);
        $schema = file_get_contents(self::config($database)['schema']);
        if (!is_string($schema)) {
            throw new RuntimeException("schema file for {$database} not readable");
        }
        $pdo->exec(str_replace(
            ['domain_event_subscriptions', 'domain_events'],
            [$subscriptions, $events],
            $schema
        ));
    }

    public static function dropTables(PDO $pdo, string ...$tables): void
    {
        foreach ($tables as $table) {
            $pdo->exec("DROP TABLE IF EXISTS {$table}");
        }
    }
}
