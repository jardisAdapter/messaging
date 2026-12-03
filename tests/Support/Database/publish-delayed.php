<?php

declare(strict_types=1);

/**
 * Publisher process for DatabasePostgresNotifyTest: stores one event after a delay, while the test process waits
 * in DatabaseConsumer::consume().
 *
 * Usage: php publish-delayed.php '<json config>'
 *   config keys: dsn, user, password, table, topic, payload, delayMs, raw (bool)
 *     raw = false → DatabasePublisher::publish() (PostgreSQL: INSERT + pg_notify)
 *     raw = true  → a plain INSERT, no notification
 * Protocol: after the event is committed (autocommit) writes "PUBLISHED <microtime>\n" to stdout, exit 0;
 * any error ends the process with exit code 1 and the message on stderr.
 */

use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnection;
use JardisAdapter\Messaging\Publisher\DatabasePublisher;

require dirname(__DIR__, 3) . '/vendor/autoload.php';

try {
    $config = json_decode($argv[1] ?? '', true, 512, JSON_THROW_ON_ERROR);
    if (!is_array($config)) {
        throw new InvalidArgumentException('config must be a JSON object');
    }

    $connection = new DatabaseConnection($config['dsn'], $config['user'], $config['password']);
    $connection->connect();
    usleep((int) $config['delayMs'] * 1000);

    if ((bool) ($config['raw'] ?? false)) {
        $connection->getClient()
            ->prepare("INSERT INTO {$config['table']} (topic, payload, created_at) VALUES (:t, :p, CURRENT_TIMESTAMP)")
            ->execute(['t' => $config['topic'], 'p' => $config['payload']]);
    } else {
        (new DatabasePublisher($connection, new DatabaseTransportOptions(table: $config['table'])))
            ->publish((string) $config['topic'], (string) $config['payload']);
    }

    fwrite(STDOUT, sprintf("PUBLISHED %.6f\n", microtime(true)));
    exit(0);
} catch (Throwable $e) {
    fwrite(STDERR, $e::class . ': ' . $e->getMessage() . "\n");
    exit(1);
}
