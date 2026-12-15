<?php

declare(strict_types=1);

require __DIR__ . '/vendor/autoload.php';

use Composer\InstalledVersions;
use Illuminate\Config\Repository as ConfigRepository;
use Illuminate\Container\Container;
use Illuminate\Filesystem\Filesystem;
use Illuminate\Filesystem\FilesystemManager;
use Illuminate\Http\Request;
use Illuminate\Http\UploadedFile;
use Illuminate\Support\Arr;
use Illuminate\Support\Facades\Facade;
use Pion\Laravel\ChunkUpload\Commands\ClearChunksCommand;
use Pion\Laravel\ChunkUpload\Config\AbstractConfig;
use Pion\Laravel\ChunkUpload\Config\FileConfig;
use Pion\Laravel\ChunkUpload\Handler\ChunksInRequestSimpleUploadHandler;
use Pion\Laravel\ChunkUpload\Handler\ChunksInRequestUploadHandler;
use Pion\Laravel\ChunkUpload\Handler\ContentRangeUploadHandler;
use Pion\Laravel\ChunkUpload\Handler\DropZoneUploadHandler;
use Pion\Laravel\ChunkUpload\Handler\FlowJSUploadHandler;
use Pion\Laravel\ChunkUpload\Handler\HandlerFactory;
use Pion\Laravel\ChunkUpload\Handler\NgFileUploadHandler;
use Pion\Laravel\ChunkUpload\Handler\ResumableJSUploadHandler;
use Pion\Laravel\ChunkUpload\Handler\SingleUploadHandler;
use Pion\Laravel\ChunkUpload\Receiver\FileReceiver;
use Pion\Laravel\ChunkUpload\Storage\ChunkStorage;
use Symfony\Component\Console\Tester\CommandTester;

if (!function_exists('session')) {
    function session(): mixed
    {
        return Container::getInstance()->make('session');
    }
}

$root = dirname(__DIR__, 2);
$casesDir = $root . '/conformance/cases';
$fixturesDir = $root . '/conformance/fixtures';
$vendorPkgDir = __DIR__ . '/vendor/pion/laravel-chunk-upload';

if (!is_dir($fixturesDir)) {
    mkdir($fixturesDir, 0777, true);
}

// Clear CHUNK_UPLOAD_* env vars so config defaults are pure.
foreach (array_keys($_ENV) as $key) {
    if (str_starts_with((string) $key, 'CHUNK_UPLOAD_')) {
        unset($_ENV[$key]);
        putenv($key);
    }
}
foreach (array_keys($_SERVER) as $key) {
    if (str_starts_with((string) $key, 'CHUNK_UPLOAD_')) {
        unset($_SERVER[$key]);
    }
}

$shortClass = static function (string $fqcn): string {
    $parts = explode('\\', $fqcn);
    return end($parts);
};

$handlerClassMap = [
    'ContentRangeUploadHandler' => ContentRangeUploadHandler::class,
    'ChunksInRequestUploadHandler' => ChunksInRequestUploadHandler::class,
    'FlowJSUploadHandler' => FlowJSUploadHandler::class,
    'ResumableJSUploadHandler' => ResumableJSUploadHandler::class,
    'DropZoneUploadHandler' => DropZoneUploadHandler::class,
    'ChunksInRequestSimpleUploadHandler' => ChunksInRequestSimpleUploadHandler::class,
    'NgFileUploadHandler' => NgFileUploadHandler::class,
    'SingleUploadHandler' => SingleUploadHandler::class,
];

$defaultHandlers = HandlerFactory::getHandlers();

$writeJson = static function (string $path, array $data): void {
    file_put_contents(
        $path,
        json_encode($data, JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE) . "\n"
    );
};

$makeFakeSession = static function (bool $started, string $sessionId): object {
    $driver = new class ($started, $sessionId) {
        public function __construct(private bool $started, private string $id) {}
        public function isStarted(): bool { return $this->started; }
        public function getId(): string { return $this->id; }
    };
    return new class ($driver) {
        public function __construct(private object $driver) {}
        public function getDefaultDriver(): string { return 'array'; }
        public function getDrivers(): array { return ['array' => $this->driver]; }
        public function getId(): string { return $this->driver->getId(); }
    };
};

$setupApp = static function (string $diskRoot, array $chunkConfigOverrides = [], bool $sessionStarted = false, string $sessionId = ''): array {
    $app = new class extends Container {
        public function runningUnitTests(): bool { return true; }
        public function environment(...$environments): bool|string {
            if (empty($environments)) {
                return 'testing';
            }
            return in_array('testing', $environments, true);
        }
    };
    Container::setInstance($app);
    $app->instance('app', $app);
    $app->instance('files', new Filesystem());

    $defaults = require __DIR__ . '/vendor/pion/laravel-chunk-upload/config/chunk-upload.php';
    $merged = array_replace_recursive($defaults, $chunkConfigOverrides);

    $app->instance('config', new ConfigRepository([
        'filesystems.default' => 'chunk-test',
        'filesystems.disks.chunk-test' => [
            'driver' => 'local',
            'root' => $diskRoot,
        ],
        'chunk-upload' => $merged,
    ]));

    $driver = new class ($sessionStarted, $sessionId) {
        public function __construct(private bool $started, private string $id) {}
        public function isStarted(): bool { return $this->started; }
        public function getId(): string { return $this->id; }
    };
    $sessionManager = new class ($driver) {
        public function __construct(private object $driver) {}
        public function getDefaultDriver(): string { return 'array'; }
        public function getDrivers(): array { return ['array' => $this->driver]; }
        public function getId(): string { return $this->driver->getId(); }
    };
    $app->instance('session', $sessionManager);

    Facade::clearResolvedInstances();
    Facade::setFacadeApplication($app);

    $fsManager = new FilesystemManager($app);
    $app->instance('filesystem', $fsManager);

    $config = new FileConfig();
    $app->instance(AbstractConfig::class, $config);

    $storage = new ChunkStorage($fsManager->disk('chunk-test'), $config);
    $app->instance(ChunkStorage::class, $storage);

    return [$app, $config, $storage];
};

$makeRequest = static function (array $headers, array $params, array $query = [], string $remoteAddr = '127.0.0.1', array $files = []): Request {
    $server = ['REMOTE_ADDR' => $remoteAddr];
    foreach ($headers as $name => $value) {
        $serverKey = 'HTTP_' . strtoupper(str_replace('-', '_', (string) $name));
        $server[$serverKey] = $value;
    }
    $uri = '/upload';
    if (!empty($query)) {
        $uri .= '?' . http_build_query($query);
    }
    return Request::create($uri, 'POST', $params, [], $files, $server);
};

$tmpRoot = sys_get_temp_dir() . '/chunk-upload-conformance-' . getmypid();
$fs = new Filesystem();
$fs->deleteDirectory($tmpRoot);
$fs->makeDirectory($tmpRoot, 0755, true);

try {
    $fileCounts = [];

    // -----------------------------------------------------------------------
    // 1. config-defaults.json
    // -----------------------------------------------------------------------
    $defaultConfig = require $vendorPkgDir . '/config/chunk-upload.php';
    $configInput = json_decode((string) file_get_contents($casesDir . '/config-defaults.json'), true, 512, JSON_THROW_ON_ERROR);
    $configOut = [];

    foreach ($configInput['cases'] as $case) {
        $id = $case['id'];
        if ($case['kind'] === 'config_key') {
            $configOut[] = [
                'id' => $id,
                'path' => $case['path'],
                'default' => Arr::get($defaultConfig, $case['path']),
            ];
        } elseif ($case['kind'] === 'factory_default_handlers') {
            $configOut[] = [
                'id' => $id,
                'handlers' => array_map($shortClass, $defaultHandlers),
            ];
        } elseif ($case['kind'] === 'command_meta') {
            $cmd = new ClearChunksCommand();
            $configOut[] = [
                'id' => $id,
                'name' => $cmd->getName(),
                'description' => $cmd->getDescription(),
            ];
        }
    }
    $writeJson($fixturesDir . '/config-defaults.json', ['schema' => 1, 'cases' => $configOut]);
    $fileCounts['config-defaults.json'] = count($configOut);

    // -----------------------------------------------------------------------
    // 2. handler-detection.json
    // -----------------------------------------------------------------------
    $detectInput = json_decode((string) file_get_contents($casesDir . '/handler-detection.json'), true, 512, JSON_THROW_ON_ERROR);
    $detectOut = [];

    foreach ($detectInput['cases'] as $case) {
        HandlerFactory::setHandlers($defaultHandlers);
        if (!empty($case['override'])) {
            HandlerFactory::setHandlers(array_map(static fn (string $n): string => $handlerClassMap[$n], $case['override']));
        }
        $fallback = isset($case['fallback']) ? $handlerClassMap[$case['fallback']] : null;
        $req = $makeRequest($case['headers'] ?? [], $case['params'] ?? [], $case['query'] ?? []);

        try {
            $cls = HandlerFactory::classFromRequest($req, $fallback);
            $detectOut[] = [
                'id' => $case['id'],
                'handler' => $shortClass($cls),
                'error' => null,
            ];
        } catch (\Throwable $e) {
            $detectOut[] = [
                'id' => $case['id'],
                'handler' => null,
                'error' => [
                    'class' => $shortClass(get_class($e)),
                    'message' => $e->getMessage(),
                    'code' => $e->getCode(),
                ],
            ];
        }
    }
    HandlerFactory::setHandlers($defaultHandlers);
    $writeJson($fixturesDir . '/handler-detection.json', ['schema' => 1, 'cases' => $detectOut]);
    $fileCounts['handler-detection.json'] = count($detectOut);

    // -----------------------------------------------------------------------
    // 3. handler-behavior.json
    // -----------------------------------------------------------------------
    $behaviorInput = json_decode((string) file_get_contents($casesDir . '/handler-behavior.json'), true, 512, JSON_THROW_ON_ERROR);
    $behaviorOut = [];

    foreach ($behaviorInput['cases'] as $case) {
        $useSession = $case['use_session'] ?? false;
        $useBrowser = $case['use_browser'] ?? false;
        $sessionStarted = $case['session_started'] ?? false;
        $sessionId = $case['session_id'] ?? '';

        [, $config] = $setupApp($tmpRoot, [
            'chunk' => [
                'name' => [
                    'use' => [
                        'session' => $useSession,
                        'browser' => $useBrowser,
                    ],
                ],
            ],
        ], $sessionStarted, $sessionId);

        $tmpFile = $tmpRoot . '/dummy-' . md5($case['id']) . '.bin';
        file_put_contents($tmpFile, 'x');
        $uploaded = new UploadedFile($tmpFile, $case['filename'], 'application/octet-stream', null, true);

        $req = $makeRequest(
            $case['headers'] ?? [],
            $case['params'] ?? [],
            $case['query'] ?? [],
            $case['remote_addr'] ?? '127.0.0.1',
            ['file' => $uploaded]
        );

        $cls = $handlerClassMap[$case['handler']];
        $handler = new $cls($req, $uploaded, $config);

        $row = [
            'id' => $case['id'],
            'handler' => $case['handler'],
            'is_first_chunk' => (bool) $handler->isFirstChunk(),
            'is_last_chunk' => (bool) $handler->isLastChunk(),
            'is_chunked_upload' => (bool) $handler->isChunkedUpload(),
            'percentage_done' => (int) $handler->getPercentageDone(),
            'requires_final_chunk_on_last_chunk' => $handler->requiresFinalChunkOnLastChunk(),
            'chunk_file_name' => $handler->getChunkFileName(),
        ];

        if ($handler instanceof ContentRangeUploadHandler) {
            $row['bytes_start'] = (int) $handler->getBytesStart();
            $row['bytes_end'] = (int) $handler->getBytesEnd();
            $row['bytes_total'] = (int) $handler->getBytesTotal();
        }
        if ($handler instanceof ChunksInRequestUploadHandler) {
            $cur = $handler->getCurrentChunk();
            $tot = $handler->getTotalChunks();
            $row['current_chunk'] = $cur === null ? null : (int) $cur;
            $row['total_chunks'] = $tot === null ? null : (int) $tot;
        }

        $behaviorOut[] = $row;
    }
    $writeJson($fixturesDir . '/handler-behavior.json', ['schema' => 1, 'cases' => $behaviorOut]);
    $fileCounts['handler-behavior.json'] = count($behaviorOut);

    // -----------------------------------------------------------------------
    // 4. save-flows.json
    // -----------------------------------------------------------------------
    $saveInput = json_decode((string) file_get_contents($casesDir . '/save-flows.json'), true, 512, JSON_THROW_ON_ERROR);
    $saveOut = [];

    foreach ($saveInput['cases'] as $case) {
        $caseDir = $tmpRoot . '/save-' . md5($case['id']);
        $fs->deleteDirectory($caseDir);
        $fs->makeDirectory($caseDir, 0755, true);

        [, $config, $storage] = $setupApp($caseDir, [
            'storage' => ['disk' => 'chunk-test', 'chunks' => 'chunks'],
            'chunk' => ['name' => ['use' => ['session' => false, 'browser' => false]]],
        ]);

        if ($case['kind'] === 'missing_file') {
            $req = $makeRequest([], []);
            $receiver = new FileReceiver('file', $req, HandlerFactory::classFromRequest($req), $storage, $config);
            $saveOut[] = [
                'id' => $case['id'],
                'is_uploaded' => $receiver->isUploaded(),
                'receive_returned_false' => $receiver->receive() === false,
            ];
            continue;
        }

        $stepsOut = [];
        $finalContent = null;
        foreach ($case['steps'] as $idx => $step) {
            $tmpUpload = $caseDir . '/upload-' . $idx . '.tmp';
            file_put_contents($tmpUpload, $step['body']);
            $uploaded = new UploadedFile($tmpUpload, $case['filename'], 'text/plain', null, true);

            $req = $makeRequest($step['headers'] ?? [], $step['params'] ?? [], [], '127.0.0.1', ['file' => $uploaded]);
            $handlerClass = HandlerFactory::classFromRequest($req);
            $receiver = new FileReceiver('file', $req, $handlerClass, $storage, $config);
            $save = $receiver->receive();

            $stepResult = [
                'handler' => $shortClass($handlerClass),
                'is_finished' => (bool) $save->isFinished(),
                'is_valid' => (bool) $save->isValid(),
                'percentage_done' => (int) $save->handler()->getPercentageDone(),
            ];
            if ($save->isFinished()) {
                $file = $save->getFile();
                $finalContent = file_get_contents($file->getPathname());
                $stepResult['client_original_name'] = $file->getClientOriginalName();
                $stepResult['final_size'] = strlen((string) $finalContent);
            }
            $stepsOut[] = $stepResult;
        }

        $saveOut[] = [
            'id' => $case['id'],
            'steps' => $stepsOut,
            'final_content' => $finalContent,
        ];
    }
    $writeJson($fixturesDir . '/save-flows.json', ['schema' => 1, 'cases' => $saveOut]);
    $fileCounts['save-flows.json'] = count($saveOut);

    // -----------------------------------------------------------------------
    // 5. storage-and-clear.json
    // -----------------------------------------------------------------------
    $storageInput = json_decode((string) file_get_contents($casesDir . '/storage-and-clear.json'), true, 512, JSON_THROW_ON_ERROR);
    $storageOut = [];

    $listTree = null;
    $listTree = static function (string $dir, string $prefix = '') use (&$listTree): array {
        $entries = array_values(array_diff(scandir($dir) ?: [], ['.', '..']));
        sort($entries);
        $tree = [];
        foreach ($entries as $entry) {
            $full = $dir . '/' . $entry;
            $rel = $prefix === '' ? $entry : $prefix . '/' . $entry;
            if (is_dir($full)) {
                $tree[] = $rel . '/';
                $tree = array_merge($tree, $listTree($full, $rel));
            } else {
                $tree[] = $rel;
            }
        }
        return $tree;
    };

    foreach ($storageInput['cases'] as $case) {
        $caseDir = $tmpRoot . '/storage-' . md5($case['id']);
        $fs->deleteDirectory($caseDir);
        $fs->makeDirectory($caseDir, 0755, true);

        if ($case['kind'] === 'storage_paths') {
            [, , $storage] = $setupApp($caseDir, [
                'storage' => ['disk' => 'chunk-test', 'chunks' => 'chunks'],
            ]);
            $storageOut[] = [
                'id' => $case['id'],
                'file_id' => $case['file_id'],
                'directory' => $storage->directoryForFile($case['file_id']),
                'merged_file_path' => $storage->mergedFilePathForFile($case['file_id']),
            ];
            continue;
        }

        if ($case['kind'] === 'clear_command') {
            [$app] = $setupApp($caseDir, [
                'storage' => ['disk' => 'chunk-test', 'chunks' => 'chunks'],
                'clear' => [
                    'timestamp' => $case['clear_timestamp'],
                    'schedule' => ['enabled' => false],
                ],
            ]);

            $fs->makeDirectory($caseDir . '/chunks', 0755, true);
            $now = time();
            foreach ($case['entries'] as $entry) {
                $abs = $caseDir . '/' . $entry['path'];
                if (!empty($entry['dir'])) {
                    $fs->makeDirectory($abs, 0755, true);
                    continue;
                }
                $parent = dirname($abs);
                if (!is_dir($parent)) {
                    $fs->makeDirectory($parent, 0755, true);
                }
                file_put_contents($abs, $entry['path']);
                touch($abs, $now - (int) $entry['age_seconds']);
            }

            $command = new ClearChunksCommand();
            $command->setLaravel($app);
            $tester = new CommandTester($command);
            $exitCode = $tester->execute([]);

            $storageOut[] = [
                'id' => $case['id'],
                'exit_code' => $exitCode,
                'output' => trim($tester->getDisplay()),
                'remaining_tree' => $listTree($caseDir),
            ];
        }
    }
    $writeJson($fixturesDir . '/storage-and-clear.json', ['schema' => 1, 'cases' => $storageOut]);
    $fileCounts['storage-and-clear.json'] = count($storageOut);

    // -----------------------------------------------------------------------
    // 6. manifest.json
    // -----------------------------------------------------------------------
    $packages = [];
    foreach ([
        'pion/laravel-chunk-upload',
        'illuminate/config',
        'illuminate/console',
        'illuminate/container',
        'illuminate/filesystem',
        'illuminate/http',
        'illuminate/session',
        'illuminate/support',
        'league/flysystem',
        'league/flysystem-local',
        'symfony/console',
        'symfony/http-foundation',
    ] as $pkg) {
        if (InstalledVersions::isInstalled($pkg)) {
            $packages[$pkg] = InstalledVersions::getPrettyVersion($pkg);
        }
    }
    ksort($packages);

    $totalCases = array_sum($fileCounts);
    $writeJson($fixturesDir . '/manifest.json', [
        'format_version' => 1,
        'generator' => 'conformance/php/generate.php',
        'php' => PHP_VERSION,
        'packages' => $packages,
        'files' => $fileCounts,
        'total_cases' => $totalCases,
    ]);

    fwrite(STDOUT, "Generated $totalCases fixtures across " . count($fileCounts) . " files.\n");
} finally {
    $fs->deleteDirectory($tmpRoot);
    Facade::clearResolvedInstances();
    Facade::setFacadeApplication(null);
    Container::setInstance(null);
}
