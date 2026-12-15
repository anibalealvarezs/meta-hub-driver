<?php

namespace Anibalealvarezs\MetaHubDriver\Drivers;

use Anibalealvarezs\ApiDriverCore\Enums\AssetCategory;
use Anibalealvarezs\ApiDriverCore\Enums\FunnelRole;
use Anibalealvarezs\ApiDriverCore\Enums\FunnelStage;
use Anibalealvarezs\ApiDriverCore\Enums\InstanceTier;
use Anibalealvarezs\ApiDriverCore\Interfaces\AuthProviderInterface;
use Anibalealvarezs\ApiDriverCore\Interfaces\CanonicalMetricDictionaryProviderInterface;
use Anibalealvarezs\ApiDriverCore\Interfaces\ChanneledAccountableInterface;
use Anibalealvarezs\ApiDriverCore\Interfaces\FunnelCapabilityProviderInterface;
use Anibalealvarezs\ApiDriverCore\Interfaces\SyncDriverInterface;
use Anibalealvarezs\ApiDriverCore\Traits\SyncDriverTrait;
use Anibalealvarezs\MetaHubDriver\Traits\MetaSyncDriverTrait;
use Anibalealvarezs\MetaHubDriver\Enums\MetaEntityType;
use Anibalealvarezs\FacebookGraphApi\FacebookGraphApi;
use Anibalealvarezs\ApiDriverCore\Helpers\FieldsNormalizerHelper;
use Anibalealvarezs\ApiDriverCore\Conversions\UniversalEntityConverter;
use Anibalealvarezs\ApiDriverCore\Conversions\UniversalMetricConverter;
use Anibalealvarezs\ApiSkeleton\Classes\Exceptions\PermanentAuthenticationException;
use Psr\Log\LoggerInterface;
use Symfony\Component\HttpFoundation\Response;
use DateTime;
use Exception;

class FacebookLeadsDriver implements SyncDriverInterface, ChanneledAccountableInterface, CanonicalMetricDictionaryProviderInterface, FunnelCapabilityProviderInterface
{
    use SyncDriverTrait, MetaSyncDriverTrait {
        MetaSyncDriverTrait::storeCredentials insteadof SyncDriverTrait;
        MetaSyncDriverTrait::getEnvMapping insteadof SyncDriverTrait;
        MetaSyncDriverTrait::getCommonConfigKey insteadof SyncDriverTrait;
        MetaSyncDriverTrait::getUpdatableCredentials insteadof SyncDriverTrait;
        MetaSyncDriverTrait::getProviderLabel insteadof SyncDriverTrait;
        MetaSyncDriverTrait::getProviderName insteadof SyncDriverTrait;
        MetaSyncDriverTrait::reset insteadof SyncDriverTrait;
        MetaSyncDriverTrait::getDateFilterMapping insteadof SyncDriverTrait;
    }

    private ?AuthProviderInterface $authProvider;
    private ?LoggerInterface $logger;
    /** @var callable|null */
    private $dataProcessor = null;
    private const int DEFAULT_MAX_WORKERS = 1;

    public function __construct(?AuthProviderInterface $authProvider = null, ?LoggerInterface $logger = null)
    {
        $this->authProvider = $authProvider;
        $this->logger = $logger;
    }

    public static function getCanonicalMetricDictionary(): array
    {
        return [
            'leads_submitted'  => 'leads_submitted',
            'leads_paid'       => 'leads_paid',
            'leads_organic'    => 'leads_organic',
            'leads_with_email' => 'leads_with_email',
        ];
    }

    public static function getFunnelRoles(): array
    {
        return [FunnelRole::LEAD_CAPTURE];
    }

    public static function getFunnelStageSignals(): array
    {
        return [
            FunnelStage::MOFU->value => [
                'metrics' => ['leads_organic'],
                'attribution_type' => 'source_of_truth',
            ],
            FunnelStage::BOFU->value => [
                'metrics' => ['leads_submitted', 'leads_paid', 'leads_with_email'],
                'primary_metric' => 'leads_submitted',
                'attribution_type' => 'source_of_truth',
            ],
        ];
    }

    public static function supportsObjectiveSplitting(): bool
    {
        return false;
    }

    public static function getIdentityBridgeCapabilities(): array
    {
        return [
            'participates_in_journeys' => true,
            'identity_keys' => ['email_hash', 'ad_id', 'campaign_id', 'form_id'],
            'role' => 'conversion',
        ];
    }

    public static function getPlatformEntityIdField(): string
    {
        return 'facebook_page_id';
    }

    public static function getPublicResources(): array
    {
        return ['customers' => 'fb_leads'];
    }

    public static function getChannelLabel(): string
    {
        return 'FacebookLeads';
    }

    public static function getChannelIcon(): string
    {
        return 'L';
    }

    public static function getRoutes(): array
    {
        return [];
    }

    public static function getRateLimitWhitelist(): array
    {
        return [];
    }

    public function getChannel(): string
    {
        return 'facebook_leads';
    }

    public static function getChanneledAccountPlatformId(array $asset, ?string $key = null): string
    {
        return isset($asset['id']) ? FieldsNormalizerHelper::getCleanString($asset['id']) : '';
    }

    public static function getChanneledAccountPlatformCreatedAt(array $asset, ?string $key = null): string
    {
        return isset($asset['created_time']) ? FieldsNormalizerHelper::getCleanString($asset['created_time']) : '';
    }

    public static function getChanneledAccountName(array $asset, ?string $key = null): string
    {
        return isset($asset['title']) ? FieldsNormalizerHelper::getCleanString($asset['title']) : '';
    }

    public static function getChanneledAccountType(): string
    {
        return 'facebook_page';
    }

    public static function getChanneledAccountData(array $asset, ?string $key = null): array
    {
        return isset($asset['data']) ? FieldsNormalizerHelper::getCleanArray($asset['data']) : [];
    }

    public function fetchAvailableAssets(bool $throwOnError = false): array
    {
        if (!$this->authProvider || !$this->authProvider->hasCredentials()) {
            return [];
        }

        try {
            $api = $this->getApi();
            $userId = $api->getUserId();

            $pagesData = $api->getPages(
                userId: $userId,
                fields: 'id,name,link,website,created_time'
            );

            $assets = ['pages' => []];

            if (!empty($pagesData['data'])) {
                foreach ($pagesData['data'] as $page) {
                    $assets['pages'][] = [
                        'id'           => $page['id'],
                        'title'        => $page['name'],
                        'hostname'     => $page['website'] ?? null,
                        'url'          => $page['link'] ?? null,
                        'link'         => $page['link'] ?? null,
                        'created_time' => $page['created_time'] ?? null,
                        'data'         => $page,
                    ];
                }
            }

            return $assets;
        } catch (Exception $e) {
            $this->logger?->error("FacebookLeadsDriver: Error fetching available assets: " . $e->getMessage());
            if ($throwOnError) {
                throw $e;
            }

            return [];
        }
    }

    public function updateConfiguration(array $newData, array $currentConfig): array
    {
        $selectedPages = $newData['assets']['pages'] ?? $newData['pages'] ?? [];
        if (!isset($currentConfig['channels']['facebook_leads'])) {
            $currentConfig['channels']['facebook_leads'] = [];
        }

        $chanCfg = &$currentConfig['channels']['facebook_leads'];
        foreach (['enabled', 'type', 'granular_sync', 'cache_history_range', 'cron_time', 'sync_paused_assets'] as $key) {
            if (array_key_exists($key, $newData)) {
                $chanCfg[$key] = $key === 'enabled' || $key === 'granular_sync'
                    ? filter_var($newData[$key], FILTER_VALIDATE_BOOLEAN)
                    : $newData[$key];
            }
        }

        $newPagesList = [];
        foreach ($selectedPages as $pData) {
            $newPagesList[] = [
                'id'           => $pData['id'],
                'title'        => $pData['title'] ?? null,
                'hostname'     => $pData['hostname'] ?? null,
                'url'          => $pData['url'] ?? null,
                'link'         => $pData['link'] ?? null,
                'created_time' => $pData['created_time'] ?? null,
                'data'         => $pData['data'] ?? [],
                'enabled'      => filter_var($pData['enabled'] ?? true, FILTER_VALIDATE_BOOLEAN),
            ];
        }
        $chanCfg['pages'] = $newPagesList;

        return $currentConfig;
    }

    public function sync(
        DateTime  $startDate,
        DateTime  $endDate,
        array     $config = [],
        ?callable $shouldContinue = null,
        ?callable $identityMapper = null
    ): Response {
        if (!$this->authProvider) {
            throw new Exception("AuthProvider not set for FacebookLeadsDriver");
        }

        if (!$this->dataProcessor) {
            throw new Exception("DataProcessor not set for FacebookLeadsDriver.");
        }

        $api = $this->getApi($config);
        $targetAccountId = !empty($config['account_id']) ? (string)$config['account_id'] : null;
        $pagesToProcess = array_filter($config['pages'] ?? [], function ($p) use ($targetAccountId) {
            if (isset($p['enabled']) && !$p['enabled']) {
                return false;
            }
            if ($targetAccountId !== null && (string)($p['id'] ?? '') !== $targetAccountId) {
                return false;
            }
            return true;
        });

        if (empty($pagesToProcess)) {
            return new Response(json_encode(['message' => 'No pages to process']), 200, ['Content-Type' => 'application/json']);
        }

        $totalLeadsProcessed = 0;
        $leadFields = 'id,created_time,ad_id,adset_id,campaign_id,form_id,platform,field_data';
        $isEntitiesSync = ($config['entity'] ?? 'entities') === 'entities';
        $windowStartTs = $isEntitiesSync ? (new DateTime('-90 days'))->getTimestamp() : ($startDate->getTimestamp() - 1);
        $windowEndTs = $isEntitiesSync ? (new DateTime('now'))->getTimestamp() + 60 : ($endDate->getTimestamp() + 86400);
        $filtering = [
            ['field' => 'time_created', 'operator' => 'GREATER_THAN', 'value' => $windowStartTs],
            ['field' => 'time_created', 'operator' => 'LESS_THAN', 'value' => $windowEndTs],
        ];

        foreach ($pagesToProcess as $page) {
            if ($shouldContinue && !$shouldContinue()) {
                break;
            }

            $pageId = (string)$page['id'];

            // Ensure the page exists in channeled_accounts for facebook_leads before resolving identityMapper
            if ($this->dataProcessor) {
                $accountEntity = UniversalEntityConverter::convert([[
                    'id'           => $pageId,
                    'name'         => $page['title'] ?? $page['name'] ?? $pageId,
                    'created_time' => $page['created_time'] ?? null,
                    'data'         => $page['data'] ?? $page,
                ]], [
                    'channel'           => 'facebook_leads',
                    'platform_id_field' => 'id',
                    'date_field'        => 'created_time',
                    'mapping'           => [
                        'name'       => 'name',
                        'account_id' => 'id',
                        'type'       => static fn () => 'facebook_page',
                        'data'       => 'data',
                    ],
                ]);
                ($this->dataProcessor)($accountEntity, 'account');
            }

            // Resolve page identity/channel_account via identityMapper (returns platform_id => entity map)
            $resolvedChannelAccount = null;
            if ($identityMapper) {
                $caMap = $identityMapper('channeled_accounts', ['platform_id' => $pageId]);
                $resolvedChannelAccount = is_array($caMap)
                    ? ($caMap[$pageId] ?? (reset($caMap) ?: null))
                    : $caMap;
            }

            $dailyMetrics = [];

            try {
                // Ensure the SDK resolves and activates the Page Access Token for this page
                $api->setPageId($pageId);
                $api->setPageAccesstoken($page['access_token'] ?? $config['access_token'] ?? null);
                $api->setSampleBasedToken(\Anibalealvarezs\FacebookGraphApi\Enums\TokenSample::PAGE);

                // 1. Fetch leadgen forms for page (with cursor loop guard)
                $formsAfter = null;
                do {
                    $formsResponse = $api->getPageLeadgenForms($pageId, 100, $formsAfter, 'id,name,status,created_time');
                    $forms = $formsResponse['data'] ?? [];

                    foreach ($forms as $form) {
                        if ($shouldContinue && !$shouldContinue()) {
                            break 2;
                        }

                        $formId = (string)$form['id'];

                        // 2. Fetch leads for each form
                        $after = null;
                        do {
                            $leadsResponse = $api->getFormLeads($formId, 100, $after, $leadFields, $filtering);
                            $leads = $leadsResponse['data'] ?? [];

                            if (empty($leads)) {
                                break;
                            }

                            $processedLeads = [];
                            foreach ($leads as $lead) {
                                $leadId = (string)$lead['id'];
                                $createdTime = $lead['created_time'] ?? null;

                                // Find email in field_data
                                $email = null;
                                $fieldData = $lead['field_data'] ?? [];
                                foreach ($fieldData as $field) {
                                    if (($field['name'] ?? '') === 'email') {
                                        $email = !empty($field['values']) ? reset($field['values']) : null;
                                        break;
                                    }
                                }

                                $hasRealEmail = !empty($email);
                                if (!$hasRealEmail) {
                                    $email = $leadId . '@leads.facebook.com';
                                }

                                $adId = isset($lead['ad_id']) ? (string)$lead['ad_id'] : null;
                                $adsetId = isset($lead['adset_id']) ? (string)$lead['adset_id'] : null;
                                $campaignId = isset($lead['campaign_id']) ? (string)$lead['campaign_id'] : null;
                                $platform = isset($lead['platform']) ? (string)$lead['platform'] : null;

                                // Immutable 90-day PII expiration anchored to created_time
                                $piiExpiresAt = null;
                                $dateKey = date('Y-m-d');
                                if (!empty($createdTime)) {
                                    try {
                                        $dt = new DateTime($createdTime);
                                        $dateKey = $dt->format('Y-m-d');
                                        $piiExpiresAt = (clone $dt)->modify('+90 days')->format('Y-m-d H:i:s');
                                    } catch (Exception) {
                                        $piiExpiresAt = (new DateTime())->modify('+90 days')->format('Y-m-d H:i:s');
                                    }
                                }

                                // Build enriched lead_data interaction history
                                $leadData = [
                                    [
                                        'origin'      => 'leadgen_form',
                                        'platform_id' => $formId,
                                        'form_id'     => $formId,
                                        'campaign_id' => $campaignId,
                                        'adset_id'    => $adsetId,
                                        'ad_id'       => $adId,
                                        'platform'    => $platform,
                                        'timestamp'   => $createdTime,
                                    ]
                                ];

                                $processedLeads[] = [
                                    'id'             => $leadId,
                                    'created_time'   => $createdTime,
                                    'email'          => $email,
                                    'lead_data'      => $leadData,
                                    'pii_expires_at' => $piiExpiresAt,
                                    'data'           => $lead,
                                ];

                                // Accumulate zero-PII daily metrics
                                $dimKey = implode('|', [
                                    $dateKey,
                                    $formId,
                                    $campaignId ?? '',
                                    $adsetId ?? '',
                                    $adId ?? '',
                                    $platform ?? '',
                                ]);
                                if (!isset($dailyMetrics[$dimKey])) {
                                    $dailyMetrics[$dimKey] = [
                                        'date'             => $dateKey,
                                        'page_id'          => $pageId,
                                        'form_id'          => $formId,
                                        'campaign_id'      => $campaignId,
                                        'adset_id'         => $adsetId,
                                        'ad_id'            => $adId,
                                        'platform'         => $platform,
                                        'leads_submitted'  => 0,
                                        'leads_paid'       => 0,
                                        'leads_organic'    => 0,
                                        'leads_with_email' => 0,
                                    ];
                                }
                                $dailyMetrics[$dimKey]['leads_submitted']++;
                                if (!empty($adId)) {
                                    $dailyMetrics[$dimKey]['leads_paid']++;
                                } else {
                                    $dailyMetrics[$dimKey]['leads_organic']++;
                                }
                                if ($hasRealEmail) {
                                    $dailyMetrics[$dimKey]['leads_with_email']++;
                                }
                            }

                            // Convert to UniversalEntity collection
                            $converted = UniversalEntityConverter::convert($processedLeads, [
                                'channel' => 'facebook_leads',
                                'platform_id_field' => 'id',
                                'date_field' => 'created_time',
                                'mapping' => [
                                    'email' => 'email',
                                    'lead_data' => 'lead_data',
                                    'pii_expires_at' => 'pii_expires_at',
                                ]
                            ]);

                            // Inject channeledAccount context
                            if ($resolvedChannelAccount) {
                                foreach ($converted as $item) {
                                    $item->setContext(array_merge($item->getContext(), [
                                        'channeledAccount' => $resolvedChannelAccount
                                    ]));
                                }
                            }

                            // Pass to dataProcessor
                            ($this->dataProcessor)($converted, 'channeled_customer');
                            $totalLeadsProcessed += count($processedLeads);

                            $nextAfter = $leadsResponse['paging']['cursors']['after'] ?? null;
                            if ($nextAfter === null || $nextAfter === $after) {
                                break;
                            }
                            $after = $nextAfter;
                        } while (!$shouldContinue || $shouldContinue());
                    }

                    $nextFormsAfter = $formsResponse['paging']['cursors']['after'] ?? null;
                    if ($nextFormsAfter === null || $nextFormsAfter === $formsAfter) {
                        break;
                    }
                    $formsAfter = $nextFormsAfter;
                } while (!$shouldContinue || $shouldContinue());

                // Emit permanent zero-PII daily metrics via UniversalMetricConverter (sets metricConfigKey for MetricRequests::persist)
                if (!empty($dailyMetrics) && $this->dataProcessor) {
                    $channeledAccountId = is_object($resolvedChannelAccount) && method_exists($resolvedChannelAccount, 'getId')
                        ? $resolvedChannelAccount->getId()
                        : null;
                    $context = UniversalMetricConverter::getUniversalContext([
                        'channeledAccount'   => $resolvedChannelAccount,
                        'channeledAccountId' => $channeledAccountId,
                    ]);

                    // 4a. Base daily totals (dimension_set_id IS NULL) for summary KPIs and daily chart
                    $baseDailyTotals = [];
                    foreach ($dailyMetrics as $row) {
                        $d = $row['date'];
                        if (!isset($baseDailyTotals[$d])) {
                            $baseDailyTotals[$d] = [
                                'date'             => $d,
                                'leads_submitted'  => 0,
                                'leads_paid'       => 0,
                                'leads_organic'    => 0,
                                'leads_with_email' => 0,
                            ];
                        }
                        $baseDailyTotals[$d]['leads_submitted']  += $row['leads_submitted'];
                        $baseDailyTotals[$d]['leads_paid']       += $row['leads_paid'];
                        $baseDailyTotals[$d]['leads_organic']    += $row['leads_organic'];
                        $baseDailyTotals[$d]['leads_with_email'] += $row['leads_with_email'];
                    }

                    $convertedBaseMetrics = UniversalMetricConverter::convert(array_values($baseDailyTotals), [
                        'channel'              => 'facebook_leads',
                        'period'               => 'daily',
                        'fallback_platform_id' => $pageId,
                        'date_field'           => 'date',
                        'metrics'              => [
                            'leads_submitted'  => 'leads_submitted',
                            'leads_paid'       => 'leads_paid',
                            'leads_organic'    => 'leads_organic',
                            'leads_with_email' => 'leads_with_email',
                        ],
                        'context'              => $context,
                    ], $this->logger);

                    if (!$convertedBaseMetrics->isEmpty()) {
                        ($this->dataProcessor)($convertedBaseMetrics, $this->logger);
                    }

                    // 4b. Dimensioned breakdown rows (form_id, campaign_id, adset_id, ad_id, platform) for table tabs
                    $convertedMetrics = UniversalMetricConverter::convert(array_values($dailyMetrics), [
                        'channel'              => 'facebook_leads',
                        'period'               => 'daily',
                        'fallback_platform_id' => $pageId,
                        'date_field'           => 'date',
                        'metrics'              => [
                            'leads_submitted'  => 'leads_submitted',
                            'leads_paid'       => 'leads_paid',
                            'leads_organic'    => 'leads_organic',
                            'leads_with_email' => 'leads_with_email',
                        ],
                        'dimensions'           => [
                            'form_id'     => 'form_id',
                            'campaign_id' => 'campaign_id',
                            'adset_id'    => 'adset_id',
                            'ad_id'       => 'ad_id',
                            'platform'    => 'platform',
                        ],
                        'context'              => $context,
                    ], $this->logger);

                    if (!$convertedMetrics->isEmpty()) {
                        ($this->dataProcessor)($convertedMetrics, $this->logger);
                    }
                }
            } catch (Exception $e) {
                if ($e instanceof PermanentAuthenticationException) {
                    throw $e;
                }
                $this->logger?->error("FacebookLeadsDriver: Error syncing page {$pageId}: " . $e->getMessage());
            }
        }

        return new Response(json_encode([
            'message' => 'Facebook Leads Sync completed successfully',
            'processed' => $totalLeadsProcessed
        ]), 200, ['Content-Type' => 'application/json']);
    }

    public static function getPlatformId(array $asset, AssetCategory $category, string $context): string
    {
        return isset($asset['id']) ? FieldsNormalizerHelper::getCleanString($asset['id']) : '';
    }

    public static function getCanonicalId(array $asset, AssetCategory $category, string $context): string
    {
        return self::getPlatformId($asset, $category, $context);
    }

    public function prepareUiConfig(array $channelConfig): array
    {
        $ui = [];
        $ui['fb_leads_enabled'] = $channelConfig['enabled'] ?? false;
        $ui['fb_leads_pages_full_config'] = $channelConfig['pages'] ?? [];
        return $ui;
    }

    public function initializeEntities(array $config = []): array
    {
        $assets = $this->fetchAvailableAssets(throwOnError: true);
        $initializerClass = '\\Anibalealvarezs\\MetaHubDriver\\Services\\MetaInitializerService';
        if (!class_exists($initializerClass)) {
            throw new Exception("MetaInitializerService not found.");
        }

        $initializer = new $initializerClass($this->logger);

        $identityMapper = $config['identityMapper'] ?? null;
        $dataProcessor = $config['dataProcessor'] ?? null;

        if (!$identityMapper || !$dataProcessor) {
            return ['initialized' => 0, 'skipped' => 0, 'error' => 'Callbacks missing'];
        }

        return $initializer->initialize(
            $this->getChannel(),
            $config,
            ['pages' => $assets['pages'] ?? []],
            $identityMapper,
            $dataProcessor
        );
    }

    public static function getInstanceRules(): array
    {
        return [
            'history_months'     => 3,
            'entities_sync'      => 'entities',
            'metrics_sync'       => false,
            'recent_cron_hour'   => 1,
            'recent_cron_minute' => 0,
        ];
    }

    public static function getAssetPatterns(): array
    {
        return [
            MetaEntityType::PAGE->value => [
                'category'          => AssetCategory::IDENTITY,
                'key'               => 'pages',
                'channeled_account' => [
                    'platform_id'             => [
                        'type' => 'raw',
                        'key'  => 'id'
                    ],
                    'platform_created_at_key' => 'created_time',
                    'name_key'                => 'title',
                    'type'                    => MetaEntityType::PAGE->value,
                    'data_key'                => 'data'
                ]
            ]
        ];
    }

    public function getConfigurationJs(): string
    {
        $file = __DIR__ . '/js/FacebookLeadsConfigHandler.js';
        if (file_exists($file)) {
            return file_get_contents($file);
        }
        return "";
    }

    public static function getPages(array $asset): array
    {
        return [];
    }

    public static function getChanneledAccounts(array $asset): array
    {
        return [];
    }

    public static function getPageTypes(): array
    {
        return [
            'facebook_page' => 'Facebook Page'
        ];
    }

    public static function getAccountTypes(): array
    {
        return [
            'facebook_page' => 'Facebook Page'
        ];
    }

    public static function getEntityPaths(): array
    {
        return [];
    }

    public function validateConfig(array $config): array
    {
        return $config;
    }

    public function seedDemoData(\Anibalealvarezs\ApiDriverCore\Interfaces\SeederInterface $seeder, array $config = []): void
    {
    }

    protected function initializeApi(array $config): FacebookGraphApi
    {
        return new FacebookGraphApi(
            userId: $config['user_id'] ?? $config['facebook']['user_id'] ?? $this->authProvider->getUserId() ?: 'system',
            appId: $config['app_id'] ?? $config['facebook']['app_id'] ?? '',
            appSecret: $config['app_secret'] ?? $config['facebook']['app_secret'] ?? '',
            redirectUrl: $config['redirect_uri'] ?? $config['facebook']['redirect_uri'] ?? '',
            userAccessToken: $config['access_token'] ?? $config['graph_user_access_token'] ?? $this->authProvider->getAccessToken(),
            tokenIdentifier: $config['token_identifier'] ?? $config['facebook']['token_identifier'] ?? $_ENV['FACEBOOK_TOKEN_IDENTIFIER'] ?? getenv('FACEBOOK_TOKEN_IDENTIFIER') ?: "",
            apiVersion: $config['api_version'] ?? $config['facebook']['api_version'] ?? 'v18.0',
            logger: $this->logger,
            tokenRefresherCallback: $this->authProvider->getTokenRefresherCallback()
        );
    }

    public function boot(): void
    {
    }
}
