<?php

    namespace Anibalealvarezs\MetaHubDriver\Drivers;

    use Anibalealvarezs\ApiDriverCore\Classes\RepositoryRegistry;
    use Anibalealvarezs\ApiDriverCore\Classes\AggregationProfileTemplates;
    use Anibalealvarezs\ApiDriverCore\Classes\MetricProfileTemplates;
    use Anibalealvarezs\ApiDriverCore\Classes\UniversalEntity;
    use Anibalealvarezs\ApiDriverCore\Interfaces\AggregationProfileProviderInterface;
    use Anibalealvarezs\ApiDriverCore\Interfaces\CanonicalMetricDictionaryProviderInterface;
    use Anibalealvarezs\ApiDriverCore\Interfaces\MetricProfileProviderInterface;
    use Anibalealvarezs\ApiDriverCore\Routes\AssetRoutes;
    use Anibalealvarezs\ApiDriverCore\Services\CacheStrategyService;
    use Anibalealvarezs\ApiDriverCore\Services\ConfigSchemaRegistryService;
    use Anibalealvarezs\ApiDriverCore\Traits\HasHierarchicalValidationTrait;
    use Anibalealvarezs\MetaHubDriver\Controllers\FacebookAuthController;
    use Anibalealvarezs\MetaHubDriver\Enums\MetaFeature;
    use Anibalealvarezs\MetaHubDriver\Enums\MetaEntityType;
    use Anibalealvarezs\MetaHubDriver\Enums\MetaSyncScope;
    use Anibalealvarezs\FacebookGraphApi\FacebookGraphApi;
    use Anibalealvarezs\ApiDriverCore\Enums\AssetCategory;
    use Anibalealvarezs\FacebookGraphApi\Enums\MetricBreakdown;
    use Anibalealvarezs\FacebookGraphApi\Enums\MetricSet;
    use Anibalealvarezs\FacebookGraphApi\Enums\AdAccountPermission;
    use Anibalealvarezs\MetaHubDriver\Conversions\FacebookMarketingMetricConvert;
    use Anibalealvarezs\ApiSkeleton\Classes\Exceptions\PermanentAuthenticationException;
    use Anibalealvarezs\ApiDriverCore\Helpers\DateHelper;
    use Anibalealvarezs\ApiDriverCore\Interfaces\ChanneledAccountableInterface;
    use Anibalealvarezs\ApiDriverCore\Interfaces\SyncDriverInterface;
    use Anibalealvarezs\ApiDriverCore\Interfaces\AuthProviderInterface;
    use Anibalealvarezs\ApiDriverCore\Traits\SyncDriverTrait;
    use Anibalealvarezs\MetaHubDriver\Traits\MetaSyncDriverTrait;
    use GuzzleHttp\Exception\GuzzleException;
    use Symfony\Component\HttpFoundation\Response;
    use Psr\Log\LoggerInterface;
    use DateTime;
    use Exception;
    use Anibalealvarezs\ApiDriverCore\Interfaces\SeederInterface;
    use Anibalealvarezs\ApiDriverCore\Enums\HierarchyType;
    use Anibalealvarezs\ApiDriverCore\Helpers\FieldsNormalizerHelper;
    use Anibalealvarezs\MetaHubDriver\Services\FacebookEntitySync;

    use Anibalealvarezs\ApiDriverCore\Enums\CanonicalCampaignObjective;
    use Anibalealvarezs\ApiDriverCore\Enums\FunnelRole;
    use Anibalealvarezs\ApiDriverCore\Enums\FunnelStage;
    use Anibalealvarezs\ApiDriverCore\Interfaces\FunnelCapabilityProviderInterface;
    use Anibalealvarezs\ApiDriverCore\Interfaces\LiveWindowProviderInterface;

    class FacebookMarketingDriver implements SyncDriverInterface, ChanneledAccountableInterface, MetricProfileProviderInterface, AggregationProfileProviderInterface, CanonicalMetricDictionaryProviderInterface, LiveWindowProviderInterface, FunnelCapabilityProviderInterface
    {
        use HasHierarchicalValidationTrait;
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
        private const int DEFAULT_MAX_WORKERS = 2;

        public static function getMetricProfiles(): array
        {
            return [
                MetricProfileTemplates::campaignBreakdown(
                    channel: 'facebook_marketing',
                    key: 'facebook_marketing_campaign',
                    label: 'Facebook Marketing Campaign'
                ),
                MetricProfileTemplates::adGroupBreakdown(
                    channel: 'facebook_marketing',
                    key: 'facebook_marketing_ad_group',
                    label: 'Facebook Marketing Ad Group'
                ),
                MetricProfileTemplates::adCreativeBreakdown(
                    channel: 'facebook_marketing',
                    key: 'facebook_marketing_ad',
                    label: 'Facebook Marketing Ad'
                ),
            ];
        }

        public static function getAggregationProfiles(): array
        {
            return [
                AggregationProfileTemplates::adsHierarchyProfile(
                    channel: 'facebook_marketing',
                    key: 'facebook_marketing_ads_hierarchy',
                    label: 'Facebook Marketing Ads Hierarchy',
                    overrides: [
                        'metric_definitions' => self::getEntityMetricDefinitions(),
                    ]
                ),
            ];
        }

        /**
         * Declares verified entity-backed metrics for Meta Ads (campaigns, ad sets, ads).
         */
        public static function getEntityMetricDefinitions(): array
        {
            return [
                'campaigns.records' => [
                    'version' => 1,
                    'producer' => 'catalog_entity@1',
                    'entity_type' => 'campaigns',
                    'measure' => 'campaign_count',
                    'label' => 'Synced campaigns',
                    'unit' => 'campaigns',
                    'reducer' => 'count_distinct',
                    'query' => [
                        'temporal_grains' => ['daily', 'monthly', 'lifetime'],
                        'breakdowns' => ['status', 'objective', 'buying_type'],
                        'dimensions' => ['status', 'objective', 'buying_type'],
                        'filters' => [],
                    ],
                ],
                'campaigns.total_budget' => [
                    'version' => 1,
                    'producer' => 'catalog_entity@1',
                    'entity_type' => 'campaigns',
                    'measure' => 'total_budget',
                    'label' => 'Total campaign budget',
                    'unit' => 'currency',
                    'reducer' => 'sum',
                    'query' => [
                        'temporal_grains' => ['lifetime'],
                        'breakdowns' => ['status', 'objective'],
                        'dimensions' => ['status', 'objective'],
                        'filters' => [],
                    ],
                ],
                'campaigns.average_budget' => [
                    'version' => 1,
                    'producer' => 'catalog_entity@1',
                    'entity_type' => 'campaigns',
                    'measure' => 'average_budget',
                    'label' => 'Average campaign budget',
                    'unit' => 'currency',
                    'reducer' => 'avg',
                    'query' => [
                        'temporal_grains' => ['lifetime'],
                        'breakdowns' => ['status', 'objective'],
                        'dimensions' => ['status', 'objective'],
                        'filters' => [],
                    ],
                ],
                'ads.groups' => [
                    'version' => 1,
                    'producer' => 'catalog_entity@1',
                    'entity_type' => 'ad-groups',
                    'measure' => 'ad_group_count',
                    'label' => 'Synced ad sets',
                    'unit' => 'ad_groups',
                    'reducer' => 'count_distinct',
                    'query' => [
                        'temporal_grains' => ['daily', 'monthly', 'lifetime'],
                        'breakdowns' => ['status', 'campaign', 'optimization_goal', 'billing_event'],
                        'dimensions' => ['status', 'campaign', 'optimization_goal', 'billing_event'],
                        'filters' => [],
                    ],
                ],
                'ads.records' => [
                    'version' => 1,
                    'producer' => 'catalog_entity@1',
                    'entity_type' => 'ads',
                    'measure' => 'ad_count',
                    'label' => 'Synced ads',
                    'unit' => 'ads',
                    'reducer' => 'count_distinct',
                    'query' => [
                        'temporal_grains' => ['daily', 'monthly', 'lifetime'],
                        'breakdowns' => ['status', 'campaign', 'ad_group'],
                        'dimensions' => ['status', 'campaign', 'ad_group'],
                        'filters' => [],
                    ],
                ],
            ];
        }

        public static function getCanonicalMetricDictionary(): array
        {
            return [
                'spend'               => ['spend', 'spend_daily'],
                'clicks'                => ['clicks', 'clicks_daily'],
                'inline_link_clicks'    => ['inline_link_clicks', 'inline_link_clicks_daily'],
                'inline_link_click_ctr' => ['inline_link_click_ctr', 'inline_link_click_ctr_daily'],
                'impressions'         => ['impressions', 'impressions_daily'],
                'reach'               => ['reach', 'reach_daily'],
                'frequency'           => ['frequency', 'frequency_daily'],
                'conversions'         => ['results', 'results_daily'],
                'cost_per_conversion' => ['cost_per_result'],
                'conversion_rate'     => ['result_rate'],
                'roas_purchase'       => ['purchase_roas', 'purchase_roas_daily', 'website_purchase_roas', 'website_purchase_roas_daily'],
                'purchases'           => ['purchases', 'purchases_daily'],
                'purchase_value'      => ['purchase_value', 'purchase_value_daily'],
                'cost_per_purchase'   => ['cost_per_purchase'],
                'leads'               => ['leads', 'leads_daily'],
                'cost_per_lead'       => ['cost_per_lead'],
                'landing_page_views'  => ['landing_page_views', 'landing_page_views_daily'],
                'video_views'         => ['video_views', 'video_views_daily'],
                'actions'             => ['actions', 'actions_daily'],
            ];
        }

        public static function getFunnelRoles(): array
        {
            return [FunnelRole::PAID_MEDIA];
        }

        public static function getFunnelStageSignals(): array
        {
            return [
                FunnelStage::TOFU->value => [
                    'metrics' => ['impressions', 'reach', 'video_views'],
                    'spend_metric' => 'spend',
                ],
                FunnelStage::MOFU->value => [
                    'metrics' => ['inline_link_clicks', 'clicks', 'landing_page_views'],
                    'spend_metric' => 'spend',
                ],
                FunnelStage::BOFU->value => [
                    'metrics' => ['conversions', 'purchases', 'leads'],
                    'value_metrics' => ['purchase_value'],
                    'spend_metric' => 'spend',
                    'attribution_type' => 'platform_attributed',
                ],
            ];
        }

        public static function supportsObjectiveSplitting(): bool
        {
            return true;
        }

        public static function mapCampaignObjectiveToCanonical(?string $platformObjective): CanonicalCampaignObjective
        {
            $normalized = strtoupper(trim((string) $platformObjective));

            return match ($normalized) {
                'OUTCOME_AWARENESS', 'BRAND_AWARENESS', 'REACH' => CanonicalCampaignObjective::AWARENESS,
                'OUTCOME_TRAFFIC', 'LINK_CLICKS' => CanonicalCampaignObjective::TRAFFIC,
                'OUTCOME_ENGAGEMENT', 'POST_ENGAGEMENT', 'PAGE_LIKES', 'EVENT_RESPONSES', 'VIDEO_VIEWS', 'MESSAGES' => CanonicalCampaignObjective::ENGAGEMENT,
                'OUTCOME_LEADS', 'LEAD_GENERATION' => CanonicalCampaignObjective::LEADS,
                'OUTCOME_SALES', 'CONVERSIONS', 'PRODUCT_CATALOG_SALES', 'STORE_VISITS' => CanonicalCampaignObjective::SALES,
                'OUTCOME_APP_PROMOTION', 'APP_INSTALLS' => CanonicalCampaignObjective::APP_PROMOTION,
                default => CanonicalCampaignObjective::OTHER,
            };
        }

        public static function getIdentityBridgeCapabilities(): array
        {
            return [
                'participates_in_journeys' => true,
                'identity_keys' => ['utm_campaign', 'utm_content', 'utm_source', 'fbclid'],
                'role' => 'touchpoint',
            ];
        }

        public static function getPlatformEntityIdField(): string
        {
            return 'account_id';
        }

        public static function getDefaultMaxWorkers(): int
        {
            return self::DEFAULT_MAX_WORKERS;
        }

        /**
         * Get the public resources exposed by this driver.
         *
         * @return array
         */
        public static function getPublicResources(): array
        {
            return ['metrics' => 'fb_metrics', 'campaigns' => 'fb_campaigns'];
        }

        /**
         * Get the display label for the channel.
         *
         * @return string
         */
        public static function getChannelLabel(): string
        {
            return 'FacebookMarketing';
        }

        /**
         * Get the display icon for the channel.
         *
         * @return string
         */
        public static function getChannelIcon(): string
        {
            return 'M';
        }

        /**
         * Get the routes served by this driver.
         *
         * @return array
         */
        public static function getRoutes(): array
        {
            return array_merge(AssetRoutes::get(), [
                '/fb-login'      => [
                    'httpMethod' => 'GET',
                    'callable'   => fn(...$args) => (new FacebookAuthController())->login(),
                    'public'     => true,
                    'admin'      => false
                ],
                '/fb-auth-start' => [
                    'httpMethod' => 'GET',
                    'callable'   => fn(...$args) => (new FacebookAuthController())->start(),
                    'public'     => true,
                    'admin'      => false
                ],
                '/fb-callback'   => [
                    'httpMethod' => 'GET',
                    'callable'   => fn(...$args) => (new FacebookAuthController())->callback($args['request'] ?? \Symfony\Component\HttpFoundation\Request::createFromGlobals()),
                    'public'     => true,
                    'admin'      => false
                ],
                '/fb-reports'    => [
                    'httpMethod' => 'GET',
                    'callable'   => fn(...$args) => (new \Anibalealvarezs\MetaHubDriver\Controllers\ReportController())->marketing($args),
                    'public'     => true,
                    'admin'      => false,
                    'html'       => true
                ]
            ]);
        }

        /**
         * Get the routes that should be whitelisted from rate limiting.
         *
         * @return array
         */
        public static function getRateLimitWhitelist(): array
        {
            return [
                '/fb-reports',
            ];
        }

        /**
         * @inheritdoc
         * @throws Exception|GuzzleException
         */
        public function fetchAvailableAssets(bool $throwOnError = false, array $config = []): array
        {
            if (!$this->authProvider || !$this->authProvider->hasCredentials()) {
                return [];
            }

            try {
                $startTime = microtime(true);
                $api = $this->getApi();
                $userId = $api->getUserId();

                // 1. Identify Target IDs from Config
                $targetPageIds = [];
                if (!empty($config['pages'])) {
                    foreach ($config['pages'] as $key => $val) {
                        $pageId = is_array($val) ? ($val['id'] ?? $key) : $val;
                        $enabled = is_array($val) ? ($val['enabled'] ?? true) : true;
                        if ($enabled) {
                            $targetPageIds[] = (string)$pageId;
                        }
                    }
                }

                $targetAdAccountIds = [];
                if (!empty($config['ad_accounts'])) {
                    foreach ($config['ad_accounts'] as $key => $val) {
                        $accId = is_array($val) ? ($val['id'] ?? $key) : $val;
                        $enabled = is_array($val) ? ($val['enabled'] ?? true) : true;
                        if ($enabled) {
                            $pId = str_starts_with((string)$accId, 'act_') ? (string)$accId : 'act_'.(string)$accId;
                            $targetAdAccountIds[] = $pId;
                        }
                    }
                }

                $assets = [
                    'ad_accounts'    => [],
                    'facebook_pages' => []
                ];

                // 2. Batch Fetch Pages (Only if explicitly in config)
                if (!empty($targetPageIds)) {
                    error_log("TRACE: [facebook_marketing] Batch fetching ".count($targetPageIds)." pages via getBatch...");
                    $fields = 'id,name,website,created_time,instagram_business_account{id,name,username,website}';
                    $relativeUrls = array_map(fn($id) => "{$id}?fields={$fields}", $targetPageIds);

                    $batchResults = $api->getBatch($relativeUrls);
                    foreach ($batchResults as $res) {
                        if (($res['code'] ?? 0) === 200 && !empty($res['body'])) {
                            $page = json_decode($res['body'], true);
                            if ($page) {
                                $assets['facebook_pages'][] = [
                                    'id'              => $page['id'],
                                    'title'           => $page['name'],
                                    'hostname'        => $page['website'] ?? null,
                                    'created_time'    => $page['created_time'] ?? null,
                                    'data'            => $page,
                                    'ig_account'      => $page['instagram_business_account']['id'] ?? null,
                                    'ig_account_name' => $page['instagram_business_account']['username'] ?? $page['instagram_business_account']['name'] ?? null,
                                    'ig_hostname'     => $page['instagram_business_account']['website'] ?? null,
                                    'ig_data'         => $page['instagram_business_account'] ?? null,
                                ];
                            }
                        }
                    }
                } else {
                    error_log("TRACE: [facebook_marketing] No target pages in config. Skipping page fetch.");
                }

                // 3. Discover Ad Accounts
                error_log("TRACE: [facebook_marketing] Discovering Ad Accounts...");
                $fields = 'id,name,account_id,account_status,currency,created_time,business{id,name}';
                $adAccountsData = $api->getAdAccounts(userId: $userId, fields: $fields);
                
                if (!empty($adAccountsData['data'])) {
                    foreach ($adAccountsData['data'] as $adAccount) {
                        $adAccount['id'] = self::getPlatformId($adAccount, AssetCategory::IDENTITY, MetaEntityType::META_AD_ACCOUNT->value);
                        if (!empty($adAccount['business']['name'])) {
                            $adAccount['business_name'] = $adAccount['business']['name'];
                        }
                        $assets['ad_accounts'][] = [
                            'id'           => $adAccount['id'],
                            'name'         => $adAccount['name'] ?? ('Ad Account '.$adAccount['id']),
                            'created_time' => $adAccount['created_time'] ?? null,
                            'data'         => $adAccount,
                        ];
                    }
                }

                $totalTime = round(microtime(true) - $startTime, 2);
                error_log("TRACE: [facebook_marketing] Asset fetch completed in {$totalTime}s.");

                return $assets;
            } catch (Exception $e) {
                $this->logger?->error("FacebookMarketingDriver: Error fetching available assets: ".$e->getMessage());
                if ($throwOnError) {
                    throw $e;
                }

                return [];
            }
        }

        /**
         * @inheritdoc
         */
        public function updateConfiguration(array $newData, array $currentConfig): array
        {
            $selectedAssets = $newData['assets']['ad_accounts'] ?? [];
            $channelEnabled = (bool)($newData['enabled'] ?? true);
            $historyRange = $newData['cache_history_range'] ?? $newData['marketing_history_range'] ?? null;
            $featureToggles = $newData['feature_toggles'] ?? [];
            $metricsStrategy = $newData['metrics_strategy'] ?? null;
            $metricsConfig = $newData['metrics_config'] ?? null;
            $entityFilters = $newData['entity_filters'] ?? [];

            if (!isset($currentConfig['channels']['facebook_marketing'])) {
                $currentConfig['channels']['facebook_marketing'] = [];
            }

            $chanCfg = &$currentConfig['channels']['facebook_marketing'];

            if ($historyRange) {
                $chanCfg['cache_history_range'] = $historyRange;
            }

            // Cron settings
            foreach (['cron_entities_hour', 'cron_entities_minute', 'cron_recent_hour', 'cron_recent_minute'] as $key) {
                if (isset($featureToggles[$key])) {
                    $chanCfg[$key] = (int)$featureToggles[$key];
                }
            }

            $chanCfg['enabled'] = $channelEnabled;
            if (isset($newData['granular_sync'])) {
                $chanCfg['granular_sync'] = filter_var($newData['granular_sync'], FILTER_VALIDATE_BOOLEAN);
            }
            if (isset($newData['max_workers'])) {
                $chanCfg['max_workers'] = (int)$newData['max_workers'];
            }

            // Redis cache toggle
            if (isset($featureToggles['cache_aggregations'])) {
                $prevValue = (bool)($chanCfg['cache_aggregations'] ?? false);
                $newValue = (bool)$featureToggles['cache_aggregations'];
                $chanCfg['cache_aggregations'] = $newValue;

                if ($prevValue && !$newValue && class_exists('\Anibalealvarezs\ApiDriverCore\Services\CacheStrategyService')) {
                    CacheStrategyService::clearChannel('facebook_marketing');
                }
            }

            if ($metricsStrategy) {
                $chanCfg['metrics_strategy'] = $metricsStrategy;
            }
            if ($metricsConfig !== null) {
                $chanCfg['metrics_config'] = $metricsConfig;
            }
            if (isset($newData['metric_set'])) {
                $chanCfg['metric_set'] = $newData['metric_set'];
            }
            if (isset($newData['breakdown_passes'])) {
                $chanCfg['breakdown_passes'] = $newData['breakdown_passes'];
            }

            $marketingEntities = ['CAMPAIGN', 'ADSET', 'AD', 'CREATIVE'];
            foreach ($marketingEntities as $e) {
                if (isset($entityFilters[$e])) {
                    $chanCfg[$e]['cache_include'] = $entityFilters[$e];
                }
            }

            $fbMarketingFeatures = array_map(fn($f) => $f->value, MetaFeature::marketing());
            foreach ($fbMarketingFeatures as $f) {
                if (isset($featureToggles[$f])) {
                    $chanCfg['AD_ACCOUNT'][$f] = (bool)$featureToggles[$f];
                }
            }

            // Ad Accounts management
            $currentAccs = $chanCfg['ad_accounts'] ?? [];
            $newAccsList = [];
            $selectedIds = array_map(fn($id) => str_replace('act_', '', (string)$id), array_column($selectedAssets, 'id'));

            foreach ($currentAccs as $acc) {
                $cleanAccId = str_replace('act_', '', (string)$acc['id']);
                if (in_array($cleanAccId, $selectedIds)) {
                    $lostAccess = false;
                    $matchingSelected = null;
                    foreach ($selectedAssets as $sa) {
                        $cleanSaId = str_replace('act_', '', (string)$sa['id']);
                        if ($cleanSaId === $cleanAccId) {
                            $lostAccess = filter_var($sa['lost_access'] ?? false, FILTER_VALIDATE_BOOLEAN);
                            $matchingSelected = $sa;
                            break;
                        }
                    }
                    $acc['lost_access'] = $lostAccess;
                    if ($matchingSelected) {
                        $acc['enabled'] = filter_var($matchingSelected['enabled'] ?? true, FILTER_VALIDATE_BOOLEAN);
                        $acc['created_time'] = $matchingSelected['created_time'] ?? $acc['created_time'] ?? null;
                        $acc['data'] = $matchingSelected['data'] ?? $acc['data'] ?? [];
                    }
                } else {
                    // Keep it in the list but disabled if it was there before (Status Toggling Support)
                    $acc['enabled'] = false;
                }
                $newAccsList[] = $acc;
            }

            $existingIds = array_map(fn($acc) => str_replace('act_', '', (string)$acc['id']), $currentAccs);
            foreach ($selectedAssets as $newAcc) {
                $accId = (string)$newAcc['id'];
                $cleanAccId = str_replace('act_', '', $accId);
                $isLostAccess = filter_var($newAcc['lost_access'] ?? false, FILTER_VALIDATE_BOOLEAN);

                if (!in_array($cleanAccId, $existingIds)) {
                    $finalAccId = str_starts_with($accId, 'act_') ? $accId : 'act_' . $accId;
                    $item = [
                        'id'           => $finalAccId,
                        'name'         => $newAcc['name'] ?? ("Ad Account ".$finalAccId),
                        'hostname'     => $newAcc['hostname'] ?? null,
                        'enabled'      => filter_var($newAcc['enabled'] ?? true, FILTER_VALIDATE_BOOLEAN),
                        'created_time' => $newAcc['created_time'] ?? null,
                        'data'         => $newAcc['data'] ?? [],
                        'lost_access'  => $isLostAccess
                    ];

                    if (class_exists('\Anibalealvarezs\ApiDriverCore\Services\ConfigSchemaRegistryService')) {
                        $schema = ConfigSchemaRegistryService::getEntitySchema('facebook_marketing', $item);
                        $newAccsList[] = $schema;
                    } else {
                        $newAccsList[] = $item;
                    }
                }
            }

            $chanCfg['ad_accounts'] = $newAccsList;

            return $currentConfig;
        }

        public function __construct(?AuthProviderInterface $authProvider = null, ?LoggerInterface $logger = null)
        {
            $this->authProvider = $authProvider;
            $this->logger = $logger;
        }

        public function getChannel(): string
        {
            return 'facebook_marketing';
        }

        /**
         * @throws GuzzleException
         * @throws Exception
         */
        public function sync(
            DateTime  $startDate,
            DateTime  $endDate,
            array     $config = [],
            ?callable $shouldContinue = null,
            ?callable $identityMapper = null
        ): Response
        {
            $adAccountConfig = $config['AD_ACCOUNT'] ?? 'MISSING';
            $this->logger?->info("[sync] AD_ACCOUNT config: ".(is_array($adAccountConfig) ? json_encode($adAccountConfig) : $adAccountConfig));
            if (!$this->authProvider) {
                throw new Exception("AuthProvider not set for FacebookMarketingDriver");
            }

            if (!$this->dataProcessor) {
                throw new Exception("DataProcessor not set for FacebookMarketingDriver.");
            }

            $api = $this->initializeApi($config);
            $rawEntity = $config['entity'] ?? MetaSyncScope::METRICS->value;
            $scope = MetaSyncScope::tryFrom($rawEntity);

            if ($scope === MetaSyncScope::ENTITIES) {
                return $this->syncEntities(MetaSyncScope::ENTITIES, $startDate, $endDate, $config, $api, $shouldContinue, $identityMapper);
            }

            $specificEntity = MetaEntityType::tryFrom($rawEntity);
            if ($specificEntity) {
                return $this->syncEntities($specificEntity, $startDate, $endDate, $config, $api, $shouldContinue, $identityMapper);
            }

            return $this->syncMetrics($startDate, $endDate, $config, $shouldContinue, $identityMapper);
        }

        /**
         * @throws GuzzleException
         * @throws Exception
         */
        private function syncMetrics(
            DateTime  $startDate,
            DateTime  $endDate,
            array     $config = [],
            ?callable $shouldContinue = null,
            ?callable $identityMapper = null
        ): Response
        {
            $adAccountConfig = $config['AD_ACCOUNT'] ?? 'MISSING';
            $this->logger?->info("[syncMetrics] AD_ACCOUNT config: ".(is_array($adAccountConfig) ? json_encode($adAccountConfig) : $adAccountConfig));
            $api = $this->initializeApi($config);
            $accountsToProcess = $config['ad_accounts'] ?? [];
            $chunkSize = $config['cache_chunk_size'] ?? '1 week';
            $targetAccountId = $config['account_id'] ?? null;

            $cleanTargetId = $targetAccountId ? ltrim($targetAccountId, '#') : null;

            // 1. Batch Resolve Ad Accounts via Oracle
            $caMap = [];
            if ($identityMapper && !empty($accountsToProcess)) {
                $aIds = [];
                foreach ($accountsToProcess as $account) {
                    $id = (string)($account['id'] ?? $account);
                    if ($id) {
                        $cleanId = self::getPlatformId(['id' => $id], AssetCategory::IDENTITY, MetaEntityType::META_AD_ACCOUNT->value);
                        $resolvedTargetId = $cleanTargetId ? self::getPlatformId(['id' => $cleanTargetId], AssetCategory::IDENTITY, MetaEntityType::META_AD_ACCOUNT->value) : null;
                        if ($resolvedTargetId && $resolvedTargetId !== $cleanId) {
                            continue;
                        }
                        $aIds[] = $cleanId;
                    }
                }
                $caMap = $identityMapper('channeled_accounts', ['platform_ids' => $aIds]) ?? [];
            }

            $totalStats = ['metrics' => 0, 'rows' => 0, 'duplicates' => 0];

            $consecutiveFailures = 0;
            $maxConsecutiveFailures = 5;
            $attemptedAccounts = 0;
            $successfulAccounts = 0;
            $failedAccounts = 0;

            foreach ($accountsToProcess as $account) {
                $accountPlatformIdRaw = (string)($account['id'] ?? $account);
                if (!$accountPlatformIdRaw) continue;

                $accountPlatformId = self::getPlatformId(['id' => $accountPlatformIdRaw], AssetCategory::IDENTITY, MetaEntityType::META_AD_ACCOUNT->value);
                $resolvedTargetId = $cleanTargetId ? self::getPlatformId(['id' => $cleanTargetId], AssetCategory::IDENTITY, MetaEntityType::META_AD_ACCOUNT->value) : null;

                if ($resolvedTargetId && $resolvedTargetId !== $accountPlatformId) {
                    continue;
                }

                try {

                    $accCfg = $account['account_data'] ?? $account;
                    if (isset($accCfg['enabled']) && !$accCfg['enabled']) {
                        $this->logger?->info("Skipping metrics sync for account $accountPlatformId (disabled in config)");
                        continue;
                    }

                    if (!empty($accCfg['lost_access'])) {
                        $this->logger?->info("Skipping metrics sync for account $accountPlatformId (lost access)");
                        continue;
                    }

                    $attemptedAccounts++;

                    // Resolve Internal Ad Account Entity object from pre-loaded map
                    $caObject = $caMap[$accountPlatformId] ?? (new UniversalEntity())->setPlatformId($accountPlatformId);

                    $levelsToFetch = $this->resolveLevelsToFetch($accCfg, $config);
                    $effectiveChunkSize = $accCfg['cache_chunk_size'] ?? $config['cache_chunk_size'] ?? $chunkSize;
                    $chunks = DateHelper::getDateChunks($startDate->format('Y-m-d'), $endDate->format('Y-m-d'), $effectiveChunkSize);
                    $this->logger?->info("Account {$accountPlatformId} chunked into " . count($chunks) . " intervals (chunk size: '{$effectiveChunkSize}') from {$startDate->format('Y-m-d')} to {$endDate->format('Y-m-d')}");
                    $breakdownPasses = $this->resolveBreakdownPasses($accCfg, $config);

                    foreach ($chunks as $chunk) {
                        foreach ($levelsToFetch as $level) {
                            foreach ($breakdownPasses as $passKey => $passConfig) {
                                if ($shouldContinue && !$shouldContinue()) {
                                    throw new Exception("Sync aborted by the orchestrator.");
                                }

                                $breakdownList = $passConfig['breakdowns'] ?? null;
                                $dimensionKeys = $passConfig['dimension_keys'] ?? [];
                                $passLabel = $passConfig['label'] ?? $passKey;

                                $this->logger?->info(">>> INICIO: Sincronizando métricas de Marketing para Ad Account: $accountPlatformId (Level: $level | Pass: $passLabel | Timeframe: {$chunk['start']} a {$chunk['end']})");

                                $response = $this->fetchInsights(
                                    api: $api,
                                    accountId: $accountPlatformId,
                                    startDate: $chunk['start'],
                                    endDate: $chunk['end'],
                                    config: $config,
                                    level: $level,
                                    shouldContinue: $shouldContinue,
                                    breakdownsOverride: $breakdownList
                                );
                                $rows = $response['data'] ?? [];

                                if (!empty($rows)) {
                                    $rows = $this->filterInsightRows($rows, $level, $config);
                                }

                                if (!empty($rows)) {
                                    $metricCfg = $this->getMetricsConfig($config, $breakdownList);
                                    $accountCurrency = $accCfg['currency'] ?? ($accCfg['data']['currency'] ?? ($account['currency'] ?? ($account['data']['currency'] ?? null)));
                                    $collection = FacebookMarketingMetricConvert::metrics(
                                        rows: $rows,
                                        channeledAccount: $caObject ?? $accountPlatformId,
                                        level: $level,
                                        logger: $this->logger,
                                        account: (method_exists($caObject, 'getAccount')) ? $caObject->getAccount() : ($config['accounts_group_name'] ?? 'Default'),
                                        metricSet: $metricCfg['metricSet'],
                                        metricsToProcess: $metricCfg['metrics'],
                                        dimensions: $dimensionKeys,
                                        currency: $accountCurrency
                                    );
                                    if ($this->dataProcessor && $collection->count() > 0) {
                                        $this->validateHierarchicalIntegrity(collection: $collection, type: HierarchyType::MARKETING);

                                        $result = ($this->dataProcessor)($collection, $this->logger);

                                        $metricsCount = $result['metrics'] ?? $collection->count();
                                        $processedRows = $result['rows'] ?? count($rows);
                                        $duplicates = $result['duplicates'] ?? 0;

                                        $totalStats['metrics'] += $metricsCount;
                                        $totalStats['rows'] += $processedRows;
                                        $totalStats['duplicates'] += $duplicates;

                                        $this->logger?->info("<<< EXITO: Sincronización completada para Ad Account: $accountPlatformId (Level: $level | Pass: $passLabel). Métricas: $metricsCount | Filas: $processedRows | Duplicados: $duplicates");
                                    }
                                } else {
                                    $this->logger?->info("--- INFO: No se encontraron datos de Marketing para Ad Account: $accountPlatformId (Level: $level | Pass: $passLabel)");
                                }
                            }
                        }
                    }
                    $consecutiveFailures = 0; // Reset on success
                    $successfulAccounts++;
                } catch (Exception $e) {
                    if (str_contains($e->getMessage(), 'Sync aborted')) throw $e;
                    if ($e instanceof PermanentAuthenticationException) {
                        throw $e;
                    }
                    $this->logger?->error("Unhandled error syncing Ad Account $accountPlatformId: ".$e->getMessage());
                    $failedAccounts++;
                    $consecutiveFailures++;
                    if ($consecutiveFailures >= $maxConsecutiveFailures) {
                        throw new Exception("Terminating marketing sync due to $consecutiveFailures consecutive unhandled failures.");
                    }
                }
            }

            if ($attemptedAccounts > 0 && $successfulAccounts === 0 && $failedAccounts > 0) {
                throw new Exception("Marketing sync failed: All $failedAccounts attempted ad account(s) encountered unhandled errors.");
            }

            return new Response(json_encode(['status' => 'success', 'data' => $totalStats]));
        }

        private function resolveLevelsToFetch(array $accCfg, array $config): array
        {
            $adAccountConfig = $config['AD_ACCOUNT'] ?? 'MISSING';
            $this->logger?->info("[resolveLevelsToFetch] AD_ACCOUNT config: ".(is_array($adAccountConfig) ? json_encode($adAccountConfig) : $adAccountConfig));

            $toggleConfig = is_array($config['AD_ACCOUNT'] ?? null) ? $config['AD_ACCOUNT'] : [];

            $campaignMetrics = $this->isEnabled($toggleConfig[MetaFeature::CAMPAIGN_METRICS->value] ?? false);
            $adsetMetrics = $this->isEnabled($toggleConfig[MetaFeature::ADSET_METRICS->value] ?? false);
            $adMetrics = $this->isEnabled($toggleConfig[MetaFeature::AD_METRICS->value] ?? false);
            $accountMetrics = $this->isEnabled($toggleConfig[MetaFeature::AD_ACCOUNT_METRICS->value] ?? false);

            $levels = [];
            if ($campaignMetrics) {
                $levels[] = 'campaign';
            }
            if ($adsetMetrics) {
                $levels[] = 'adset';
            }
            if ($adMetrics) {
                $levels[] = 'ad';
            }
            if ($accountMetrics) {
                $levels[] = 'account';
            }

            if ($levels === []) {
                $levels = ['account'];
            }

            $this->logger?->info('DEBUG [resolveLevelsToFetch]: campaign_metrics='.($campaignMetrics ? 'YES' : 'NO').
                ' | adset_metrics='.($adsetMetrics ? 'YES' : 'NO').
                ' | ad_metrics='.($adMetrics ? 'YES' : 'NO').
                ' | ad_account_metrics='.($accountMetrics ? 'YES' : 'NO').
                ' | levels='.implode(',', $levels));

            return $levels;
        }

        private function isEnabled(mixed $value): bool
        {
            if (is_bool($value)) {
                return $value;
            }

            if (is_int($value) || is_float($value)) {
                return (int)$value === 1;
            }

            if (is_string($value)) {
                $normalized = strtolower(trim($value));
                if (in_array($normalized, ['1', 'true', 'yes', 'on'], true)) {
                    return true;
                }
                if (in_array($normalized, ['0', 'false', 'no', 'off', ''], true)) {
                    return false;
                }
            }

            return false;
        }

        /**
         * @throws Exception
         */
        protected function syncEntities(
            MetaSyncScope|MetaEntityType $entity,
            DateTime                     $startDate,
            DateTime                     $endDate,
            array                        $config = [],
            ?FacebookGraphApi            $api = null,
            ?callable                    $shouldContinue = null,
            ?callable                    $identityMapper = null
        ): Response
        {
            $api = $api ?? $this->initializeApi($config);
            $startDateStr = $startDate->format('Y-m-d');
            $endDateStr = $endDate->format('Y-m-d');
            $jobId = $config['jobId'] ?? null;
            $filters = $config['filters'] ?? (object)[];

            $syncService = FacebookEntitySync::class;

            $targetAccountId = $config['account_id'] ?? $config['params']['account_id'] ?? null;
            $cleanTargetId = $targetAccountId
                ? self::getPlatformId(['id' => ltrim($targetAccountId, '#')], AssetCategory::IDENTITY, MetaEntityType::META_AD_ACCOUNT->value)
                : null;
            $channeledAccounts = [];
            if ($identityMapper && !empty($config['ad_accounts'])) {
                $aIds = [];
                if ($cleanTargetId) {
                    foreach ($config['ad_accounts'] as $account) {
                        $id = (string)($account['id'] ?? $account);
                        if ($id) {
                            $accId = self::getPlatformId(['id' => $id], AssetCategory::IDENTITY, MetaEntityType::META_AD_ACCOUNT->value);
                            if ($accId === $cleanTargetId) {
                                $aIds[] = $cleanTargetId;
                                break;
                            }
                        }
                    }
                } else {
                    // No target filter — include all accounts
                    foreach ($config['ad_accounts'] as $account) {
                        $id = (string)($account['id'] ?? $account);
                        if ($id) {
                            $aIds[] = self::getPlatformId(['id' => $id], AssetCategory::IDENTITY, MetaEntityType::META_AD_ACCOUNT->value);
                        }
                    }
                }
                if (!empty($aIds)) {
                    $channeledAccounts = array_values($identityMapper('channeled_accounts', ['platform_ids' => $aIds]) ?? []);
                }
            }

            switch ($entity) {
                case MetaEntityType::CAMPAIGN:
                    if (class_exists($syncService)) {
                        return $syncService::syncCampaigns(
                            api: $api,
                            config: $config,
                            startDate: $startDateStr,
                            endDate: $endDateStr,
                            logger: $this->logger,
                            jobId: $jobId,
                            channeledAccounts: $channeledAccounts,
                            entityProcessor: $this->dataProcessor,
                            jobStatusChecker: $shouldContinue
                        );
                    }
                    throw new Exception("FacebookEntitySync service not found in host.");
                case MetaEntityType::AD_GROUP:
                    if (class_exists($syncService)) {
                        return $syncService::syncAdGroups(
                            api: $api,
                            config: $config,
                            startDate: $startDateStr,
                            endDate: $endDateStr,
                            logger: $this->logger,
                            jobId: $jobId,
                            channeledAccounts: $channeledAccounts,
                            parentIdsMap: $filters->parentIdsMap ?? null,
                            entityProcessor: $this->dataProcessor,
                            jobStatusChecker: $shouldContinue
                        );
                    }
                    throw new Exception("FacebookEntitySync service not found in host.");
                case MetaEntityType::AD:
                    if (class_exists($syncService)) {
                        return $syncService::syncAds(
                            api: $api,
                            config: $config,
                            startDate: $startDateStr,
                            endDate: $endDateStr,
                            logger: $this->logger,
                            jobId: $jobId,
                            channeledAccounts: $channeledAccounts,
                            parentIdsMap: $filters->parentIdsMap ?? null,
                            entityProcessor: $this->dataProcessor,
                            jobStatusChecker: $shouldContinue
                        );
                    }
                    throw new Exception("FacebookEntitySync service not found in host.");
                case MetaEntityType::CREATIVE:
                    if (class_exists($syncService)) {
                        return $syncService::syncCreatives(
                            api: $api,
                            config: $config,
                            startDate: $startDateStr,
                            endDate: $endDateStr,
                            logger: $this->logger,
                            jobId: $jobId,
                            channeledAccounts: $channeledAccounts,
                            entityProcessor: $this->dataProcessor,
                            jobStatusChecker: $shouldContinue
                        );
                    }
                    throw new Exception("FacebookEntitySync service not found in host.");
                case MetaSyncScope::ENTITIES:
                    $results = [];
                    $accCfg = $config['AD_ACCOUNT'] ?? [];
                    $this->logger?->info("DEBUG: FacebookMarketingDriver::syncEntities (ENTITIES) - Features config: ".json_encode($accCfg));

                    // 1. Campaigns
                    if (!empty($accCfg[MetaFeature::CAMPAIGNS->value])) {
                        $campResponse = $this->syncEntities(MetaEntityType::CAMPAIGN, $startDate, $endDate, $config, $api, $shouldContinue, $identityMapper);
                        $results['campaigns'] = json_decode($campResponse->getContent(), true);
                    }
                    $campaignMap = $results['campaigns']['authorized_ids_map'] ?? null;

                    // 2. Ad Groups
                    if (!empty($accCfg[MetaFeature::ADSETS->value])) {
                        if ($campaignMap) {
                            $config['filters'] = (object)array_merge((array)($config['filters'] ?? []), ['parentIdsMap' => $campaignMap]);
                        }
                        $agResponse = $this->syncEntities(MetaEntityType::AD_GROUP, $startDate, $endDate, $config, $api, $shouldContinue, $identityMapper);
                        $results['ad_groups'] = json_decode($agResponse->getContent(), true);
                    }
                    $adSetMap = $results['ad_groups']['authorized_ids_map'] ?? null;

                    // 3. Ads
                    if (!empty($accCfg[MetaFeature::ADS->value])) {
                        if ($adSetMap) {
                            $config['filters'] = (object)array_merge((array)($config['filters'] ?? []), ['parentIdsMap' => $adSetMap]);
                        }
                        $results['ads'] = json_decode($this->syncEntities(MetaEntityType::AD, $startDate, $endDate, $config, $api, $shouldContinue, $identityMapper)->getContent(), true);
                    }

                    // 4. Creatives
                    if (!empty($accCfg[MetaFeature::CREATIVES->value])) {
                        $results['creatives'] = json_decode($this->syncEntities(MetaEntityType::CREATIVE, $startDate, $endDate, $config, $api, $shouldContinue, $identityMapper)->getContent(), true);
                    }

                    return new Response(json_encode(['status' => 'success', 'results' => $results]), 200, ['Content-Type' => 'application/json']);
                default:
                    throw new Exception("Entity sync for '{$entity}' not implemented in FacebookMarketingDriver");
            }
        }

        /**
         * @throws Exception
         */
        protected function initializeApi(array $config): FacebookGraphApi
        {
            if (!$this->authProvider || !$this->authProvider->hasCredentials()) {
                throw new Exception("Credentials not configured.");
            }

            $this->logger?->info("DEBUG: FacebookMarketingDriver::initializeApi - START");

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

        /**
         * Resolves the independent breakdown passes to execute for the sync.
         */
        protected function resolveBreakdownPasses(array $accCfg, array $config): array
        {
            $passes = [
                'unbroken' => [
                    'label'          => 'Unbroken (Baseline)',
                    'breakdowns'     => [],
                    'dimension_keys' => [],
                ]
            ];

            $enabledPasses = $accCfg['breakdown_passes'] ?? ($config['breakdown_passes'] ?? null);
            if ($enabledPasses === 'none' || $enabledPasses === 'unbroken' || $enabledPasses === [] || $enabledPasses === false || $enabledPasses === '') {
                return $passes;
            }

            // Normalize enabledPasses to an array of enabled pass keys
            $activePassKeys = [];
            if (is_string($enabledPasses)) {
                $activePassKeys = [$enabledPasses];
            } elseif (is_array($enabledPasses)) {
                // Could be sequential ['demographics'] or associative ['demographics' => true]
                foreach ($enabledPasses as $key => $val) {
                    if (is_int($key) && is_string($val)) {
                        $activePassKeys[] = $val;
                    } elseif ($val) {
                        $activePassKeys[] = $key;
                    }
                }
            }

            if (in_array('none', $activePassKeys, true) || in_array('unbroken', $activePassKeys, true)) return $passes;
            if ($enabledPasses !== null && !$activePassKeys) return $passes;
            $allowedPasses = ['demographics', 'placement', 'geography', 'age', 'gender', 'platform', 'position'];
            if (array_diff($activePassKeys, $allowedPasses)) {
                throw new \InvalidArgumentException('Unsupported Meta Ads breakdown pass.');
            }

            // If explicitly configured, honor configured passes
            if (!empty($activePassKeys)) {
                if (in_array('demographics', $activePassKeys, true)) {
                    $passes['demographics'] = [
                        'label'          => 'Demographics (Age & Gender)',
                        'breakdowns'     => [MetricBreakdown::AGE, MetricBreakdown::GENDER],
                        'dimension_keys' => ['age', 'gender'],
                    ];
                }
                if (in_array('age', $activePassKeys, true)) {
                    $passes['age'] = [
                        'label'          => 'Age',
                        'breakdowns'     => [MetricBreakdown::AGE],
                        'dimension_keys' => ['age'],
                    ];
                }
                if (in_array('gender', $activePassKeys, true)) {
                    $passes['gender'] = [
                        'label'          => 'Gender',
                        'breakdowns'     => [MetricBreakdown::GENDER],
                        'dimension_keys' => ['gender'],
                    ];
                }
                if (in_array('placement', $activePassKeys, true)) {
                    $passes['placement'] = [
                        'label'          => 'Placement (Platform & Position)',
                        'breakdowns'     => ['publisher_platform', 'platform_position'],
                        'dimension_keys' => ['publisher_platform', 'platform_position'],
                    ];
                }
                if (in_array('platform', $activePassKeys, true)) {
                    $passes['platform'] = [
                        'label'          => 'Platform',
                        'breakdowns'     => ['publisher_platform'],
                        'dimension_keys' => ['publisher_platform'],
                    ];
                }
                if (in_array('position', $activePassKeys, true)) {
                    $passes['position'] = [
                        'label'          => 'Position',
                        'breakdowns'     => ['platform_position'],
                        'dimension_keys' => ['platform_position'],
                    ];
                }
                if (in_array('geography', $activePassKeys, true)) {
                    $passes['geography'] = [
                        'label'          => 'Geography (Country)',
                        'breakdowns'     => [MetricBreakdown::COUNTRY],
                        'dimension_keys' => ['country'],
                    ];
                }
            } else {
                // Default: preserve backwards compatibility by running Demographics pass
                $passes['demographics'] = [
                    'label'          => 'Demographics (Age & Gender)',
                    'breakdowns'     => [MetricBreakdown::AGE, MetricBreakdown::GENDER],
                    'dimension_keys' => ['age', 'gender'],
                ];
            }

            return $passes;
        }

        /**
         * @throws GuzzleException
         * @throws Exception
         */
        protected function fetchInsights(
            FacebookGraphApi $api,
            string           $accountId,
            string           $startDate,
            string           $endDate,
            array            $config,
            string           $level = 'account',
            ?callable        $shouldContinue = null,
            ?array           $breakdownsOverride = null
        ): array
        {
            $this->logger?->info("DEBUG: FacebookMarketingDriver::fetchInsights - Requesting level '$level' for '$accountId' from $startDate to $endDate");
            $metricConfig = $this->getMetricsConfig($config, $breakdownsOverride);

            $params = [
                'time_range' => json_encode(['since' => $startDate, 'until' => $endDate]),
                'level'      => $level,
                'fields'     => $metricConfig['fields']
            ];

            $maxRetries = 3;
            $retryCount = 0;
            $currentLimit = 100;

            while ($retryCount < $maxRetries) {
                if ($shouldContinue && !$shouldContinue()) {
                    throw new Exception("Sync aborted by the orchestrator.");
                }
                try {
                    $this->logger?->info("fetchInsights attempt " . ($retryCount + 1) . "/{$maxRetries} for {$accountId} (limit: {$currentLimit})");
                    $res = $api->getAdAccountInsights(
                        adAccountId: $accountId,
                        limit: $currentLimit,
                        metricBreakdown: $metricConfig['breakdowns'],
                        metricSet: $metricConfig['metricSet'],
                        additionalParams: $params,
                        customMetrics: $metricConfig['metrics']
                    );
                    $totalRows = count($res['data'] ?? []);
                    $this->logger?->info("fetchInsights completed for {$accountId} level '{$level}' ({$startDate} to {$endDate}) with {$totalRows} rows.");
                    return $res;
                } catch (Exception $e) {
                    $this->logger?->warning("fetchInsights error for {$accountId} level '{$level}' (Attempt " . ($retryCount + 1) . "/{$maxRetries}): " . $e->getMessage(), [
                        'exception' => get_class($e),
                        'code' => $e->getCode(),
                    ]);
                    if (str_contains($e->getMessage(), 'reduce the amount of data')) {
                        $currentLimit = max(10, (int)floor($currentLimit / 2));
                        $this->logger?->warning("Data limit error for $accountId in fetchInsights: Reducing limit to $currentLimit");
                    }
                    $retryCount++;
                    if ($retryCount >= $maxRetries || $this->isFatal($e)) {
                        if (!$this->isFatal($e) && $this->isHeavyTimeframeError($e) && $startDate < $endDate) {
                            $days = $this->splitDateRangeToDays($startDate, $endDate);
                            if (count($days) > 1) {
                                $this->logger?->warning(
                                    "fetchInsights heavy timeframe error for {$accountId} level '{$level}' ({$startDate} to {$endDate}). "
                                    . "Falling back to " . count($days) . " daily requests."
                                );
                                $mergedData = [];
                                foreach ($days as $day) {
                                    $dayRes = $this->fetchInsights(
                                        $api,
                                        $accountId,
                                        $day,
                                        $day,
                                        $config,
                                        $level,
                                        $shouldContinue,
                                        $breakdownsOverride
                                    );
                                    if (!empty($dayRes['data']) && is_array($dayRes['data'])) {
                                        array_push($mergedData, ...$dayRes['data']);
                                    }
                                }
                                return ['data' => $mergedData];
                            }
                        }

                        $this->logger?->error("fetchInsights FATAL or max retries exceeded for {$accountId}: " . $e->getMessage());
                        throw $e;
                    }
                    usleep(500000 * $retryCount);
                }
            }

            return ['data' => []];
        }

        private function getMetricsConfig(array $config, ?array $breakdownsOverride = null): array
        {
            $customMetrics = $config['metrics'] ?? [];
            $metricSet = isset($config['metric_set'])
                ? (MetricSet::tryFrom((string)$config['metric_set']) ?: MetricSet::KEY)
                : (!empty($customMetrics) ? MetricSet::CUSTOM : MetricSet::KEY);

            $baseFields = 'account_id,account_name,campaign_id,campaign_name,adset_id,adset_name,ad_id,ad_name';

            if ($metricSet === MetricSet::CUSTOM && !empty($customMetrics)) {
                // Force inclusion of fields required for internal driver calculations 
                // regardless of what the user requested for the UI output
                $requiredInternalMetrics = ['results', 'cost_per_result', 'actions', 'action_values'];
                $customMetricsArray = is_array($customMetrics) ? $customMetrics : explode(',', $customMetrics);
                foreach ($requiredInternalMetrics as $reqMetric) {
                    if (!in_array($reqMetric, $customMetricsArray)) {
                        $customMetricsArray[] = $reqMetric;
                    }
                }
                $customMetrics = $customMetricsArray;
                
                $fields = $baseFields.','.implode(',', $customMetricsArray);
            } else {
                $rawFields = $baseFields . ',' . AdAccountPermission::DEFAULT->insightsFields($metricSet) . ',cpm,action_values';
                $fields = implode(',', array_unique(array_filter(array_map('trim', explode(',', $rawFields)))));
            }

            $resolvedBreakdowns = $breakdownsOverride !== null
                ? $breakdownsOverride
                : ($config['breakdowns'] ?? [MetricBreakdown::AGE, MetricBreakdown::GENDER]);

            return [
                'metricSet'  => $metricSet,
                'breakdowns' => $resolvedBreakdowns,
                'fields'     => $fields,
                'metrics'    => is_array($customMetrics) ? $customMetrics : explode(',', (string)$customMetrics)
            ];
        }

        private function isFatal(Exception $e): bool
        {
            $msg = $e->getMessage();

            if (str_contains($msg, 'Error validating access token') || (str_contains($msg, 'OAuthException') && str_contains($msg, 'Code: 190'))) {
                return true;
            }

            return (stripos($msg, '(#100)') !== false || stripos($msg, 'valid insights metric') !== false || stripos($msg, 'permissions') !== false);
        }

        protected function isHeavyTimeframeError(Exception $e): bool
        {
            $msg = $e->getMessage();

            return stripos($msg, 'An unknown error occurred') !== false
                || stripos($msg, 'An unknown error has occurred') !== false
                || stripos($msg, 'reduce the amount of data') !== false;
        }

        /**
         * Split an inclusive YYYY-MM-DD range into individual YYYY-MM-DD dates.
         *
         * @return string[]
         */
        protected function splitDateRangeToDays(string $startDate, string $endDate): array
        {
            try {
                $start = new \DateTimeImmutable($startDate);
                $end = new \DateTimeImmutable($endDate);
            } catch (\Throwable) {
                return [$startDate];
            }

            if ($start >= $end) {
                return [$startDate];
            }

            $days = [];
            $cursor = $start;
            while ($cursor <= $end) {
                $days[] = $cursor->format('Y-m-d');
                $cursor = $cursor->modify('+1 day');
            }

            return $days;
        }

        private function filterInsightRows(array $rows, string $level, array $config): array
        {
            // Calculate results and cost_per_result before filtering
            $rows = array_map(function($row) {
                $nativeResults = 0;
                $hasNativeResults = false;
                if (!empty($row['results']) && is_array($row['results'])) {
                    foreach ($row['results'] as $res) {
                        if (isset($res['values']) && is_array($res['values'])) {
                            foreach ($res['values'] as $val) {
                                if (isset($val['value'])) {
                                    $nativeResults += (float) $val['value'];
                                    $hasNativeResults = true;
                                }
                            }
                        } elseif (isset($res['value'])) {
                            $nativeResults += (float) $res['value'];
                            $hasNativeResults = true;
                        }
                    }
                }

                $results = 0;
                if (!empty($row['actions']) && is_array($row['actions'])) {
                    $actionValues = [];
                    foreach ($row['actions'] as $action) {
                        if (isset($action['action_type']) && isset($action['value'])) {
                            $actionValues[$action['action_type']] = (float) $action['value'];
                        }
                    }

                    // We should not cascade down to link_clicks if higher value actions are missing,
                    // as a missing action means 0 results for that action type.
                    if (isset($actionValues['omni_purchase'])) {
                        $results = $actionValues['omni_purchase'];
                    } elseif (isset($actionValues['purchase'])) {
                        $results = $actionValues['purchase'];
                    } elseif (isset($actionValues['offsite_conversion.fb_pixel_purchase'])) {
                        $results = $actionValues['offsite_conversion.fb_pixel_purchase'];
                    } elseif (isset($actionValues['onsite_conversion.purchase'])) {
                        $results = $actionValues['onsite_conversion.purchase'];
                    } elseif (isset($actionValues['lead'])) {
                        $results = $actionValues['lead'];
                    } elseif (isset($actionValues['offsite_conversion.fb_pixel_lead'])) {
                        $results = $actionValues['offsite_conversion.fb_pixel_lead'];
                    } elseif (isset($actionValues['onsite_conversion.lead'])) {
                        $results = $actionValues['onsite_conversion.lead'];
                    }
                }
                
                $row['results'] = $hasNativeResults ? $nativeResults : $results;

                $nativeCpr = 0;
                $hasNativeCpr = false;
                if (!empty($row['cost_per_result']) && is_array($row['cost_per_result'])) {
                    foreach ($row['cost_per_result'] as $cpr) {
                        if (isset($cpr['values']) && is_array($cpr['values'])) {
                            foreach ($cpr['values'] as $val) {
                                if (isset($val['value'])) {
                                    $nativeCpr += (float) $val['value'];
                                    $hasNativeCpr = true;
                                    break 2; // Usually there's only one cost_per_result that matters for the objective
                                }
                            }
                        } elseif (isset($cpr['value'])) {
                            $nativeCpr += (float) $cpr['value'];
                            $hasNativeCpr = true;
                            break;
                        }
                    }
                }
                
                if ($hasNativeCpr && $nativeCpr > 0) {
                    $row['cost_per_result'] = $nativeCpr;
                } else {
                    $row['cost_per_result'] = $row['results'] > 0 ? ((float) ($row['spend'] ?? 0)) / $row['results'] : 0;
                }
                
                $nativeResultRate = 0;
                $hasNativeResultRate = false;
                if (!empty($row['result_rate']) && is_array($row['result_rate'])) {
                    foreach ($row['result_rate'] as $rr) {
                        if (isset($rr['values']) && is_array($rr['values'])) {
                            foreach ($rr['values'] as $val) {
                                if (isset($val['value'])) {
                                    $nativeResultRate += (float) $val['value'];
                                    $hasNativeResultRate = true;
                                    break 2;
                                }
                            }
                        } elseif (isset($rr['value'])) {
                            $nativeResultRate += (float) $rr['value'];
                            $hasNativeResultRate = true;
                            break;
                        }
                    }
                }
                
                if ($hasNativeResultRate && $nativeResultRate > 0) {
                    $row['result_rate'] = $nativeResultRate;
                } else {
                    $impressions = (float)($row['impressions'] ?? 0);
                    $row['result_rate'] = $impressions > 0 ? ($row['results'] / $impressions) * 100 : 0;
                }

                $roas = 0;
                if (!empty($row['purchase_roas']) && is_array($row['purchase_roas'])) {
                    $roasValues = [];
                    foreach ($row['purchase_roas'] as $roasItem) {
                        if (isset($roasItem['action_type']) && isset($roasItem['value'])) {
                            $roasValues[$roasItem['action_type']] = (float) $roasItem['value'];
                        }
                    }
                    if (isset($roasValues['omni_purchase'])) {
                        $roas = $roasValues['omni_purchase'];
                    } elseif (isset($roasValues['purchase'])) {
                        $roas = $roasValues['purchase'];
                    } elseif (isset($roasValues['offsite_conversion.fb_pixel_purchase'])) {
                        $roas = $roasValues['offsite_conversion.fb_pixel_purchase'];
                    } elseif (isset($roasValues['offsite_conversion'])) {
                        $roas = $roasValues['offsite_conversion'];
                    }
                }
                $row['purchase_roas'] = $roas > 0 ? $roas : ($row['purchase_roas'] ?? 0);
                
                return $row;
            }, $rows);

            // 1. Get filters for all relevant levels to ensure hierarchical consistency
            $campaignInclude = FacebookEntitySync::getFacebookFilter($config, 'CAMPAIGN', 'cache_include');
            $campaignExclude = FacebookEntitySync::getFacebookFilter($config, 'CAMPAIGN', 'cache_exclude');

            $adsetInclude = FacebookEntitySync::getFacebookFilter($config, 'ADSET', 'cache_include');
            $adsetExclude = FacebookEntitySync::getFacebookFilter($config, 'ADSET', 'cache_exclude');

            $adInclude = FacebookEntitySync::getFacebookFilter($config, 'AD', 'cache_include');
            $adExclude = FacebookEntitySync::getFacebookFilter($config, 'AD', 'cache_exclude');

            $creativeInclude = FacebookEntitySync::getFacebookFilter($config, 'CREATIVE', 'cache_include');
            $creativeExclude = FacebookEntitySync::getFacebookFilter($config, 'CREATIVE', 'cache_exclude');

            // If no filters at all, just return everything
            if (!$campaignInclude && !$campaignExclude && !$adsetInclude && !$adsetExclude && !$adInclude && !$adExclude && !$creativeInclude && !$creativeExclude) {
                return $rows;
            }

            return array_filter($rows, function ($row) use (
                $level, $campaignInclude, $campaignExclude, $adsetInclude, $adsetExclude,
                $adInclude, $adExclude, $creativeInclude, $creativeExclude
            ) {
                // 1. Strict Validation: Row must contain the ID for the requested level
                if ($level === 'ad' && (empty(trim((string)($row['ad_id'] ?? ''))) || trim((string)$row['ad_id']) === '0' || empty(trim((string)($row['adset_id'] ?? ''))))) {
                    return false;
                }
                if ($level === 'adset' && (empty(trim((string)($row['adset_id'] ?? ''))) || trim((string)$row['adset_id']) === '0')) {
                    return false;
                }
                if ($level === 'campaign' && (empty(trim((string)($row['campaign_id'] ?? ''))) || trim((string)$row['campaign_id']) === '0')) {
                    return false;
                }

                // 2. Hierarchy Filters
                // A. Check Campaign level (available in most marketing insight levels)
                if (!empty($row['campaign_id']) && ($campaignInclude || $campaignExclude)) {
                    $cId = (string)$row['campaign_id'];
                    $cName = (string)($row['campaign_name'] ?? '');
                    if (!FacebookEntitySync::matchesFilter($cId, $campaignInclude, $campaignExclude) && !FacebookEntitySync::matchesFilter($cName, $campaignInclude, $campaignExclude)) {
                        return false;
                    }
                }

                // B. Check AdSet level
                if (!empty($row['adset_id']) && ($adsetInclude || $adsetExclude)) {
                    $asId = (string)$row['adset_id'];
                    $asName = (string)($row['adset_name'] ?? '');
                    if (!FacebookEntitySync::matchesFilter($asId, $adsetInclude, $adsetExclude) && !FacebookEntitySync::matchesFilter($asName, $adsetInclude, $adsetExclude)) {
                        return false;
                    }
                }

                // C. Check Ad level
                if (!empty($row['ad_id']) && ($adInclude || $adExclude)) {
                    $adId = (string)$row['ad_id'];
                    $adName = (string)($row['ad_name'] ?? '');
                    if (!FacebookEntitySync::matchesFilter($adId, $adInclude, $adExclude) && !FacebookEntitySync::matchesFilter($adName, $adInclude, $adExclude)) {
                        return false;
                    }
                }

                // D. Check Creative level
                if (!empty($row['creative_id']) && ($creativeInclude || $creativeExclude)) {
                    $crId = (string)$row['creative_id'];
                    if (!FacebookEntitySync::matchesFilter($crId, $creativeInclude, $creativeExclude)) {
                        return false;
                    }
                }

                return true;
            });
        }

        /**
         * @inheritdoc
         */
        public function getConfigSchema(): array
        {
            return [
                'global'     => [
                    'enabled'             => false,
                    'max_workers'         => self::DEFAULT_MAX_WORKERS,
                    'cache_history_range' => '2 years',
                    'cache_aggregations'  => false,
                    'metrics_strategy'    => 'default',
                    'breakdown_passes'    => 'demographics',
                ],
                'AD_ACCOUNT' => [
                    'ad_account_metrics' => false,
                    'campaigns'          => true,
                    'campaign_metrics'   => false,
                    'adsets'             => true,
                    'adset_metrics'      => false,
                    'ads'                => true,
                    'ad_metrics'         => true,
                    'creatives'          => false,
                    'creative_metrics'   => false,
                ],
                'entity'     => [
                    'id'                   => '',
                    'name'                 => '',
                    'enabled'              => true,
                    'exclude_from_caching' => false,
                    'lost_access'          => false,
                ],
                'metrics'    => [
                    'spend'           => ['enabled' => false, 'format' => 'currency', 'precision' => 2],
                    'clicks'                => ['enabled' => false, 'format' => 'number', 'precision' => 0],
                    'inline_link_clicks'    => ['enabled' => false, 'format' => 'number', 'precision' => 0],
                    'impressions'           => ['enabled' => false, 'format' => 'number', 'precision' => 0],
                    'reach'                 => ['enabled' => false, 'format' => 'number', 'precision' => 0],
                    'frequency'             => ['enabled' => false, 'format' => 'number', 'precision' => 2],
                    'ctr'                   => ['enabled' => false, 'format' => 'percent', 'precision' => 2],
                    'inline_link_click_ctr' => ['enabled' => false, 'format' => 'percent', 'precision' => 2],
                    'cpc'             => ['enabled' => false, 'format' => 'currency', 'precision' => 2, 'sparkline_direction' => 'inverted'],
                    'cpm'             => ['enabled' => false, 'format' => 'currency', 'precision' => 2, 'sparkline_direction' => 'inverted'],
                    'results'         => ['enabled' => false, 'format' => 'number', 'precision' => 0],
                    'cost_per_result' => ['enabled' => false, 'format' => 'currency', 'precision' => 2, 'sparkline_direction' => 'inverted'],
                    'result_rate'     => ['enabled' => false, 'format' => 'percent', 'precision' => 2],
                    'purchase_roas'   => ['enabled' => false, 'format' => 'number', 'precision' => 2],
                    'actions'         => ['enabled' => false, 'format' => 'number', 'precision' => 0],
                ]
            ];
        }

        /**
         * @inheritdoc
         */
        public function validateConfig(array $config): array
        {
            $schema = $this->getConfigSchema();
            $this->logger?->info("DEBUG: FacebookMarketingDriver::validateConfig - START (input AD_ACCOUNT adset_metrics: ".json_encode($config['AD_ACCOUNT']['adset_metrics'] ?? 'MISSING').")");
            $this->logger?->info("DEBUG: FacebookMarketingDriver::validateConfig - START (input AD_ACCOUNT: ".json_encode($config['AD_ACCOUNT'] ?? 'MISSING').")");

            // 1. Hydrate 'global' (top-level)

            $config = ConfigSchemaRegistryService::hydrate(
                $this->getChannel(),
                'global',
                $config,
                $schema
            );

            // 2. Hydrate 'AD_ACCOUNT' (nested)
            if (isset($config['AD_ACCOUNT']) && is_array($config['AD_ACCOUNT'])) {
                $config['AD_ACCOUNT'] = array_replace_recursive(
                    $schema['AD_ACCOUNT'] ?? [],
                    $config['AD_ACCOUNT']
                );
            } elseif (!isset($config['AD_ACCOUNT'])) {
                $config['AD_ACCOUNT'] = $schema['AD_ACCOUNT'] ?? [];
            }

            // 3. Hydrate 'entity' (base template) - ONLY if it's an array
            if (isset($config['entity']) && is_array($config['entity'])) {
                $config['entity'] = array_replace_recursive(
                    $schema['entity'] ?? [],
                    $config['entity']
                );
            } elseif (!isset($config['entity'])) {
                $config['entity'] = $schema['entity'] ?? [];
            }

            $envOverrides = $this->getEnvMapping();

            foreach ($envOverrides as $envKey => $configPath) {
                $val = getenv($envKey);
                if ($val !== false && $val !== '') {
                    $config[$configPath] = $val;
                }
            }

            $tokenPath = $_ENV['FACEBOOK_TOKEN_PATH'] ?? $config['graph_token_path'] ?? './storage/tokens/facebook_tokens.json';
            if (is_string($tokenPath) && str_starts_with($tokenPath, './')) {
                $tokenPath = getcwd().substr($tokenPath, 1);
            }

            if (file_exists($tokenPath)) {
                $tokens = json_decode(file_get_contents($tokenPath), true);
                $tokenData = $tokens['facebook_auth'] ?? $tokens['facebook_marketing'] ?? [];
                $marketingToken = $tokenData['access_token'] ?? null;
                $marketingUserId = $tokenData['user_id'] ?? null;

                if ($marketingToken) {
                    $config['graph_user_access_token'] = $marketingToken;
                    $config['access_token'] = $marketingToken;
                }
                if ($marketingUserId) {
                    $config['user_id'] = $marketingUserId;
                }
            }

            if (isset($config['AD_ACCOUNT'])) {
                $globalAdAccountDefaults = $config['AD_ACCOUNT'];
                $newAdAccounts = [];
                foreach ($config['ad_accounts'] ?? [] as $adAccount) {
                    $merged = array_merge($globalAdAccountDefaults, $adAccount);
                    $id = (string)($merged['id'] ?? '');
                    if ($id) {
                        $newAdAccounts[$id] = $merged;
                    } else {
                        $newAdAccounts[] = $merged;
                    }
                }
                $config['ad_accounts'] = $newAdAccounts;
            }

            // 4. Handle Sync Window (History Range)
            if (empty($config['startDate']) && empty($config['start_date']) && !empty($config['cache_history_range'])) {
                $config['startDate'] = date('Y-m-d', strtotime('-'.$config['cache_history_range']));
            }

            return $config;
        }

        public function seedDemoData(SeederInterface $seeder, array $config = []): void
        {
            $output = $config['output'] ?? null;
            if ($output) $output->writeln("🚀 Facebook Marketing (5 Campaigns, 180 Days)...");

            $faker = \Faker\Factory::create('en_US');
            $dates = $seeder->getDates(180);

            $fbChan = \Anibalealvarezs\ApiSkeleton\Enums\Channel::facebook_marketing;

            $demoAccount = $seeder->resolveEntity('account', ['name' => 'Demo Agency Marketing']);

            $adAccountId = "act_".$faker->numerify('################');
            $ca = $seeder->resolveEntity('channeled_account', [
                'platformId' => $adAccountId,
                'account'    => $demoAccount,
                'type'       => MetaEntityType::META_AD_ACCOUNT->value,
                'channel'    => \Anibalealvarezs\ApiSkeleton\Enums\Channel::facebook_marketing->value,
                'name'       => "Demo Ad Account"
            ]);

            $campaigns = [];
            for ($i = 1; $i <= 5; $i++) {
                $cId = $faker->numerify('##########');
                $cName = "Demo ".$faker->catchPhrase()." Campaign";

                $campaign = $seeder->resolveEntity('campaign', [
                    'campaignId' => $cId,
                    'name'       => $cName
                ]);

                $chanCampaign = $seeder->resolveEntity('channeled_campaign', [
                    'platformId'       => $cId,
                    'channel'          => \Anibalealvarezs\ApiSkeleton\Enums\Channel::facebook_marketing->value,
                    'channeledAccount' => $ca,
                    'campaign'         => $campaign,
                    'budget'           => $faker->randomFloat(2, 50, 500)
                ]);

                $adGroups = [];
                for ($j = 1; $j <= 2; $j++) {
                    $agId = $faker->numerify('##########');
                    $agName = "AdSet $j - ".$faker->word();

                    $chanAdGroup = $seeder->resolveEntity('channeled_ad_group', [
                        'platformId'        => $agId,
                        'channel'           => \Anibalealvarezs\ApiSkeleton\Enums\Channel::facebook_marketing->value,
                        'name'              => $agName,
                        'channeledAccount'  => $ca,
                        'campaign'          => $campaign,
                        'channeledCampaign' => $chanCampaign
                    ]);

                    for ($k = 1; $k <= 2; $k++) {
                        $adId = $faker->numerify('##########');
                        $adName = "Ad $k (".$faker->colorName().")";

                        $chanAd = $seeder->resolveEntity('channeled_ad', [
                            'platformId'        => $adId,
                            'channel'           => \Anibalealvarezs\ApiSkeleton\Enums\Channel::facebook_marketing->value,
                            'name'              => $adName,
                            'channeledAccount'  => $ca,
                            'channeledAdGroup'  => $chanAdGroup,
                            'channeledCampaign' => $chanCampaign
                        ]);

                        $adGroups[] = ['chanAd' => $chanAd, 'chanAdGroup' => $chanAdGroup, 'chanCampaign' => $chanCampaign];
                    }
                }
                $campaigns[] = ['campaign' => $campaign, 'chanCampaign' => $chanCampaign, 'adGroups' => $adGroups];
            }

            $dimManager = $seeder->getDimensionManager();
            $countryEnumValues = ['USA', 'ESP', 'MEX', 'COL'];
            $deviceEnumValues = ['desktop', 'mobile', 'tablet'];

            $countries = [];
            foreach ($countryEnumValues as $code) {
                $countries[$code] = $seeder->resolveEntity('country', ['name' => $code]);
            }

            $devices = [];
            foreach ($deviceEnumValues as $type) {
                $devices[$type] = $seeder->resolveEntity('device', ['type' => $type]);
            }

            foreach ($dates as $date) {
                foreach ($campaigns as $cpData) {
                    foreach ($cpData['adGroups'] as $agData) {
                        foreach ($seeder->getAges() as $age) {
                            foreach ($seeder->getGenders() as $gender) {
                                $code = $countryEnumValues[array_rand($countryEnumValues)];
                                $type = $deviceEnumValues[array_rand($deviceEnumValues)];
                                $country = $countries[$code];
                                $device = $devices[$type];

                                $dimSet = $dimManager->resolveDimensionSet([
                                    ['dimensionKey' => 'age', 'dimensionValue' => $age],
                                    ['dimensionKey' => 'gender', 'dimensionValue' => $gender],
                                ]);

                                $imps = rand(10, 100);
                                $clicks = (int)($imps * rand(1, 5) / 100);
                                $spend = (float)($clicks * rand(5, 20) / 10);

                                $metrics = ['impressions' => $imps, 'clicks' => $clicks, 'spend' => $spend];

                                foreach ($metrics as $name => $val) {
                                    if ($val <= 0) continue;
                                    $seeder->queueMetric(
                                        channel: $fbChan,
                                        name: $name,
                                        date: $date,
                                        value: $val,
                                        setId: $dimSet->id,
                                        adId: $agData['chanAd']->id,
                                        agId: $agData['chanAdGroup']->id,
                                        cpId: $cpData['chanCampaign']->id,
                                        caId: $ca->id,
                                        gAccId: $demoAccount->id,
                                        gCpId: $cpData['campaign']->id,
                                        accName: $demoAccount->getTitle(),
                                        caPId: (string)$ca->getPlatformId(),
                                        gCpPId: (string)$cpData['campaign']->getPlatformId(),
                                        cpPId: (string)$cpData['chanCampaign']->getPlatformId(),
                                        data: json_encode($metrics)
                                    );
                                }
                            }
                        }
                    }
                }
                if ($output) $output->write(".");
            }
            if ($output) $output->writeln("\n   - Facebook Marketing complete.");
        }

        public function boot(): void
        {
            RepositoryRegistry::registerRelations([
                'linked_fb_page_id' => ['table' => 'channeled_accounts', 'fk' => 'channeled_account_id', 'field' => 'data', 'alias' => 'rca', 'isJSON' => true, 'jsonPath' => 'facebook_page_id', 'isAttribute' => true],
            ]);
        }

        public static function getAssetPatterns(): array
        {
            return [
                MetaEntityType::META_AD_ACCOUNT->value => [
                    'category'          => AssetCategory::IDENTITY,
                    'key'               => 'ad_accounts',
                    'channeled_account' => [
                        'platform_id'             => [
                            'type' => 'raw',
                            'key'  => 'id'
                        ],
                        'platform_created_at_key' => 'created_time',
                        'name_key'                => 'name',
                        'type'                    => MetaEntityType::META_AD_ACCOUNT->value,
                        'data_key'                => 'data'
                    ]
                ]
            ];
        }

        public static function getChanneledAccounts(array $asset): array
        {
            return [
                // Ad account
                [
                    'platformId'        => self::getPlatformId($asset, AssetCategory::IDENTITY, MetaEntityType::META_AD_ACCOUNT->value),
                    'platformCreatedAt' => self::getChanneledAccountPlatformCreatedAt(asset: $asset),
                    'name'              => self::getChanneledAccountName(asset: $asset),
                    'type'              => self::getChanneledAccountType(),
                    'enabled'           => filter_var($asset['enabled'] ?? true, FILTER_VALIDATE_BOOLEAN),
                    'data'              => self::getChanneledAccountData(asset: $asset)
                ]
            ];
        }

        public static function getPlatformId(array $asset, AssetCategory $category, string $context): string
        {
            return match ($category) {
                AssetCategory::IDENTITY => match ($context) {
                    MetaEntityType::META_AD_ACCOUNT->value => self::deriveAdAccountId($asset, 'id'),
                    default => ''
                },
                AssetCategory::CAMPAIGN => self::deriveMarketingId($asset, 'id'),
                AssetCategory::GROUPING => self::deriveMarketingId($asset, 'id'),
                AssetCategory::UNIT => self::deriveMarketingId($asset, 'id'),
                default => (string)($asset['id'] ?? '')
            };
        }

        public static function getCanonicalId(array $asset, AssetCategory $category, string $context): string
        {
            return self::getPlatformId($asset, $category, $context);
        }

        private static function deriveAdAccountId(array $asset, string $key): string
        {
            $pId = isset($asset[$key]) ? FieldsNormalizerHelper::getCleanString($asset[$key]) : '';

            return $pId ? str_replace('act_', '', $pId) : '';
        }

        private static function deriveMarketingId(array $asset, string $key): string
        {
            return isset($asset[$key]) ? FieldsNormalizerHelper::getCleanString($asset[$key]) : '';
        }

        // CHANNELED ACCOUNT FIELDS

        public static function getChanneledAccountPlatformId(array $asset, ?string $key = null, string|MetaEntityType $entityType = MetaEntityType::META_AD_ACCOUNT): string
        {
            $idKey = $key ?: 'id';

            return isset($asset[$idKey]) && ($asset[$idKey]) ? self::getPlatformId($asset, AssetCategory::IDENTITY, MetaEntityType::META_AD_ACCOUNT->value) : '';
        }

        public static function getChanneledAccountPlatformCreatedAt(array $asset, ?string $key = null, string|MetaEntityType $entityType = MetaEntityType::META_AD_ACCOUNT): string
        {
            $idKey = $key ?: 'created_time';

            return isset($asset[$idKey]) ? FieldsNormalizerHelper::getCleanString($asset[$idKey]) : '';
        }

        public static function getChanneledAccountName(array $asset, ?string $key = null, string|MetaEntityType $entityType = MetaEntityType::META_AD_ACCOUNT): string
        {
            $idKey = $key ?: 'name';

            return isset($asset[$idKey]) ? FieldsNormalizerHelper::getCleanString($asset[$idKey]) : '';
        }

        public static function getChanneledAccountType(string|MetaEntityType $entityType = MetaEntityType::META_AD_ACCOUNT): string
        {
            return $entityType instanceof MetaEntityType ? $entityType->value : $entityType;
        }

        public static function getChanneledAccountData(array $asset, ?string $key = null, string|MetaEntityType $entityType = MetaEntityType::META_AD_ACCOUNT): array
        {
            $idKey = $key ?: 'data';

            return isset($asset[$idKey]) ? FieldsNormalizerHelper::getCleanArray($asset[$idKey]) : [];
        }

        public function getCleanHostname(string $hostname): string
        {
            if (str_contains($hostname, 'sc-domain:')) {
                $hostname = str_replace('sc-domain:', '', $hostname);
            } else {
                $hostname = parse_url($hostname, PHP_URL_HOST);
            }

            return $hostname;
        }

        public function getCleanId(string $id): string
        {
            return self::getPlatformId(['id' => $id], AssetCategory::IDENTITY, MetaEntityType::META_AD_ACCOUNT->value);
        }

        /**
         * @inheritdoc
         */
        public static function getPageTypes(): array
        {
            return [
                MetaEntityType::META_AD_ACCOUNT->value => 'Meta Ad Account'
            ];
        }

        /**
         * @inheritdoc
         */
        public static function getAccountTypes(): array
        {
            return [
                MetaEntityType::META_AD_ACCOUNT->value => 'Meta Ad Account'
            ];
        }

        /**
         * @inheritdoc
         */
        public static function getEntityPaths(): array
        {
            return [];
        }

        /**
         * @inheritdoc
         */
        public function prepareUiConfig(array $channelConfig): array
        {
            $ui = [];
            if (class_exists('\Anibalealvarezs\ApiDriverCore\Services\ConfigSchemaRegistryService')) {
                $ui['fb_metrics_config'] = ConfigSchemaRegistryService::hydrate('facebook_marketing', 'metrics', $channelConfig['metrics_config'] ?? []);
            } else {
                $ui['fb_metrics_config'] = $channelConfig['metrics_config'] ?? [];
            }

            $ui['fb_marketing_enabled'] = $channelConfig['enabled'] ?? false;
            $ui['fb_marketing_history_range'] = $channelConfig['cache_history_range'] ?? '2 years';
            $ui['fb_marketing_cron_entities_hour'] = $channelConfig['cron_entities_hour'] ?? 1;
            $ui['fb_marketing_cron_entities_minute'] = $channelConfig['cron_entities_minute'] ?? 0;
            $ui['fb_marketing_cron_recent_hour'] = $channelConfig['cron_recent_hour'] ?? 5;
            $ui['fb_marketing_cron_recent_minute'] = $channelConfig['cron_recent_minute'] ?? 0;
            $ui['fb_metrics_strategy'] = $channelConfig['metrics_strategy'] ?? 'default';
            $ui['fb_marketing_granular_sync'] = $channelConfig['granular_sync'] ?? false;
            $ui['fb_marketing_max_workers'] = (int)($channelConfig['max_workers'] ?? self::DEFAULT_MAX_WORKERS);

            $ui['fb_cache_chunk_size'] = $channelConfig['cache_chunk_size'] ?? '1 week';
            $ui['fb_ad_account_ids'] = [];
            $ui['fb_ad_accounts_full_config'] = $channelConfig['ad_accounts'] ?? [];
            foreach ($ui['fb_ad_accounts_full_config'] as $a) {
                if (!empty($a['enabled'])) {
                    $ui['fb_ad_account_ids'][] = (string)$a['id'];
                }
            }

            $features = ['ad_account_metrics', 'campaigns', 'campaign_metrics', 'adsets', 'adset_metrics', 'ads', 'ad_metrics', 'creatives', 'creative_metrics'];
            foreach ($features as $f) {
                $ui['fb_feature_toggles'][$f] = $channelConfig['AD_ACCOUNT'][$f] ?? false;
            }
            $ui['fb_feature_toggles']['cache_aggregations'] = $channelConfig['cache_aggregations'] ?? false;

            $entities = ['CAMPAIGN', 'ADSET', 'AD', 'CREATIVE'];
            foreach ($entities as $e) {
                $ui['fb_entity_filters'][$e] = $channelConfig[$e]['cache_include'] ?? '';
            }

            return $ui;
        }

        /**
         * @inheritdoc
         * @throws Exception
         */
        public function initializeEntities(array $config = []): array
        {
            $totalStart = microtime(true);

            error_log("TRACE: [facebook_marketing] Hook started. Fetching available assets...");
            $assets = $this->fetchAvailableAssets(throwOnError: true, config: $config);
            error_log("TRACE: [facebook_marketing] Assets fetched successfully.");
            $this->logger?->info("TRACE: [facebook_marketing] Assets fetched: ".count($assets['ad_accounts'] ?? [])." ad accounts, ".count($assets['facebook_pages'] ?? [])." pages.");

            $initializerClass = '\\Anibalealvarezs\\MetaHubDriver\\Services\\MetaInitializerService';
            if (!class_exists($initializerClass)) {
                $this->logger?->error("TRACE: [facebook_marketing] Initializer class not found: $initializerClass");

                return ['initialized' => 0, 'skipped' => 0];
            }

            $initializer = new $initializerClass($this->logger);

            $identityMapper = $config['identityMapper'] ?? null;
            $dataProcessor = $config['dataProcessor'] ?? null;

            if (!$identityMapper || !$dataProcessor) {
                $this->logger?->error("TRACE: [facebook_marketing] Callbacks missing.");

                return ['initialized' => 0, 'skipped' => 0, 'error' => 'Callbacks missing'];
            }

            $this->logger?->info("TRACE: [facebook_marketing] Calling initializer->initialize()...");
            $adAccounts = $assets['ad_accounts'] ?? [];
            foreach ($adAccounts as $key => $acc) {
                $adAccounts[$key]['id'] = self::getPlatformId($acc, AssetCategory::IDENTITY, MetaEntityType::META_AD_ACCOUNT->value);
            }

            error_log("TRACE: [facebook_marketing] Calling MetaInitializerService->initialize...");
            $results = $initializer->initialize(
                $this->getChannel(),
                $config,
                [
                    'ad_accounts' => $adAccounts,
                    'pages'       => $assets['facebook_pages'] ?? []
                ],
                $identityMapper,
                $dataProcessor
            );
            $totalTime = round(microtime(true) - $totalStart, 2);
            error_log("TRACE: [facebook_marketing] MetaInitializerService->initialize completed in {$totalTime}s.");
            $this->logger?->info("TRACE: [facebook_marketing] Initialization complete. Results: ".json_encode($results));

            return $results;
        }

        /**
         * @inheritdoc
         */
        public static function getInstanceRules(): array
        {
            return [
                'history_months'     => 24,
                'entities_sync'      => 'entities',
                'recent_cron_hour'   => 5,
                'recent_cron_minute' => 30,
            ];
        }

        /**
         * @inheritdoc
         */
        public function getConfigurationJs(): string
        {
            $jsPath = __DIR__.'/js/FacebookMarketingConfigHandler.js';

            return file_exists($jsPath) ? file_get_contents($jsPath) : "";
        }

        public static function supportsLiveWindow(string $metric): bool
        {
            $supported = ['reach', 'frequency', 'average_frequency', 'total_reach'];
            return in_array(strtolower($metric), $supported, true);
        }

        /** Identity fields used to reconcile live rows with stored entities. */
        public function getLiveWindowIdentityDimensions(): array
        {
            return [
                'channeledcampaign' => ['type' => 'campaign', 'stored_id' => 'channeledCampaign_id', 'stored_ids' => ['channeledCampaign_id', 'campaign_id'], 'provider_id' => 'campaign_id'],
                'campaign_name' => ['type' => 'campaign', 'stored_id' => 'campaign_id', 'stored_ids' => ['campaign_id', 'channeledCampaign_id'], 'provider_id' => 'campaign_id'],
                'campaign' => ['type' => 'campaign', 'stored_id' => 'campaign_id', 'stored_ids' => ['campaign_id', 'channeledCampaign_id'], 'provider_id' => 'campaign_id'],
                'adgroup' => ['type' => 'ad_group', 'stored_id' => 'adGroup_id', 'provider_id' => 'adset_id'],
                'adset_name' => ['type' => 'ad_group', 'stored_id' => 'adGroup_id', 'provider_id' => 'adset_id'],
                'ad_group_name' => ['type' => 'ad_group', 'stored_id' => 'adGroup_id', 'provider_id' => 'adset_id'],
                'ad_group' => ['type' => 'ad_group', 'stored_id' => 'adGroup_id', 'provider_id' => 'adset_id'],
                'adset' => ['type' => 'ad_group', 'stored_id' => 'adGroup_id', 'provider_id' => 'adset_id'],
                'ad_name' => ['type' => 'ad', 'stored_id' => 'ad_id', 'provider_id' => 'ad_id'],
                'ad' => ['type' => 'ad', 'stored_id' => 'ad_id', 'provider_id' => 'ad_id'],
            ];
        }

        public function fetchLiveWindow(
            array $config,
            string $platformId,
            array $metrics,
            string $startDate,
            string $endDate,
            array $dimensions = [],
            array $filters = []
        ): array {
            $api = $this->initializeApi($config);
            $accountId = str_starts_with($platformId, 'act_') ? $platformId : 'act_' . $platformId;

            $metaFields = [];
            foreach ($metrics as $m) {
                $norm = strtolower($m);
                if (in_array($norm, ['reach', 'total_reach'], true)) {
                    $metaFields['reach'] = $m;
                } elseif (in_array($norm, ['frequency', 'average_frequency'], true)) {
                    $metaFields['frequency'] = $m;
                }
            }

            if (empty($metaFields)) {
                return [];
            }

            $timeIncrement = 'all_days';
            $timeDimKey = null;
            $timeGranularity = null;
            $level = 'account';
            $extraFields = [];
            $entityDimMap = [];

            foreach ($dimensions as $dim) {
                $normDim = strtolower(trim((string)$dim));
                if (str_starts_with($normDim, 'trailing_')) {
                    $timeIncrement = 1;
                    $timeDimKey = (string)$dim;
                    $timeGranularity = 'day';
                } elseif (str_contains($normDim, 'semiannual') || str_contains($normDim, 'half')) {
                    $timeDimKey = (string)$dim;
                    $timeGranularity = 'semiannual';
                } elseif (str_contains($normDim, 'year') || str_contains($normDim, 'annual')) {
                    $timeDimKey = (string)$dim;
                    $timeGranularity = 'year';
                } elseif (str_contains($normDim, 'quarter')) {
                    $timeDimKey = (string)$dim;
                    $timeGranularity = 'quarter';
                } elseif (str_contains($normDim, 'month')) {
                    $timeIncrement = 'monthly';
                    $timeDimKey = (string)$dim;
                    $timeGranularity = 'month';
                } elseif (str_contains($normDim, 'week')) {
                    $timeDimKey = (string)$dim;
                    $timeGranularity = 'week';
                } elseif (str_contains($normDim, 'day') || str_contains($normDim, 'daily') || in_array($normDim, ['date', 'metric_date'], true)) {
                    $timeIncrement = 1;
                    $timeDimKey = (string)$dim;
                    $timeGranularity = 'day';
                } elseif (in_array($normDim, ['campaign', 'campaign_name', 'channeledcampaign'], true)) {
                    if ($level === 'account') $level = 'campaign';
                    $extraFields[] = 'campaign_name';
                    $entityDimMap[(string)$dim] = 'campaign_name';
                } elseif (in_array($normDim, ['campaign_id', 'campaign_platform_id'], true)) {
                    if ($level === 'account') $level = 'campaign';
                    $extraFields[] = 'campaign_id';
                    $entityDimMap[(string)$dim] = 'campaign_id';
                } elseif (in_array($normDim, ['adset', 'ad_group', 'adgroup', 'adset_name', 'ad_group_name'], true)) {
                    if ($level !== 'ad') {
                        $level = 'adset';
                    }
                    $extraFields[] = 'adset_name';
                    $entityDimMap[(string)$dim] = 'adset_name';
                } elseif (in_array($normDim, ['ad', 'ad_name'], true)) {
                    $level = 'ad';
                    $extraFields[] = 'ad_name';
                    $entityDimMap[(string)$dim] = 'ad_name';
                }
            }

            $identityDimensions = $this->getLiveWindowIdentityDimensions();
            foreach ($dimensions as $dimension) {
                $descriptor = $identityDimensions[strtolower((string) $dimension)] ?? null;
                if ($descriptor !== null) $extraFields[] = $descriptor['provider_id'];
            }
            $fields = array_values(array_unique(array_merge(array_keys($metaFields), $extraFields)));

            $metaFiltering = $this->buildLiveWindowFiltering($filters);

            if (in_array($timeGranularity, ['week', 'quarter', 'semiannual', 'year'], true)) {
                return $this->fetchBucketedLiveWindow(
                    $api,
                    $accountId,
                    $fields,
                    $metaFields,
                    $entityDimMap,
                    $metaFiltering,
                    $level,
                    $timeDimKey,
                    $timeGranularity,
                    $startDate,
                    $endDate
                );
            }

            $params = [
                'time_range' => json_encode(['since' => $startDate, 'until' => $endDate]),
                'level' => $level,
                'fields' => implode(',', $fields),
                'time_increment' => $timeIncrement,
            ];

            if ($metaFiltering !== []) {
                $params['filtering'] = json_encode($metaFiltering);
            }

            $res = $api->getAdAccountInsights(
                adAccountId: $accountId,
                limit: 500,
                metricBreakdown: [],
                metricSet: \Anibalealvarezs\FacebookGraphApi\Enums\MetricSet::CUSTOM,
                additionalParams: $params,
                customMetrics: $fields
            );

            $data = $res['data'] ?? [];
            if (empty($data)) {
                return [];
            }

            $outputRows = [];
            foreach ($data as $row) {
                $outputRow = [];
                if ($timeDimKey !== null && isset($row['date_start'])) {
                    $outputRow[$timeDimKey] = $timeGranularity === 'month'
                        ? substr((string)$row['date_start'], 0, 7)
                        : (string)$row['date_start'];
                }
                foreach ($entityDimMap as $dimKey => $metaField) {
                    if (isset($row[$metaField])) {
                        $outputRow[$dimKey] = $row[$metaField];
                    }
                }
                foreach (['campaign_id', 'adset_id', 'ad_id'] as $identityField) {
                    if (isset($row[$identityField])) $outputRow['_live_identity'][$identityField] = (string) $row[$identityField];
                }
                foreach ($metaFields as $metaKey => $requestedKey) {
                    if (isset($row[$metaKey])) {
                        $val = (float)$row[$metaKey];
                        $outputRow[$metaKey] = $val;
                        $outputRow[$requestedKey] = $val;
                    }
                }
                $outputRows[] = $outputRow;
            }

            return $outputRows;
        }

        /**
         * Fetches deduplicated live window metrics for granularities not natively supported
         * by Meta's `time_increment` (such as `quarter` and `year`) using one `all_days` call per bucket.
         */
        private function fetchBucketedLiveWindow(
            $api,
            string $accountId,
            array $fields,
            array $metaFields,
            array $entityDimMap,
            array $metaFiltering,
            string $level,
            string $timeDimKey,
            string $granularity,
            string $startDate,
            string $endDate
        ): array {
            $cursor = new \DateTimeImmutable($startDate);
            $end = new \DateTimeImmutable($endDate);
            $outputRows = [];

            while ($cursor <= $end) {
                $year = (int)$cursor->format('Y');
                if ($granularity === 'year') {
                    $bucketStart = $cursor->format('Y-01-01');
                    $bucketEnd = min($endDate, $cursor->format('Y-12-31'));
                    $bucketLabel = $cursor->format('Y');
                    $next = new \DateTimeImmutable(($year + 1) . '-01-01');
                } elseif ($granularity === 'semiannual') {
                    $half = ((int)$cursor->format('n') <= 6) ? 1 : 2;
                    $halfStartMonth = $half === 1 ? 1 : 7;
                    $hStart = new \DateTimeImmutable(sprintf('%04d-%02d-01', $year, $halfStartMonth));
                    $hEnd = $hStart->modify('+6 months -1 day');
                    $bucketStart = $hStart->format('Y-m-d');
                    $bucketEnd = min($endDate, $hEnd->format('Y-m-d'));
                    $bucketLabel = sprintf('%04d-S%d', $year, $half);
                    $next = $hStart->modify('+6 months');
                } elseif ($granularity === 'week') {
                    $wStart = $cursor->modify('monday this week');
                    $wEnd = $wStart->modify('+6 days');
                    $bucketStart = $wStart->format('Y-m-d');
                    $bucketEnd = min($endDate, $wEnd->format('Y-m-d'));
                    $bucketLabel = $wStart->format('o-\WW');
                    $next = $wStart->modify('+7 days');
                } else {
                    $quarter = (int)ceil((int)$cursor->format('n') / 3);
                    $qStartMonth = ($quarter - 1) * 3 + 1;
                    $qStart = new \DateTimeImmutable(sprintf('%04d-%02d-01', $year, $qStartMonth));
                    $qEnd = $qStart->modify('+3 months -1 day');
                    $bucketStart = $qStart->format('Y-m-d');
                    $bucketEnd = min($endDate, $qEnd->format('Y-m-d'));
                    $bucketLabel = sprintf('%04d-Q%d', $year, $quarter);
                    $next = $qStart->modify('+3 months');
                }

                $since = max($startDate, $bucketStart);
                $params = [
                    'time_range' => json_encode(['since' => $since, 'until' => $bucketEnd]),
                    'level' => $level,
                    'fields' => implode(',', $fields),
                    'time_increment' => 'all_days',
                ];
                if ($metaFiltering !== []) {
                    $params['filtering'] = json_encode($metaFiltering);
                }

                $res = $api->getAdAccountInsights(
                    adAccountId: $accountId,
                    limit: 500,
                    metricBreakdown: [],
                    metricSet: \Anibalealvarezs\FacebookGraphApi\Enums\MetricSet::CUSTOM,
                    additionalParams: $params,
                    customMetrics: $fields
                );

                foreach ($res['data'] ?? [] as $row) {
                    $outputRow = [$timeDimKey => $bucketLabel];
                    foreach ($entityDimMap as $dimKey => $metaField) {
                        if (isset($row[$metaField])) {
                            $outputRow[$dimKey] = $row[$metaField];
                        }
                    }
                    foreach (['campaign_id', 'adset_id', 'ad_id'] as $identityField) {
                        if (isset($row[$identityField])) $outputRow['_live_identity'][$identityField] = (string) $row[$identityField];
                    }
                    foreach ($metaFields as $metaKey => $requestedKey) {
                        if (isset($row[$metaKey])) {
                            $val = (float)$row[$metaKey];
                            $outputRow[$metaKey] = $val;
                            $outputRow[$requestedKey] = $val;
                        }
                    }
                    $outputRows[] = $outputRow;
                }

                $cursor = $next;
            }

            return $outputRows;
        }

        /**
         * Translates APIs Hub filter conditions into Meta Insights API `filtering` objects.
         *
         * @param array<string, mixed> $filters
         * @return array<int, array{field: string, operator: string, value: mixed}>
         */
        private function buildLiveWindowFiltering(array $filters): array
        {
            $fieldMap = [
                'campaign' => 'campaign.name',
                'campaign_name' => 'campaign.name',
                'channeledcampaign' => 'campaign.name',
                'channeled_campaign' => 'campaign.name',
                'campaign_id' => 'campaign.id',
                'campaign_platform_id' => 'campaign.id',
                'adset' => 'adset.name',
                'ad_group' => 'adset.name',
                'adgroup' => 'adset.name',
                'channeled_ad_group' => 'adset.name',
                'adset_name' => 'adset.name',
                'ad_group_name' => 'adset.name',
                'adset_id' => 'adset.id',
                'ad_group_id' => 'adset.id',
                'ad' => 'ad.name',
                'ad_name' => 'ad.name',
                'ad_id' => 'ad.id',
            ];

            $filtering = [];
            foreach ($filters as $rawField => $condition) {
                $normField = strtolower(trim((string)$rawField));
                if (!isset($fieldMap[$normField])) {
                    continue;
                }
                $metaField = $fieldMap[$normField];

                if (is_object($condition)) {
                    $condition = (array)$condition;
                }

                // Handle both a single condition ['operator' => ..., 'value' => ...]
                // and a list of conditions [['operator' => ..., 'value' => ...]]
                $items = (is_array($condition) && !array_key_exists('value', $condition) && isset($condition[0]))
                    ? $condition
                    : [$condition];

                foreach ($items as $item) {
                    if (is_object($item)) {
                        $item = (array)$item;
                    }
                    if (is_array($item) && array_key_exists('value', $item)) {
                        $op = strtolower(trim((string)($item['operator'] ?? 'eq')));
                        $val = $item['value'];
                        $metaOp = match ($op) {
                            'contains', 'like', 'ilike' => 'CONTAIN',
                            'not_contains', 'not_like', 'not_ilike' => 'NOT_CONTAIN',
                            'neq', '!=' => 'NOT_EQUAL',
                            'in' => 'IN',
                            'not_in' => 'NOT_IN',
                            default => 'EQUAL',
                        };
                        if (in_array($op, ['like', 'ilike', 'not_like', 'not_ilike'], true) && is_string($val)) {
                            $val = trim($val, '%');
                        }
                        $filtering[] = ['field' => $metaField, 'operator' => $metaOp, 'value' => $val];
                    } elseif (is_array($item)) {
                        $filtering[] = ['field' => $metaField, 'operator' => 'IN', 'value' => array_values($item)];
                    } elseif ($item !== null && $item !== '') {
                        $filtering[] = ['field' => $metaField, 'operator' => 'EQUAL', 'value' => $item];
                    }
                }
            }

            return $filtering;
        }
    }
