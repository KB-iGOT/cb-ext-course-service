package com.igot.cb.cbplan.service.impl.v4;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.cache.CbPlanCacheMgrV4;
import com.igot.cb.cache.CbPlanCacheVersions;
import com.igot.cb.cache.CbPlanVersionMgr;
import com.igot.cb.cache.CbExtRedisCacheMgr;
import com.igot.cb.cache.UserGroupCacheMgrV4;
import com.igot.cb.cbplan.service.impl.CbPlanContentLookupServiceV3Impl;
import com.igot.cb.cbplan.service.impl.CbPlanDataTransformServiceV3Impl;
import com.igot.cb.cbplan.service.impl.CbPlanEnrichmentServiceV3Impl;
import com.igot.cb.cbplan.util.CbPlanYearUtil;
import com.igot.cb.cassandra.CassandraOperation;
import com.igot.cb.model.ApiRequest;
import com.igot.cb.model.ApiResponse;
import com.igot.cb.util.AccessTokenValidator;
import com.igot.cb.util.CbExtServerProperties;
import com.igot.cb.util.Constants;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;

import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Test class for CbPlanDictionaryServiceV4Impl.
 * Tests user dictionary API, access control evaluation, caching, and V3/V4 compatibility.
 */
@ExtendWith(MockitoExtension.class)
class CbPlanDictionaryServiceV4ImplTest {

    private static final String TEST_USER_ID = "user_123";
    private static final String TEST_ORG_ID = "org_001";
    private static final String PLAN_CREATOR_ORG_ID = "org_creator_002";
    private static final String TEST_PLAN_YEAR = "2026-27";
    private static final String TEST_AUTH_TOKEN = "valid_token";
    private static final String TEST_PLAN_ID = "plan_001";
    private static final String TEST_CA_ID = "ca_do_live_001";
    private static final String PREVIOUS_ORG_ID = "org_previous_777";

    @Mock
    private CassandraOperation cassandraOperation;

    @Mock
    private CbPlanCacheMgrV4 cbPlanCacheMgrV4;

    @Mock
    private UserGroupCacheMgrV4 userGroupCacheMgrV4;

    @Mock
    private AccessTokenValidator accessTokenValidator;

    @Mock
    private CbExtRedisCacheMgr redisCacheMgr;

    @Mock
    private CbExtRedisCacheMgr userProfileRedisCacheMgr;

    @Mock
    private CbExtServerProperties serverProperties;

    @Mock
    private CbPlanEnrichmentServiceV3Impl enrichmentService;

    @Mock
    private CbPlanDataTransformServiceV3Impl dataTransformService;

    @Mock
    private CbPlanContentLookupServiceV3Impl contentLookupService;

    @Spy
    private ObjectMapper mapper = new ObjectMapper();

    private CbPlanDictionaryServiceV4Impl dictionaryService;

    private ApiRequest testRequest;

    @BeforeEach
    void setUp() throws Exception {
        dictionaryService = new CbPlanDictionaryServiceV4Impl(cassandraOperation, cbPlanCacheMgrV4,
                new CbPlanVersionMgr(redisCacheMgr), userGroupCacheMgrV4, accessTokenValidator, redisCacheMgr,
                userProfileRedisCacheMgr, serverProperties, enrichmentService, dataTransformService,
                contentLookupService);

        testRequest = new ApiRequest();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        testRequest.setRequest(requestMap);

        lenient().when(serverProperties.getCbPlanV4DictionaryRedisCacheTtlSeconds()).thenReturn(3600);
        lenient().when(serverProperties.getCassandraQueryLimitPrimaryKey()).thenReturn(1);
        lenient().when(contentLookupService.getContentMetadata(anyString())).thenReturn(buildLiveMetadata());
    }

    @Test
    void getCBPlanDictionaryForUser_invalidToken_returnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TEST_AUTH_TOKEN), any(ApiResponse.class)))
                .thenReturn(null);

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(response.getParams().getErr()).contains("Invalid or missing authentication token");
        verifyNoInteractions(redisCacheMgr, cbPlanCacheMgrV4);
    }

    @Test
    void getCBPlanDictionaryForUser_blankToken_returnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TEST_AUTH_TOKEN), any(ApiResponse.class)))
                .thenReturn("");

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        verifyNoInteractions(redisCacheMgr);
    }

    @Test
    void getCBPlanDictionaryForUser_invalidPlanYearFormat_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TEST_AUTH_TOKEN), any(ApiResponse.class)))
                .thenReturn(TEST_USER_ID);

        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, "invalid-year");
        testRequest.setRequest(requestMap);

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getParams().getErr()).contains("Invalid planYear format");
        verifyNoInteractions(cbPlanCacheMgrV4);
    }

    @Test
    void getCBPlanDictionaryForUser_cacheHit_returnsCachedResponse() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TEST_AUTH_TOKEN), any(ApiResponse.class)))
                .thenReturn(TEST_USER_ID);

        String userCacheKey = Constants.USER + ":basicProfile:" + TEST_USER_ID;
        String cachedUserProfile = "{\"id\":\"" + TEST_USER_ID + "\",\"rootOrgId\":\"" + TEST_ORG_ID + "\"}";
        String dictCacheKey = Constants.CB_PLAN_V4_REDIS_KEY_PREFIX + TEST_ORG_ID + ":" + TEST_USER_ID + ":" + TEST_PLAN_YEAR + ":dict";
        String cachedJson = "{\"_cv\":{\"orgVer\":0,\"ministryVer\":0,\"allVer\":0},"
                + "\"" + TEST_PLAN_YEAR + "\":{\"aparPlanList\":{},\"nonAparPlanList\":{}}}";
        when(userProfileRedisCacheMgr.getFromCache(userCacheKey)).thenReturn(cachedUserProfile);
        when(redisCacheMgr.getFromCache(dictCacheKey)).thenReturn(cachedJson);

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getResult()).containsKey(TEST_PLAN_YEAR);
        assertThat(response.getResult()).doesNotContainKey(Constants.CB_PLAN_V4_CACHE_VERSIONS_KEY);
        verify(redisCacheMgr, times(1)).getFromCache(dictCacheKey);
        verifyNoInteractions(cassandraOperation, cbPlanCacheMgrV4);
    }

    @Test
    void getCBPlanDictionaryForUser_cacheStaleAfterPublish_rebuildsInsteadOfServingCache() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TEST_AUTH_TOKEN), any(ApiResponse.class)))
                .thenReturn(TEST_USER_ID);
        String userCacheKey = Constants.USER + ":basicProfile:" + TEST_USER_ID;
        String cachedUserProfile = "{\"id\":\"" + TEST_USER_ID + "\",\"rootOrgId\":\"" + TEST_ORG_ID + "\"}";
        String dictCacheKey = Constants.CB_PLAN_V4_REDIS_KEY_PREFIX + TEST_ORG_ID + ":" + TEST_USER_ID + ":" + TEST_PLAN_YEAR + ":dict";
        String cachedJson = "{\"_cv\":{\"orgVer\":0,\"ministryVer\":0,\"allVer\":0},"
                + "\"" + TEST_PLAN_YEAR + "\":{\"aparPlanList\":{},\"nonAparPlanList\":{}}}";
        when(userProfileRedisCacheMgr.getFromCache(userCacheKey)).thenReturn(cachedUserProfile);
        when(redisCacheMgr.getFromCache(dictCacheKey)).thenReturn(cachedJson);
        // org counter moved to 1 since the entry was stamped
        when(redisCacheMgr.mgetFromCache(any(String[].class))).thenReturn(java.util.Arrays.asList("1", null));
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class),
                any(CbPlanCacheVersions.class))).thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        verify(cbPlanCacheMgrV4).getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class),
                argThat(v -> v.orgVersion() == 1 && v.allVersion() == 0));
    }

    @Test
    void getCBPlanDictionaryForUser_cachesResult_stampedWithVersions() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);
        when(redisCacheMgr.mgetFromCache(any(String[].class))).thenReturn(List.of("5", "2"));
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class),
                any(CbPlanCacheVersions.class))).thenAnswer(inv -> {
                    ((AtomicBoolean) inv.getArgument(2)).set(true);
                    return Collections.emptyList();
                });

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getResult()).doesNotContainKey(Constants.CB_PLAN_V4_CACHE_VERSIONS_KEY);
        verify(redisCacheMgr).putInCache(anyString(),
                argThat(json -> json.contains("\"_cv\"") && json.contains("\"orgVer\":5") && json.contains("\"allVer\":2")),
                anyInt());
    }

    @Test
    void getCBPlanDictionaryForUser_userNotFound_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TEST_AUTH_TOKEN), any(ApiResponse.class)))
                .thenReturn(TEST_USER_ID);
        when(cassandraOperation.getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.USER),
                any(Map.class),
                any(List.class),
                anyInt()
        )).thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getParams().getErr()).contains("User does not exist");
    }

    @Test
    void getCBPlanDictionaryForUser_noPlans_returnsEmptyLists() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        assertThat(yearResult.get(Constants.RESPONSE_KEY_APAR_PLAN_LIST)).isEqualTo(Collections.emptyMap());
        assertThat(yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST)).isEqualTo(Collections.emptyMap());
    }

    @Test
    void getCBPlanDictionaryForUser_withAparAndNonAparPlans_partitionsCorrectly() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> aparPlan = createMockPlan("plan_apar", true, null);
        Map<String, Object> nonAparPlan = createMockPlan("plan_non_apar", false, null);

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(aparPlan, nonAparPlan));
        lenient().when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Collections.emptyMap());
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> aparList = (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_APAR_PLAN_LIST);
        Map<String, Map<String, Object>> nonAparList = (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);

        assertThat(aparList).hasSize(1);
        assertThat(nonAparList).hasSize(1);
        assertThat(aparList).containsKey("plan_apar");
        assertThat(nonAparList).containsKey("plan_non_apar");
        assertThat(aparList.get("plan_apar").get(Constants.PLAN_ID)).isEqualTo("plan_apar");
        assertThat(nonAparList.get("plan_non_apar").get(Constants.PLAN_ID)).isEqualTo("plan_non_apar");
    }

    @Test
    void getCBPlanDictionaryForUser_v4AccessControl_evaluatesUserGroups() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> v4Plan = createV4PlanWithUserGroups("plan_v4", List.of("ug_123"));
        Map<String, Object> userGroup = createMockUserGroup("ug_123", List.of(
                Map.of("department", List.of("HR")),
                Map.of("designation", List.of("Manager"))
        ));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(v4Plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(eq(List.of("ug_123")), eq(TEST_ORG_ID)))
                .thenReturn(Map.of("ug_123", userGroup));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        verify(userGroupCacheMgrV4, times(1)).fetchUserGroupsByIds(eq(List.of("ug_123")), eq(TEST_ORG_ID));
    }

    @Test
    void getCBPlanDictionaryForUser_v3AccessControl_evaluatesInlineCriteria() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> v3Plan = createV3PlanWithInlineCriteria("plan_v3", List.of(
                Map.of(
                        Constants.CRITERIA_KEY, "department",
                        Constants.CRITERIA_VALUE, List.of("HR")
                )
        ));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(v3Plan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        verifyNoInteractions(userGroupCacheMgrV4);
    }

    @Test
    void getCBPlanDictionaryForUser_noAccessControl_grantsAccessToAll() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> openPlan = createMockPlan("plan_open", false, null);
        openPlan.remove(Constants.CONTEXT_DATA_REQUEST);

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(openPlan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList = (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).hasSize(1);
    }

    @Test
    void getCBPlanDictionaryForUser_ministryPlans_mergesWithOrgPlans() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TEST_AUTH_TOKEN), any(ApiResponse.class)))
                .thenReturn(TEST_USER_ID);
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ID, TEST_USER_ID);
        userRecord.put(Constants.ROOT_ORG_ID, TEST_ORG_ID);

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.ROOT_ORG_ID, TEST_ORG_ID);
        try {
            userRecord.put(Constants.PROFILE_DETAILS.toLowerCase(), mapper.writeValueAsString(profileDetails));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        when(cassandraOperation.getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.USER),
                any(Map.class),
                any(List.class),
                anyInt()
        )).thenReturn(List.of(userRecord));

        doAnswer(invocation -> {
            Map<String, String> profile = invocation.getArgument(0);
            profile.put(Constants.MINISTRY_OR_STATE_ID_RQST, "ministry_001");
            return null;
        }).when(enrichmentService).extractMinistryOrStateDetails(any(Map.class), any(Map.class));

        Map<String, Object> orgPlan = createMockPlan("plan_org", false, null);
        Map<String, Object> ministryPlan = createMockPlan("plan_ministry", false, null);

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(orgPlan));
        when(cbPlanCacheMgrV4.getCbPlanForMinistryOrStateId(eq("ministry_001"), eq(TEST_PLAN_YEAR), any()))
                .thenReturn(List.of(ministryPlan));
        when(dataTransformService.mergePlanLists(anyList(), anyList()))
                .thenReturn(List.of(orgPlan, ministryPlan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        verify(cbPlanCacheMgrV4, times(1)).getCbPlanForMinistryOrStateId(eq("ministry_001"), eq(TEST_PLAN_YEAR), any());
        verify(dataTransformService, times(1)).mergePlanLists(anyList(), anyList());
    }

    @Test
    void getCBPlanDictionaryForUser_orgDetailsEnrichment_populatesOrgNamesAndLogos() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> plan = createMockPlan("plan_001", false, null);
        plan.put(Constants.ORG_ID_LIST, List.of("org_creator"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));

        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put(Constants.ID, "org_creator");
        orgRecord.put(Constants.ORG_NAME, "Creator Organization");
        orgRecord.put(Constants.LOGO, "https://example.com/logo.png");

        when(cassandraOperation.getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.ORG_TABLE),
                any(Map.class),
                eq(List.of(Constants.ID, Constants.ORG_NAME, Constants.LOGO)),
                eq(null)
        )).thenReturn(List.of(orgRecord));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList = (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        Map<String, Object> planEntry = nonAparList.values().iterator().next();
        assertThat(planEntry).containsEntry(Constants.CREATED_BY_ORG_NAME, "Creator Organization");
        assertThat(planEntry).containsEntry(Constants.CREATED_BY_ORG_LOGO, "https://example.com/logo.png");
    }

    @Test
    void getCBPlanDictionaryForUser_cachesResult_afterSuccessfulFetch() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);
        doAnswer(invocation -> {
            AtomicBoolean atomicBoolean = invocation.getArgument(2);
            atomicBoolean.set(true);
            return Collections.emptyList();
        }).when(cbPlanCacheMgrV4).getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any());

        dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        String expectedCacheKey = Constants.CB_PLAN_V4_REDIS_KEY_PREFIX + TEST_ORG_ID + ":" + TEST_USER_ID + ":" + TEST_PLAN_YEAR + ":dict";
        verify(redisCacheMgr, times(1)).putInCache(eq(expectedCacheKey), anyString(), anyInt());
    }

    @Test
    void getCBPlanDictionaryForUser_exception_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TEST_AUTH_TOKEN), any(ApiResponse.class)))
                .thenReturn(TEST_USER_ID);
        when(userProfileRedisCacheMgr.getFromCache(anyString())).thenThrow(new RuntimeException("Redis error"));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
        assertThat(response.getParams().getErr()).contains("Error fetching user profile");
    }

    @Test
    void getCBPlanDictionaryForUser_blankPlanYear_usesCurrentFinancialYear() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TEST_AUTH_TOKEN), any(ApiResponse.class)))
                .thenReturn(TEST_USER_ID);

        Map<String, Object> requestMap = new HashMap<>();
        testRequest.setRequest(requestMap);

        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ID, TEST_USER_ID);
        userRecord.put(Constants.ROOT_ORG_ID, TEST_ORG_ID);

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.ROOT_ORG_ID, TEST_ORG_ID);
        try {
            userRecord.put(Constants.PROFILE_DETAILS.toLowerCase(), mapper.writeValueAsString(profileDetails));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        when(cassandraOperation.getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.USER),
                any(Map.class),
                any(List.class),
                anyInt()
        )).thenReturn(List.of(userRecord));

        doAnswer(invocation -> null).when(enrichmentService).extractMinistryOrStateDetails(any(Map.class), any(Map.class));
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), anyString(), any(AtomicBoolean.class), any()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getResult()).isNotEmpty();
    }

    @Test
    void getCBPlanDictionaryForUser_userProfileFromRedis_usesCache() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TEST_AUTH_TOKEN), any(ApiResponse.class)))
                .thenReturn(TEST_USER_ID);

        String userCacheKey = Constants.USER + ":basicProfile:" + TEST_USER_ID;
        String dictCacheKey = Constants.CB_PLAN_V4_REDIS_KEY_PREFIX + TEST_ORG_ID + ":" + TEST_USER_ID + ":" + TEST_PLAN_YEAR + ":dict";
        String cachedUserProfile = "{\"id\":\"" + TEST_USER_ID + "\",\"rootOrgId\":\"" + TEST_ORG_ID + "\"}";

        when(userProfileRedisCacheMgr.getFromCache(userCacheKey)).thenReturn(cachedUserProfile);
        when(redisCacheMgr.getFromCache(dictCacheKey)).thenReturn(null);

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(Collections.emptyList());
        lenient().doAnswer(invocation -> null).when(enrichmentService).extractMinistryOrStateDetails(any(Map.class), any(Map.class));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        verify(userProfileRedisCacheMgr, times(1)).getFromCache(userCacheKey);
        verify(cassandraOperation, never()).getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.USER),
                any(),
                any(),
                anyInt()
        );
    }

    @Test
    void getCBPlanDictionaryForUser_multipleUserGroups_batchFetchesAll() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> plan1 = createV4PlanWithUserGroups("plan_1", List.of("ug_1", "ug_2"));
        Map<String, Object> plan2 = createV4PlanWithUserGroups("plan_2", List.of("ug_2", "ug_3"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan1, plan2));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Collections.emptyMap());
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        verify(userGroupCacheMgrV4, times(1)).fetchUserGroupsByIds(
                argThat(list -> list.size() == 3 && list.containsAll(List.of("ug_1", "ug_2", "ug_3"))),
                eq(TEST_ORG_ID)
        );
    }

    @Test
    void getCBPlanDictionaryForUser_accessControlDenied_excludesPlan() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TEST_AUTH_TOKEN), any(ApiResponse.class)))
                .thenReturn(TEST_USER_ID);
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ID, TEST_USER_ID);
        userRecord.put(Constants.ROOT_ORG_ID, TEST_ORG_ID);

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put("department", "Finance");
        profileDetails.put(Constants.ROOT_ORG_ID, TEST_ORG_ID);
        try {
            userRecord.put(Constants.PROFILE_DETAILS.toLowerCase(), mapper.writeValueAsString(profileDetails));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        when(cassandraOperation.getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.USER),
                any(Map.class),
                any(List.class),
                anyInt()
        )).thenReturn(List.of(userRecord));

        doAnswer(invocation -> null).when(enrichmentService).extractMinistryOrStateDetails(any(Map.class), any(Map.class));

        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> hrOnlyPlan = createV4PlanWithUserGroups("plan_hr", List.of("ug_hr"));
        Map<String, Object> hrGroup = createMockUserGroup("ug_hr", List.of(
                Map.of("department", List.of("HR"))
        ));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(hrOnlyPlan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Map.of("ug_hr", hrGroup));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList = (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForUser_userOrgIdBlank_returnsBadRequest() {
        setupValidUserProfileMocks();
        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ID, TEST_USER_ID);
        userRecord.put(Constants.ROOT_ORG_ID, "");
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.ROOT_ORG_ID, "");
        try {
            userRecord.put(Constants.PROFILE_DETAILS.toLowerCase(),
                    mapper.writeValueAsString(profileDetails));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        when(cassandraOperation.getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.USER),
                any(Map.class),
                any(List.class),
                anyInt()
        )).thenReturn(List.of(userRecord));
        doAnswer(invocation -> null).when(enrichmentService)
                .extractMinistryOrStateDetails(any(Map.class), any(Map.class));
        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(
                testRequest, TEST_AUTH_TOKEN);
        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getParams().getErr()).isEqualTo("User organisation not found");
        assertThat(response.getParams().getStatus()).isEqualTo(Constants.FAILED);
    }

    private void setupValidUserProfileMocks() {
        // User API token validation
        when(accessTokenValidator.fetchUserIdFromAccessToken(
                eq(TEST_AUTH_TOKEN), any(ApiResponse.class)))
                .thenReturn(TEST_USER_ID);
        // Common profile setup
        setupValidUserProfileDataMocks();
    }

    // Profile setup without token validation
    private void setupValidUserProfileDataMocks() {
        lenient().when(userProfileRedisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ID, TEST_USER_ID);
        userRecord.put(Constants.ROOT_ORG_ID, TEST_ORG_ID);

        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put("department", "Engineering");
        profileDetails.put("designation", "Manager");
        profileDetails.put(Constants.ROOT_ORG_ID, TEST_ORG_ID);

        try {
            userRecord.put(Constants.PROFILE_DETAILS.toLowerCase(), mapper.writeValueAsString(profileDetails));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        lenient().when(cassandraOperation.getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.USER),
                any(Map.class),
                any(List.class),
                anyInt()
        )).thenReturn(List.of(userRecord));

        lenient().doAnswer(invocation -> null).when(enrichmentService).extractMinistryOrStateDetails(any(Map.class), any(Map.class));
    }

    private Map<String, Object> createMockPlan(String planId, boolean isApar, String contextData) {
        Map<String, Object> plan = new HashMap<>();
        plan.put(Constants.PLAN_ID, planId);
        plan.put(Constants.NAME, "Test Plan " + planId);
        plan.put(Constants.IS_APAR, isApar);
        plan.put(Constants.ORG_ID_LIST, List.of(TEST_ORG_ID));
        plan.put(Constants.CA_LINKED_ID_DB, TEST_CA_ID);

        if (contextData != null) {
            plan.put(Constants.CONTEXT_DATA_REQUEST, contextData);
        }

        return plan;
    }

    private Map<String, Object> createV4PlanWithUserGroups(String planId, List<String> userGroupIds) {
        Map<String, Object> plan = createMockPlan(planId, false, null);

        List<Map<String, Object>> userGroups = new ArrayList<>();
        for (String ugId : userGroupIds) {
            userGroups.add(Map.of(Constants.USER_GROUP_ID, ugId));
        }

        Map<String, Object> accessControl = Map.of(Constants.USER_GROUPS, userGroups);
        Map<String, Object> contextData = Map.of(Constants.ACCESS_CONTROL, accessControl);

        try {
            plan.put(Constants.CONTEXT_DATA_REQUEST, mapper.writeValueAsString(contextData));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        return plan;
    }

    private Map<String, Object> createV3PlanWithInlineCriteria(String planId, List<Map<String, Object>> criteriaList) {
        Map<String, Object> plan = createMockPlan(planId, false, null);

        Map<String, Object> userGroup = Map.of(Constants.USER_GROUP_CRITERIA_LIST, criteriaList);
        Map<String, Object> accessControl = Map.of(Constants.USER_GROUPS, List.of(userGroup));
        Map<String, Object> contextData = Map.of(Constants.ACCESS_CONTROL, accessControl);

        try {
            plan.put(Constants.CONTEXT_DATA_REQUEST, mapper.writeValueAsString(contextData));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        return plan;
    }

    private Map<String, Object> createMockUserGroup(String userGroupId, List<Map<String, List<String>>> criteria) {
        Map<String, Object> userGroup = new HashMap<>();
        userGroup.put(Constants.COL_USERGROUPID, userGroupId);
        userGroup.put(Constants.COL_ORGID, TEST_ORG_ID);
        userGroup.put("criteria", criteria);
        return userGroup;
    }

    private Map<String, Object> buildLiveMetadata() {
        Map<String, Object> metadata = new HashMap<>();
        metadata.put(Constants.STATUS, Constants.LIVE);
        return metadata;
    }

    private Map<String, Object> buildNonLiveMetadata(String status) {
        Map<String, Object> metadata = new HashMap<>();
        metadata.put(Constants.STATUS, status);
        return metadata;
    }

    private Map<String, Object> createMockPlanWithCaId(String planId, boolean isApar, String caLinkedId) {
        Map<String, Object> plan = createMockPlan(planId, isApar, null);
        if (caLinkedId != null) {
            plan.put(Constants.CA_LINKED_ID_DB, caLinkedId);
        }
        return plan;
    }

    @Test
    void getCBPlanDictionaryForUser_v3ContentList_addsMandatoryFalse() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> planWithV3ContentList = createMockPlan("plan_v3_content", false, null);
        planWithV3ContentList.put(Constants.CA_LINKED_ID_DB, TEST_CA_ID);
        planWithV3ContentList.put(Constants.CONTENT_LIST, List.of(
                "do_114376977434968064182",
                "do_114378386987417600180"
        ));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(planWithV3ContentList));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList = (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);

        Map<String, Object> plan = nonAparList.get("plan_v3_content");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> contentList = (List<Map<String, Object>>) plan.get(Constants.CONTENT_LIST);

        assertThat(contentList).hasSize(2);
        assertThat(contentList.get(0)).containsEntry(Constants.IDENTIFIER, "do_114376977434968064182");
        assertThat(contentList.get(0)).containsEntry(Constants.MANDATORY, false);
        assertThat(contentList.get(1)).containsEntry(Constants.IDENTIFIER, "do_114378386987417600180");
        assertThat(contentList.get(1)).containsEntry(Constants.MANDATORY, false);
    }

    @Test
    void getCBPlanDictionaryForUser_v4ContentList_preservesMandatoryField() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> planWithV4ContentList = createMockPlan("plan_v4_content", false, null);
        planWithV4ContentList.put(Constants.CA_LINKED_ID_DB, TEST_CA_ID);
        planWithV4ContentList.put(Constants.CONTENT_LIST, List.of(
                "{\"identifier\":\"do_114467322178428928111\",\"mandatory\":true}",
                "{\"identifier\":\"do_114378386987417600180\",\"mandatory\":false}"
        ));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(planWithV4ContentList));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList = (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);

        Map<String, Object> plan = nonAparList.get("plan_v4_content");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> contentList = (List<Map<String, Object>>) plan.get(Constants.CONTENT_LIST);

        assertThat(contentList).hasSize(2);
        assertThat(contentList.get(0)).containsEntry(Constants.IDENTIFIER, "do_114467322178428928111");
        assertThat(contentList.get(0)).containsEntry(Constants.MANDATORY, true);
        assertThat(contentList.get(1)).containsEntry(Constants.IDENTIFIER, "do_114378386987417600180");
        assertThat(contentList.get(1)).containsEntry(Constants.MANDATORY, false);
    }

    @Test
    void getCBPlanDictionaryForUser_emptyContentList_returnsEmptyList() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> planWithEmptyContentList = createMockPlan("plan_empty_content", false, null);
        planWithEmptyContentList.put(Constants.CONTENT_LIST, Collections.emptyList());

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(planWithEmptyContentList));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList = (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);

        Map<String, Object> plan = nonAparList.get("plan_empty_content");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> contentList = (List<Map<String, Object>>) plan.get(Constants.CONTENT_LIST);

        assertThat(contentList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForUser_nullContentList_returnsEmptyList() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> planWithNullContentList = createMockPlan("plan_null_content", false, null);
        planWithNullContentList.put(Constants.CONTENT_LIST, null);

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(planWithNullContentList));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList = (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);

        Map<String, Object> plan = nonAparList.get("plan_null_content");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> contentList = (List<Map<String, Object>>) plan.get(Constants.CONTENT_LIST);

        assertThat(contentList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForUser_invalidJsonContentList_treatsAsV3WithMandatoryFalse() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> planWithInvalidJson = createMockPlan("plan_invalid_json", false, null);
        planWithInvalidJson.put(Constants.CA_LINKED_ID_DB, TEST_CA_ID);
        planWithInvalidJson.put(Constants.CONTENT_LIST, List.of(
                "{\"id\":\"do_123\"}",
                "plain_string_do_456"
        ));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(planWithInvalidJson));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList = (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);

        Map<String, Object> plan = nonAparList.get("plan_invalid_json");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> contentList = (List<Map<String, Object>>) plan.get(Constants.CONTENT_LIST);

        assertThat(contentList).hasSize(2);
        assertThat(contentList.get(0)).containsEntry(Constants.IDENTIFIER, "{\"id\":\"do_123\"}");
        assertThat(contentList.get(0)).containsEntry(Constants.MANDATORY, false);
        assertThat(contentList.get(1)).containsEntry(Constants.IDENTIFIER, "plain_string_do_456");
        assertThat(contentList.get(1)).containsEntry(Constants.MANDATORY, false);
    }

    @Test
    void getCBPlanDictionaryForUser_singleItemV3ContentList_addsMandatoryFalse() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> planWithSingleItem = createMockPlan("plan_single_item", false, null);
        planWithSingleItem.put(Constants.CA_LINKED_ID_DB, TEST_CA_ID);
        planWithSingleItem.put(Constants.CONTENT_LIST, List.of("do_1143558909548953601106"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(planWithSingleItem));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList = (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);

        Map<String, Object> plan = nonAparList.get("plan_single_item");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> contentList = (List<Map<String, Object>>) plan.get(Constants.CONTENT_LIST);

        assertThat(contentList).hasSize(1);
        assertThat(contentList.get(0)).containsEntry(Constants.IDENTIFIER, "do_1143558909548953601106");
        assertThat(contentList.get(0)).containsEntry(Constants.MANDATORY, false);
    }

    @Test
    void getCBPlanDictionaryForUser_aparPlanWithV4ContentList_preservesMandatory() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> aparPlanWithContentList = createMockPlan("apar_plan_content", true, null);
        aparPlanWithContentList.put(Constants.CA_LINKED_ID_DB, TEST_CA_ID);
        aparPlanWithContentList.put(Constants.CONTENT_LIST, List.of(
                "{\"identifier\":\"do_apar_123\",\"mandatory\":true}"
        ));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(aparPlanWithContentList));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> aparList = (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_APAR_PLAN_LIST);

        Map<String, Object> plan = aparList.get("apar_plan_content");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> contentList = (List<Map<String, Object>>) plan.get(Constants.CONTENT_LIST);

        assertThat(contentList).hasSize(1);
        assertThat(contentList.get(0)).containsEntry(Constants.IDENTIFIER, "do_apar_123");
        assertThat(contentList.get(0)).containsEntry(Constants.MANDATORY, true);
    }

    @Test
    void getCBPlanDictionaryForUser_nestedObjectContentList_skipsTransformation() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> planWithNestedObjects = createMockPlan("plan_nested_obj", false, null);
        planWithNestedObjects.put(Constants.CA_LINKED_ID_DB, TEST_CA_ID);
        Map<String, Object> content1 = new HashMap<>();
        content1.put(Constants.IDENTIFIER, "do_114467322178428928111");
        content1.put(Constants.MANDATORY, true);

        Map<String, Object> content2 = new HashMap<>();
        content2.put(Constants.IDENTIFIER, "do_114378386987417600180");
        content2.put(Constants.MANDATORY, false);

        planWithNestedObjects.put(Constants.CONTENT_LIST, List.of(content1, content2));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(planWithNestedObjects));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList = (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);

        Map<String, Object> plan = nonAparList.get("plan_nested_obj");
        List<Map<String, Object>> contentList = (List<Map<String, Object>>) plan.get(Constants.CONTENT_LIST);

        assertThat(contentList).hasSize(2);
        assertThat(contentList.get(0)).containsEntry(Constants.IDENTIFIER, "do_114467322178428928111");
        assertThat(contentList.get(0)).containsEntry(Constants.MANDATORY, true);
        assertThat(contentList.get(1)).containsEntry(Constants.IDENTIFIER, "do_114378386987417600180");
        assertThat(contentList.get(1)).containsEntry(Constants.MANDATORY, false);
    }

    @Test
    void getCBPlanDictionaryForUser_mixedContentListFormats_handlesAll() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> v3Plan = createMockPlan("plan_v3_mix", false, null);
        v3Plan.put(Constants.CA_LINKED_ID_DB, TEST_CA_ID);
        v3Plan.put(Constants.CONTENT_LIST, List.of("do_v3_plain"));

        Map<String, Object> v4Plan = createMockPlan("plan_v4_mix", false, null);
        v4Plan.put(Constants.CA_LINKED_ID_DB, TEST_CA_ID);
        v4Plan.put(Constants.CONTENT_LIST, List.of("{\"identifier\":\"do_v4_json\",\"mandatory\":true}"));

        Map<String, Object> nestedPlan = createMockPlan("plan_nested_mix", false, null);
        nestedPlan.put(Constants.CA_LINKED_ID_DB, TEST_CA_ID);
        Map<String, Object> nestedContent = new HashMap<>();
        nestedContent.put(Constants.IDENTIFIER, "do_nested_obj");
        nestedContent.put(Constants.MANDATORY, false);
        nestedPlan.put(Constants.CONTENT_LIST, List.of(nestedContent));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(v3Plan, v4Plan, nestedPlan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList = (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);

        assertThat(nonAparList).hasSize(3);

        List<Map<String, Object>> v3ContentList = (List<Map<String, Object>>) nonAparList.get("plan_v3_mix").get(Constants.CONTENT_LIST);
        assertThat(v3ContentList.get(0)).containsEntry(Constants.IDENTIFIER, "do_v3_plain");
        assertThat(v3ContentList.get(0)).containsEntry(Constants.MANDATORY, false);

        List<Map<String, Object>> v4ContentList = (List<Map<String, Object>>) nonAparList.get("plan_v4_mix").get(Constants.CONTENT_LIST);
        assertThat(v4ContentList.get(0)).containsEntry(Constants.IDENTIFIER, "do_v4_json");
        assertThat(v4ContentList.get(0)).containsEntry(Constants.MANDATORY, true);

        List<Map<String, Object>> nestedContentList = (List<Map<String, Object>>) nonAparList.get("plan_nested_mix").get(Constants.CONTENT_LIST);
        assertThat(nestedContentList.get(0)).containsEntry(Constants.IDENTIFIER, "do_nested_obj");
        assertThat(nestedContentList.get(0)).containsEntry(Constants.MANDATORY, false);
    }

    @Test
    @SuppressWarnings("unchecked")
    void getCBPlanDictionaryForUser_planYearProvidedNoCurrentData_fetchesPreviousYearData() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);
        Map<String, Object> prevYearPlan = createMockPlan("plan_prev_001", false, null);
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(Collections.emptyList());
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq("2025-26"), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(prevYearPlan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getResult()).containsKeys(TEST_PLAN_YEAR, "2025-26");
        Map<String, Object> currentYearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        assertThat(currentYearResult.get(Constants.RESPONSE_KEY_APAR_PLAN_COUNT)).isEqualTo(0);
        assertThat(currentYearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_COUNT)).isEqualTo(0);
        Map<String, Object> prevYearResult = (Map<String, Object>) response.getResult().get("2025-26");
        Map<String, Map<String, Object>> prevNonAparList =
                (Map<String, Map<String, Object>>) prevYearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(prevNonAparList).containsKey("plan_prev_001");
    }

    @Test
    @SuppressWarnings("unchecked")
    void getCBPlanDictionaryForUser_planYearProvidedNoPlansBothYears_returnsBothYearsEmpty() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(Collections.emptyList());
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq("2025-26"), any(AtomicBoolean.class), any()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getResult()).containsKeys(TEST_PLAN_YEAR, "2025-26");
        Map<String, Object> currentYearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Object> prevYearResult = (Map<String, Object>) response.getResult().get("2025-26");
        assertThat(currentYearResult.get(Constants.RESPONSE_KEY_APAR_PLAN_COUNT)).isEqualTo(0);
        assertThat(currentYearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_COUNT)).isEqualTo(0);
        assertThat(prevYearResult.get(Constants.RESPONSE_KEY_APAR_PLAN_COUNT)).isEqualTo(0);
        assertThat(prevYearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_COUNT)).isEqualTo(0);
    }

    @Test
    void getCBPlanDictionaryForUser_planYearNotProvided_noPlans_noFallbackTriggered() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TEST_AUTH_TOKEN), any(ApiResponse.class)))
                .thenReturn(TEST_USER_ID);
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);
        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ID, TEST_USER_ID);
        userRecord.put(Constants.ROOT_ORG_ID, TEST_ORG_ID);
        try {
            userRecord.put(Constants.PROFILE_DETAILS.toLowerCase(),
                    mapper.writeValueAsString(Map.of(Constants.ROOT_ORG_ID, TEST_ORG_ID)));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        when(cassandraOperation.getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER),
                any(Map.class), any(List.class), anyInt()))
                .thenReturn(List.of(userRecord));
        doAnswer(invocation -> null).when(enrichmentService)
                .extractMinistryOrStateDetails(any(Map.class), any(Map.class));
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), anyString(), any(AtomicBoolean.class), any()))
                .thenReturn(Collections.emptyList());

        ApiRequest noYearRequest = new ApiRequest();
        noYearRequest.setRequest(new HashMap<>());
        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(noYearRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getResult()).hasSize(1);
        verify(cbPlanCacheMgrV4, times(1)).getCbPlanForAllAndOrgId(any(), anyString(), any(), any());
    }

    @Test
    void getCBPlanDictionaryForUser_planYearProvidedNoCurrentData_previousYearKeyIsCorrect() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(Collections.emptyList());
        lenient().when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq("2025-26"), any(AtomicBoolean.class), any()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResult()).containsKey("2025-26");
        assertThat(response.getResult()).doesNotContainKey("2024-25");
    }

    @Test
    void getCBPlanDictionaryForUser_v4CriteriaKeyUpperCase_normalizesKeyAndIncludesPlan() {
        setupUserWithDesignationMocks("Manager");
        Map<String, List<String>> criteriaEntry = new HashMap<>();
        criteriaEntry.put(Constants.DESIGNATION.toUpperCase(), List.of("Manager"));
        Map<String, Object> userGroup = createMockUserGroup("ug_norm_key", List.of(criteriaEntry));
        Map<String, Object> plan = createV4PlanWithUserGroups("plan_norm_key", List.of("ug_norm_key"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Map.of("ug_norm_key", userGroup));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_norm_key");
    }

    @Test
    void getCBPlanDictionaryForUser_v4CriteriaValueUpperCase_normalizesValueAndIncludesPlan() {
        setupUserWithDesignationMocks("Manager");
        Map<String, Object> userGroup = createMockUserGroup("ug_norm_val",
                List.of(Map.of(Constants.DESIGNATION, List.of("MANAGER"))));
        Map<String, Object> plan = createV4PlanWithUserGroups("plan_norm_val", List.of("ug_norm_val"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Map.of("ug_norm_val", userGroup));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_norm_val");
    }

    @Test
    void getCBPlanDictionaryForUser_v4UserMatchesAllCriteria_includesPlan() {
        setupUserWithDesignationMocks("Manager");
        Map<String, Object> userGroup = createMockUserGroup("ug_match",
                List.of(Map.of(Constants.DESIGNATION, List.of("Manager"))));
        Map<String, Object> plan = createV4PlanWithUserGroups("plan_match", List.of("ug_match"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Map.of("ug_match", userGroup));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_match");
    }

    @Test
    void getCBPlanDictionaryForUser_v4AndLogicWithinGroup_missingSecondCriterion_excludesPlan() {
        setupUserWithDesignationMocks("Manager");
        Map<String, Object> userGroup = createMockUserGroup("ug_and",
                List.of(
                        Map.of(Constants.DESIGNATION, List.of("Manager")),
                        Map.of(Constants.GROUP, List.of("A"))
                ));
        Map<String, Object> plan = createV4PlanWithUserGroups("plan_and", List.of("ug_and"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Map.of("ug_and", userGroup));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForUser_v4OrLogicAcrossGroups_userMatchesOneGroup_includesPlan() {
        setupUserWithDesignationMocks("Manager");
        Map<String, Object> directorGroup = createMockUserGroup("ug_director",
                List.of(Map.of(Constants.DESIGNATION, List.of("Director"))));
        Map<String, Object> managerGroup = createMockUserGroup("ug_manager",
                List.of(Map.of(Constants.DESIGNATION, List.of("Manager"))));
        Map<String, Map<String, Object>> fetchedGroups = new HashMap<>();
        fetchedGroups.put("ug_director", directorGroup);
        fetchedGroups.put("ug_manager", managerGroup);
        Map<String, Object> plan = createV4PlanWithUserGroups("plan_or", List.of("ug_director", "ug_manager"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(fetchedGroups);
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_or");
    }

    @Test
    void getCBPlanDictionaryForUser_v4CentralDeputationTrue_matchesAndIncludesPlan() {
        setupUserWithCentralDeputationMocks(true);
        Map<String, Object> userGroup = createMockUserGroup("ug_dep_true",
                List.of(Map.of(Constants.CENTRAL_DEPUTATION_LOWER_KEY, List.of("true"))));
        Map<String, Object> plan = createV4PlanWithUserGroups("plan_dep_true", List.of("ug_dep_true"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Map.of("ug_dep_true", userGroup));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_dep_true");
    }

    @Test
    void getCBPlanDictionaryForUser_v4CentralDeputationFalse_matchesAndIncludesPlan() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);
        Map<String, Object> userGroup = createMockUserGroup("ug_dep_false",
                List.of(Map.of(Constants.CENTRAL_DEPUTATION_LOWER_KEY, List.of("false"))));
        Map<String, Object> plan = createV4PlanWithUserGroups("plan_dep_false", List.of("ug_dep_false"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Map.of("ug_dep_false", userGroup));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_dep_false");
    }

    @Test
    void getCBPlanDictionaryForUser_v4EmptyCriteriaValueList_excludesPlan() {
        setupUserWithDesignationMocks("Manager");
        Map<String, Object> userGroup = createMockUserGroup("ug_empty_val",
                List.of(Map.of(Constants.DESIGNATION, Collections.emptyList())));
        Map<String, Object> plan = createV4PlanWithUserGroups("plan_empty_val", List.of("ug_empty_val"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Map.of("ug_empty_val", userGroup));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForUser_v4ReferencedGroupNotFetched_excludesPlan() {
        setupUserWithDesignationMocks("Manager");
        Map<String, Object> plan = createV4PlanWithUserGroups("plan_missing_ug", List.of("ug_missing"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Collections.emptyMap());
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForUser_v4NullValueInCriteriaValueList_isSkippedAndIncludesPlan() {
        setupUserWithDesignationMocks("Manager");
        Map<String, List<String>> criteriaEntry = new HashMap<>();
        criteriaEntry.put(Constants.DESIGNATION, Arrays.asList(null, "Manager"));
        Map<String, Object> userGroup = createMockUserGroup("ug_null_val", List.of(criteriaEntry));
        Map<String, Object> plan = createV4PlanWithUserGroups("plan_null_val", List.of("ug_null_val"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Map.of("ug_null_val", userGroup));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_null_val");
    }

    @Test
    void getCBPlanDictionaryForUser_v3UserMatchesInlineCriteria_includesPlan() {
        setupUserWithDesignationMocks("Manager");
        Map<String, Object> plan = createV3PlanWithInlineCriteria("plan_v3_match",
                List.of(Map.of(Constants.CRITERIA_KEY, Constants.DESIGNATION,
                               Constants.CRITERIA_VALUE, List.of("Manager"))));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_v3_match");
    }

    @Test
    void getCBPlanDictionaryForUser_v3CriteriaKeyUpperCase_normalizesKeyAndIncludesPlan() {
        setupUserWithDesignationMocks("Manager");
        Map<String, Object> plan = createV3PlanWithInlineCriteria("plan_v3_key",
                List.of(Map.of(Constants.CRITERIA_KEY, Constants.DESIGNATION.toUpperCase(),
                               Constants.CRITERIA_VALUE, List.of("Manager"))));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_v3_key");
    }

    @Test
    void getCBPlanDictionaryForUser_v3CriteriaValueUpperCase_normalizesValueAndIncludesPlan() {
        setupUserWithDesignationMocks("Manager");
        Map<String, Object> plan = createV3PlanWithInlineCriteria("plan_v3_val",
                List.of(Map.of(Constants.CRITERIA_KEY, Constants.DESIGNATION,
                               Constants.CRITERIA_VALUE, List.of("MANAGER"))));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_v3_val");
    }

    @Test
    void getCBPlanDictionaryForUser_v3OrLogicAcrossUserGroups_matchesAnyGroup_includesPlan() {
        setupUserWithDesignationMocks("Manager");
        Map<String, Object> plan = createV3PlanWithMultipleUserGroups("plan_v3_or",
                List.of(
                        List.of(Map.of(Constants.CRITERIA_KEY, Constants.DESIGNATION,
                                       Constants.CRITERIA_VALUE, List.of("Director"))),
                        List.of(Map.of(Constants.CRITERIA_KEY, Constants.DESIGNATION,
                                       Constants.CRITERIA_VALUE, List.of("Manager")))
                ));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_v3_or");
    }

    private void setupUserWithDesignationMocks(String designation) {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TEST_AUTH_TOKEN), any(ApiResponse.class)))
                .thenReturn(TEST_USER_ID);
        lenient().when(userProfileRedisCacheMgr.getFromCache(anyString())).thenReturn(null);
        Map<String, Object> professionalDetail = new HashMap<>();
        professionalDetail.put(Constants.DESIGNATION, designation);
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.PROFESSIONAL_DETAILS, List.of(professionalDetail));
        profileDetails.put(Constants.ROOT_ORG_ID, TEST_ORG_ID);
        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ID, TEST_USER_ID);
        userRecord.put(Constants.ROOT_ORG_ID, TEST_ORG_ID);
        try {
            userRecord.put(Constants.PROFILE_DETAILS.toLowerCase(), mapper.writeValueAsString(profileDetails));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        lenient().when(cassandraOperation.getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER), any(Map.class), any(List.class), anyInt()))
                .thenReturn(List.of(userRecord));
        lenient().doAnswer(invocation -> null).when(enrichmentService)
                .extractMinistryOrStateDetails(any(Map.class), any(Map.class));
    }

    private void setupUserWithCentralDeputationMocks(boolean onCentralDeputation) {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TEST_AUTH_TOKEN), any(ApiResponse.class)))
                .thenReturn(TEST_USER_ID);
        lenient().when(userProfileRedisCacheMgr.getFromCache(anyString())).thenReturn(null);
        Map<String, Object> cadreDetails = new HashMap<>();
        cadreDetails.put(Constants.CENTRAL_DEPUTATION, onCentralDeputation);
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put(Constants.CADRE_DETAILS, cadreDetails);
        profileDetails.put(Constants.ROOT_ORG_ID, TEST_ORG_ID);
        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ID, TEST_USER_ID);
        userRecord.put(Constants.ROOT_ORG_ID, TEST_ORG_ID);
        try {
            userRecord.put(Constants.PROFILE_DETAILS.toLowerCase(), mapper.writeValueAsString(profileDetails));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        lenient().when(cassandraOperation.getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER), any(Map.class), any(List.class), anyInt()))
                .thenReturn(List.of(userRecord));
        lenient().doAnswer(invocation -> null).when(enrichmentService)
                .extractMinistryOrStateDetails(any(Map.class), any(Map.class));
    }

    private Map<String, Object> createV3PlanWithMultipleUserGroups(String planId,
                                                                    List<List<Map<String, Object>>> criteriaPerGroup) {
        Map<String, Object> plan = createMockPlan(planId, false, null);
        List<Map<String, Object>> userGroups = new ArrayList<>();
        for (List<Map<String, Object>> criteriaList : criteriaPerGroup) {
            userGroups.add(Map.of(Constants.USER_GROUP_CRITERIA_LIST, criteriaList));
        }
        Map<String, Object> accessControl = Map.of(Constants.USER_GROUPS, userGroups);
        Map<String, Object> contextData = Map.of(Constants.ACCESS_CONTROL, accessControl);
        try {
            plan.put(Constants.CONTEXT_DATA_REQUEST, mapper.writeValueAsString(contextData));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        return plan;
    }

    @Test
    void getCBPlanDictionaryForUser_orgDetailsWithNullLogo_handlesGracefully() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> plan = createMockPlan("plan_001", false, null);
        plan.put(Constants.ORG_ID_LIST, List.of("org_creator"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));

        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put(Constants.ID, "org_creator");
        orgRecord.put(Constants.ORG_NAME, "Creator Organization");
        orgRecord.put(Constants.LOGO, null);

        when(cassandraOperation.getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.ORG_TABLE),
                any(Map.class),
                eq(List.of(Constants.ID, Constants.ORG_NAME, Constants.LOGO)),
                eq(null)
        )).thenReturn(List.of(orgRecord));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList = (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        Map<String, Object> planEntry = nonAparList.values().iterator().next();
        assertThat(planEntry).containsEntry(Constants.CREATED_BY_ORG_NAME, "Creator Organization");
        assertThat(planEntry).containsKey(Constants.CREATED_BY_ORG_LOGO);
    }

    @Test
    void getCBPlanDictionaryForUser_orgDetailsFetchException_continuesWithoutEnrichment() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> plan = createMockPlan("plan_001", false, null);
        plan.put(Constants.ORG_ID_LIST, List.of("org_creator"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));

        when(cassandraOperation.getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.ORG_TABLE),
                any(Map.class),
                eq(List.of(Constants.ID, Constants.ORG_NAME, Constants.LOGO)),
                eq(null)
        )).thenThrow(new RuntimeException("Cassandra error"));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        assertThat(yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST)).isNotNull();
    }

    @Test
    void getCBPlanDictionaryForUser_emptyOrgIdList_skipsEnrichment() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> plan = createMockPlan("plan_001", false, null);
        plan.put(Constants.ORG_ID_LIST, Collections.emptyList());

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        verify(cassandraOperation, never()).getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.ORG_TABLE),
                any(Map.class),
                eq(List.of(Constants.ID, Constants.ORG_NAME, Constants.LOGO)),
                eq(null)
        );
    }

    @Test
    void getCBPlanDictionaryForUser_multipleOrgsWithLogos_enrichesAll() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> plan1 = createMockPlan("plan_001", false, null);
        plan1.put(Constants.ORG_ID_LIST, List.of("org_1"));

        Map<String, Object> plan2 = createMockPlan("plan_002", true, null);
        plan2.put(Constants.ORG_ID_LIST, List.of("org_2"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan1, plan2));

        Map<String, Object> orgRecord1 = new HashMap<>();
        orgRecord1.put(Constants.ID, "org_1");
        orgRecord1.put(Constants.ORG_NAME, "Organization One");
        orgRecord1.put(Constants.LOGO, "https://example.com/logo1.png");

        Map<String, Object> orgRecord2 = new HashMap<>();
        orgRecord2.put(Constants.ID, "org_2");
        orgRecord2.put(Constants.ORG_NAME, "Organization Two");
        orgRecord2.put(Constants.LOGO, "https://example.com/logo2.png");

        when(cassandraOperation.getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.ORG_TABLE),
                any(Map.class),
                eq(List.of(Constants.ID, Constants.ORG_NAME, Constants.LOGO)),
                eq(null)
        )).thenReturn(List.of(orgRecord1, orgRecord2));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList = (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        Map<String, Map<String, Object>> aparList = (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_APAR_PLAN_LIST);

        assertThat(nonAparList.get("plan_001")).containsEntry(Constants.CREATED_BY_ORG_LOGO, "https://example.com/logo1.png");
        assertThat(aparList.get("plan_002")).containsEntry(Constants.CREATED_BY_ORG_LOGO, "https://example.com/logo2.png");
    }

    @Test
    void getCBPlanDictionaryForUser_orgNotFoundInTable_leavesFieldsNull() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> plan = createMockPlan("plan_001", false, null);
        plan.put(Constants.ORG_ID_LIST, List.of("org_missing"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));

        when(cassandraOperation.getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.ORG_TABLE),
                any(Map.class),
                eq(List.of(Constants.ID, Constants.ORG_NAME, Constants.LOGO)),
                eq(null)
        )).thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList = (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        Map<String, Object> planEntry = nonAparList.values().iterator().next();
        assertThat(planEntry.get(Constants.CREATED_BY_ORG_NAME)).isNull();
        assertThat(planEntry.get(Constants.CREATED_BY_ORG_LOGO)).isNull();
    }

    @Test
    void getCBPlanDictionaryForUser_planWithNullCaLinkedId_planKeptInResponse() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> plan = createMockPlan("plan_null_ca", false, null);
        plan.remove(Constants.CA_LINKED_ID_DB);
        plan.put(Constants.CONTENT_LIST, List.of("do_content_001"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_null_ca");
        assertThat(yearResult).containsEntry(Constants.RESPONSE_KEY_NON_APAR_PLAN_COUNT, 1);
    }

    @Test
    void getCBPlanDictionaryForUser_planWithDraftCaLinkedId_caLinkedIdStrippedButPlanKept() throws Exception {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);
        when(contentLookupService.getContentMetadata("ca_do_draft_001")).thenReturn(buildNonLiveMetadata("Draft"));

        Map<String, Object> plan = createMockPlanWithCaId("plan_draft_ca", false, "ca_do_draft_001");
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_draft_ca");
        assertThat(nonAparList.get("plan_draft_ca")).doesNotContainKey(Constants.CA_LINKED_ID);
    }

    @Test
    void getCBPlanDictionaryForUser_planWithRetiredCaLinkedId_caLinkedIdStrippedButPlanKept() throws Exception {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);
        when(contentLookupService.getContentMetadata("ca_do_retired_001")).thenReturn(buildNonLiveMetadata("Retired"));

        Map<String, Object> plan = createMockPlanWithCaId("plan_retired_ca", false, "ca_do_retired_001");
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_retired_ca");
        assertThat(nonAparList.get("plan_retired_ca")).doesNotContainKey(Constants.CA_LINKED_ID);
    }

    @Test
    void getCBPlanDictionaryForUser_planWithLiveCaLinkedId_planRetainedWithCaLinkedIdInResponse() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> plan = createMockPlanWithCaId("plan_live_ca", false, "ca_do_live_999");
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_live_ca");
        Map<String, Object> planEntry = nonAparList.get("plan_live_ca");
        assertThat(planEntry).containsEntry(Constants.CA_LINKED_ID, "ca_do_live_999");
        assertThat(planEntry).doesNotContainKey("comprehensiveAssessment");
    }

    @Test
    void getCBPlanDictionaryForUser_contentListNotFilteredRegardlessOfItemStatus() throws Exception {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);
        when(contentLookupService.getContentMetadata("ca_do_live_filter")).thenReturn(buildLiveMetadata());

        Map<String, Object> plan = createMockPlanWithCaId("plan_content_filter", false, "ca_do_live_filter");
        plan.put(Constants.CONTENT_LIST, List.of("do_draft_content", "do_live_content"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_content_filter");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> contentList =
                (List<Map<String, Object>>) nonAparList.get("plan_content_filter").get(Constants.CONTENT_LIST);
        assertThat(contentList).hasSize(2);
        verify(contentLookupService, never()).getContentMetadata("do_draft_content");
        verify(contentLookupService, never()).getContentMetadata("do_live_content");
    }

    @Test
    void getCBPlanDictionaryForUser_contentListItemsNotLookedUpViaExtendedRead() throws Exception {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);
        when(contentLookupService.getContentMetadata("ca_do_live_allnon")).thenReturn(buildLiveMetadata());

        Map<String, Object> plan = createMockPlanWithCaId("plan_all_draft_content", false, "ca_do_live_allnon");
        plan.put(Constants.CONTENT_LIST, List.of("do_draft_1", "do_draft_2"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_all_draft_content");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> contentList =
                (List<Map<String, Object>>) nonAparList.get("plan_all_draft_content").get(Constants.CONTENT_LIST);
        assertThat(contentList).hasSize(2);
        verify(contentLookupService, never()).getContentMetadata("do_draft_1");
        verify(contentLookupService, never()).getContentMetadata("do_draft_2");
    }

    @Test
    void getCBPlanDictionaryForUser_contentMetadataResolutionFails_caLinkedIdStrippedButPlanKept() throws Exception {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);
        when(contentLookupService.getContentMetadata("ca_do_error")).thenThrow(new RuntimeException("connection timeout"));

        Map<String, Object> plan = createMockPlanWithCaId("plan_ca_error", false, "ca_do_error");
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_ca_error");
        assertThat(nonAparList.get("plan_ca_error")).doesNotContainKey(Constants.CA_LINKED_ID);
    }

    @Test
    void getCBPlanDictionaryForUser_noContentIdsInAnyPlan_contentLookupServiceNeverCalled() throws Exception {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> plan = createMockPlan("plan_no_content", false, null);
        plan.remove(Constants.CA_LINKED_ID_DB);
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        verify(contentLookupService, never()).getContentMetadata(anyString());
    }

    @Test
    void getCBPlanDictionaryForUser_sharedCaLinkedIdAcrossPlans_contentLookupCalledOncePerUniqueId() throws Exception {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> plan1 = createMockPlanWithCaId("plan_share_1", false, "ca_do_shared");
        Map<String, Object> plan2 = createMockPlanWithCaId("plan_share_2", false, "ca_do_shared");

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan1, plan2));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        verify(contentLookupService, times(1)).getContentMetadata("ca_do_shared");
    }

    @Test
    void getCBPlanDictionaryForUser_aparPlanWithNullCaLinkedId_keptInAparList() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> aparPlan = createMockPlan("plan_apar_null_ca", true, null);
        aparPlan.remove(Constants.CA_LINKED_ID_DB);
        aparPlan.put(Constants.CONTENT_LIST, List.of("do_some_content"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(aparPlan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> aparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_APAR_PLAN_LIST);
        assertThat(aparList).containsKey("plan_apar_null_ca");
        assertThat(yearResult).containsEntry(Constants.RESPONSE_KEY_APAR_PLAN_COUNT, 1);
    }

    @Test
    void getCBPlanDictionaryForUser_aparLiveAndNonAparDraftCaLinkedId_filteredIndependently() throws Exception {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);
        when(contentLookupService.getContentMetadata("ca_apar_live")).thenReturn(buildLiveMetadata());
        when(contentLookupService.getContentMetadata("ca_nonapar_draft")).thenReturn(buildNonLiveMetadata("Draft"));

        Map<String, Object> aparPlan = createMockPlanWithCaId("plan_apar_live_ca", true, "ca_apar_live");
        Map<String, Object> nonAparPlan = createMockPlanWithCaId("plan_nonapar_draft_ca", false, "ca_nonapar_draft");

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(aparPlan, nonAparPlan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> aparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_APAR_PLAN_LIST);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(aparList).containsKey("plan_apar_live_ca");
        assertThat(aparList.get("plan_apar_live_ca")).containsEntry(Constants.CA_LINKED_ID, "ca_apar_live");
        assertThat(nonAparList).containsKey("plan_nonapar_draft_ca");
        assertThat(nonAparList.get("plan_nonapar_draft_ca")).doesNotContainKey(Constants.CA_LINKED_ID);
    }

    @Test
    @SuppressWarnings("unchecked")
    void getCBPlanDictionaryForUser_previousYearPlanWithNullCaLinkedId_keptInPreviousYearResult() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> prevYearPlan = createMockPlan("plan_prev_null_ca", false, null);
        prevYearPlan.remove(Constants.CA_LINKED_ID_DB);
        prevYearPlan.put(Constants.CONTENT_LIST, List.of("do_prev_content"));

        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(Collections.emptyList());
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq("2025-26"), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(prevYearPlan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> prevYearResult = (Map<String, Object>) response.getResult().get("2025-26");
        Map<String, Map<String, Object>> prevNonAparList =
                (Map<String, Map<String, Object>>) prevYearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(prevNonAparList).containsKey("plan_prev_null_ca");
        assertThat(prevYearResult).containsEntry(Constants.RESPONSE_KEY_NON_APAR_PLAN_COUNT, 1);
    }

    // -----------------------------------------------------------------------
    // Cross-org user group fetch (fix for: userGroupIds fetched with plan's
    // orgId, not user's orgId — user_group_info is partitioned by creator org)
    // -----------------------------------------------------------------------

    @Test
    void getCBPlanDictionaryForUser_v4CrossOrgPlan_userGroupFetchedWithPlanCreatorOrgId() {
        setupUserWithDesignationMocks("Manager");
        Map<String, Object> plan = createV4PlanWithUserGroupsAndOrg("plan_cross_fetch", List.of("ug_cross"), PLAN_CREATOR_ORG_ID);
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(PLAN_CREATOR_ORG_ID)))
                .thenReturn(Collections.emptyMap());
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        verify(userGroupCacheMgrV4, times(1)).fetchUserGroupsByIds(anyList(), eq(PLAN_CREATOR_ORG_ID));
        verify(userGroupCacheMgrV4, never()).fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID));
    }

    @Test
    void getCBPlanDictionaryForUser_v4CrossOrgPlan_userMatchesCriteria_planIncluded() {
        setupUserWithDesignationMocks("Manager");
        Map<String, Object> plan = createV4PlanWithUserGroupsAndOrg("plan_cross_match", List.of("ug_cross_match"), PLAN_CREATOR_ORG_ID);
        Map<String, Object> userGroup = createMockUserGroupForOrg("ug_cross_match", PLAN_CREATOR_ORG_ID,
                List.of(Map.of(Constants.DESIGNATION, List.of("Manager"))));
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(PLAN_CREATOR_ORG_ID)))
                .thenReturn(Map.of("ug_cross_match", userGroup));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_cross_match");
    }

    @Test
    void getCBPlanDictionaryForUser_v4CrossOrgPlan_userNotMatchesCriteria_planExcluded() {
        setupUserWithDesignationMocks("Manager");
        Map<String, Object> plan = createV4PlanWithUserGroupsAndOrg("plan_cross_deny", List.of("ug_cross_deny"), PLAN_CREATOR_ORG_ID);
        Map<String, Object> userGroup = createMockUserGroupForOrg("ug_cross_deny", PLAN_CREATOR_ORG_ID,
                List.of(Map.of(Constants.DESIGNATION, List.of("Director"))));
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(PLAN_CREATOR_ORG_ID)))
                .thenReturn(Map.of("ug_cross_deny", userGroup));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForUser_plansFromTwoDifferentOrgs_fetchedWithCorrectOrgIdPerPlan() {
        setupUserWithDesignationMocks("Manager");
        Map<String, Object> planFromCreatorOrg = createV4PlanWithUserGroupsAndOrg("plan_org_a", List.of("ug_a"), PLAN_CREATOR_ORG_ID);
        Map<String, Object> planFromUserOrg = createV4PlanWithUserGroupsAndOrg("plan_org_b", List.of("ug_b"), TEST_ORG_ID);
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(planFromCreatorOrg, planFromUserOrg));
        lenient().when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), any()))
                .thenReturn(Collections.emptyMap());
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        verify(userGroupCacheMgrV4, times(1)).fetchUserGroupsByIds(
                argThat(ids -> ids.size() == 1 && ids.contains("ug_a")), eq(PLAN_CREATOR_ORG_ID));
        verify(userGroupCacheMgrV4, times(1)).fetchUserGroupsByIds(
                argThat(ids -> ids.size() == 1 && ids.contains("ug_b")), eq(TEST_ORG_ID));
    }

    private Map<String, Object> createV4PlanWithUserGroupsAndOrg(String planId, List<String> userGroupIds, String orgId) {
        Map<String, Object> plan = createMockPlan(planId, false, null);
        plan.put(Constants.ORG_ID_LIST, List.of(orgId));
        List<Map<String, Object>> userGroups = new ArrayList<>();
        for (String ugId : userGroupIds) {
            userGroups.add(Map.of(Constants.USER_GROUP_ID, ugId));
        }
        Map<String, Object> accessControl = Map.of(Constants.USER_GROUPS, userGroups);
        Map<String, Object> contextData = Map.of(Constants.ACCESS_CONTROL, accessControl);
        try {
            plan.put(Constants.CONTEXT_DATA_REQUEST, mapper.writeValueAsString(contextData));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        return plan;
    }

    private Map<String, Object> createMockUserGroupForOrg(String userGroupId, String orgId,
                                                           List<Map<String, List<String>>> criteria) {
        Map<String, Object> userGroup = new HashMap<>();
        userGroup.put(Constants.COL_USERGROUPID, userGroupId);
        userGroup.put(Constants.COL_ORGID, orgId);
        userGroup.put("criteria", criteria);
        return userGroup;
    }

    @Test
    void getCBPlanDictionaryForUser_contentMetadataReturnsEmpty_caLinkedIdStrippedButPlanKept() throws Exception {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);
        when(contentLookupService.getContentMetadata("ca_do_empty_meta")).thenReturn(Collections.emptyMap());

        Map<String, Object> plan = createMockPlanWithCaId("plan_empty_meta_ca", false, "ca_do_empty_meta");
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_empty_meta_ca");
        assertThat(nonAparList.get("plan_empty_meta_ca")).doesNotContainKey(Constants.CA_LINKED_ID);
    }

    @Test
    void getCBPlanDictionaryForUser_v4DefensiveCopyPreventsCacheMutation_originalGroupUnchanged() {
        setupUserWithDesignationMocks("Manager");

        List<Map<String, List<String>>> originalCriteria = new ArrayList<>();
        Map<String, List<String>> criteriaEntry = new HashMap<>();
        criteriaEntry.put(Constants.DESIGNATION, new ArrayList<>(List.of("Manager")));
        originalCriteria.add(criteriaEntry);

        Map<String, Object> cachedUserGroup = new HashMap<>();
        cachedUserGroup.put(Constants.COL_USERGROUPID, "ug_cache_mutation");
        cachedUserGroup.put(Constants.COL_ORGID, TEST_ORG_ID);
        cachedUserGroup.put("criteria", originalCriteria);

        Map<String, Object> plan = createV4PlanWithUserGroups("plan_cache_mutation", List.of("ug_cache_mutation"));
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Map.of("ug_cache_mutation", cachedUserGroup));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(cachedUserGroup.get("criteria")).isSameAs(originalCriteria);
        assertThat(criteriaEntry.get(Constants.DESIGNATION)).isInstanceOf(List.class);
    }

    @Test
    void getCBPlanDictionaryForUser_v4CriteriaValueAsSet_matchesCorrectly() {
        setupUserWithDesignationMocks("Manager");

        Map<String, Object> criteriaEntry = new HashMap<>();
        criteriaEntry.put(Constants.DESIGNATION, new HashSet<>(Set.of("Manager")));
        Map<String, Object> userGroup = new HashMap<>();
        userGroup.put(Constants.COL_USERGROUPID, "ug_set_val");
        userGroup.put(Constants.COL_ORGID, TEST_ORG_ID);
        userGroup.put("criteria", List.of(criteriaEntry));

        Map<String, Object> plan = createV4PlanWithUserGroups("plan_set_val", List.of("ug_set_val"));
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Map.of("ug_set_val", userGroup));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        @SuppressWarnings("unchecked")
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) ((Map<String, Object>) response.getResult()
                        .get(TEST_PLAN_YEAR)).get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_set_val");
    }

    @Test
    void getCBPlanDictionaryForUser_v4CriteriaValueAsString_normalizedToSingleton() {
        setupUserWithDesignationMocks("Manager");

        Map<String, Object> criteriaEntry = new HashMap<>();
        criteriaEntry.put(Constants.DESIGNATION, "Manager");
        Map<String, Object> userGroup = new HashMap<>();
        userGroup.put(Constants.COL_USERGROUPID, "ug_str_val");
        userGroup.put(Constants.COL_ORGID, TEST_ORG_ID);
        userGroup.put(Constants.COL_CRITERIA, List.of(criteriaEntry));

        Map<String, Object> plan = createV4PlanWithUserGroups("plan_str_val", List.of("ug_str_val"));
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Map.of("ug_str_val", userGroup));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        @SuppressWarnings("unchecked")
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) ((Map<String, Object>) response.getResult()
                        .get(TEST_PLAN_YEAR)).get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_str_val");
    }

    @Test
    void getCBPlanDictionaryForUser_v4CriteriaEmptyList_planExcluded() {
        setupUserWithDesignationMocks("Manager");

        Map<String, Object> criteriaEntry = new HashMap<>();
        criteriaEntry.put(Constants.DESIGNATION, new ArrayList<>());
        Map<String, Object> userGroup = new HashMap<>();
        userGroup.put(Constants.COL_USERGROUPID, "ug_empty_col");
        userGroup.put(Constants.COL_ORGID, TEST_ORG_ID);
        userGroup.put(Constants.COL_CRITERIA, List.of(criteriaEntry));

        Map<String, Object> plan = createV4PlanWithUserGroups("plan_empty_col", List.of("ug_empty_col"));
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Map.of("ug_empty_col", userGroup));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        @SuppressWarnings("unchecked")
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) ((Map<String, Object>) response.getResult()
                        .get(TEST_PLAN_YEAR)).get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).doesNotContainKey("plan_empty_col");
    }

    @Test
    void resolveAccessibleAparPlansByUserId_userNotFound_returnsEmptyListAndPopulatesError() {
        lenient().when(userProfileRedisCacheMgr.getFromCache(anyString())).thenReturn(null);
        lenient().when(cassandraOperation.getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER), any(Map.class), any(List.class), anyInt()))
                .thenReturn(Collections.emptyList());
        ApiResponse errorResponse = new ApiResponse();
        errorResponse.getParams().setStatus(Constants.SUCCESS);

        List<Map<String, Object>> plans = dictionaryService.resolveAccessibleAparPlansByUserId(
                TEST_USER_ID, TEST_ORG_ID, TEST_PLAN_YEAR, errorResponse);

        assertThat(plans).isEmpty();
        assertThat(errorResponse.getParams().getStatus()).isEqualTo(Constants.FAILED);
        assertThat(errorResponse.getResponseCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void resolveAccessibleAparPlansByUserId_noActivePlans_returnsEmptyList() throws Exception {
        stubUserProfileWithoutTokenValidation();
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = new ApiResponse();
        List<Map<String, Object>> plans = dictionaryService.resolveAccessibleAparPlansByUserId(
                TEST_USER_ID, TEST_ORG_ID, TEST_PLAN_YEAR, response);

        assertThat(plans).isEmpty();
        assertThat(response.getParams().getStatus()).isNotEqualTo(Constants.FAILED);
    }

    @Test
    void resolveAccessibleAparPlansByUserId_returnsOnlyAparPlans_filtersNonApar() throws Exception {
        stubUserProfileWithoutTokenValidation();
        Map<String, Object> aparPlan = createMockPlan("plan_apar", true, null);
        Map<String, Object> nonAparPlan = createMockPlan("plan_non_apar", false, null);
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(aparPlan, nonAparPlan));

        List<Map<String, Object>> plans = dictionaryService.resolveAccessibleAparPlansByUserId(
                TEST_USER_ID, TEST_ORG_ID, TEST_PLAN_YEAR, new ApiResponse());

        assertThat(plans).hasSize(1);
        assertThat(plans.get(0)).containsEntry(Constants.PLAN_ID, "plan_apar");
    }

    @Test
    void resolveAccessibleAparPlansByUserId_noAparPlans_returnsEmptyList() throws Exception {
        stubUserProfileWithoutTokenValidation();
        Map<String, Object> nonAparPlan = createMockPlan("plan_non_apar", false, null);
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(nonAparPlan));

        List<Map<String, Object>> plans = dictionaryService.resolveAccessibleAparPlansByUserId(
                TEST_USER_ID, TEST_ORG_ID, TEST_PLAN_YEAR, new ApiResponse());

        assertThat(plans).isEmpty();
    }

    private void stubUserProfileWithoutTokenValidation() throws Exception {
        lenient().when(userProfileRedisCacheMgr.getFromCache(anyString())).thenReturn(null);
        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ID, TEST_USER_ID);
        userRecord.put(Constants.ROOT_ORG_ID, TEST_ORG_ID);
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put("department", "Engineering");
        profileDetails.put("designation", "Manager");
        profileDetails.put(Constants.ROOT_ORG_ID, TEST_ORG_ID);
        userRecord.put(Constants.PROFILE_DETAILS.toLowerCase(), mapper.writeValueAsString(profileDetails));
        lenient().when(cassandraOperation.getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER), any(Map.class), any(List.class), anyInt()))
                .thenReturn(List.of(userRecord));
        lenient().doAnswer(invocation -> null).when(enrichmentService)
                .extractMinistryOrStateDetails(any(Map.class), any(Map.class));
    }

    @Test
    void getCBPlanDictionaryForUser_planWithBlankCaLinkedId_caLinkedIdKeptAsIs() throws Exception {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);

        Map<String, Object> plan = createMockPlanWithCaId("plan_blank_ca", false, "");
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR), any(AtomicBoolean.class), any()))
                .thenReturn(List.of(plan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_blank_ca");
        assertThat(nonAparList.get("plan_blank_ca")).containsEntry(Constants.CA_LINKED_ID, "");
        verify(contentLookupService, never()).getContentMetadata(anyString());
    }

    @Test
    void getCBPlanDictionaryForAdmin_missingUserId_returnsBadRequest() {
        ApiRequest request = createAdminRequest(null);
        ApiResponse response = dictionaryService.getCBPlanDictionaryForAdmin(null, request);
        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getParams().getErr()).isEqualTo("User ID is required");
    }

    @Test
    void getCBPlanDictionaryForAdmin_blankUserId_returnsBadRequest() {
        ApiRequest request = createAdminRequest("");
        ApiResponse response = dictionaryService.getCBPlanDictionaryForAdmin("", request);
        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getParams().getErr()).isEqualTo("User ID is required");
    }

    @Test
    void getCBPlanDictionaryForAdmin_validUserId_returnsDictionary() {
        setupValidUserProfileDataMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);
        Map<String, Object> plan = createMockPlanWithCaId("plan_admin_test", false, "");
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR),
                any(AtomicBoolean.class), any())).thenReturn(List.of(plan));
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());
        ApiRequest request = createAdminRequest(null);
        ApiResponse response = dictionaryService.getCBPlanDictionaryForAdmin(TEST_USER_ID, request);
        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        assertThat(yearResult).isNotNull();
        Map<String, Map<String, Object>> nonAparList = (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_admin_test");
        assertThat(nonAparList.get("plan_admin_test")).containsEntry(Constants.CA_LINKED_ID, "");
    }


    @Test
    void getCBPlanDictionaryForAdmin_whitespaceUserId_returnsBadRequest() {
        ApiRequest request = createAdminRequest(null);
        ApiResponse response = dictionaryService.getCBPlanDictionaryForAdmin("   ", request);
        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getParams().getErr()).isEqualTo("User ID is required");
        verifyNoInteractions(cbPlanCacheMgrV4);
    }

    @Test
    void getCBPlanDictionaryForAdmin_invalidPlanYear_returnsBadRequest() {
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, "invalid-year");
        ApiRequest request = new ApiRequest();
        request.setRequest(requestMap);
        ApiResponse response = dictionaryService.getCBPlanDictionaryForAdmin(TEST_USER_ID, request);
        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getParams().getErr()).contains("Invalid planYear format");
        verifyNoInteractions(cbPlanCacheMgrV4);
    }

    @Test
    void getCBPlanDictionaryForAdmin_validUserId_doesNotValidateAuthToken() {
        setupValidUserProfileDataMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenReturn(null);
        when(cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR),
                any(AtomicBoolean.class), any())).thenReturn(Collections.emptyList());
        ApiRequest request = createAdminRequest(null);
        ApiResponse response = dictionaryService.getCBPlanDictionaryForAdmin(TEST_USER_ID, request);
        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        verifyNoInteractions(accessTokenValidator);
    }


    private ApiRequest createAdminRequest(String userId) {
        ApiRequest request = new ApiRequest();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put("userId", userId);
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        request.setRequest(requestMap);
        return request;
    }

    @Test
    void getCBPlanDictionaryForAdmin_userOrganisationMissing_returnsBadRequest() throws Exception {
        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ID, TEST_USER_ID);
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put("department", "Engineering");
        userRecord.put(Constants.PROFILE_DETAILS.toLowerCase(), mapper.writeValueAsString(profileDetails));
        when(userProfileRedisCacheMgr.getFromCache(anyString())).thenReturn(null);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER),
                any(Map.class), any(List.class), anyInt())).thenReturn(List.of(userRecord));
        doAnswer(invocation -> null).when(enrichmentService)
                .extractMinistryOrStateDetails(any(Map.class), any(Map.class));
        ApiRequest request = createAdminRequest(null);
        ApiResponse response = dictionaryService.getCBPlanDictionaryForAdmin(TEST_USER_ID, request);
        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getParams().getErr()).isEqualTo("User organisation not found");
        verifyNoInteractions(cbPlanCacheMgrV4);
    }

    @Test
    void getCBPlanDictionaryForUser_illegalArgumentException_returnsBadRequest() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenThrow(new IllegalArgumentException("Invalid argument"));
        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);
        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getParams().getStatus()).isEqualTo(Constants.FAILED);
        assertThat(response.getParams().getErr()).isEqualTo("Invalid request parameters");
    }


    @Test
    void getCBPlanDictionaryForUser_unexpectedException_returnsInternalServerError() {
        setupValidUserProfileMocks();
        when(redisCacheMgr.getFromCache(anyString())).thenThrow(new RuntimeException("Unexpected error"));
        ApiResponse response = dictionaryService.getCBPlanDictionaryForUser(testRequest, TEST_AUTH_TOKEN);
        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
        assertThat(response.getParams().getStatus()).isEqualTo(Constants.FAILED);
        assertThat(response.getParams().getErr()).isEqualTo("Failed to fetch CB Plan dictionary");
    }
  
    // ---- getCBPlanDictionaryForPreviousPosting ----

    private void stubOrgDetailsEmpty() {
        lenient().when(cassandraOperation.getRecordsByProperties(any(), any(), any(), any(), isNull()))
                .thenReturn(Collections.emptyList());
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_invalidToken_returnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TEST_AUTH_TOKEN), any(ApiResponse.class)))
                .thenReturn(null);

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(response.getParams().getErr()).isEqualTo(Constants.ERR_INVALID_OR_MISSING_AUTH_TOKEN);
        verifyNoInteractions(redisCacheMgr, cbPlanCacheMgrV4);
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_blankToken_returnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TEST_AUTH_TOKEN), any(ApiResponse.class)))
                .thenReturn("");

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        verifyNoInteractions(redisCacheMgr);
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_invalidPlanYearFormat_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TEST_AUTH_TOKEN), any(ApiResponse.class)))
                .thenReturn(TEST_USER_ID);
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, "invalid-year");
        testRequest.setRequest(requestMap);

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getParams().getErr()).contains("Invalid planYear format");
        verifyNoInteractions(cbPlanCacheMgrV4);
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_userNotFound_returnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TEST_AUTH_TOKEN), any(ApiResponse.class)))
                .thenReturn(TEST_USER_ID);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.USER),
                any(Map.class), any(List.class), anyInt())).thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getParams().getErr()).contains("User does not exist");
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_noOverlaySupplied_fetchesUsersOwnOrg() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> plan = createMockPlan("plan_own_org", false, null);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR)))
                .thenReturn(List.of(plan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_own_org");
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousRootOrgIdSupplied_fetchesSuppliedOrgOnly_notOwnOrg() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        testRequest.setRequest(requestMap);
        List<Map<String, Object>> criteriaList = List.of(
                Map.of(Constants.CRITERIA_KEY, Constants.ROOT_ORG_ID, Constants.CRITERIA_VALUE, Set.of(PREVIOUS_ORG_ID)));
        Map<String, Object> plan = createV3PlanWithInlineCriteria("plan_prev_org", criteriaList);
        plan.put(Constants.ORG_ID_LIST, List.of(PREVIOUS_ORG_ID));
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(eq(PREVIOUS_ORG_ID), eq(TEST_PLAN_YEAR)))
                .thenReturn(List.of(plan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_prev_org");
        verify(cbPlanCacheMgrV4, never()).getCbPlanForOrgIdOnly(eq(TEST_ORG_ID), anyString());
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousRootOrgIdBlank_treatedAsAbsent_fetchesOwnOrg() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, "   ");
        testRequest.setRequest(requestMap);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR)))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        verify(cbPlanCacheMgrV4).getCbPlanForOrgIdOnly(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR));
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousRootOrgIdNonString_treatedAsAbsent_fetchesOwnOrg() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, 12345);
        testRequest.setRequest(requestMap);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR)))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        verify(cbPlanCacheMgrV4).getCbPlanForOrgIdOnly(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR));
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_designationOverlay_matchesPlanCurrentDesignationWouldNotMatch() {
        setupUserWithDesignationMocks("Manager");
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        testRequest.setRequest(requestMap);
        List<Map<String, Object>> criteriaList = List.of(
                Map.of(Constants.CRITERIA_KEY, Constants.ROOT_ORG_ID, Constants.CRITERIA_VALUE, Set.of(TEST_ORG_ID)),
                Map.of(Constants.CRITERIA_KEY, Constants.DESIGNATION, Constants.CRITERIA_VALUE, Set.of("director")));
        Map<String, Object> plan = createV3PlanWithInlineCriteria("plan_director_only", criteriaList);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR)))
                .thenReturn(List.of(plan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_director_only");
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_onlyDesignationSupplied_orgStaysCurrent() {
        setupUserWithDesignationMocks("Manager");
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        testRequest.setRequest(requestMap);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR)))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        verify(cbPlanCacheMgrV4).getCbPlanForOrgIdOnly(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR));
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_noActivePlans_requestedPlanYearBlank_returnsEmptyLists_noPreviousYear() {
        setupValidUserProfileMocks();
        testRequest.setRequest(new HashMap<>());
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(eq(TEST_ORG_ID), anyString()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        String resolvedYear = CbPlanYearUtil.resolveCurrentFinancialYear();
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(resolvedYear);
        assertThat(yearResult).containsEntry(Constants.RESPONSE_KEY_APAR_PLAN_LIST, Collections.emptyMap());
        assertThat(response.getResult()).doesNotContainKey(CbPlanYearUtil.resolvePreviousYear(resolvedYear));
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_noActivePlans_requestedPlanYearPresent_appendsEmptyPreviousYear() {
        setupValidUserProfileMocks();
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(eq(TEST_ORG_ID), anyString()))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        String previousYear = CbPlanYearUtil.resolvePreviousYear(TEST_PLAN_YEAR);
        Map<String, Object> prevYearResult = (Map<String, Object>) response.getResult().get(previousYear);
        assertThat(prevYearResult).containsEntry(Constants.RESPONSE_KEY_APAR_PLAN_LIST, Collections.emptyMap());
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_noActivePlans_previousYearHasPlans_appendsPreviousYearResult() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        String previousYear = CbPlanYearUtil.resolvePreviousYear(TEST_PLAN_YEAR);
        Map<String, Object> prevPlan = createMockPlan("plan_prev_year", false, null);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR)))
                .thenReturn(Collections.emptyList());
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(eq(TEST_ORG_ID), eq(previousYear)))
                .thenReturn(List.of(prevPlan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> prevYearResult = (Map<String, Object>) response.getResult().get(previousYear);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) prevYearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_prev_year");
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_plansFoundButNoneAccessible_appendsPreviousYear() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        List<Map<String, Object>> criteriaList = List.of(
                Map.of(Constants.CRITERIA_KEY, Constants.DESIGNATION, Constants.CRITERIA_VALUE, Set.of("director")));
        Map<String, Object> inaccessiblePlan = createV3PlanWithInlineCriteria("plan_inaccessible", criteriaList);
        String previousYear = CbPlanYearUtil.resolvePreviousYear(TEST_PLAN_YEAR);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR)))
                .thenReturn(List.of(inaccessiblePlan));
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(eq(TEST_ORG_ID), eq(previousYear)))
                .thenReturn(Collections.emptyList());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
        assertThat(response.getResult()).containsKey(previousYear);
        verify(cbPlanCacheMgrV4).getCbPlanForOrgIdOnly(eq(TEST_ORG_ID), eq(previousYear));
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_withAparAndNonAparPlans_partitionsCorrectly() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> aparPlan = createMockPlan("plan_apar_prev", true, null);
        Map<String, Object> nonAparPlan = createMockPlan("plan_non_apar_prev", false, null);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR)))
                .thenReturn(List.of(aparPlan, nonAparPlan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> aparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_APAR_PLAN_LIST);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(aparList).containsKey("plan_apar_prev");
        assertThat(nonAparList).containsKey("plan_non_apar_prev");
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_unexpectedException_returnsInternalServerError() {
        setupValidUserProfileMocks();
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(eq(TEST_ORG_ID), eq(TEST_PLAN_YEAR)))
                .thenThrow(new RuntimeException("boom"));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
        
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousOrgOnly_planWithDepartmentCriteria_doesNotMatch() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        testRequest.setRequest(requestMap);
        List<Map<String, Object>> criteriaList = List.of(
                Map.of(Constants.CRITERIA_KEY, "department", Constants.CRITERIA_VALUE, Set.of("engineering")));
        Map<String, Object> plan = createV3PlanWithInlineCriteria("plan_dept_only", criteriaList);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousOrgSupplied_planWithOnlyRootOrgCriteria_matches() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        testRequest.setRequest(requestMap);
        List<Map<String, Object>> criteriaList = List.of(
                Map.of(Constants.CRITERIA_KEY, Constants.ROOT_ORG_ID,
                        Constants.CRITERIA_VALUE, Set.of(PREVIOUS_ORG_ID.toLowerCase())));
        Map<String, Object> plan = createV3PlanWithInlineCriteria("plan_org_only", criteriaList);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_org_only");
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousOrgAndDesignation_planWithDesignationCriteriaOnly_doesNotMatch() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        testRequest.setRequest(requestMap);
        List<Map<String, Object>> criteriaList = List.of(
                Map.of(Constants.CRITERIA_KEY, Constants.DESIGNATION, Constants.CRITERIA_VALUE, Set.of("director")));
        Map<String, Object> plan = createV3PlanWithInlineCriteria("plan_desig_only", criteriaList);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousOrgAndDesignation_planWithBothCriteria_matchesExactly() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        testRequest.setRequest(requestMap);
        List<Map<String, Object>> criteriaList = List.of(
                Map.of(Constants.CRITERIA_KEY, Constants.ROOT_ORG_ID, Constants.CRITERIA_VALUE, Set.of(PREVIOUS_ORG_ID)),
                Map.of(Constants.CRITERIA_KEY, Constants.DESIGNATION, Constants.CRITERIA_VALUE, Set.of("director")));
        Map<String, Object> plan = createV3PlanWithInlineCriteria("plan_both_match", criteriaList);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_both_match");
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousOrgAndDesignation_planWithRootOrgCriteriaOnly_doesNotMatch() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        testRequest.setRequest(requestMap);
        List<Map<String, Object>> criteriaList = List.of(
                Map.of(Constants.CRITERIA_KEY, Constants.ROOT_ORG_ID, Constants.CRITERIA_VALUE, Set.of(PREVIOUS_ORG_ID)));
        Map<String, Object> plan = createV3PlanWithInlineCriteria("plan_org_only_v2", criteriaList);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousOrgAndDesignation_planWithDesignationAndDeptCriteria_doesNotMatch() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        testRequest.setRequest(requestMap);
        List<Map<String, Object>> criteriaList = List.of(
                Map.of(Constants.CRITERIA_KEY, Constants.DESIGNATION, Constants.CRITERIA_VALUE, Set.of("director")),
                Map.of(Constants.CRITERIA_KEY, "department", Constants.CRITERIA_VALUE, Set.of("finance")));
        Map<String, Object> plan = createV3PlanWithInlineCriteria("plan_desig_dept", criteriaList);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_onlyDesignationSupplied_evaluationProfileContainsOnlyTwoKeys() {
        setupUserWithDesignationMocks("Manager");
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        testRequest.setRequest(requestMap);
        List<Map<String, Object>> criteriaList = List.of(
                Map.of(Constants.CRITERIA_KEY, Constants.DESIGNATION, Constants.CRITERIA_VALUE, Set.of("director")),
                Map.of(Constants.CRITERIA_KEY, "department", Constants.CRITERIA_VALUE, Set.of("engineering")));
        Map<String, Object> plan = createV3PlanWithInlineCriteria("plan_desig_dept_mix", criteriaList);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(TEST_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_onlyRootOrgSupplied_planWithDesignationCriteria_doesNotMatch() {
        setupUserWithDesignationMocks("Manager");
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        testRequest.setRequest(requestMap);
        List<Map<String, Object>> criteriaList = List.of(
                Map.of(Constants.CRITERIA_KEY, Constants.DESIGNATION, Constants.CRITERIA_VALUE, Set.of("manager")));
        Map<String, Object> plan = createV3PlanWithInlineCriteria("plan_manager_desig", criteriaList);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousOrgOnly_aparPlanRootOrgMatch_partitionedUnderApar() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        testRequest.setRequest(requestMap);
        List<Map<String, Object>> criteriaList = List.of(
                Map.of(Constants.CRITERIA_KEY, Constants.ROOT_ORG_ID, Constants.CRITERIA_VALUE, Set.of(PREVIOUS_ORG_ID)));
        Map<String, Object> aparPlan = createV3PlanWithInlineCriteria("plan_apar_rootorg", criteriaList);
        aparPlan.put(Constants.IS_APAR, true);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(aparPlan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> aparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_APAR_PLAN_LIST);
        assertThat(aparList).containsKey("plan_apar_rootorg");
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousOrgAndDesignation_aparPlanExactMatch_partitionedUnderApar() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        testRequest.setRequest(requestMap);
        List<Map<String, Object>> criteriaList = List.of(
                Map.of(Constants.CRITERIA_KEY, Constants.ROOT_ORG_ID, Constants.CRITERIA_VALUE, Set.of(PREVIOUS_ORG_ID)),
                Map.of(Constants.CRITERIA_KEY, Constants.DESIGNATION, Constants.CRITERIA_VALUE, Set.of("director")));
        Map<String, Object> plan = createV3PlanWithInlineCriteria("plan_apar_exact", criteriaList);
        plan.put(Constants.IS_APAR, true);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> aparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_APAR_PLAN_LIST);
        assertThat(aparList).containsKey("plan_apar_exact");
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousOrgAndDesignation_planWithNoContextData_doesNotMatch() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        testRequest.setRequest(requestMap);
        Map<String, Object> plan = createMockPlan("plan_no_ctx", false, null);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousOrgAndDesignation_accessControlNotMap_doesNotMatch() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        testRequest.setRequest(requestMap);
        Map<String, Object> contextData = Map.of(Constants.ACCESS_CONTROL, "not_a_map");
        Map<String, Object> plan = planWithContextData("plan_ac_notmap", false, contextData);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousOrgAndDesignation_emptyUserGroups_doesNotMatch() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        testRequest.setRequest(requestMap);
        Map<String, Object> contextData = Map.of(Constants.ACCESS_CONTROL,
                Map.of(Constants.USER_GROUPS, List.of()));
        Map<String, Object> plan = planWithContextData("plan_empty_ug", false, contextData);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousOrgAndDesignation_userGroupsNotAList_doesNotMatch() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        testRequest.setRequest(requestMap);
        Map<String, Object> contextData = Map.of(Constants.ACCESS_CONTROL,
                Map.of(Constants.USER_GROUPS, "not_a_list"));
        Map<String, Object> plan = planWithContextData("plan_ug_notlist", false, contextData);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousOrgAndDesignation_v4BothCriteria_matchesExactly() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        testRequest.setRequest(requestMap);
        Map<String, Object> plan = createV4PlanWithUserGroups("plan_v4_both", List.of("ug_both"));
        List<Map<String, List<String>>> criteria = List.of(
                Map.of(Constants.ROOT_ORG_ID, List.of(PREVIOUS_ORG_ID)),
                Map.of(Constants.DESIGNATION, List.of("director")));
        Map<String, Object> userGroup = createMockUserGroup("ug_both", criteria);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Map.of("ug_both", userGroup));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).containsKey("plan_v4_both");
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousOrgAndDesignation_v4MissingDesignation_doesNotMatch() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        testRequest.setRequest(requestMap);
        Map<String, Object> plan = createV4PlanWithUserGroups("plan_v4_org_only", List.of("ug_org_only"));
        List<Map<String, List<String>>> criteria = List.of(
                Map.of(Constants.ROOT_ORG_ID, List.of(PREVIOUS_ORG_ID)));
        Map<String, Object> userGroup = createMockUserGroup("ug_org_only", criteria);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Map.of("ug_org_only", userGroup));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousOrgAndDesignation_v4ValueMismatch_doesNotMatch() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        testRequest.setRequest(requestMap);
        Map<String, Object> plan = createV4PlanWithUserGroups("plan_v4_valmismatch", List.of("ug_valmismatch"));
        List<Map<String, List<String>>> criteria = List.of(
                Map.of(Constants.ROOT_ORG_ID, List.of("some_other_org")),
                Map.of(Constants.DESIGNATION, List.of("director")));
        Map<String, Object> userGroup = createMockUserGroup("ug_valmismatch", criteria);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Map.of("ug_valmismatch", userGroup));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousOrgAndDesignation_v4BlankUserGroupId_doesNotMatch() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        testRequest.setRequest(requestMap);
        Map<String, Object> plan = createV4PlanWithUserGroups("plan_v4_blank", List.of(""));
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousOrgAndDesignation_v4GroupNotFound_doesNotMatch() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        testRequest.setRequest(requestMap);
        Map<String, Object> plan = createV4PlanWithUserGroups("plan_v4_missing", List.of("ug_missing"));
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Collections.emptyMap());

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousOrgAndDesignation_v4GroupNoCriteria_doesNotMatch() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        testRequest.setRequest(requestMap);
        Map<String, Object> plan = createV4PlanWithUserGroups("plan_v4_nocrit", List.of("ug_nocrit"));
        Map<String, Object> userGroup = createMockUserGroup("ug_nocrit", null);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));
        when(userGroupCacheMgrV4.fetchUserGroupsByIds(anyList(), eq(TEST_ORG_ID)))
                .thenReturn(Map.of("ug_nocrit", userGroup));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    @Test
    void getCBPlanDictionaryForPreviousPosting_previousOrgAndDesignation_v3KeysMatchValueMismatch_doesNotMatch() {
        setupValidUserProfileMocks();
        stubOrgDetailsEmpty();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PLAN_YEAR, TEST_PLAN_YEAR);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, PREVIOUS_ORG_ID);
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        testRequest.setRequest(requestMap);
        List<Map<String, Object>> criteriaList = List.of(
                Map.of(Constants.CRITERIA_KEY, Constants.ROOT_ORG_ID, Constants.CRITERIA_VALUE, Set.of(PREVIOUS_ORG_ID)),
                Map.of(Constants.CRITERIA_KEY, Constants.DESIGNATION, Constants.CRITERIA_VALUE, Set.of("manager")));
        Map<String, Object> plan = createV3PlanWithInlineCriteria("plan_v3_valmismatch", criteriaList);
        when(cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(PREVIOUS_ORG_ID, TEST_PLAN_YEAR))
                .thenReturn(List.of(plan));

        ApiResponse response = dictionaryService.getCBPlanDictionaryForPreviousPosting(testRequest, TEST_AUTH_TOKEN);

        assertThat(response.getResponseCode()).isEqualTo(HttpStatus.OK);
        Map<String, Object> yearResult = (Map<String, Object>) response.getResult().get(TEST_PLAN_YEAR);
        Map<String, Map<String, Object>> nonAparList =
                (Map<String, Map<String, Object>>) yearResult.get(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST);
        assertThat(nonAparList).isEmpty();
    }

    private Map<String, Object> planWithContextData(String planId, boolean isApar, Map<String, Object> contextData) {
        Map<String, Object> plan = createMockPlan(planId, isApar, null);
        try {
            plan.put(Constants.CONTEXT_DATA_REQUEST, mapper.writeValueAsString(contextData));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        return plan;
    }

}
