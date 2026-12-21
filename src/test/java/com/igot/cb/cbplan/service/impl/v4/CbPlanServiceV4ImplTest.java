package com.igot.cb.cbplan.service.impl.v4;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.igot.cb.cache.CbPlanCacheMgrV4;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import com.igot.cb.cache.CbPlanVersionMgr;
import com.igot.cb.cassandra.CassandraOperation;
import com.igot.cb.cbplan.dto.CbPlanReadResponseDto;
import com.igot.cb.cbplan.service.impl.CbPlanDataTransformServiceV3Impl;
import com.igot.cb.elasticsearch.service.EsUtilService;
import com.igot.cb.model.ApiRequest;
import com.igot.cb.model.ApiResponse;
import com.igot.cb.util.AccessTokenValidator;
import com.igot.cb.util.CbExtServerProperties;
import com.igot.cb.util.Constants;
import com.igot.cb.util.UserProfileUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import org.mockito.ArgumentCaptor;

@ExtendWith(MockitoExtension.class)
class CbPlanServiceV4ImplTest {

    private static final String TOKEN = "token";
    private static final String USER_ID = "user1";
    private static final String ORG_ID = "org1";
    private static final String PLAN_ID = "plan1";
    private static final String PLAN_YEAR = "2026-27";
    private static final String CA_LINKED_ID_VALUE = "ca-assessment-001";
    private static final String CA_LINKED_RETIRE_WARNING = "This Training Plan is linked to a Comprehensive Assessment. Remove the CA link if you want to fully decouple the plan.";
    private static final String CONTENT_ID_PLATFORM = "do_1";
    private static final String CONTENT_ID_PLATFORM_SECOND = "do_2";
    private static final String CONTENT_ID_EXTERNAL = "ext_1";
    private static final String CONTENT_ID_UNKNOWN_PREFIX = "abc_1";
    private static final String CONTENT_ID_UPPERCASE_PREFIX = "DO_1";
    private static final String PARTNER_ID_KEY = "contentPartnerId";
    private static final String COURSE_TYPE_KEY = "externalCourseType";
    private static final String PARTNER_CODE_KEY = "partnerCode";
    private static final String PARTNER_ID_VALUE = "f9c8361a-2e7d-414b-aed9-19618165fa54";
    private static final String COURSE_TYPE_VALUE = "paid";
    private static final String PARTNER_CODE_VALUE = "IGOT-SIMPLILEARN-F9C83";
    private static final String CONTENT_NAME_KEY = "name";
    private static final String CONTENT_NAME_VALUE = "Course name";
    private static final String READ_FAILURE = "read failed";
    private static final int NON_CONTENT_ITEM = 1;
    
    @Mock
    private CassandraOperation cassandraOperation;

    @Mock
    private CbExtServerProperties serverProperties;

    @Mock
    private CbPlanValidationServiceV4Impl validationService;

    @Mock
    private CbPlanDataTransformServiceV3Impl dataTransformService;

    @Mock
    private CbPlanContentLookupServiceV4Impl contentLookupService;

    @Mock
    private CbPlanElasticSearchServiceV4Impl elasticSearchService;

    @Mock
    private CbPlanOrgLookupServiceV4Impl orgLookupService;

    @Mock
    private CbPlanReadServiceV4Impl readService;

    @Mock
    private CbPlanSearchServiceV4Impl searchService;

    @Mock
    private EsUtilService esUtilService;

    @Mock
    private AccessTokenValidator accessTokenValidator;

    @Mock
    private UserProfileUtil userProfileUtil;

    @Mock
    private CbPlanVersionMgr versionMgr;

    @Mock
    private CbPlanCacheMgrV4 cbPlanCacheMgrV4;

    @Mock
    private CbPlanDictionaryServiceV4Impl dictionaryService;

    @Mock
    private CbPlanLookupServiceV4Impl lookupService;

    @InjectMocks
    private CbPlanServiceV4Impl cbPlanService;

    @BeforeEach
    void setUp() {
        lenient().when(serverProperties.getCbPlanV4Keyspace()).thenReturn(Constants.KEYSPACE_SUNBIRD);
        lenient().when(serverProperties.getCbPlanV4PlanTable()).thenReturn(Constants.TABLE_CB_PLAN_V3);
    }

    private static ApiRequest apiRequest(Map<String, Object> requestMap) {
        ApiRequest request = new ApiRequest();
        request.setRequest(requestMap);
        return request;
    }

    private static ApiRequest requestWithPlanId() {
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.ID, PLAN_ID);
        return apiRequest(requestMap);
    }

    private void mockAuthSuccess() {
        // For createCbPlan and publishCbPlan - user details from the token (no AICBP_ADMIN role)
        lenient().when(accessTokenValidator.fetchUserIdAndOrg(TOKEN)).thenReturn(
                Map.of(Constants.USER_ID, USER_ID, "org", ORG_ID, Constants.ROLES, List.of("MDO_LEADER")));
        // For createCbPlan - uses validation service
        lenient().when(validationService.validateAndExtractUserId(eq(TOKEN), any())).thenReturn(USER_ID);
        lenient().when(validationService.validateUserOrganization(eq(USER_ID), any())).thenReturn(ORG_ID);
        lenient().when(validationService.validateOrgCCA(eq(ORG_ID), any())).thenReturn(false);

        // For updateCbPlan and publishCbPlan - extract from token
        lenient().when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TOKEN), any())).thenReturn(USER_ID);
        Map<String, String> userProfile = new HashMap<>();
        userProfile.put(Constants.USER_ROOT_ORG_ID, ORG_ID);
        userProfile.put(Constants.ROLES, "ADMIN,USER");
        lenient().when(userProfileUtil.buildUserProfile(eq(USER_ID), any())).thenReturn(userProfile);
    }

    private void mockExistingPlan(Map<String, Object> plan) {
        when(cassandraOperation.getRecordsByProperties(anyString(), eq(Constants.TABLE_CB_PLAN_V3), anyMap(), any(), any()))
                .thenReturn(List.of(plan));
    }

    private void mockNoExistingPlan() {
        when(cassandraOperation.getRecordsByProperties(anyString(), eq(Constants.TABLE_CB_PLAN_V3), anyMap(), any(), any()))
                .thenReturn(List.of());
    }

    /**
     * validationService is fully mocked in this class, so a boolean-returning stub alone
     * does not reproduce the response-mutating side effect the real CbPlanValidationServiceV4Impl
     * has on failure. This marks the response the way the real implementation would.
     */
    private static void markFailed(ApiResponse response, HttpStatus status) {
        response.getParams().setStatus(Constants.FAILED);
        response.setResponseCode(status);
    }

    // ---------------- createCbPlan ----------------

    @Test
    void createCbPlan_success_returnsCreatedWithId() throws JsonProcessingException {
        mockAuthSuccess();
        when(validationService.validateRequest(any(), anyBoolean(), anyString(), any())).thenReturn(true);
        Map<String, Object> planData = new HashMap<>();
        planData.put(Constants.PLAN_ID, PLAN_ID);
        when(dataTransformService.prepareCbPlanForInsert(any(), eq(USER_ID))).thenReturn(planData);
        Map<String, Object> insertResult = new HashMap<>();
        insertResult.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap(),
                any(BooleanSupplier.class), any(Runnable.class))).thenReturn(insertResult);

        ApiResponse response = cbPlanService.createCbPlan(apiRequest(new HashMap<>()), null, TOKEN);

        assertEquals(HttpStatus.CREATED, response.getResponseCode());
        assertEquals(Constants.CREATED, response.getResult().get(Constants.STATUS));
        assertEquals(PLAN_ID, response.getResult().get(Constants.ID));
        verify(contentLookupService).updateContentLookup(eq(PLAN_ID), anyMap());
        verify(elasticSearchService, never()).indexToElasticSearch(any(), any());
    }

    @Test
    void createCbPlan_tokenInvalid_failsWithoutInsert() {
        when(accessTokenValidator.fetchUserIdAndOrg(TOKEN)).thenReturn(Map.of());

        ApiResponse response = cbPlanService.createCbPlan(apiRequest(new HashMap<>()), null, TOKEN);

        assertEquals(HttpStatus.UNAUTHORIZED, response.getResponseCode());
        verify(cassandraOperation, never()).insertRecord(anyString(), anyString(), anyMap(),
                any(BooleanSupplier.class), any(Runnable.class));
    }

    @Test
    void createCbPlan_userOrgNotFound_returns400() {
        when(accessTokenValidator.fetchUserIdAndOrg(TOKEN)).thenReturn(Map.of(Constants.USER_ID, USER_ID));
        when(validationService.validateUserOrganization(anyString(), any())).thenReturn("");

        ApiResponse response = cbPlanService.createCbPlan(apiRequest(new HashMap<>()), null, TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        verify(cassandraOperation, never()).insertRecord(anyString(), anyString(), anyMap(),
                any(BooleanSupplier.class), any(Runnable.class));
    }

    @Test
    void createCbPlan_validationFails_returns400WithoutInsert() {
        mockAuthSuccess();
        when(validationService.validateRequest(any(), anyBoolean(), anyString(), any())).thenReturn(false);

        ApiResponse response = cbPlanService.createCbPlan(apiRequest(new HashMap<>()), null, TOKEN);

        verify(cassandraOperation, never()).insertRecord(anyString(), anyString(), anyMap(),
                any(BooleanSupplier.class), any(Runnable.class));
        assertNotEquals(HttpStatus.CREATED, response.getResponseCode());
    }

    @Test
    void createCbPlan_insertFails_returns500() throws JsonProcessingException {
        mockAuthSuccess();
        when(validationService.validateRequest(any(), anyBoolean(), anyString(), any())).thenReturn(true);
        Map<String, Object> planData = new HashMap<>();
        planData.put(Constants.PLAN_ID, PLAN_ID);
        when(dataTransformService.prepareCbPlanForInsert(any(), eq(USER_ID))).thenReturn(planData);
        Map<String, Object> insertFailedResult = new HashMap<>();
        insertFailedResult.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap(),
                any(BooleanSupplier.class), any(Runnable.class))).thenReturn(insertFailedResult);

        ApiResponse response = cbPlanService.createCbPlan(apiRequest(new HashMap<>()), null, TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void createCbPlan_prepareThrowsJsonProcessingException_returns500() throws JsonProcessingException {
        mockAuthSuccess();
        when(validationService.validateRequest(any(), anyBoolean(), anyString(), any())).thenReturn(true);
        when(dataTransformService.prepareCbPlanForInsert(any(), eq(USER_ID)))
                .thenThrow(new JsonProcessingException("boom") {
                });

        ApiResponse response = cbPlanService.createCbPlan(apiRequest(new HashMap<>()), null, TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void createCbPlan_unexpectedException_returns500() {
        when(accessTokenValidator.fetchUserIdAndOrg(TOKEN)).thenThrow(new RuntimeException("boom"));

        ApiResponse response = cbPlanService.createCbPlan(apiRequest(new HashMap<>()), null, TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------------- updateCbPlan ----------------

    @Test
    void updateCbPlan_planIdMissing_returns400() {
        mockAuthSuccess();
        when(validationService.validatePlanIdExists(any(), any())).thenAnswer(invocation -> {
            markFailed(invocation.getArgument(1), HttpStatus.BAD_REQUEST);
            return false;
        });

        ApiResponse response = cbPlanService.updateCbPlan(apiRequest(new HashMap<>()), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void updateCbPlan_planNotFound_returns400() {
        mockAuthSuccess();
        when(validationService.validatePlanIdExists(any(), any())).thenReturn(true);
        mockNoExistingPlan();

        ApiResponse response = cbPlanService.updateCbPlan(requestWithPlanId(), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void updateCbPlan_unauthorized_returns403() {
        mockAuthSuccess();
        when(validationService.validatePlanIdExists(any(), any())).thenReturn(true);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, "otherUser");
        existingCbPlan.put(Constants.STATUS, Constants.DRAFT);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenAnswer(invocation -> {
            markFailed(invocation.getArgument(3), HttpStatus.FORBIDDEN);
            return true;
        });

        ApiResponse response = cbPlanService.updateCbPlan(requestWithPlanId(), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
    }

    @Test
    void updateCbPlan_draftSuccess_appliesUpdateImmediately() throws JsonProcessingException {
        mockAuthSuccess();
        when(validationService.validatePlanIdExists(any(), any())).thenReturn(true);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.DRAFT);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(validationService.validateRequest(any(), anyBoolean(), anyString(), any())).thenReturn(true);
        Map<String, Object> updatedRequest = new HashMap<>();
        when(dataTransformService.prepareCbPlanForUpdate(anyMap(), eq(USER_ID))).thenReturn(updatedRequest);
        when(elasticSearchService.sanitizeForElastic(any())).thenReturn(new HashMap<>());
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap(),
                any(Supplier.class), any(Runnable.class)))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.SUCCESS));
        when(readService.extractIdentifiers(any())).thenReturn(List.of());

        ApiResponse response = cbPlanService.updateCbPlan(requestWithPlanId(), TOKEN);

        Map<String, Object> expectedUpdatedIds = new HashMap<>(updatedRequest);
        expectedUpdatedIds.put(Constants.CONTENT_LIST, List.of());
        Map<String, Object> expectedExistingIds = new HashMap<>(existingCbPlan);
        expectedExistingIds.put(Constants.CONTENT_LIST, List.of());
        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
        verify(contentLookupService).updateContentLookupForModifiedPlan(PLAN_ID, expectedUpdatedIds, expectedExistingIds);
        verify(elasticSearchService, never()).updateElasticSearchForPlan(any(), any());
    }

    @Test
    void updateCbPlan_draftValidationFails_returns400WithoutCassandraUpdate() {
        mockAuthSuccess();
        when(validationService.validatePlanIdExists(any(), any())).thenReturn(true);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.DRAFT);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(validationService.validateRequest(any(), anyBoolean(), anyString(), any())).thenReturn(false);

        cbPlanService.updateCbPlan(requestWithPlanId(), TOKEN);

        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap(),
                any(Supplier.class), any(Runnable.class));
    }

    @Test
    void updateCbPlan_draftCassandraUpdateFails_returns400() throws JsonProcessingException {
        mockAuthSuccess();
        when(validationService.validatePlanIdExists(any(), any())).thenReturn(true);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.DRAFT);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(validationService.validateRequest(any(), anyBoolean(), anyString(), any())).thenReturn(true);
        when(dataTransformService.prepareCbPlanForUpdate(anyMap(), eq(USER_ID))).thenReturn(new HashMap<>());
        when(elasticSearchService.sanitizeForElastic(any())).thenReturn(new HashMap<>());
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap(),
                any(Supplier.class), any(Runnable.class)))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.FAILED));

        ApiResponse response = cbPlanService.updateCbPlan(requestWithPlanId(), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void updateCbPlan_draftPreCommitLambda_passesDeserializedContentListToEs() throws JsonProcessingException {
        mockAuthSuccess();
        when(validationService.validatePlanIdExists(any(), any())).thenReturn(true);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.DRAFT);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(validationService.validateRequest(any(), anyBoolean(), anyString(), any())).thenReturn(true);
        String contentItemJson = "{\"identifier\":\"do_123\",\"mandatory\":true}";
        Map<String, Object> updatedRequestMap = new HashMap<>();
        updatedRequestMap.put(Constants.CONTENT_LIST, List.of(contentItemJson));
        when(dataTransformService.prepareCbPlanForUpdate(anyMap(), eq(USER_ID))).thenReturn(updatedRequestMap);
        when(elasticSearchService.sanitizeForElastic(any()))
                .thenAnswer(invocation -> new HashMap<>((Map<String, Object>) invocation.getArgument(0)));
        when(serverProperties.getCpPlanIndex()).thenReturn("cbplan-index");
        when(serverProperties.getElasticCbPlanJsonPath()).thenReturn("path.json");
        when(esUtilService.updateDocument(anyString(), anyString(), anyString(), anyMap(), anyString()))
                .thenReturn("updated");
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap(),
                any(Supplier.class), any(Runnable.class)))
                .thenAnswer(invocation -> {
                    Supplier<Boolean> preCommit = invocation.getArgument(4);
                    return preCommit.get()
                            ? Map.of(Constants.RESPONSE, Constants.SUCCESS)
                            : Map.of(Constants.RESPONSE, Constants.FAILED);
                });
        when(readService.extractIdentifiers(any())).thenReturn(List.of());

        cbPlanService.updateCbPlan(requestWithPlanId(), TOKEN);

        ArgumentCaptor<Map<String, Object>> esDocCaptor = ArgumentCaptor.forClass(Map.class);
        verify(esUtilService).updateDocument(eq("cbplan-index"), anyString(), eq(PLAN_ID),
                esDocCaptor.capture(), eq("path.json"));
        List<?> contentListInEs = (List<?>) esDocCaptor.getValue().get(Constants.CONTENT_LIST);
        assertNotNull(contentListInEs);
        assertFalse(contentListInEs.isEmpty());
        assertInstanceOf(Map.class, contentListInEs.get(0));
        Map<?, ?> firstItem = (Map<?, ?>) contentListInEs.get(0);
        assertEquals("do_123", firstItem.get(Constants.IDENTIFIER));
        assertEquals(true, firstItem.get(Constants.MANDATORY));
    }

    @Test
    void updateCbPlan_liveWithoutContentList_savesAsDraftAndSkipsNormalization() {
        mockAuthSuccess();
        when(validationService.validatePlanIdExists(any(), any())).thenReturn(true);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.LIVE);
        existingCbPlan.put(Constants.PLAN_ID, PLAN_ID);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(validationService.validateContextDataForLivePlanV4(anyMap(), anyBoolean(), anyString(), any(), any(), any()))
                .thenReturn(true);
        when(dataTransformService.buildUpdatedPlanForLive(anyMap(), anyMap(), eq(USER_ID), any(), any()))
                .thenReturn(Map.of(Constants.NAME, "updatedName"));
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.SUCCESS));
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.ID, PLAN_ID);
        requestMap.put(Constants.NAME, "updatedName");

        ApiResponse response = cbPlanService.updateCbPlan(apiRequest(requestMap), TOKEN);

        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
        assertNotNull(response.getResult().get(Constants.MESSAGE));
        verify(validationService, never()).validateAndNormalizeContentList(any());
    }

    @Test
    void updateCbPlan_liveWithValidContentList_normalizesBeforeStagingDraft() throws JsonProcessingException {
        mockAuthSuccess();
        when(validationService.validatePlanIdExists(any(), any())).thenReturn(true);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.LIVE);
        existingCbPlan.put(Constants.PLAN_ID, PLAN_ID);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(validationService.validateAndNormalizeContentList(anyMap())).thenReturn(List.of());
        when(validationService.validateContextDataForLivePlanV4(anyMap(), anyBoolean(), anyString(), any(), any(), any()))
                .thenReturn(true);
        when(dataTransformService.buildUpdatedPlanForLive(anyMap(), anyMap(), eq(USER_ID), any(), any()))
                .thenReturn(Map.of(Constants.CONTENT_LIST, List.of("do_1")));
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.SUCCESS));
        mockContentStatus(CONTENT_ID_PLATFORM, Constants.LIVE);
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.ID, PLAN_ID);
        requestMap.put(Constants.CONTENT_LIST, List.of(platformItem(CONTENT_ID_PLATFORM)));

        ApiResponse response = cbPlanService.updateCbPlan(apiRequest(requestMap), TOKEN);

        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
        verify(validationService).validateAndNormalizeContentList(requestMap);
    }

    @Test
    void updateCbPlan_liveWithInvalidContentList_returns400WithoutBuildingDraft() throws JsonProcessingException {
        // Regression test: contentList submitted as {id, mandatory} objects must be
        // rejected here rather than silently persisted unnormalized into draftData,
        // which previously broke the next read or republish.
        mockAuthSuccess();
        when(validationService.validatePlanIdExists(any(), any())).thenReturn(true);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.LIVE);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(validationService.validateAndNormalizeContentList(anyMap())).thenReturn(List.of("mandatory is required"));
        mockContentStatus(CONTENT_ID_PLATFORM, Constants.LIVE);
        Map<String, Object> itemWithoutMandatory = new HashMap<>();
        itemWithoutMandatory.put(Constants.IDENTIFIER, CONTENT_ID_PLATFORM);
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.ID, PLAN_ID);
        requestMap.put(Constants.CONTENT_LIST, List.of(itemWithoutMandatory));

        ApiResponse response = cbPlanService.updateCbPlan(apiRequest(requestMap), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        verify(dataTransformService, never()).buildUpdatedPlanForLive(anyMap(), anyMap(), anyString(), any(), any());
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void updateCbPlan_liveContextDataValidationFails_returns400() {
        mockAuthSuccess();
        when(validationService.validatePlanIdExists(any(), any())).thenReturn(true);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.LIVE);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(validationService.validateContextDataForLivePlanV4(anyMap(), anyBoolean(), anyString(), any(), any(), any()))
                .thenAnswer(invocation -> {
                    markFailed(invocation.getArgument(5), HttpStatus.BAD_REQUEST);
                    return false;
                });

        ApiResponse response = cbPlanService.updateCbPlan(requestWithPlanId(), TOKEN);

        verify(dataTransformService, never()).buildUpdatedPlanForLive(anyMap(), anyMap(), anyString(), any(), any());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void updateCbPlan_unexpectedException_returns500() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenThrow(new RuntimeException("boom"));

        ApiResponse response = cbPlanService.updateCbPlan(requestWithPlanId(), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------------- publishCbPlan ----------------

    @Test
    void publishCbPlan_planIdMissing_returns400() {
        mockAuthSuccess();
        when(validationService.validateAndExtractPlanId(anyMap(), any())).thenAnswer(invocation -> {
            markFailed(invocation.getArgument(1), HttpStatus.BAD_REQUEST);
            return "";
        });

        ApiResponse response = cbPlanService.publishCbPlan(apiRequest(new HashMap<>()), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void publishCbPlan_planNotFound_returns400() {
        mockAuthSuccess();
        when(validationService.validateAndExtractPlanId(anyMap(), any())).thenReturn(PLAN_ID);
        mockNoExistingPlan();

        ApiResponse response = cbPlanService.publishCbPlan(requestWithPlanId(), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void publishCbPlan_unauthorized_returns403() {
        mockAuthSuccess();
        when(validationService.validateAndExtractPlanId(anyMap(), any())).thenReturn(PLAN_ID);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, "otherUser");
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenAnswer(invocation -> {
            markFailed(invocation.getArgument(3), HttpStatus.FORBIDDEN);
            return true;
        });

        ApiResponse response = cbPlanService.publishCbPlan(requestWithPlanId(), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
    }

    @Test
    void publishCbPlan_invalidStatus_returns400() {
        mockAuthSuccess();
        when(validationService.validateAndExtractPlanId(anyMap(), any())).thenReturn(PLAN_ID);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.CB_RETIRE);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);

        ApiResponse response = cbPlanService.publishCbPlan(requestWithPlanId(), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void publishCbPlan_draftContextDataValidationFails_returns400() {
        mockAuthSuccess();
        when(validationService.validateAndExtractPlanId(anyMap(), any())).thenReturn(PLAN_ID);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.DRAFT);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(validationService.validateContextDataForLivePlanV4(anyMap(), anyBoolean(), anyString(), any(), any(), any()))
                .thenAnswer(invocation -> {
                    markFailed(invocation.getArgument(5), HttpStatus.BAD_REQUEST);
                    return false;
                });

        ApiResponse response = cbPlanService.publishCbPlan(requestWithPlanId(), TOKEN);

        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void publishCbPlan_draftPublishSuccess_updatesOrgLookupAndReturnsSuccess() {
        mockAuthSuccess();
        when(validationService.validateAndExtractPlanId(anyMap(), any())).thenReturn(PLAN_ID);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.DRAFT);
        existingCbPlan.put(Constants.PLAN_YEAR, PLAN_YEAR);
        existingCbPlan.put(Constants.ORG_SCOPE, Constants.SINGLE);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(validationService.validateContextDataForLivePlanV4(anyMap(), anyBoolean(), anyString(), any(), any(), any()))
                .thenAnswer(invocation -> {
                    java.util.Set<String> rootOrgIdsOut = invocation.getArgument(3);
                    rootOrgIdsOut.add(ORG_ID);
                    return true;
                });
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.SUCCESS));
        when(orgLookupService.upsertCustomOrgLookup(eq(PLAN_ID), eq(PLAN_YEAR), any(), any(), eq(true)))
                .thenReturn(successApiResponse());

        ApiResponse response = cbPlanService.publishCbPlan(requestWithPlanId(), TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotEquals(Constants.FAILED, response.getParams().getStatus());
        verify(orgLookupService).upsertCustomOrgLookup(eq(PLAN_ID), eq(PLAN_YEAR), any(), any(), eq(true));
        verify(cbPlanCacheMgrV4).invalidatePlan(PLAN_ID);
        verify(cbPlanCacheMgrV4).invalidateOrgLookup(ORG_ID, PLAN_YEAR);
        verify(cbPlanCacheMgrV4, never()).invalidateAllOrgLookup(anyString());
        verify(cbPlanCacheMgrV4, never()).invalidateMinistryLookup(anyString(), anyString());
        verify(versionMgr).bump(eq(Set.of(ORG_ID)), eq(Collections.emptySet()), eq(false), eq(PLAN_YEAR));
    }

    private static ApiResponse successApiResponse() {
        ApiResponse response = new ApiResponse();
        response.put(Constants.RESPONSE, Constants.SUCCESS);
        return response;
    }

    @Test
    void publishCbPlan_regularFlow_resolvesCcaFromCallersProfileOrg() {
        mockAuthSuccess();
        when(validationService.validateAndExtractPlanId(anyMap(), any())).thenReturn(PLAN_ID);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.DRAFT);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(validationService.validateContextDataForLivePlanV4(anyMap(), anyBoolean(), anyString(), any(), any(), any()))
                .thenReturn(false);

        cbPlanService.publishCbPlan(requestWithPlanId(), TOKEN);

        verify(userProfileUtil).buildUserProfile(eq(USER_ID), any());
        verify(validationService).validateOrgCCA(eq(ORG_ID), any());
        verify(validationService).validateContextDataForLivePlanV4(anyMap(), eq(false), eq(ORG_ID), any(), any(), any());
    }

    @Test
    void publishCbPlan_cassandraTransactionFails_returns500() {
        mockAuthSuccess();
        when(validationService.validateAndExtractPlanId(anyMap(), any())).thenReturn(PLAN_ID);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.DRAFT);
        existingCbPlan.put(Constants.PLAN_YEAR, PLAN_YEAR);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(validationService.validateContextDataForLivePlanV4(anyMap(), anyBoolean(), anyString(), any(), any(), any()))
                .thenReturn(true);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.FAILED, Constants.ERROR_MESSAGE, "commit failed"));

        ApiResponse response = cbPlanService.publishCbPlan(requestWithPlanId(), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        verify(orgLookupService, never()).upsertCustomOrgLookup(anyString(), anyString(), any(), any(), anyBoolean());
    }

    @Test
    void publishCbPlan_unexpectedException_returns500() {
        when(accessTokenValidator.fetchUserIdAndOrg(TOKEN)).thenThrow(new RuntimeException("boom"));

        ApiResponse response = cbPlanService.publishCbPlan(requestWithPlanId(), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------------- readCbPlan ----------------

    @Test
    void readCbPlan_idMissing_returns400() {
        ApiResponse response = cbPlanService.readCbPlan("", TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void readCbPlan_planNotFound_returns400() {
        mockNoExistingPlan();

        ApiResponse response = cbPlanService.readCbPlan(PLAN_ID, TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErr().contains(PLAN_ID));
    }

    @Test
    void readCbPlan_livePlan_delegatesToReadServiceAndReturnsContent() throws JsonProcessingException {
        Map<String, Object> plan = new HashMap<>();
        plan.put(Constants.STATUS, Constants.LIVE);
        mockExistingPlan(plan);
        CbPlanReadResponseDto dto = CbPlanReadResponseDto.builder().id(PLAN_ID).build();
        when(readService.buildEnrichedPlanData(plan, PLAN_ID)).thenReturn(dto);

        ApiResponse response = cbPlanService.readCbPlan(PLAN_ID, TOKEN);

        assertEquals(dto, response.getResult().get(Constants.CONTENT));
        assertNotEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void readCbPlan_jsonProcessingException_returns500() throws JsonProcessingException {
        Map<String, Object> plan = new HashMap<>();
        plan.put(Constants.STATUS, Constants.LIVE);
        mockExistingPlan(plan);
        when(readService.buildEnrichedPlanData(anyMap(), eq(PLAN_ID))).thenThrow(new JsonProcessingException("boom") {
        });

        ApiResponse response = cbPlanService.readCbPlan(PLAN_ID, TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void readCbPlan_unexpectedException_returns500() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), any(), any()))
                .thenThrow(new RuntimeException("db down"));

        ApiResponse response = cbPlanService.readCbPlan(PLAN_ID, TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void readCbPlan_draftPlan_returnsErrorMessage() {
        Map<String, Object> plan = new HashMap<>();
        plan.put(Constants.STATUS, Constants.DRAFT);
        mockExistingPlan(plan);

        ApiResponse response = cbPlanService.readCbPlan(PLAN_ID, TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(Constants.ERR_DRAFT_PLAN_NOT_ACCESSIBLE, response.getParams().getErr());
    }

    @Test
    void readCbPlanAdmin_draftPlan_delegatesToReadServiceAndReturnsContent() throws JsonProcessingException {
        Map<String, Object> plan = new HashMap<>();
        plan.put(Constants.STATUS, Constants.DRAFT);
        mockExistingPlan(plan);
        CbPlanReadResponseDto dto = CbPlanReadResponseDto.builder().id(PLAN_ID).build();
        when(readService.buildEnrichedPlanData(plan, PLAN_ID)).thenReturn(dto);

        ApiResponse response = cbPlanService.readCbPlanAdmin(PLAN_ID, TOKEN);

        assertEquals(dto, response.getResult().get(Constants.CONTENT));
        assertNotEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void searchCbPlan_withValidRequest_delegatesToSearchService() {
        ApiRequest request = requestWithPlanId();
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TOKEN), any(ApiResponse.class))).thenReturn(USER_ID);
        Map<String, String> userProfile = new HashMap<>();
        userProfile.put(Constants.USER_ROOT_ORG_ID, ORG_ID);
        userProfile.put(Constants.ROLES, "MDO_LEADER");
        when(userProfileUtil.buildUserProfile(eq(USER_ID), any(ApiResponse.class))).thenReturn(userProfile);

        ApiResponse searchResponse = new ApiResponse();
        searchResponse.setResponseCode(HttpStatus.OK);
        when(searchService.searchCbPlan(request, ORG_ID, TOKEN)).thenReturn(searchResponse);

        ApiResponse response = cbPlanService.searchCbPlan(request, TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(searchService).searchCbPlan(request, ORG_ID, TOKEN);
    }

    @Test
    void searchCbPlan_missingOrgId_returnsError() {
        ApiRequest request = requestWithPlanId();
        when(accessTokenValidator.fetchUserIdFromAccessToken(eq(TOKEN), any(ApiResponse.class))).thenReturn(USER_ID);
        Map<String, String> userProfile = new HashMap<>();
        userProfile.put(Constants.USER_ROOT_ORG_ID, null);
        when(userProfileUtil.buildUserProfile(eq(USER_ID), any(ApiResponse.class))).thenReturn(userProfile);

        ApiResponse response = cbPlanService.searchCbPlan(request, TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(Constants.ERR_USER_ORG_NOT_FOUND, response.getParams().getErr());
        verify(searchService, never()).searchCbPlan(any(), anyString(), anyString());
    }

    @Test
    void retireCbPlan_invalidToken_returnsError() {
        when(validationService.validateAndExtractUserId(eq(TOKEN), any())).thenReturn("");

        ApiResponse response = cbPlanService.retireCbPlan(requestWithPlanId(), TOKEN);

        assertNotNull(response);
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any());
    }

    @Test
    void retireCbPlan_missingOrgId_returns400() {
        when(validationService.validateAndExtractUserId(eq(TOKEN), any())).thenReturn(USER_ID);
        Map<String, String> userProfile = new HashMap<>();
        userProfile.put(Constants.USER_ROOT_ORG_ID, "");
        when(userProfileUtil.buildUserProfile(eq(USER_ID), any())).thenReturn(userProfile);

        ApiResponse response = cbPlanService.retireCbPlan(requestWithPlanId(), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(Constants.ERR_USER_ORG_NOT_FOUND, response.getParams().getErr());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any());
    }

    @Test
    void retireCbPlan_missingPlanId_returns400() {
        mockRetireAuthSuccess();

        ApiResponse response = cbPlanService.retireCbPlan(apiRequest(new HashMap<>()), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(Constants.ERR_CB_PLAN_ID_MISSING, response.getParams().getErr());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any());
    }

    @Test
    void retireCbPlan_blankPlanId_returns400() {
        mockRetireAuthSuccess();
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.ID, "   ");

        ApiResponse response = cbPlanService.retireCbPlan(apiRequest(requestMap), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(Constants.ERR_CB_PLAN_ID_MISSING, response.getParams().getErr());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void retireCbPlan_planNotFound_returns400() {
        mockRetireAuthSuccess();
        mockNoExistingPlan();

        ApiResponse response = cbPlanService.retireCbPlan(requestWithPlanId(), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any());
    }

    @Test
    void retireCbPlan_unauthorized_returns403() {
        mockRetireAuthSuccess();
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.STATUS, Constants.DRAFT);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenAnswer(inv -> {
            markFailed(inv.getArgument(3), HttpStatus.FORBIDDEN);
            return true;
        });

        ApiResponse response = cbPlanService.retireCbPlan(requestWithPlanId(), TOKEN);

        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any());
    }

    @Test
    void retireCbPlan_alreadyRetired_returns400() {
        mockRetireAuthSuccess();
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.CB_RETIRE);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);

        ApiResponse response = cbPlanService.retireCbPlan(requestWithPlanId(), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any());
    }

    @Test
    void retireCbPlan_success_returnsUpdated() {
        mockRetireAuthSuccess();
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.DRAFT);
        existingCbPlan.put(Constants.PLAN_YEAR, PLAN_YEAR);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(dataTransformService.prepareArchiveUpdate(any(), eq(USER_ID))).thenReturn(new HashMap<>());
        when(elasticSearchService.sanitizeForElastic(anyMap())).thenAnswer(inv -> new HashMap<>(inv.getArgument(0)));
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.SUCCESS));
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.ID, PLAN_ID);
        requestMap.put(Constants.COMMENT, "archiving");

        ApiResponse response = cbPlanService.retireCbPlan(apiRequest(requestMap), TOKEN);

        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
        assertNotEquals(Constants.FAILED, response.getParams().getStatus());
        verify(contentLookupService).removeFromContentLookup(eq(PLAN_ID), anyMap());
        verify(orgLookupService).deactivateOrgLookupEntries(eq(PLAN_ID), eq(PLAN_YEAR), anyMap(), any());
        verify(versionMgr).bump(any(), any(), eq(false), eq(PLAN_YEAR));
    }

    @Test
    void retireCbPlan_noRoles_successWithEmptyRolesList() {
        when(validationService.validateAndExtractUserId(eq(TOKEN), any())).thenReturn(USER_ID);
        Map<String, String> userProfile = new HashMap<>();
        userProfile.put(Constants.USER_ROOT_ORG_ID, ORG_ID);
        userProfile.put(Constants.ROLES, null);
        when(userProfileUtil.buildUserProfile(eq(USER_ID), any())).thenReturn(userProfile);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.DRAFT);
        existingCbPlan.put(Constants.PLAN_YEAR, PLAN_YEAR);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), eq(List.of()), any())).thenReturn(false);
        when(dataTransformService.prepareArchiveUpdate(any(), eq(USER_ID))).thenReturn(new HashMap<>());
        when(elasticSearchService.sanitizeForElastic(anyMap())).thenAnswer(inv -> new HashMap<>(inv.getArgument(0)));
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.SUCCESS));

        ApiResponse response = cbPlanService.retireCbPlan(requestWithPlanId(), TOKEN);

        assertEquals(Constants.UPDATED, response.getResult().get(Constants.STATUS));
        verify(validationService).isUnauthorizedToUpdate(eq(USER_ID), anyMap(), eq(List.of()), any());
    }

    @Test
    void retireCbPlan_cassandraUpdateFails_returns400() {
        mockRetireAuthSuccess();
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.DRAFT);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(dataTransformService.prepareArchiveUpdate(any(), eq(USER_ID))).thenReturn(new HashMap<>());
        when(elasticSearchService.sanitizeForElastic(anyMap())).thenAnswer(inv -> new HashMap<>(inv.getArgument(0)));
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.FAILED, Constants.ERROR_MESSAGE, "update failed"));

        ApiResponse response = cbPlanService.retireCbPlan(requestWithPlanId(), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        verify(contentLookupService, never()).removeFromContentLookup(anyString(), anyMap());
    }

    @Test
    void retireCbPlan_unexpectedException_returns500() {
        when(validationService.validateAndExtractUserId(eq(TOKEN), any()))
                .thenThrow(new RuntimeException("unexpected"));

        ApiResponse response = cbPlanService.retireCbPlan(requestWithPlanId(), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    private void mockRetireAuthSuccess() {
        when(validationService.validateAndExtractUserId(eq(TOKEN), any())).thenReturn(USER_ID);
        Map<String, String> userProfile = new HashMap<>();
        userProfile.put(Constants.USER_ROOT_ORG_ID, ORG_ID);
        userProfile.put(Constants.ROLES, "MDO_LEADER,USER");
        when(userProfileUtil.buildUserProfile(eq(USER_ID), any())).thenReturn(userProfile);
    }

    @Test
    void updateCbPlan_livePlanWithOnlyCaLinkedId_performsDirectUpdate() {
        mockAuthSuccess();
        when(validationService.validatePlanIdExists(any(), any())).thenReturn(true);
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.ID, PLAN_ID);
        requestMap.put(Constants.CA_LINKED_ID, "ca-assessment-123");
        Map<String, Object> existingPlan = new HashMap<>();
        existingPlan.put(Constants.STATUS, Constants.LIVE);
        existingPlan.put(Constants.CREATED_BY, USER_ID);
        mockExistingPlan(existingPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(validationService.validateUserOrganization(eq(USER_ID), any())).thenReturn(ORG_ID);
        when(validationService.validateOrgCCA(eq(ORG_ID), any())).thenReturn(false);
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_CB_PLAN_V3), anyMap(), anyMap()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.SUCCESS));
        ApiResponse response = cbPlanService.updateCbPlan(apiRequest(requestMap), TOKEN);
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals("CB Plan caLinkedId updated successfully", response.getResult().get(Constants.RESPONSE));
        assertEquals(PLAN_ID, response.getResult().get(Constants.PLAN_ID));
        assertEquals("ca-assessment-123", response.getResult().get(Constants.CA_LINKED_ID));
        verify(elasticSearchService).updateElasticSearchForPlan(eq(PLAN_ID), anyMap());
    }

    @Test
    void updateCbPlan_draftPlanWithOnlyCaLinkedId_usesNormalDraftFlow() throws JsonProcessingException {
        mockAuthSuccess();
        when(validationService.validatePlanIdExists(any(), any())).thenReturn(true);
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.ID, PLAN_ID);
        requestMap.put(Constants.CA_LINKED_ID, "ca-assessment-123");
        Map<String, Object> existingPlan = new HashMap<>();
        existingPlan.put(Constants.STATUS, Constants.DRAFT);
        existingPlan.put(Constants.CREATED_BY, USER_ID);
        mockExistingPlan(existingPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(validationService.validateUserOrganization(eq(USER_ID), any())).thenReturn(ORG_ID);
        when(validationService.validateOrgCCA(eq(ORG_ID), any())).thenReturn(false);
        when(validationService.validateRequest(any(), anyBoolean(), anyString(), any())).thenReturn(true);
        when(dataTransformService.prepareCbPlanForUpdate(anyMap(), eq(USER_ID)))
                .thenReturn(new HashMap<>());
        when(elasticSearchService.sanitizeForElastic(any())).thenReturn(new HashMap<>());
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap(),
                any(Supplier.class), any(Runnable.class)))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.SUCCESS));

        ApiResponse response = cbPlanService.updateCbPlan(apiRequest(requestMap), TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(dataTransformService).prepareCbPlanForUpdate(anyMap(), eq(USER_ID));
    }

    @Test
    void updateCaLinkedId_success_updatesCassandraEsAndInvalidatesCaches() {
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_CB_PLAN_V3), anyMap(), anyMap()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.SUCCESS));
        Map<String, Object> planRecord = new HashMap<>();
        planRecord.put(Constants.PLAN_YEAR, PLAN_YEAR);
        planRecord.put(Constants.ORG_SCOPE, Constants.ALL);
        mockExistingPlan(planRecord);

        boolean result = cbPlanService.updateCaLinkedId(PLAN_ID, "ca-assessment-123", Constants.SYSTEM_USER);

        assertTrue(result);
        verify(cassandraOperation).updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_CB_PLAN_V3),
                argThat(m -> "ca-assessment-123".equals(m.get(Constants.CA_LINKED_ID_DB))
                        && Constants.SYSTEM_USER.equals(m.get(Constants.UPDATED_BY))),
                eq(Map.of(Constants.PLAN_ID, PLAN_ID)));
        verify(elasticSearchService).updateElasticSearchForPlan(eq(PLAN_ID), anyMap());
        verify(cbPlanCacheMgrV4).invalidatePlan(PLAN_ID);
        verify(versionMgr).bump(any(), any(), eq(true), eq(PLAN_YEAR));
    }

    @Test
    void updateCaLinkedId_planNotFound_skipsVersionBump() {
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_CB_PLAN_V3), anyMap(), anyMap()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.SUCCESS));
        mockNoExistingPlan();

        boolean result = cbPlanService.updateCaLinkedId(PLAN_ID, "ca-assessment-123", Constants.SYSTEM_USER);

        assertTrue(result);
        verify(cbPlanCacheMgrV4).invalidatePlan(PLAN_ID);
        verify(versionMgr, never()).bump(any(), any(), anyBoolean(), anyString());
    }

    @Test
    void updateCaLinkedId_nullValue_clearsLink() {
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_CB_PLAN_V3), anyMap(), anyMap()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.SUCCESS));

        boolean result = cbPlanService.updateCaLinkedId(PLAN_ID, null, Constants.SYSTEM_USER);

        assertTrue(result);
        verify(cassandraOperation).updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_CB_PLAN_V3),
                argThat(m -> m.containsKey(Constants.CA_LINKED_ID_DB) && m.get(Constants.CA_LINKED_ID_DB) == null),
                anyMap());
        verify(elasticSearchService).updateElasticSearchForPlan(eq(PLAN_ID),
                argThat(m -> m.containsKey(Constants.CA_LINKED_ID_DB) && m.get(Constants.CA_LINKED_ID_DB) == null));
    }

    @Test
    void updateCaLinkedId_cassandraFailure_returnsFalseAndSkipsEsAndCaches() {
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_CB_PLAN_V3), anyMap(), anyMap()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.FAILED));

        boolean result = cbPlanService.updateCaLinkedId(PLAN_ID, "ca-assessment-123", Constants.SYSTEM_USER);

        assertFalse(result);
        verify(elasticSearchService, never()).updateElasticSearchForPlan(anyString(), anyMap());
        verify(cbPlanCacheMgrV4, never()).invalidatePlan(anyString());
        verify(versionMgr, never()).bump(any(), any(), anyBoolean(), anyString());
    }

    @Test
    void updateCbPlan_directCaLinkedIdUpdateFails_returns500() {
        mockAuthSuccess();
        when(validationService.validatePlanIdExists(any(), any())).thenReturn(true);
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.ID, PLAN_ID);
        requestMap.put(Constants.CA_LINKED_ID, "ca-assessment-123");
        Map<String, Object> existingPlan = new HashMap<>();
        existingPlan.put(Constants.STATUS, Constants.LIVE);
        existingPlan.put(Constants.CREATED_BY, USER_ID);
        mockExistingPlan(existingPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(validationService.validateUserOrganization(eq(USER_ID), any())).thenReturn(ORG_ID);
        when(validationService.validateOrgCCA(eq(ORG_ID), any())).thenReturn(false);
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_CB_PLAN_V3), anyMap(), anyMap()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.FAILED));
        ApiResponse response = cbPlanService.updateCbPlan(apiRequest(requestMap), TOKEN);
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals("Failed to update caLinkedId", response.getParams().getErr());
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void prepareDataForElasticsearch_withJsonStrings_deserializesToObjects() throws Exception {
        Map<String, Object> planData = new HashMap<>();
        planData.put(Constants.PLAN_ID, PLAN_ID);
        planData.put(Constants.NAME, "Test Plan");
        planData.put(Constants.CONTENT_LIST, List.of(
                "{\"identifier\":\"do_114467322178428928111\",\"mandatory\":true}",
                "{\"identifier\":\"do_114378386987417600180\",\"mandatory\":false}"
        ));

        java.lang.reflect.Method method = CbPlanServiceV4Impl.class.getDeclaredMethod(
                "prepareDataForElasticsearch", Map.class);
        method.setAccessible(true);
        Map<String, Object> result = (Map<String, Object>) method.invoke(cbPlanService, planData);

        assertNotNull(result);
        List<Map<String, Object>> contentList = (List<Map<String, Object>>) result.get(Constants.CONTENT_LIST);
        assertNotNull(contentList);
        assertEquals(2, contentList.size());
        assertEquals("do_114467322178428928111", contentList.get(0).get(Constants.IDENTIFIER));
        assertEquals(true, contentList.get(0).get(Constants.MANDATORY));
        assertEquals("do_114378386987417600180", contentList.get(1).get(Constants.IDENTIFIER));
        assertEquals(false, contentList.get(1).get(Constants.MANDATORY));
    }

    @Test
    void prepareDataForElasticsearch_withObjects_keepsAsIs() throws Exception {
        Map<String, Object> content1 = new HashMap<>();
        content1.put(Constants.IDENTIFIER, "do_114467322178428928111");
        content1.put(Constants.MANDATORY, true);

        Map<String, Object> content2 = new HashMap<>();
        content2.put(Constants.IDENTIFIER, "do_114378386987417600180");
        content2.put(Constants.MANDATORY, false);

        Map<String, Object> planData = new HashMap<>();
        planData.put(Constants.PLAN_ID, PLAN_ID);
        planData.put(Constants.CONTENT_LIST, List.of(content1, content2));

        java.lang.reflect.Method method = CbPlanServiceV4Impl.class.getDeclaredMethod(
                "prepareDataForElasticsearch", Map.class);
        method.setAccessible(true);
        Map<String, Object> result = (Map<String, Object>) method.invoke(cbPlanService, planData);

        assertNotNull(result);
        List<Map<String, Object>> contentList = (List<Map<String, Object>>) result.get(Constants.CONTENT_LIST);
        assertNotNull(contentList);
        assertEquals(2, contentList.size());
        assertEquals("do_114467322178428928111", contentList.get(0).get(Constants.IDENTIFIER));
        assertEquals(true, contentList.get(0).get(Constants.MANDATORY));
    }

    @Test
    void prepareDataForElasticsearch_withEmptyContentList_returnsEmpty() throws Exception {
        Map<String, Object> planData = new HashMap<>();
        planData.put(Constants.PLAN_ID, PLAN_ID);
        planData.put(Constants.CONTENT_LIST, List.of());

        java.lang.reflect.Method method = CbPlanServiceV4Impl.class.getDeclaredMethod(
                "prepareDataForElasticsearch", Map.class);
        method.setAccessible(true);
        Map<String, Object> result = (Map<String, Object>) method.invoke(cbPlanService, planData);

        assertNotNull(result);
        List<?> contentList = (List<?>) result.get(Constants.CONTENT_LIST);
        assertNotNull(contentList);
        assertTrue(contentList.isEmpty());
    }

    @Test
    void prepareDataForElasticsearch_withNullContentList_returnsNull() throws Exception {
        Map<String, Object> planData = new HashMap<>();
        planData.put(Constants.PLAN_ID, PLAN_ID);
        planData.put(Constants.CONTENT_LIST, null);

        java.lang.reflect.Method method = CbPlanServiceV4Impl.class.getDeclaredMethod(
                "prepareDataForElasticsearch", Map.class);
        method.setAccessible(true);
        Map<String, Object> result = (Map<String, Object>) method.invoke(cbPlanService, planData);

        assertNotNull(result);
        assertEquals(null, result.get(Constants.CONTENT_LIST));
    }

    @Test
    void prepareDataForElasticsearch_withNoContentList_returnsDataUnchanged() throws Exception {
        Map<String, Object> planData = new HashMap<>();
        planData.put(Constants.PLAN_ID, PLAN_ID);
        planData.put(Constants.NAME, "Test Plan");

        java.lang.reflect.Method method = CbPlanServiceV4Impl.class.getDeclaredMethod(
                "prepareDataForElasticsearch", Map.class);
        method.setAccessible(true);
        Map<String, Object> result = (Map<String, Object>) method.invoke(cbPlanService, planData);

        assertNotNull(result);
        assertEquals(PLAN_ID, result.get(Constants.PLAN_ID));
        assertEquals("Test Plan", result.get(Constants.NAME));
        assertEquals(null, result.get(Constants.CONTENT_LIST));
    }

    @Test
    void deserializeContentListFromJson_validJsonStrings_returnsObjects() throws Exception {
        List<String> jsonList = List.of(
                "{\"identifier\":\"do_114467322178428928111\",\"mandatory\":true}",
                "{\"identifier\":\"do_114378386987417600180\",\"mandatory\":false}"
        );

        java.lang.reflect.Method method = CbPlanServiceV4Impl.class.getDeclaredMethod(
                "deserializeContentListFromJson", List.class);
        method.setAccessible(true);
        List<Map<String, Object>> result = (List<Map<String, Object>>) method.invoke(cbPlanService, jsonList);

        assertNotNull(result);
        assertEquals(2, result.size());
        assertEquals("do_114467322178428928111", result.get(0).get(Constants.IDENTIFIER));
        assertEquals(true, result.get(0).get(Constants.MANDATORY));
        assertEquals("do_114378386987417600180", result.get(1).get(Constants.IDENTIFIER));
        assertEquals(false, result.get(1).get(Constants.MANDATORY));
    }

    @Test
    void deserializeContentListFromJson_emptyList_returnsEmpty() throws Exception {
        java.lang.reflect.Method method = CbPlanServiceV4Impl.class.getDeclaredMethod(
                "deserializeContentListFromJson", List.class);
        method.setAccessible(true);
        List<Map<String, Object>> result = (List<Map<String, Object>>) method.invoke(cbPlanService, List.of());

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    void deserializeContentListFromJson_nullList_returnsEmpty() throws Exception {
        java.lang.reflect.Method method = CbPlanServiceV4Impl.class.getDeclaredMethod(
                "deserializeContentListFromJson", List.class);
        method.setAccessible(true);
        List<Map<String, Object>> result = (List<Map<String, Object>>) method.invoke(cbPlanService,
                new Object[]{null});

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    // ---------------- enrichCreatedByOrgName ----------------

    @Test
    void readCbPlan_livePlan_enrichesCreatedByOrgName() throws JsonProcessingException {
        Map<String, Object> plan = new HashMap<>();
        plan.put(Constants.STATUS, Constants.LIVE);
        mockExistingPlan(plan);
        CbPlanReadResponseDto dto = CbPlanReadResponseDto.builder().id(PLAN_ID).createdByOrgId(ORG_ID).build();
        when(readService.buildEnrichedPlanData(plan, PLAN_ID)).thenReturn(dto);
        Map<String, Object> orgRecord = new HashMap<>();
        orgRecord.put(Constants.ORG_NAME, "Test Org");
        when(cassandraOperation.getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.ORG_TABLE),
                anyMap(), any(), any()))
                .thenReturn(List.of(orgRecord));

        cbPlanService.readCbPlan(PLAN_ID, TOKEN);

        assertEquals("Test Org", dto.getCreatedByOrgName());
    }

    @Test
    void readCbPlan_livePlan_orgNotFound_createdByOrgNameRemainsNull() throws JsonProcessingException {
        Map<String, Object> plan = new HashMap<>();
        plan.put(Constants.STATUS, Constants.LIVE);
        mockExistingPlan(plan);
        CbPlanReadResponseDto dto = CbPlanReadResponseDto.builder().id(PLAN_ID).createdByOrgId(ORG_ID).build();
        when(readService.buildEnrichedPlanData(plan, PLAN_ID)).thenReturn(dto);
        when(cassandraOperation.getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.ORG_TABLE),
                anyMap(), any(), any()))
                .thenReturn(List.of());

        cbPlanService.readCbPlan(PLAN_ID, TOKEN);

        assertNull(dto.getCreatedByOrgName());
    }

    @Test
    void readCbPlan_livePlan_orgLookupThrows_requestSucceeds() throws JsonProcessingException {
        Map<String, Object> plan = new HashMap<>();
        plan.put(Constants.STATUS, Constants.LIVE);
        mockExistingPlan(plan);
        CbPlanReadResponseDto dto = CbPlanReadResponseDto.builder().id(PLAN_ID).createdByOrgId(ORG_ID).build();
        when(readService.buildEnrichedPlanData(plan, PLAN_ID)).thenReturn(dto);
        when(cassandraOperation.getRecordsByProperties(
                eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.ORG_TABLE),
                anyMap(), any(), any()))
                .thenThrow(new RuntimeException("cassandra down"));

        ApiResponse response = cbPlanService.readCbPlan(PLAN_ID, TOKEN);

        assertNotEquals(Constants.FAILED, response.getParams().getStatus());
        assertNull(dto.getCreatedByOrgName());
    }

    @Test
    void readCbPlan_livePlan_nullCreatedByOrgId_skipsOrgLookup() throws JsonProcessingException {
        Map<String, Object> plan = new HashMap<>();
        plan.put(Constants.STATUS, Constants.LIVE);
        mockExistingPlan(plan);
        CbPlanReadResponseDto dto = CbPlanReadResponseDto.builder().id(PLAN_ID).build();
        when(readService.buildEnrichedPlanData(plan, PLAN_ID)).thenReturn(dto);

        cbPlanService.readCbPlan(PLAN_ID, TOKEN);

        verify(cassandraOperation, never()).getRecordsByProperties(
                anyString(), eq(Constants.ORG_TABLE), anyMap(), any(), any());
    }

    @Test
    void updateCaLinkedIdV2_success_withOrgIdList_bumpsPlanScopeVersions() {
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_CB_PLAN_V3), anyMap(), anyMap()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.SUCCESS));
        Map<String, Object> planRecord = new HashMap<>();
        planRecord.put(Constants.PLAN_YEAR, PLAN_YEAR);
        planRecord.put(Constants.ORG_SCOPE, Constants.SINGLE);
        mockExistingPlan(planRecord);
        when(orgLookupService.resolveRootOrgIdsFromUserGroups(anyMap())).thenReturn(Set.of(ORG_ID));

        boolean result = cbPlanService.updateCaLinkedIdV2(PLAN_ID, CA_LINKED_ID_VALUE,
                Constants.SYSTEM_USER, List.of(ORG_ID));

        assertTrue(result);
        verify(cassandraOperation).updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_CB_PLAN_V3),
                argThat(m -> CA_LINKED_ID_VALUE.equals(m.get(Constants.CA_LINKED_ID_DB))
                        && Constants.SYSTEM_USER.equals(m.get(Constants.UPDATED_BY))),
                eq(Map.of(Constants.PLAN_ID, PLAN_ID)));
        verify(elasticSearchService).updateElasticSearchForPlan(eq(PLAN_ID), anyMap());
        verify(cbPlanCacheMgrV4).invalidatePlan(PLAN_ID);
        verify(versionMgr).bump(eq(Set.of(ORG_ID)), any(), eq(false), eq(PLAN_YEAR));
    }

    @Test
    void updateCaLinkedIdV2_success_emptyOrgIdList_stillBumpsPlanScopeVersions() {
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_CB_PLAN_V3), anyMap(), anyMap()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.SUCCESS));
        Map<String, Object> planRecord = new HashMap<>();
        planRecord.put(Constants.PLAN_YEAR, PLAN_YEAR);
        planRecord.put(Constants.ORG_SCOPE, Constants.ALL);
        mockExistingPlan(planRecord);

        boolean result = cbPlanService.updateCaLinkedIdV2(PLAN_ID, CA_LINKED_ID_VALUE,
                Constants.SYSTEM_USER, List.of());

        assertTrue(result);
        verify(elasticSearchService).updateElasticSearchForPlan(eq(PLAN_ID), anyMap());
        verify(cbPlanCacheMgrV4).invalidatePlan(PLAN_ID);
        verify(versionMgr).bump(any(), any(), eq(true), eq(PLAN_YEAR));
    }

    @Test
    void updateCaLinkedIdV2_nullCaLinkedId_clearsLinkInCassandraAndEs() {
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_CB_PLAN_V3), anyMap(), anyMap()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.SUCCESS));

        boolean result = cbPlanService.updateCaLinkedIdV2(PLAN_ID, null,
                Constants.SYSTEM_USER, List.of(ORG_ID));

        assertTrue(result);
        verify(cassandraOperation).updateRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_CB_PLAN_V3),
                argThat(m -> m.containsKey(Constants.CA_LINKED_ID_DB) && m.get(Constants.CA_LINKED_ID_DB) == null),
                anyMap());
        verify(elasticSearchService).updateElasticSearchForPlan(eq(PLAN_ID),
                argThat(m -> m.containsKey(Constants.CA_LINKED_ID_DB) && m.get(Constants.CA_LINKED_ID_DB) == null));
    }

    @Test
    void updateCaLinkedIdV2_cassandraFailure_returnsFalseAndSkipsEsAndCaches() {
        when(cassandraOperation.updateRecord(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_CB_PLAN_V3), anyMap(), anyMap()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.FAILED));

        boolean result = cbPlanService.updateCaLinkedIdV2(PLAN_ID, CA_LINKED_ID_VALUE,
                Constants.SYSTEM_USER, List.of(ORG_ID));

        assertFalse(result);
        verify(elasticSearchService, never()).updateElasticSearchForPlan(anyString(), anyMap());
        verify(cbPlanCacheMgrV4, never()).invalidatePlan(anyString());
        verify(versionMgr, never()).bump(any(), any(), anyBoolean(), anyString());
    }

    @Test
    void retireCbPlan_planLinkedToCa_succeedsAndAddsWarningToResult() {
        mockRetireAuthSuccess();
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.DRAFT);
        existingCbPlan.put(Constants.PLAN_YEAR, PLAN_YEAR);
        existingCbPlan.put(Constants.CA_LINKED_ID_DB, CA_LINKED_ID_VALUE);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(dataTransformService.prepareArchiveUpdate(any(), eq(USER_ID))).thenReturn(new HashMap<>());
        when(elasticSearchService.sanitizeForElastic(anyMap())).thenAnswer(inv -> new HashMap<>(inv.getArgument(0)));
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.SUCCESS));
        when(serverProperties.getCbPlanV4CaLinkedRetireWarning()).thenReturn(CA_LINKED_RETIRE_WARNING);

        ApiResponse response = cbPlanService.retireCbPlan(requestWithPlanId(), TOKEN);

        assertNotEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(CA_LINKED_RETIRE_WARNING, response.getResult().get(Constants.WARNING));
    }

    @Test
    void retireCbPlan_planNotLinkedToCa_succeedsWithNoWarning() {
        mockRetireAuthSuccess();
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.DRAFT);
        existingCbPlan.put(Constants.PLAN_YEAR, PLAN_YEAR);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(dataTransformService.prepareArchiveUpdate(any(), eq(USER_ID))).thenReturn(new HashMap<>());
        when(elasticSearchService.sanitizeForElastic(anyMap())).thenAnswer(inv -> new HashMap<>(inv.getArgument(0)));
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.SUCCESS));

        ApiResponse response = cbPlanService.retireCbPlan(requestWithPlanId(), TOKEN);

        assertNotEquals(Constants.FAILED, response.getParams().getStatus());
        assertNull(response.getResult().get(Constants.WARNING));
    }

    @Test
    void retireCbPlan_planLinkedToCa_cassandraFails_noWarningAdded() {
        mockRetireAuthSuccess();
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.DRAFT);
        existingCbPlan.put(Constants.PLAN_YEAR, PLAN_YEAR);
        existingCbPlan.put(Constants.CA_LINKED_ID_DB, CA_LINKED_ID_VALUE);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(dataTransformService.prepareArchiveUpdate(any(), eq(USER_ID))).thenReturn(new HashMap<>());
        when(elasticSearchService.sanitizeForElastic(anyMap())).thenAnswer(inv -> new HashMap<>(inv.getArgument(0)));
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.FAILED));

        ApiResponse response = cbPlanService.retireCbPlan(requestWithPlanId(), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertNull(response.getResult().get(Constants.WARNING));
    }


    @Test
    void createCbPlanByAdmin_missingTargetedOrganisation_returns400WithoutInsert() {
        ApiRequest request = apiRequest(new HashMap<>());

        ApiResponse response = cbPlanService.createCbPlanByAdmin(request, TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ERR_TARGETED_ORGANISATION_REQUIRED, response.getParams().getErr());
        verify(cassandraOperation, never()).insertRecord(anyString(), anyString(), anyMap(),
                any(BooleanSupplier.class), any(Runnable.class));
    }

    @Test
    void createCbPlanByAdmin_blankTargetedOrganisation_returns400() {
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.TARGETED_ORGANISATION, "  ");
        ApiRequest request = apiRequest(requestMap);

        ApiResponse response = cbPlanService.createCbPlanByAdmin(request, TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        verify(cassandraOperation, never()).insertRecord(anyString(), anyString(), anyMap(),
                any(BooleanSupplier.class), any(Runnable.class));
    }

    private static final String TARGET_ORG_ID = "targetOrg";

    private void mockAiCbpToken(String... roles) {
        when(accessTokenValidator.fetchUserIdAndOrg(TOKEN)).thenReturn(
                Map.of(Constants.USER_ID, USER_ID, "org", ORG_ID, Constants.ROLES, List.of(roles)));
    }

    private static Map<String, Object> aiCbpRequestMap() {
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.TARGETED_ORGANISATION, TARGET_ORG_ID);
        return requestMap;
    }

    private void mockInsertSuccess() throws JsonProcessingException {
        Map<String, Object> planData = new HashMap<>();
        planData.put(Constants.PLAN_ID, PLAN_ID);
        when(dataTransformService.prepareCbPlanForInsert(any(), eq(USER_ID))).thenReturn(planData);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap(),
                any(BooleanSupplier.class), any(Runnable.class)))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.SUCCESS));
    }

    @Test
    void createCbPlanByAdmin_withAiCbpAdminRole_usesTargetedOrganisation() throws JsonProcessingException {
        ApiRequest request = apiRequest(aiCbpRequestMap());
        mockAiCbpToken("PUBLIC", Constants.ROLE_AICBP_ADMIN);
        when(validationService.validateOrgCCA(eq(TARGET_ORG_ID), any())).thenReturn(false);
        when(validationService.validateRequest(any(), eq(false), eq(TARGET_ORG_ID), any())).thenReturn(true);
        mockInsertSuccess();

        ApiResponse response = cbPlanService.createCbPlanByAdmin(request, TOKEN);

        assertEquals(HttpStatus.CREATED, response.getResponseCode());
        assertEquals(PLAN_ID, response.getResult().get(Constants.ID));
        Map<String, Object> injected = (Map<String, Object>) request.getRequest();
        assertEquals(Constants.PLAN_TYPE_AI_CBP, injected.get(Constants.PLAN_TYPE));
        verify(validationService).validateRequest(any(), eq(false), eq(TARGET_ORG_ID), any());
        verify(validationService, never()).validateAndExtractUserId(anyString(), any());
        verify(validationService, never()).validateUserOrganization(anyString(), any());
    }

    @Test
    void createCbPlanByAdmin_withoutAiCbpAdminRole_returns403WithoutInsert() {
        mockAiCbpToken("MDO_LEADER", "MDO_ADMIN");

        ApiResponse response = cbPlanService.createCbPlanByAdmin(apiRequest(aiCbpRequestMap()), TOKEN);

        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
        assertEquals(Constants.ERR_AICBP_ROLE_REQUIRED, response.getParams().getErr());
        verify(validationService, never()).validateUserOrganization(anyString(), any());
        verify(validationService, never()).validateOrgCCA(anyString(), any());
        verify(cassandraOperation, never()).insertRecord(anyString(), anyString(), anyMap(),
                any(BooleanSupplier.class), any(Runnable.class));
    }

    @Test
    void createCbPlan_targetedOrganisationWithoutAiCbpAdminRole_returns403() {
        mockAiCbpToken("MDO_LEADER");

        ApiResponse response = cbPlanService.createCbPlan(apiRequest(aiCbpRequestMap()), TARGET_ORG_ID, TOKEN);

        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
        verify(cassandraOperation, never()).insertRecord(anyString(), anyString(), anyMap(),
                any(BooleanSupplier.class), any(Runnable.class));
    }

    @Test
    void createCbPlan_noTargetedOrganisation_withAiCbpAdminRole_usesCallersOwnOrg() throws JsonProcessingException {
        mockAiCbpToken(Constants.ROLE_AICBP_ADMIN);
        when(validationService.validateUserOrganization(eq(USER_ID), any())).thenReturn(ORG_ID);
        when(validationService.validateOrgCCA(eq(ORG_ID), any())).thenReturn(false);
        when(validationService.validateRequest(any(), eq(false), eq(ORG_ID), any())).thenReturn(true);
        mockInsertSuccess();

        ApiResponse response = cbPlanService.createCbPlan(apiRequest(new HashMap<>()), null, TOKEN);

        assertEquals(HttpStatus.CREATED, response.getResponseCode());
        verify(validationService).validateUserOrganization(eq(USER_ID), any());
    }

    @Test
    void createCbPlanByAdmin_tokenInvalid_returns401() {
        when(accessTokenValidator.fetchUserIdAndOrg(TOKEN)).thenReturn(Map.of());

        ApiResponse response = cbPlanService.createCbPlanByAdmin(apiRequest(aiCbpRequestMap()), TOKEN);

        assertEquals(HttpStatus.UNAUTHORIZED, response.getResponseCode());
        verify(cassandraOperation, never()).insertRecord(anyString(), anyString(), anyMap(),
                any(BooleanSupplier.class), any(Runnable.class));
    }

    // ---------------- publishCbPlanByAdmin ----------------

    @Test
    void publishCbPlanByAdmin_missingTargetedOrganisation_returns400WithoutPublish() {
        ApiRequest request = apiRequest(new HashMap<>());

        ApiResponse response = cbPlanService.publishCbPlanByAdmin(request, TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ERR_TARGETED_ORGANISATION_REQUIRED, response.getParams().getErr());
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any());
    }

    @Test
    void publishCbPlanByAdmin_blankTargetedOrganisation_returns400() {
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.TARGETED_ORGANISATION, "   ");
        ApiRequest request = apiRequest(requestMap);

        ApiResponse response = cbPlanService.publishCbPlanByAdmin(request, TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void publishCbPlanByAdmin_tokenInvalid_returns401() {
        when(accessTokenValidator.fetchUserIdAndOrg(TOKEN)).thenReturn(Map.of());

        ApiResponse response = cbPlanService.publishCbPlanByAdmin(apiRequest(aiCbpRequestMap()), TOKEN);

        assertEquals(HttpStatus.UNAUTHORIZED, response.getResponseCode());
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any());
    }

    @Test
    void publishCbPlanByAdmin_withoutAiCbpAdminRole_returns403WithoutPublish() {
        mockAiCbpToken("MDO_LEADER");
        Map<String, Object> requestMap = aiCbpRequestMap();
        requestMap.put(Constants.ID, PLAN_ID);

        ApiResponse response = cbPlanService.publishCbPlanByAdmin(apiRequest(requestMap), TOKEN);

        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
        assertEquals(Constants.ERR_AICBP_ROLE_REQUIRED, response.getParams().getErr());
        verify(userProfileUtil, never()).buildUserProfile(anyString(), any());
        verify(validationService, never()).validateAndExtractPlanId(anyMap(), any());
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any());
    }

    @Test
    void publishCbPlan_noTargetedOrganisation_withAiCbpAdminRole_runsRegularPublishChecks() {
        mockAiCbpToken(Constants.ROLE_AICBP_ADMIN);
        Map<String, String> userProfile = new HashMap<>();
        userProfile.put(Constants.USER_ROOT_ORG_ID, ORG_ID);
        when(userProfileUtil.buildUserProfile(eq(USER_ID), any())).thenReturn(userProfile);
        when(validationService.validateAndExtractPlanId(anyMap(), any())).thenReturn(PLAN_ID);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, "someOtherUser");
        existingCbPlan.put(Constants.STATUS, Constants.DRAFT);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenAnswer(invocation -> {
            markFailed(invocation.getArgument(3), HttpStatus.FORBIDDEN);
            return true;
        });

        ApiResponse response = cbPlanService.publishCbPlan(requestWithPlanId(), TOKEN);

        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
        verify(userProfileUtil).buildUserProfile(eq(USER_ID), any());
        verify(validationService).isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any());
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any());
    }

    @Test
    void publishCbPlanByAdmin_planIdMissing_returns400() {
        mockAiCbpToken(Constants.ROLE_AICBP_ADMIN);
        when(validationService.validateAndExtractPlanId(anyMap(), any())).thenAnswer(invocation -> {
            markFailed(invocation.getArgument(1), HttpStatus.BAD_REQUEST);
            return "";
        });

        ApiResponse response = cbPlanService.publishCbPlanByAdmin(apiRequest(aiCbpRequestMap()), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void publishCbPlanByAdmin_planNotFound_returns400() {
        mockAiCbpToken(Constants.ROLE_AICBP_ADMIN);
        Map<String, Object> requestMap = aiCbpRequestMap();
        requestMap.put(Constants.ID, PLAN_ID);
        when(validationService.validateAndExtractPlanId(anyMap(), any())).thenReturn(PLAN_ID);
        mockNoExistingPlan();

        ApiResponse response = cbPlanService.publishCbPlanByAdmin(apiRequest(requestMap), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void publishCbPlanByAdmin_withAiCbpAdminRole_usesTargetedOrganisation_andSkipsCreatorRoleCheck() {
        mockAiCbpToken(Constants.ROLE_AICBP_ADMIN);
        Map<String, Object> requestMap = aiCbpRequestMap();
        requestMap.put(Constants.ID, PLAN_ID);
        when(validationService.validateAndExtractPlanId(anyMap(), any())).thenReturn(PLAN_ID);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, "someOtherUser");
        existingCbPlan.put(Constants.STATUS, Constants.DRAFT);
        existingCbPlan.put(Constants.PLAN_YEAR, PLAN_YEAR);
        existingCbPlan.put(Constants.ORG_SCOPE, Constants.SINGLE);
        mockExistingPlan(existingCbPlan);
        when(validationService.validateOrgCCA(eq(TARGET_ORG_ID), any())).thenReturn(false);
        when(validationService.validateContextDataForLivePlanV4(anyMap(), eq(false), eq(TARGET_ORG_ID), any(), any(), any()))
                .thenAnswer(invocation -> {
                    java.util.Set<String> rootOrgIdsOut = invocation.getArgument(3);
                    rootOrgIdsOut.add(TARGET_ORG_ID);
                    return true;
                });
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap(), any(), any()))
                .thenReturn(Map.of(Constants.RESPONSE, Constants.SUCCESS));
        when(orgLookupService.upsertCustomOrgLookup(eq(PLAN_ID), eq(PLAN_YEAR), any(), any(), eq(true)))
                .thenReturn(successApiResponse());

        ApiResponse response = cbPlanService.publishCbPlanByAdmin(apiRequest(requestMap), TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotEquals(Constants.FAILED, response.getParams().getStatus());
        verify(validationService, never()).isUnauthorizedToUpdate(any(), any(), any(), any());
        verify(validationService, never()).validateUserOrganization(anyString(), any());
        verify(userProfileUtil, never()).buildUserProfile(anyString(), any());
    }

    @Test
    void publishCbPlanByAdmin_unexpectedException_returns500() {
        when(accessTokenValidator.fetchUserIdAndOrg(TOKEN)).thenThrow(new RuntimeException("boom"));

        ApiResponse response = cbPlanService.publishCbPlanByAdmin(apiRequest(aiCbpRequestMap()), TOKEN);

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    private static Map<String, Object> updatedRequestWithDiffSets(Set<String> newRootOrgIds, Set<String> existingRootOrgIds,
                                                                    Set<String> newMinistryOrStateIds,
                                                                    Set<String> existingMinistryOrStateIds) {
        Map<String, Object> updatedRequest = new HashMap<>();
        updatedRequest.put(Constants.NEW_ROOT_ORG_IDS, newRootOrgIds);
        updatedRequest.put(Constants.EXISTING_ROOT_ORG_IDS, existingRootOrgIds);
        updatedRequest.put(Constants.NEW_MINISTRY_OR_STATE_IDS, newMinistryOrStateIds);
        updatedRequest.put(Constants.EXISTING_MINISTRY_OR_STATE_IDS, existingMinistryOrStateIds);
        return updatedRequest;
    }

    private static Map<String, Object> existingPlanWithOrgScope(String orgScope) {
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.ORG_SCOPE, orgScope);
        return existingCbPlan;
    }

    private void invokeInvalidateDictionaryCaches(String newOrgScope, Map<String, Object> updatedRequest,
                                                   Map<String, Object> existingCbPlan) {
        ReflectionTestUtils.invokeMethod(cbPlanService, "invalidateDictionaryCaches",
                PLAN_ID, PLAN_YEAR, newOrgScope, updatedRequest, existingCbPlan);
    }

    @Test
    void invalidateDictionaryCaches_singleOrgScopeWithNewOrgId_invalidatesPlanAndThatOrgOnly() {
        Map<String, Object> updatedRequest = updatedRequestWithDiffSets(
                Set.of(ORG_ID), Collections.emptySet(), Collections.emptySet(), Collections.emptySet());

        invokeInvalidateDictionaryCaches(Constants.SINGLE, updatedRequest, existingPlanWithOrgScope(Constants.SINGLE));

        verify(cbPlanCacheMgrV4).invalidatePlan(PLAN_ID);
        verify(cbPlanCacheMgrV4).invalidateOrgLookup(ORG_ID, PLAN_YEAR);
        verify(cbPlanCacheMgrV4, never()).invalidateAllOrgLookup(anyString());
        verify(cbPlanCacheMgrV4, never()).invalidateMinistryLookup(anyString(), anyString());
        verify(versionMgr).bump(eq(Set.of(ORG_ID)), eq(Collections.emptySet()), eq(false), eq(PLAN_YEAR));
    }

    @Test
    void invalidateDictionaryCaches_newOrgScopeAll_invalidatesAllOrgLookup() {
        Map<String, Object> updatedRequest = updatedRequestWithDiffSets(
                Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), Collections.emptySet());

        invokeInvalidateDictionaryCaches(Constants.ALL, updatedRequest, existingPlanWithOrgScope(Constants.SINGLE));

        verify(cbPlanCacheMgrV4).invalidateAllOrgLookup(PLAN_YEAR);
        verify(cbPlanCacheMgrV4, never()).invalidateOrgLookup(anyString(), anyString());
        verify(versionMgr).bump(eq(Collections.emptySet()), eq(Collections.emptySet()), eq(true), eq(PLAN_YEAR));
    }

    @Test
    void invalidateDictionaryCaches_previousOrgScopeAll_invalidatesAllOrgLookup() {
        Map<String, Object> updatedRequest = updatedRequestWithDiffSets(
                Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), Collections.emptySet());

        invokeInvalidateDictionaryCaches(Constants.SINGLE, updatedRequest, existingPlanWithOrgScope(Constants.ALL));

        verify(cbPlanCacheMgrV4).invalidateAllOrgLookup(PLAN_YEAR);
        verify(versionMgr).bump(any(), any(), eq(true), eq(PLAN_YEAR));
    }

    @Test
    void invalidateDictionaryCaches_rootOrgIdsChanged_invalidatesUnionOfOldAndNewOrgs() {
        String newOrgId = "org-new";
        Map<String, Object> updatedRequest = updatedRequestWithDiffSets(
                Set.of(newOrgId), Set.of(ORG_ID), Collections.emptySet(), Collections.emptySet());

        invokeInvalidateDictionaryCaches(Constants.CUSTOM, updatedRequest, existingPlanWithOrgScope(Constants.CUSTOM));

        verify(cbPlanCacheMgrV4).invalidateOrgLookup(ORG_ID, PLAN_YEAR);
        verify(cbPlanCacheMgrV4).invalidateOrgLookup(newOrgId, PLAN_YEAR);
    }

    @Test
    void invalidateDictionaryCaches_ministryIdsChanged_invalidatesUnionOfOldAndNewMinistries() {
        String oldMinistryId = "ministry-old";
        String newMinistryId = "ministry-new";
        Map<String, Object> updatedRequest = updatedRequestWithDiffSets(
                Collections.emptySet(), Collections.emptySet(), Set.of(newMinistryId), Set.of(oldMinistryId));

        invokeInvalidateDictionaryCaches(Constants.SINGLE, updatedRequest, existingPlanWithOrgScope(Constants.SINGLE));

        verify(cbPlanCacheMgrV4).invalidateMinistryLookup(oldMinistryId, PLAN_YEAR);
        verify(cbPlanCacheMgrV4).invalidateMinistryLookup(newMinistryId, PLAN_YEAR);
        verify(versionMgr).bump(eq(Collections.emptySet()), eq(Set.of(oldMinistryId, newMinistryId)), eq(false),
                eq(PLAN_YEAR));
    }

    @Test
    void invalidateDictionaryCaches_noOrgOrMinistryChanges_onlyInvalidatesPlan() {
        Map<String, Object> updatedRequest = updatedRequestWithDiffSets(
                Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), Collections.emptySet());

        invokeInvalidateDictionaryCaches(Constants.SINGLE, updatedRequest, existingPlanWithOrgScope(Constants.SINGLE));

        verify(cbPlanCacheMgrV4).invalidatePlan(PLAN_ID);
        verify(cbPlanCacheMgrV4, never()).invalidateOrgLookup(anyString(), anyString());
        verify(cbPlanCacheMgrV4, never()).invalidateAllOrgLookup(anyString());
        verify(cbPlanCacheMgrV4, never()).invalidateMinistryLookup(anyString(), anyString());
    }

    @Test
    void invalidateDictionaryCaches_nullDiffSets_treatedAsEmptyAndOnlyInvalidatesPlan() {
        Map<String, Object> updatedRequest = new HashMap<>();

        invokeInvalidateDictionaryCaches(Constants.SINGLE, updatedRequest, existingPlanWithOrgScope(Constants.SINGLE));

        verify(cbPlanCacheMgrV4).invalidatePlan(PLAN_ID);
        verify(cbPlanCacheMgrV4, never()).invalidateOrgLookup(anyString(), anyString());
        verify(cbPlanCacheMgrV4, never()).invalidateMinistryLookup(anyString(), anyString());
    }

    @Test
    void triggerDictionaryCacheInvalidation_asyncDisabled_invokesInvalidationSynchronously() {
        when(serverProperties.isCbPlanV4CacheInvalidateAsync()).thenReturn(false);
        Map<String, Object> updatedRequest = updatedRequestWithDiffSets(
                Set.of(ORG_ID), Collections.emptySet(), Collections.emptySet(), Collections.emptySet());

        ReflectionTestUtils.invokeMethod(cbPlanService, "triggerDictionaryCacheInvalidation",
                PLAN_ID, PLAN_YEAR, Constants.SINGLE, updatedRequest, existingPlanWithOrgScope(Constants.SINGLE));

        verify(cbPlanCacheMgrV4).invalidatePlan(PLAN_ID);
        verify(cbPlanCacheMgrV4).invalidateOrgLookup(ORG_ID, PLAN_YEAR);
    }

    @Test
    void triggerDictionaryCacheInvalidation_asyncEnabled_noExceptionThrown() {
        when(serverProperties.isCbPlanV4CacheInvalidateAsync()).thenReturn(true);
        Map<String, Object> updatedRequest = updatedRequestWithDiffSets(
                Set.of(ORG_ID), Collections.emptySet(), Collections.emptySet(), Collections.emptySet());

        assertDoesNotThrow(() -> ReflectionTestUtils.invokeMethod(cbPlanService, "triggerDictionaryCacheInvalidation",
                PLAN_ID, PLAN_YEAR, Constants.SINGLE, updatedRequest, existingPlanWithOrgScope(Constants.SINGLE)));
    }

    @Test
    void triggerDictionaryCacheInvalidation_asyncEnabledAndInvalidationFails_exceptionIsSwallowed() {
        when(serverProperties.isCbPlanV4CacheInvalidateAsync()).thenReturn(true);
        lenient().doThrow(new RuntimeException("cache failure")).when(cbPlanCacheMgrV4).invalidatePlan(PLAN_ID);
        Map<String, Object> updatedRequest = updatedRequestWithDiffSets(
                Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), Collections.emptySet());

        assertDoesNotThrow(() -> ReflectionTestUtils.invokeMethod(cbPlanService, "triggerDictionaryCacheInvalidation",
                PLAN_ID, PLAN_YEAR, Constants.SINGLE, updatedRequest, existingPlanWithOrgScope(Constants.SINGLE)));
    }

    @Test
    void getCBPlanCourseListForUser_delegatesToLookupService() {
        String userId = "user1";
        String userOrgId = "org1";
        ApiResponse expected = new ApiResponse();
        expected.getParams().setStatus(Constants.SUCCESS);
        expected.setResponseCode(HttpStatus.OK);
        when(lookupService.getCBPlanCourseListForUser(userId, userOrgId)).thenReturn(expected);

        ApiResponse actual = cbPlanService.getCBPlanCourseListForUser(userId, userOrgId);

        assertEquals(expected, actual);
        verify(lookupService).getCBPlanCourseListForUser(userId, userOrgId);
    }

    @Test
    void getCBPlanCourseListForUser_propagatesFailureResponse() {
        ApiResponse failed = new ApiResponse();
        failed.getParams().setStatus(Constants.FAILED);
        failed.getParams().setErr("UserId is blank");
        failed.setResponseCode(HttpStatus.BAD_REQUEST);
        when(lookupService.getCBPlanCourseListForUser(anyString(), anyString())).thenReturn(failed);

        ApiResponse actual = cbPlanService.getCBPlanCourseListForUser("", "org1");

        assertEquals(HttpStatus.BAD_REQUEST, actual.getResponseCode());
        assertEquals(Constants.FAILED, actual.getParams().getStatus());
    }

    // ---- getCBPlanDictionaryForUser routing ----

    @Test
    void getCBPlanDictionaryForUser_previousRootOrgIdPresent_routesToPreviousPosting() {
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, "org_prev");
        ApiRequest request = apiRequest(requestMap);
        ApiResponse expected = new ApiResponse();
        when(dictionaryService.getCBPlanDictionaryForPreviousPosting(request, TOKEN)).thenReturn(expected);

        ApiResponse response = cbPlanService.getCBPlanDictionaryForUser(request, TOKEN);

        assertEquals(expected, response);
        verify(dictionaryService).getCBPlanDictionaryForPreviousPosting(request, TOKEN);
        verify(dictionaryService, never()).getCBPlanDictionaryForUser(any(), any());
    }

    @Test
    void getCBPlanDictionaryForUser_previousDesignationPresent_routesToPreviousPosting() {
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION, "Director");
        ApiRequest request = apiRequest(requestMap);
        ApiResponse expected = new ApiResponse();
        when(dictionaryService.getCBPlanDictionaryForPreviousPosting(request, TOKEN)).thenReturn(expected);

        ApiResponse response = cbPlanService.getCBPlanDictionaryForUser(request, TOKEN);

        assertEquals(expected, response);
        verify(dictionaryService).getCBPlanDictionaryForPreviousPosting(request, TOKEN);
        verify(dictionaryService, never()).getCBPlanDictionaryForUser(any(), any());
    }

    @Test
    void getCBPlanDictionaryForUser_neitherFieldPresent_routesToStandard() {
        ApiRequest request = apiRequest(new HashMap<>());
        ApiResponse expected = new ApiResponse();
        when(dictionaryService.getCBPlanDictionaryForUser(request, TOKEN)).thenReturn(expected);

        ApiResponse response = cbPlanService.getCBPlanDictionaryForUser(request, TOKEN);

        assertEquals(expected, response);
        verify(dictionaryService).getCBPlanDictionaryForUser(request, TOKEN);
        verify(dictionaryService, never()).getCBPlanDictionaryForPreviousPosting(any(), any());
    }

    @Test
    void getCBPlanDictionaryForUser_blankPreviousRootOrgId_routesToStandard() {
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, "   ");
        ApiRequest request = apiRequest(requestMap);
        ApiResponse expected = new ApiResponse();
        when(dictionaryService.getCBPlanDictionaryForUser(request, TOKEN)).thenReturn(expected);

        ApiResponse response = cbPlanService.getCBPlanDictionaryForUser(request, TOKEN);

        assertEquals(expected, response);
        verify(dictionaryService, never()).getCBPlanDictionaryForPreviousPosting(any(), any());
    }

    @Test
    void getCBPlanDictionaryForUser_nonStringPreviousRootOrgId_routesToStandard() {
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID, 12345);
        ApiRequest request = apiRequest(requestMap);
        ApiResponse expected = new ApiResponse();
        when(dictionaryService.getCBPlanDictionaryForUser(request, TOKEN)).thenReturn(expected);

        ApiResponse response = cbPlanService.getCBPlanDictionaryForUser(request, TOKEN);

        assertEquals(expected, response);
        verify(dictionaryService, never()).getCBPlanDictionaryForPreviousPosting(any(), any());
    }

    @Test
    void getCBPlanDictionaryForUser_nullRequestBody_routesToStandard() {
        ApiRequest request = new ApiRequest();
        ApiResponse expected = new ApiResponse();
        when(dictionaryService.getCBPlanDictionaryForUser(request, TOKEN)).thenReturn(expected);

        ApiResponse response = cbPlanService.getCBPlanDictionaryForUser(request, TOKEN);

        assertEquals(expected, response);
        verify(dictionaryService, never()).getCBPlanDictionaryForPreviousPosting(any(), any());
    }

    @Test
    void publishCbPlan_livePlan_invokesLiveRepublishValidation() {
        mockAuthSuccess();
        when(validationService.validateAndExtractPlanId(anyMap(), any())).thenReturn(PLAN_ID);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.LIVE);
        existingCbPlan.put(Constants.PLAN_YEAR, PLAN_YEAR);
        mockExistingPlan(existingCbPlan);
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        when(validationService.validateContextDataForLivePlanV4(anyMap(), anyBoolean(), anyString(), any(), any(), any()))
                .thenReturn(false);

        cbPlanService.publishCbPlan(requestWithPlanId(), TOKEN);

        verify(validationService).validateContextDataForLivePlanV4(anyMap(), eq(false), eq(ORG_ID), any(), any(), any());
    }


    private static Map<String, Object> platformItem(String contentId) {
        Map<String, Object> item = new HashMap<>();
        item.put(Constants.IDENTIFIER, contentId);
        item.put(Constants.MANDATORY, true);
        return item;
    }

    private static Map<String, Object> withPartnerFields(Map<String, Object> item) {
        item.put(PARTNER_ID_KEY, PARTNER_ID_VALUE);
        item.put(COURSE_TYPE_KEY, COURSE_TYPE_VALUE);
        item.put(PARTNER_CODE_KEY, PARTNER_CODE_VALUE);
        return item;
    }

    private static Map<String, Object> contentWithStatus(String status) {
        Map<String, Object> content = new HashMap<>();
        content.put(Constants.STATUS, status);
        return content;
    }

    private static ApiRequest requestWithContentList(Object contentList) {
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.CONTENT_LIST, contentList);
        return apiRequest(requestMap);
    }

    private static Map<String, Object> updateRequestMap(Object contentList) {
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.ID, PLAN_ID);
        requestMap.put(Constants.CONTENT_LIST, contentList);
        return requestMap;
    }

    private void mockContentStatus(String contentId, String status) throws JsonProcessingException {
        when(contentLookupService.getContentMetadata(contentId)).thenReturn(contentWithStatus(status));
    }

    private void mockLivePlanForUpdate() {
        when(validationService.validatePlanIdExists(any(), any())).thenReturn(true);
        Map<String, Object> existingCbPlan = new HashMap<>();
        existingCbPlan.put(Constants.CREATED_BY, USER_ID);
        existingCbPlan.put(Constants.STATUS, Constants.LIVE);
        mockExistingPlan(existingCbPlan);
    }

    private void assertContentRejected(ApiResponse response, String expectedMessagePrefix) {
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErr().startsWith(expectedMessagePrefix));
        verify(validationService, never()).validateRequest(any(), anyBoolean(), anyString(), any());
        verify(cassandraOperation, never()).insertRecord(anyString(), anyString(), anyMap(),
                any(BooleanSupplier.class), any(Runnable.class));
    }

    private void assertContentAccepted() {
        verify(validationService).validateRequest(any(), anyBoolean(), anyString(), any());
    }

    private void assertNoContentRead() throws JsonProcessingException {
        verify(contentLookupService, never()).getContentMetadata(anyString());
    }

    @Test
    void createCbPlan_allPlatformContentLive_passesContentValidation() throws JsonProcessingException {
        mockAuthSuccess();
        mockContentStatus(CONTENT_ID_PLATFORM, Constants.LIVE);
        mockContentStatus(CONTENT_ID_PLATFORM_SECOND, Constants.LIVE);
        when(validationService.validateRequest(any(), anyBoolean(), anyString(), any())).thenReturn(false);

        cbPlanService.createCbPlan(requestWithContentList(
                List.of(platformItem(CONTENT_ID_PLATFORM), platformItem(CONTENT_ID_PLATFORM_SECOND))), null, TOKEN);

        assertContentAccepted();
    }

    @Test
    void createCbPlan_externalContentLive_passesContentValidation() throws JsonProcessingException {
        mockAuthSuccess();
        mockContentStatus(CONTENT_ID_EXTERNAL, Constants.LIVE);
        when(validationService.validateRequest(any(), anyBoolean(), anyString(), any())).thenReturn(false);

        cbPlanService.createCbPlan(requestWithContentList(List.of(platformItem(CONTENT_ID_EXTERNAL))), null, TOKEN);

        assertContentAccepted();
        verify(contentLookupService).getContentMetadata(CONTENT_ID_EXTERNAL);
    }

    @Test
    void createCbPlan_platformIdWithPartnerFields_partnerFieldsIgnored() throws JsonProcessingException {
        mockAuthSuccess();
        mockContentStatus(CONTENT_ID_PLATFORM, Constants.LIVE);
        when(validationService.validateRequest(any(), anyBoolean(), anyString(), any())).thenReturn(false);

        cbPlanService.createCbPlan(requestWithContentList(
                List.of(withPartnerFields(platformItem(CONTENT_ID_PLATFORM)))), null, TOKEN);

        assertContentAccepted();
    }

    @Test
    void createCbPlan_duplicateIds_readOnce() throws JsonProcessingException {
        mockAuthSuccess();
        mockContentStatus(CONTENT_ID_PLATFORM, Constants.LIVE);
        when(validationService.validateRequest(any(), anyBoolean(), anyString(), any())).thenReturn(false);

        cbPlanService.createCbPlan(requestWithContentList(
                List.of(platformItem(CONTENT_ID_PLATFORM), platformItem(CONTENT_ID_PLATFORM))), null, TOKEN);

        assertContentAccepted();
        verify(contentLookupService, times(1)).getContentMetadata(CONTENT_ID_PLATFORM);
    }

    @Test
    void createCbPlan_platformContentNotLive_returns400() throws JsonProcessingException {
        mockAuthSuccess();
        mockContentStatus(CONTENT_ID_PLATFORM, Constants.RETIRED);

        ApiResponse response = cbPlanService.createCbPlan(
                requestWithContentList(List.of(platformItem(CONTENT_ID_PLATFORM))), null, TOKEN);

        assertContentRejected(response, Constants.ERR_CONTENT_NOT_LIVE);
        assertTrue(response.getParams().getErr().contains(CONTENT_ID_PLATFORM));
    }

    @Test
    void createCbPlan_externalContentNotLive_returns400() throws JsonProcessingException {
        mockAuthSuccess();
        mockContentStatus(CONTENT_ID_EXTERNAL, Constants.RETIRED);

        ApiResponse response = cbPlanService.createCbPlan(
                requestWithContentList(List.of(platformItem(CONTENT_ID_EXTERNAL))), null, TOKEN);

        assertContentRejected(response, Constants.ERR_CONTENT_NOT_LIVE);
        assertTrue(response.getParams().getErr().contains(CONTENT_ID_EXTERNAL));
    }

    @Test
    void createCbPlan_plainIdListNotLive_returns400() throws JsonProcessingException {
        mockAuthSuccess();
        mockContentStatus(CONTENT_ID_PLATFORM, Constants.RETIRED);

        ApiResponse response = cbPlanService.createCbPlan(
                requestWithContentList(List.of(CONTENT_ID_PLATFORM)), null, TOKEN);

        assertContentRejected(response, Constants.ERR_CONTENT_NOT_LIVE);
    }

    @Test
    void createCbPlan_contentNotFound_returns400NotVerifiable() {
        mockAuthSuccess();

        ApiResponse response = cbPlanService.createCbPlan(
                requestWithContentList(List.of(platformItem(CONTENT_ID_PLATFORM))), null, TOKEN);

        assertContentRejected(response, Constants.ERR_CONTENT_NOT_VERIFIABLE);
        assertTrue(response.getParams().getErr().contains(CONTENT_ID_PLATFORM));
    }

    @Test
    void createCbPlan_contentWithoutStatus_returns400NotVerifiable() throws JsonProcessingException {
        mockAuthSuccess();
        when(contentLookupService.getContentMetadata(CONTENT_ID_PLATFORM))
                .thenReturn(Map.of(CONTENT_NAME_KEY, CONTENT_NAME_VALUE));

        ApiResponse response = cbPlanService.createCbPlan(
                requestWithContentList(List.of(platformItem(CONTENT_ID_PLATFORM))), null, TOKEN);

        assertContentRejected(response, Constants.ERR_CONTENT_NOT_VERIFIABLE);
    }

    @Test
    void createCbPlan_contentReadThrows_returns400NotVerifiable() throws JsonProcessingException {
        mockAuthSuccess();
        when(contentLookupService.getContentMetadata(CONTENT_ID_PLATFORM))
                .thenThrow(new JsonProcessingException(READ_FAILURE) {
                });

        ApiResponse response = cbPlanService.createCbPlan(
                requestWithContentList(List.of(platformItem(CONTENT_ID_PLATFORM))), null, TOKEN);

        assertContentRejected(response, Constants.ERR_CONTENT_NOT_VERIFIABLE);
    }

    @Test
    void createCbPlan_notLiveAndUnverifiable_reportsBothInOneResponse() throws JsonProcessingException {
        mockAuthSuccess();
        mockContentStatus(CONTENT_ID_PLATFORM, Constants.RETIRED);

        ApiResponse response = cbPlanService.createCbPlan(requestWithContentList(
                List.of(platformItem(CONTENT_ID_PLATFORM), platformItem(CONTENT_ID_PLATFORM_SECOND))), null, TOKEN);

        assertContentRejected(response, Constants.ERR_CONTENT_NOT_LIVE);
        String error = response.getParams().getErr();
        assertTrue(error.contains(Constants.ERR_CONTENT_NOT_VERIFIABLE));
        assertTrue(error.contains(CONTENT_ID_PLATFORM));
        assertTrue(error.contains(CONTENT_ID_PLATFORM_SECOND));
    }

    @Test
    void createCbPlan_platformAndExternalCoursesTogetherLive_checksEachCourse() throws JsonProcessingException {
        mockAuthSuccess();
        mockContentStatus(CONTENT_ID_PLATFORM, Constants.LIVE);
        mockContentStatus(CONTENT_ID_EXTERNAL, Constants.LIVE);
        when(validationService.validateRequest(any(), anyBoolean(), anyString(), any())).thenReturn(false);

        cbPlanService.createCbPlan(requestWithContentList(
                List.of(platformItem(CONTENT_ID_PLATFORM), platformItem(CONTENT_ID_EXTERNAL))), null, TOKEN);

        assertContentAccepted();
        verify(contentLookupService).getContentMetadata(CONTENT_ID_PLATFORM);
        verify(contentLookupService).getContentMetadata(CONTENT_ID_EXTERNAL);
    }

    @Test
    void createCbPlan_platformAndExternalCoursesTogether_onlyNotLiveCourseReported() throws JsonProcessingException {
        mockAuthSuccess();
        mockContentStatus(CONTENT_ID_PLATFORM, Constants.RETIRED);
        mockContentStatus(CONTENT_ID_EXTERNAL, Constants.LIVE);

        ApiResponse response = cbPlanService.createCbPlan(requestWithContentList(
                List.of(platformItem(CONTENT_ID_PLATFORM), platformItem(CONTENT_ID_EXTERNAL))), null, TOKEN);

        assertContentRejected(response, Constants.ERR_CONTENT_NOT_LIVE);
        assertTrue(response.getParams().getErr().contains(CONTENT_ID_PLATFORM));
        assertFalse(response.getParams().getErr().contains(CONTENT_ID_EXTERNAL));
    }

    @Test
    void createCbPlan_platformAndExternalPlainIdsTogetherLive_passes() throws JsonProcessingException {
        mockAuthSuccess();
        mockContentStatus(CONTENT_ID_PLATFORM, Constants.LIVE);
        mockContentStatus(CONTENT_ID_EXTERNAL, Constants.LIVE);
        when(validationService.validateRequest(any(), anyBoolean(), anyString(), any())).thenReturn(false);

        cbPlanService.createCbPlan(requestWithContentList(List.of(CONTENT_ID_PLATFORM, CONTENT_ID_EXTERNAL)), null, TOKEN);

        assertContentAccepted();
    }

    @Test
    void createCbPlan_unknownPrefix_returns400WithoutReading() throws JsonProcessingException {
        mockAuthSuccess();

        ApiResponse response = cbPlanService.createCbPlan(
                requestWithContentList(List.of(platformItem(CONTENT_ID_UNKNOWN_PREFIX))), null, TOKEN);

        assertContentRejected(response, Constants.ERR_CONTENT_INVALID_IDENTIFIER);
        assertTrue(response.getParams().getErr().contains(CONTENT_ID_UNKNOWN_PREFIX));
        assertNoContentRead();
    }

    @Test
    void createCbPlan_uppercasePrefix_returns400WithoutReading() throws JsonProcessingException {
        mockAuthSuccess();

        ApiResponse response = cbPlanService.createCbPlan(
                requestWithContentList(List.of(platformItem(CONTENT_ID_UPPERCASE_PREFIX))), null, TOKEN);

        assertContentRejected(response, Constants.ERR_CONTENT_INVALID_IDENTIFIER);
        assertNoContentRead();
    }

    @Test
    void createCbPlan_barePrefix_returns400WithoutReading() throws JsonProcessingException {
        mockAuthSuccess();

        ApiResponse response = cbPlanService.createCbPlan(
                requestWithContentList(List.of(platformItem(Constants.PLATFORM_CONTENT_PREFIX))), null, TOKEN);

        assertContentRejected(response, Constants.ERR_CONTENT_INVALID_IDENTIFIER);
        assertNoContentRead();
    }

    @Test
    void createCbPlan_missingIdentifier_returns400WithoutReading() throws JsonProcessingException {
        mockAuthSuccess();
        Map<String, Object> item = new HashMap<>();
        item.put(Constants.MANDATORY, true);

        ApiResponse response = cbPlanService.createCbPlan(requestWithContentList(List.of(item)), null, TOKEN);

        assertContentRejected(response, Constants.ERR_CONTENT_ID_REQUIRED);
        assertNoContentRead();
    }

    @Test
    void createCbPlan_courseObjectsAndPlainIdsInOneList_returns400WithoutReading() throws JsonProcessingException {
        mockAuthSuccess();

        ApiResponse response = cbPlanService.createCbPlan(requestWithContentList(
                List.of(platformItem(CONTENT_ID_PLATFORM), CONTENT_ID_PLATFORM_SECOND)), null, TOKEN);

        assertContentRejected(response, Constants.ERR_CONTENT_LIST_ITEM_TYPE_MISMATCH);
        assertNoContentRead();
    }

    @Test
    void createCbPlan_nonContentItems_returns400ItemTypeMismatch() throws JsonProcessingException {
        mockAuthSuccess();

        ApiResponse response = cbPlanService.createCbPlan(
                requestWithContentList(List.of(NON_CONTENT_ITEM)), null, TOKEN);

        assertContentRejected(response, Constants.ERR_CONTENT_LIST_ITEM_TYPE_MISMATCH);
        assertNoContentRead();
    }

    @Test
    void createCbPlan_emptyContentList_skipsContentValidation() throws JsonProcessingException {
        mockAuthSuccess();
        when(validationService.validateRequest(any(), anyBoolean(), anyString(), any())).thenReturn(false);

        cbPlanService.createCbPlan(requestWithContentList(List.of()), null, TOKEN);

        assertContentAccepted();
        assertNoContentRead();
    }

    @Test
    void createCbPlan_contentListNotAList_skipsContentValidation() throws JsonProcessingException {
        mockAuthSuccess();
        when(validationService.validateRequest(any(), anyBoolean(), anyString(), any())).thenReturn(false);

        cbPlanService.createCbPlan(requestWithContentList(CONTENT_ID_PLATFORM), null, TOKEN);

        assertContentAccepted();
        assertNoContentRead();
    }

    @Test
    void createCbPlan_nullRequest_skipsContentValidation() throws JsonProcessingException {
        mockAuthSuccess();
        when(validationService.validateRequest(any(), anyBoolean(), anyString(), any())).thenReturn(false);

        cbPlanService.createCbPlan(null, null, TOKEN);

        assertContentAccepted();
        assertNoContentRead();
    }

    @Test
    void createCbPlan_nonMapRequestBody_skipsContentValidation() throws JsonProcessingException {
        mockAuthSuccess();
        ApiRequest request = new ApiRequest();
        request.setRequest(CONTENT_ID_PLATFORM);

        cbPlanService.createCbPlan(request, null, TOKEN);

        assertNoContentRead();
    }

    @Test
    void updateCbPlan_contentNotLive_returns400WithoutUpdating() throws JsonProcessingException {
        mockAuthSuccess();
        mockLivePlanForUpdate();
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        mockContentStatus(CONTENT_ID_PLATFORM, Constants.RETIRED);

        ApiResponse response = cbPlanService.updateCbPlan(
                apiRequest(updateRequestMap(List.of(platformItem(CONTENT_ID_PLATFORM)))), TOKEN);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErr().startsWith(Constants.ERR_CONTENT_NOT_LIVE));
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void updateCbPlan_platformAndExternalTogether_externalNotLive_returns400NamingIt() throws JsonProcessingException {
        mockAuthSuccess();
        mockLivePlanForUpdate();
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        mockContentStatus(CONTENT_ID_PLATFORM, Constants.LIVE);
        mockContentStatus(CONTENT_ID_EXTERNAL, Constants.RETIRED);

        ApiResponse response = cbPlanService.updateCbPlan(apiRequest(updateRequestMap(
                List.of(platformItem(CONTENT_ID_PLATFORM), platformItem(CONTENT_ID_EXTERNAL)))), TOKEN);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErr().contains(CONTENT_ID_EXTERNAL));
        assertFalse(response.getParams().getErr().contains(CONTENT_ID_PLATFORM));
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void updateCbPlan_unauthorizedCaller_doesNotReadContent() throws JsonProcessingException {
        mockAuthSuccess();
        mockLivePlanForUpdate();
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(true);

        cbPlanService.updateCbPlan(apiRequest(updateRequestMap(List.of(platformItem(CONTENT_ID_PLATFORM)))), TOKEN);

        assertNoContentRead();
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void updateCbPlan_planNotFound_doesNotReadContent() throws JsonProcessingException {
        mockAuthSuccess();
        when(validationService.validatePlanIdExists(any(), any())).thenReturn(true);
        mockNoExistingPlan();

        cbPlanService.updateCbPlan(apiRequest(updateRequestMap(List.of(platformItem(CONTENT_ID_PLATFORM)))), TOKEN);

        assertNoContentRead();
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    private static final String NORMALIZER_STOP = "stop after content check";

    private static ApiRequest aiCbpRequestWithContent(List<?> contentList) {
        Map<String, Object> requestMap = aiCbpRequestMap();
        requestMap.put(Constants.CONTENT_LIST, contentList);
        return apiRequest(requestMap);
    }

    @Test
    void createCbPlanByAdmin_platformAndExternalContentLive_createsPlan() throws JsonProcessingException {
        mockAiCbpToken(Constants.ROLE_AICBP_ADMIN);
        when(validationService.validateOrgCCA(eq(TARGET_ORG_ID), any())).thenReturn(false);
        when(validationService.validateRequest(any(), eq(false), eq(TARGET_ORG_ID), any())).thenReturn(true);
        mockInsertSuccess();
        mockContentStatus(CONTENT_ID_PLATFORM, Constants.LIVE);
        mockContentStatus(CONTENT_ID_EXTERNAL, Constants.LIVE);

        ApiResponse response = cbPlanService.createCbPlanByAdmin(aiCbpRequestWithContent(
                List.of(platformItem(CONTENT_ID_PLATFORM), platformItem(CONTENT_ID_EXTERNAL))), TOKEN);

        assertEquals(HttpStatus.CREATED, response.getResponseCode());
        verify(contentLookupService).getContentMetadata(CONTENT_ID_PLATFORM);
        verify(contentLookupService).getContentMetadata(CONTENT_ID_EXTERNAL);
    }

    @Test
    void createCbPlanByAdmin_contentNotLive_returns400WithoutInsert() throws JsonProcessingException {
        mockAiCbpToken(Constants.ROLE_AICBP_ADMIN);
        when(validationService.validateOrgCCA(eq(TARGET_ORG_ID), any())).thenReturn(false);
        mockContentStatus(CONTENT_ID_PLATFORM, Constants.RETIRED);

        ApiResponse response = cbPlanService.createCbPlanByAdmin(
                aiCbpRequestWithContent(List.of(platformItem(CONTENT_ID_PLATFORM))), TOKEN);

        assertContentRejected(response, Constants.ERR_CONTENT_NOT_LIVE);
        assertTrue(response.getParams().getErr().contains(CONTENT_ID_PLATFORM));
    }

    @Test
    void updateCbPlan_platformAndExternalTogetherLive_passesContentCheck() throws JsonProcessingException {
        mockAuthSuccess();
        mockLivePlanForUpdate();
        when(validationService.isUnauthorizedToUpdate(eq(USER_ID), anyMap(), any(), any())).thenReturn(false);
        mockContentStatus(CONTENT_ID_PLATFORM, Constants.LIVE);
        mockContentStatus(CONTENT_ID_EXTERNAL, Constants.LIVE);
        when(validationService.validateAndNormalizeContentList(anyMap())).thenReturn(List.of(NORMALIZER_STOP));

        ApiResponse response = cbPlanService.updateCbPlan(apiRequest(updateRequestMap(
                List.of(platformItem(CONTENT_ID_PLATFORM), platformItem(CONTENT_ID_EXTERNAL)))), TOKEN);

        verify(validationService).validateAndNormalizeContentList(anyMap());
        verify(contentLookupService).getContentMetadata(CONTENT_ID_PLATFORM);
        verify(contentLookupService).getContentMetadata(CONTENT_ID_EXTERNAL);
        assertFalse(response.getParams().getErr().startsWith(Constants.ERR_CONTENT_NOT_LIVE));
    }
}
