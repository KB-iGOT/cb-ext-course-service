package com.igot.cb.cbplan.service.impl.v4;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;

import com.igot.cb.cbplan.service.impl.CbPlanDataTransformServiceV3Impl;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.igot.cb.cache.CbPlanCacheMgrV4;
import com.igot.cb.cache.CbPlanVersionMgr;
import com.igot.cb.cassandra.CassandraOperation;
import com.igot.cb.cbplan.dto.CbPlanReadResponseDto;
import com.igot.cb.cbplan.service.CbPlanServiceV4;
import com.igot.cb.elasticsearch.service.EsUtilService;
import com.igot.cb.model.ApiRequest;
import com.igot.cb.model.ApiResponse;
import com.igot.cb.util.AccessTokenValidator;
import com.igot.cb.util.CbExtServerProperties;
import com.igot.cb.util.Constants;
import com.igot.cb.util.ProjectUtil;
import com.igot.cb.util.UserProfileUtil;

import lombok.extern.slf4j.Slf4j;

/**
 * Service implementation for CB Plan V4 operations.
 * V4 uses user group references instead of inline criteria.
 *
 * @version 4.0
 */
@Service
@Slf4j
public class CbPlanServiceV4Impl implements CbPlanServiceV4 {
    private final CassandraOperation cassandraOperation;
    private final CbExtServerProperties serverProperties;
    private final CbPlanValidationServiceV4Impl validationService;
    private final CbPlanDataTransformServiceV3Impl dataTransformService;
    private final CbPlanContentLookupServiceV4Impl contentLookupService;
    private final CbPlanElasticSearchServiceV4Impl elasticSearchService;
    private final CbPlanOrgLookupServiceV4Impl orgLookupService;
    private final CbPlanReadServiceV4Impl readService;
    private final CbPlanSearchServiceV4Impl searchService;
    private final EsUtilService esUtilService;
    private final AccessTokenValidator accessTokenValidator;
    private final UserProfileUtil userProfileUtil;
    private final CbPlanDictionaryServiceV4Impl dictionaryService;
    private final CbPlanCacheMgrV4 cbPlanCacheMgrV4;
    private final CbPlanVersionMgr versionMgr;
    private final CbPlanContentSyncServiceV4Impl contentSyncService;
    private final CbPlanLookupServiceV4Impl lookupService;
    private final ObjectMapper mapper;

    public CbPlanServiceV4Impl(CassandraOperation cassandraOperation,
                               CbExtServerProperties serverProperties,
                               CbPlanValidationServiceV4Impl validationService,
                               CbPlanDataTransformServiceV3Impl dataTransformService,
                               CbPlanContentLookupServiceV4Impl contentLookupService,
                               CbPlanElasticSearchServiceV4Impl elasticSearchService,
                               CbPlanOrgLookupServiceV4Impl orgLookupService,
                               CbPlanReadServiceV4Impl readService,
                               CbPlanSearchServiceV4Impl searchService,
                               EsUtilService esUtilService,
                               AccessTokenValidator accessTokenValidator,
                               UserProfileUtil userProfileUtil,
                               CbPlanDictionaryServiceV4Impl dictionaryService,
                               CbPlanCacheMgrV4 cbPlanCacheMgrV4,
                               CbPlanVersionMgr versionMgr,
                               CbPlanContentSyncServiceV4Impl contentSyncService,
                               CbPlanLookupServiceV4Impl lookupService) {
        this.cassandraOperation = cassandraOperation;
        this.serverProperties = serverProperties;
        this.validationService = validationService;
        this.dataTransformService = dataTransformService;
        this.contentLookupService = contentLookupService;
        this.elasticSearchService = elasticSearchService;
        this.orgLookupService = orgLookupService;
        this.readService = readService;
        this.searchService = searchService;
        this.esUtilService = esUtilService;
        this.accessTokenValidator = accessTokenValidator;
        this.userProfileUtil = userProfileUtil;
        this.dictionaryService = dictionaryService;
        this.cbPlanCacheMgrV4 = cbPlanCacheMgrV4;
        this.versionMgr = versionMgr;
        this.contentSyncService = contentSyncService;
        this.lookupService = lookupService;
        this.mapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    @Override
    public ApiResponse createCbPlan(ApiRequest request, String targetedOrganisation, String authToken) {
        log.info("CbPlanServiceV4Impl.createCbPlan: Creating CB Plan V4");
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CB_PLAN_V4_CREATE);
        String userRootOrgId = null;

        try {
            if (!validateAuthAndOrganization(authToken, targetedOrganisation, response)) {
                return response;
            }
            String userId = (String) response.getResult().get(Constants.USER_ID);
            userRootOrgId = (String) response.getResult().get(Constants.ROOT_ORG_ID);
            boolean isCCA = (Boolean) response.getResult().get(Constants.IS_CCA);
            response.getResult().clear();

            log.info("CbPlanServiceV4Impl.createCbPlan: userId={}, orgId={}", userId, userRootOrgId);

            if (hasInvalidContent(request, response)) {
                return response;
            }

            serializeContentListInRequest(request);

            if (!validateV4Request(request, isCCA, userRootOrgId, response)) {
                return response;
            }

            executePlanCreationTransactional(request, userId, userRootOrgId, response);
        } catch (Exception e) {
            handleException(response, userRootOrgId, e);
        }

        return response;
    }

    /**
     * Validates the caller's token and resolves their root org and CCA status.
     * When targetedOrganisation is given (AI CBP), the caller must hold AICBP_ADMIN in the token
     * and targetedOrganisation is used as the org instead of the caller's own org.
     * On success, stashes userId/rootOrgId/isCCA into the response result map so
     * the caller can read them back before clearing it for the real response body.
     *
     * @param authToken            authentication token
     * @param targetedOrganisation org to create the plan for (AI CBP), or null for the caller's own org
     * @param response             API response object, populated with an error on failure
     * @return true when the caller is authenticated and their org was resolved
     */
    private boolean validateAuthAndOrganization(String authToken, String targetedOrganisation, ApiResponse response) {
        Map<String, Object> tokenData = accessTokenValidator.fetchUserIdAndOrg(authToken);
        String userId = (String) tokenData.get(Constants.USER_ID);
        if (StringUtils.isBlank(userId)) {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErrMsg(Constants.ACCESS_TOKEN_IS_EXPIRED);
            response.setResponseCode(HttpStatus.UNAUTHORIZED);
            return false;
        }

        boolean isAiCbpAdmin = hasAuthorizedRoles(tokenData);
        boolean hasTargetedOrganisation = StringUtils.isNotBlank(targetedOrganisation);
        if (hasTargetedOrganisation && !isAiCbpAdmin) {
            log.warn("CbPlanServiceV4Impl.validateAuthAndOrganization: AICBP_ADMIN role missing for targetedOrganisation - userId={}",
                    userId);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.ERR_AICBP_ROLE_REQUIRED);
            response.setResponseCode(HttpStatus.FORBIDDEN);
            return false;
        }

        String userRootOrgId = isAiCbpAdmin && hasTargetedOrganisation
                ? targetedOrganisation
                : validationService.validateUserOrganization(userId, response);
        if (StringUtils.isEmpty(userRootOrgId)) {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.ERR_USER_ORG_NOT_FOUND);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return false;
        }

        log.info("CbPlanServiceV4Impl.validateAuthAndOrganization: userId={}, orgId={}", userId, userRootOrgId);

        boolean isCCA = validationService.validateOrgCCA(userRootOrgId, response);
        if (Constants.FAILED.equalsIgnoreCase(response.getParams().getStatus())) {
            return false;
        }

        response.getResult().put(Constants.USER_ID, userId);
        response.getResult().put(Constants.ROOT_ORG_ID, userRootOrgId);
        response.getResult().put(Constants.IS_CCA, isCCA);
        return true;
    }

    /**
     * Checks whether the token carries the AICBP_ADMIN role, which allows creating or publishing
     * a plan for a targetedOrganisation instead of the caller's own org.
     *
     * @param tokenData user details from {@link AccessTokenValidator#fetchUserIdAndOrg}
     * @return true when the token roles contain AICBP_ADMIN
     */
    private boolean hasAuthorizedRoles(Map<String, Object> tokenData) {
        Object roles = tokenData.get(Constants.ROLES);
        return roles instanceof Collection<?> roleList && roleList.contains(Constants.ROLE_AICBP_ADMIN);
    }

    /**
     * Validates the create request: contentList shape, mandatory fields, and
     * the userGroupId-derived org scope.
     *
     * @param request      the API request containing CB Plan details
     * @param isCCA        whether the logged in org is CCA
     * @param userRootOrgId logged in user's organization ID
     * @param response     API response object, populated with an error on failure
     * @return true when the request is valid
     */
    private boolean validateV4Request(ApiRequest request, boolean isCCA, String userRootOrgId, ApiResponse response) {
        return validationService.validateRequest(request, isCCA, userRootOrgId, response);
    }

    /**
     * Populates the 201 Created success response for a new plan.
     *
     * @param response API response object to populate
     * @param planId   newly created plan ID
     */
    private void populateSuccessResponse(ApiResponse response, String planId) {
        response.getResult().put(Constants.ID, planId);
        response.getResult().put(Constants.STATUS, Constants.CREATED);
        response.setResponseCode(HttpStatus.CREATED);
        log.info("CbPlanServiceV4Impl.createCbPlan: Successfully created CB Plan V4 with ID: {}", planId);
    }

    /**
     * Populates a 500 error response when the Cassandra insert itself failed.
     *
     * @param insertResponse failed Cassandra insert response
     * @param userOrgId      creator's organization ID, included in the error message
     * @param response       API response object to populate
     */
    private void processFailedCreation(String userOrgId, ApiResponse response) {
        response.getParams().setStatus(Constants.FAILED);
        response.getParams().setErr(Constants.ERR_FAILED_TO_CREATE_CB_PLAN + userOrgId);
        response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        log.error("CbPlanServiceV4Impl.createCbPlan: Insert failed for orgId: {}", userOrgId);
    }

    /**
     * Populates a 500 error response for a JSON processing failure during creation.
     *
     * @param e         the JSON processing exception
     * @param userOrgId creator's organization ID
     * @param response  API response object to populate
     */
    private void handleJsonProcessingException(JsonProcessingException e, String userOrgId, ApiResponse response) {
        log.error("CbPlanServiceV4Impl.createCbPlan: JSON processing error for orgId: {}", userOrgId, e);
        response.getParams().setStatus(Constants.FAILED);
        response.getParams().setErr(e.getMessage());
        response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
    }

    /**
     * Populates a 500 error response for any unhandled exception during creation.
     *
     * @param response  API response object to populate
     * @param userOrgId creator's organization ID
     * @param e         the unhandled exception
     */
    private void handleException(ApiResponse response, String userOrgId, Exception e) {
        log.error("CbPlanServiceV4Impl.createCbPlan: Exception occurred for orgId: {}", userOrgId, e);
        response.getParams().setStatus(Constants.FAILED);
        response.getParams().setErr(e.getMessage());
        response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
    }

    @Override
    public ApiResponse updateCbPlan(ApiRequest request, String authToken) {
        log.info("CbPlanServiceV4Impl.updateCbPlan: Updating CB Plan V4");
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CB_PLAN_V4_UPDATE);
        String userRootOrgId = null;
        try {
            String userId = accessTokenValidator.fetchUserIdFromAccessToken(authToken, response);
            if (StringUtils.isEmpty(userId)) {
                return response;
            }

            Map<String, String> userProfile = userProfileUtil.buildUserProfile(userId, response);
            userRootOrgId = userProfile.get(Constants.USER_ROOT_ORG_ID);
            String userRolesStr = userProfile.get(Constants.ROLES);

            if (StringUtils.isBlank(userRootOrgId)) {
                log.warn("CbPlanServiceV4Impl.updateCbPlan: Failed to fetch userRootOrgId for userId={}", userId);
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(Constants.ERR_USER_ORG_NOT_FOUND);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }

            List<String> userRoles = StringUtils.isNotBlank(userRolesStr)
                    ? List.of(userRolesStr.split(","))
                    : Collections.emptyList();

            log.info("CbPlanServiceV4Impl.updateCbPlan: userId={}, orgId={}, roles={}", userId, userRootOrgId, userRoles);

            if (!validationService.validatePlanIdExists(request, response)) {
                return response;
            }
            executeUpdateFlow(request, userId, userRootOrgId, userRoles, response);
        } catch (Exception e) {
            handleUpdateException(response, userRootOrgId, e);
        }
        return response;
    }

    /**
     * Fetches the existing plan, checks update authorization, then dispatches
     * to the authorized-update flow.
     *
     * @param request   the API request containing updated CB Plan details
     * @param userId    caller's user ID
     * @param userOrgId caller's organization ID
     * @param userRoles caller's roles, used for the authorization check
     * @param response  API response object, populated with an error on failure
     * @throws JsonProcessingException if contextData serialization fails downstream
     */
    private void executeUpdateFlow(ApiRequest request, String userId, String userOrgId,
                                   List<String> userRoles, ApiResponse response) throws JsonProcessingException {
        Map<String, Object> updatedCbPlan = (Map<String, Object>) request.getRequest();
        String cbPlanId = (String) updatedCbPlan.get(Constants.ID);
        Map<String, Object> existingCbPlan = fetchExistingPlan(cbPlanId, response);
        if (MapUtils.isEmpty(existingCbPlan)) {
            return;
        }
        if (validationService.isUnauthorizedToUpdate(userId, existingCbPlan, userRoles, response)) {
            return;
        }
        if (hasInvalidContent(request, response)) {
            return;
        }
        serializeContentListInRequest(request);
        executeAuthorizedUpdate(request, userId, userOrgId, updatedCbPlan, existingCbPlan, response);
    }

    /**
     * Fetches a CB Plan row by ID from {@code cb_plan_v3}.
     *
     * @param cbPlanId CB Plan ID
     * @param response API response object, populated with a 400 when not found
     * @return the plan row, or an empty map when not found
     */
    private Map<String, Object> fetchExistingPlan(String cbPlanId, ApiResponse response) {
        List<Map<String, Object>> cbPlanMapInfo = cassandraOperation.getRecordsByProperties(
                serverProperties.getCbPlanV4Keyspace(), serverProperties.getCbPlanV4PlanTable(),
                Map.of(Constants.PLAN_ID, cbPlanId), null, serverProperties.getCassandraQueryLimitPrimaryKey());
        if (CollectionUtils.isEmpty(cbPlanMapInfo)) {
            log.warn("CbPlanServiceV4Impl.fetchExistingPlan: CB Plan not found - cbPlanId={}", cbPlanId);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.ERR_CB_PLAN_NOT_FOUND + cbPlanId);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return Collections.emptyMap();
        }
        return cbPlanMapInfo.get(0);
    }

    /**
     * Re-validates the caller's org/CCA status, then dispatches to the LIVE or
     * DRAFT update handler based on the plan's current status.
     * Special case: if a LIVE plan update contains only caLinkedId (plus id),
     * performs direct update bypassing draftData staging.
     *
     * @param request        the API request containing updated CB Plan details
     * @param userId         caller's user ID
     * @param userOrgId      caller's organization ID
     * @param updatedCbPlan  incoming update request map
     * @param existingCbPlan existing CB Plan record
     * @param response       API response object, populated with an error on failure
     * @throws JsonProcessingException if contextData serialization fails downstream
     */
    private void executeAuthorizedUpdate(ApiRequest request, String userId, String userOrgId,
                                         Map<String, Object> updatedCbPlan, Map<String, Object> existingCbPlan,
                                         ApiResponse response) throws JsonProcessingException {
        String rootOrgId = validationService.validateUserOrganization(userId, response);
        if (StringUtils.isEmpty(rootOrgId)) {
            return;
        }
        boolean isCCA = validationService.validateOrgCCA(rootOrgId, response);
        if (Constants.FAILED.equalsIgnoreCase(response.getParams().getStatus())) {
            return;
        }
        String existingStatus = (String) existingCbPlan.get(Constants.STATUS);
        String cbPlanId = (String) updatedCbPlan.get(Constants.ID);
        log.debug("CbPlanServiceV4Impl.executeAuthorizedUpdate: existingStatus={}", existingStatus);
        if (Constants.LIVE.equalsIgnoreCase(existingStatus) && isCaLinkedIdOnlyUpdate(updatedCbPlan)) {
            String caLinkedId = (String) updatedCbPlan.get(Constants.CA_LINKED_ID);
            if (StringUtils.isNotBlank(caLinkedId)) {
                log.info("CbPlanServiceV4Impl.executeAuthorizedUpdate: Direct caLinkedId update - cbPlanId={}", cbPlanId);
                executeDirectCaLinkedIdUpdate(cbPlanId, caLinkedId, userId, response);
                return;
            }
        }
        if (Constants.LIVE.equalsIgnoreCase(existingStatus)) {
            handleUpdateOfLiveCbPlan(response, updatedCbPlan, existingCbPlan, userId, rootOrgId, isCCA);
        } else if (Constants.DRAFT.equalsIgnoreCase(existingStatus)) {
            handleUpdateOfDraftCbPlan(request, userId, userOrgId, updatedCbPlan, existingCbPlan,
                    isCCA, response);
        }
    }

    /**
     * Handles updating a DRAFT plan: full request re-validation, then an
     * immediate overwrite of the plan row (no draft/publish split for DRAFT plans).
     *
     * @param request        the API request containing updated CB Plan details
     * @param userId         caller's user ID
     * @param userOrgId      caller's organization ID
     * @param updatedCbPlan  incoming update request map
     * @param existingCbPlan existing CB Plan record
     * @param isCCA          whether the logged in org is CCA
     * @param response       API response object, populated with an error on failure
     * @throws JsonProcessingException if contextData serialization fails
     */
    private void handleUpdateOfDraftCbPlan(ApiRequest request, String userId, String userOrgId,
                                           Map<String, Object> updatedCbPlan, Map<String, Object> existingCbPlan,
                                           boolean isCCA, ApiResponse response) throws JsonProcessingException {
        if (!validationService.validateRequest(request, isCCA, userOrgId, response)) {
            return;
        }
        String cbPlanId = (String) updatedCbPlan.get(Constants.ID);
        Map<String, Object> updatedRequest = dataTransformService.prepareCbPlanForUpdate(updatedCbPlan, userId);
        addCaLinkedIdToUpdate(updatedCbPlan, updatedRequest);
        executeDraftPlanUpdateTransactional(cbPlanId, updatedRequest, existingCbPlan, response);
    }

    /**
     * Populates a 400 error response when the DRAFT overwrite's Cassandra update failed.
     *
     * @param cbPlanId CB Plan ID
     * @param response API response object to populate
     */
    private void processDraftUpdateFailure(String cbPlanId, ApiResponse response) {
        log.warn("CbPlanServiceV4Impl.processDraftUpdateFailure: Update failed - cbPlanId={}", cbPlanId);
        response.getParams().setStatus(Constants.FAILED);
        response.getParams().setErr(Constants.ERR_CB_PLAN_NOT_FOUND + cbPlanId);
        response.setResponseCode(HttpStatus.BAD_REQUEST);
    }

    /**
     * Handles updating a LIVE plan: normalizes contentList, re-validates the
     * contextData-derived org scope, then stages the change into {@code draftData}
     * rather than applying it directly (LIVE changes only take effect on publish).
     *
     * @param response                API response object, populated with the update status
     * @param incomingCbPlanRequest   incoming update request map
     * @param existingCbPlan          existing CB Plan record
     * @param userId                  caller's user ID
     * @param rootOrgId               caller's organization ID
     * @param isCCA                   whether the logged in org is CCA
     */
    private void handleUpdateOfLiveCbPlan(ApiResponse response, Map<String, Object> incomingCbPlanRequest,
                                          Map<String, Object> existingCbPlan, String userId,
                                          String rootOrgId, boolean isCCA) {
        try {
            if (!normalizeLivePlanContentList(incomingCbPlanRequest, response)) {
                return;
            }
            Set<String> rootOrgIdsInContextData = new HashSet<>();
            if (!validationService.validateContextDataForLivePlanV4(incomingCbPlanRequest, isCCA, rootOrgId,
                    rootOrgIdsInContextData, new HashSet<>(), response)) {
                return;
            }
            Map<String, Object> updatedCbPlan = dataTransformService.buildUpdatedPlanForLive(incomingCbPlanRequest, existingCbPlan,
                    userId, rootOrgIdsInContextData, response);
            if (MapUtils.isEmpty(updatedCbPlan)) {
                return;
            }
            addCaLinkedIdToUpdate(incomingCbPlanRequest, updatedCbPlan);
            saveLivePlanAsDraft(updatedCbPlan, existingCbPlan, response);
        } catch (JsonProcessingException e) {
            handleLivePlanUpdateException(e, response);
        }
    }

    /**
     * Normalizes contentList before it reaches {@link CbPlanDataTransformServiceV3Impl#buildUpdatedPlanForLive}.
     * That method copies allowed fields into draftData verbatim; without this, a contentList
     * submitted as {@code {id, mandatory}} objects would be persisted unnormalized into draftData,
     * breaking both the next read (draftData binds to CbPlanDto.contentList: List&lt;String&gt;)
     * and the next republish (cb_plan_v3.contentlist is a text-list column). A LIVE update may
     * legitimately omit contentList to leave it unchanged, so this only runs when the field is
     * present in the request.
     *
     * @param incomingCbPlanRequest incoming update request, normalized in place
     * @param response              API response for error reporting
     * @return true when valid (or contentList absent), false when validation failed
     */
    private boolean normalizeLivePlanContentList(Map<String, Object> incomingCbPlanRequest, ApiResponse response) {
        if (!incomingCbPlanRequest.containsKey(Constants.CONTENT_LIST)) {
            return true;
        }
        List<String> errors = validationService.validateAndNormalizeContentList(incomingCbPlanRequest);
        if (CollectionUtils.isNotEmpty(errors)) {
            log.warn("CbPlanServiceV4Impl.normalizeLivePlanContentList: Validation failed - errorCount={}", errors.size());
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.ERR_VALIDATION_ERRORS + String.join("; ", errors));
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return false;
        }
        return true;
    }

    /**
     * Serializes the staged LIVE-plan update and writes it to the {@code draftData}
     * column only — the plan's own fields and status are left untouched until publish.
     *
     * @param updatedCbPlan  staged update data to serialize into draftData
     * @param existingCbPlan existing CB Plan record, used for its plan ID
     * @param response       API response object, populated with the update status
     * @throws JsonProcessingException if serialization fails
     */
    private void saveLivePlanAsDraft(Map<String, Object> updatedCbPlan, Map<String, Object> existingCbPlan,
                                     ApiResponse response) throws JsonProcessingException {
        String draftData = mapper.writeValueAsString(updatedCbPlan);
        String planId = (String) existingCbPlan.get(Constants.PLAN_ID);
        Map<String, Object> resp = cassandraOperation.updateRecord(serverProperties.getCbPlanV4Keyspace(),
                serverProperties.getCbPlanV4PlanTable(), Map.of(Constants.DRAFT_DATA, draftData),
                Map.of(Constants.PLAN_ID, planId));
        if (Constants.SUCCESS.equals(resp.get(Constants.RESPONSE))) {
            log.info("CbPlanServiceV4Impl.saveLivePlanAsDraft: Staged update as draft - cbPlanId={}", planId);
            response.getResult().put(Constants.STATUS, Constants.UPDATED);
            response.getResult().put(Constants.MESSAGE, String.format(Constants.MSG_UPDATED_AS_DRAFT, planId));
        } else {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr((String) resp.get(Constants.ERROR_MESSAGE) + " for cbPlanId: " + planId);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
        }
    }

    /**
     * Populates a 500 error response when serializing the LIVE-plan draft update fails.
     *
     * @param e        the JSON processing exception
     * @param response API response object to populate
     */
    private void handleLivePlanUpdateException(JsonProcessingException e, ApiResponse response) {
        log.error("CbPlanServiceV4Impl.handleUpdateOfLiveCbPlan: {}", Constants.ERR_SERIALIZING_CB_PLAN, e);
        response.getParams().setStatus(Constants.FAILED);
        response.getParams().setErr(Constants.ERR_PROCESSING_CB_PLAN_DATA);
        response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
    }

    /**
     * Populates a 500 error response for any unhandled exception during update.
     *
     * @param response  API response object to populate
     * @param userOrgId caller's organization ID
     * @param e         the unhandled exception
     */
    private void handleUpdateException(ApiResponse response, String userOrgId, Exception e) {
        log.error("CbPlanServiceV4Impl.updateCbPlan: {} {}", Constants.ERR_FAILED_TO_UPDATE_CB_PLAN, userOrgId, e);
        response.getParams().setStatus(Constants.FAILED);
        response.getParams().setErr(e.getMessage());
        response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
    }

    @Override
    public ApiResponse publishCbPlan(ApiRequest request, String authToken) {
        log.info("CbPlanServiceV4Impl.publishCbPlan: Publishing CB Plan V4");
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CB_PLAN_V4_PUBLISH);
        String userRootOrgId = null;
        try {
            Map<String, Object> tokenData = accessTokenValidator.fetchUserIdAndOrg(authToken);
            String userId = (String) tokenData.get(Constants.USER_ID);
            if (StringUtils.isBlank(userId)) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErrMsg(Constants.ACCESS_TOKEN_IS_EXPIRED);
                response.setResponseCode(HttpStatus.UNAUTHORIZED);
                return response;
            }

            // AI CBP: publishing with targetedOrganisation requires AICBP_ADMIN and acts for that org instead of its own.
            String targetedOrganisation = extractTargetedOrganisation(request);
            boolean isAiCbpAdmin = hasAuthorizedRoles(tokenData);
            boolean hasTargetedOrganisation = StringUtils.isNotBlank(targetedOrganisation);
            if (hasTargetedOrganisation && !isAiCbpAdmin) {
                log.warn("CbPlanServiceV4Impl.publishCbPlan: AICBP_ADMIN role missing for targetedOrganisation - userId={}", userId);
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(Constants.ERR_AICBP_ROLE_REQUIRED);
                response.setResponseCode(HttpStatus.FORBIDDEN);
                return response;
            }
            boolean publishForTargetedOrganisation = isAiCbpAdmin && hasTargetedOrganisation;
            Map<String, String> userProfile = publishForTargetedOrganisation
                    ? Collections.emptyMap()
                    : userProfileUtil.buildUserProfile(userId, response);
            userRootOrgId = publishForTargetedOrganisation ? targetedOrganisation : userProfile.get(Constants.USER_ROOT_ORG_ID);
            String userRolesStr = userProfile.get(Constants.ROLES);

            if (StringUtils.isBlank(userRootOrgId)) {
                log.warn("CbPlanServiceV4Impl.publishCbPlan: Failed to fetch userRootOrgId for userId={}", userId);
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(Constants.ERR_USER_ORG_NOT_FOUND);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }

            List<String> userRoles = StringUtils.isNotBlank(userRolesStr)
                    ? List.of(userRolesStr.split(","))
                    : Collections.emptyList();

            log.info("CbPlanServiceV4Impl.publishCbPlan: userId={}, orgId={}, roles={}", userId, userRootOrgId, userRoles);

            Map<String, Object> incomingRequest = (Map<String, Object>) request.getRequest();
            String cbPlanId = validationService.validateAndExtractPlanId(incomingRequest, response);
            if (StringUtils.isEmpty(cbPlanId)) {
                return response;
            }
            Map<String, Object> existingCbPlan = fetchExistingPlan(cbPlanId, response);
            if (MapUtils.isEmpty(existingCbPlan)) {
                return response;
            }
            if (!publishForTargetedOrganisation
                    && validationService.isUnauthorizedToUpdate(userId, existingCbPlan, userRoles, response)) {
                return response;
            }
            executePublishFlow(request, userId, userRootOrgId, cbPlanId, existingCbPlan, response);
        } catch (Exception e) {
            handlePublishException(response, userRootOrgId, e);
        }
        return response;
    }

    /**
     * Resolves the CCA status of userOrgId (caller's org, or targetedOrganisation for AI CBP), builds the publish update from
     * either the DRAFT plan's own fields or its staged {@code draftData}, and
     * commits the transaction.
     *
     * @param request        the API request containing the plan ID and publish comment
     * @param userId         caller's user ID
     * @param userOrgId      caller's organization ID
     * @param cbPlanId       CB Plan ID
     * @param existingCbPlan existing CB Plan record
     * @param response       API response object, populated with an error on failure
     * @throws JsonProcessingException if contextData/draftData serialization fails
     */
    private void executePublishFlow(ApiRequest request, String userId, String userOrgId, String cbPlanId,
                                    Map<String, Object> existingCbPlan, ApiResponse response) throws JsonProcessingException {
        boolean isCCA = validationService.validateOrgCCA(userOrgId, response);
        if (Constants.FAILED.equalsIgnoreCase(response.getParams().getStatus())) {
            return;
        }
        Map<String, Object> incomingRequest = (Map<String, Object>) request.getRequest();
        String existingStatus = (String) existingCbPlan.get(Constants.STATUS);
        String planYear = (String) existingCbPlan.get(Constants.PLAN_YEAR);
        Map<String, Object> updatedRequest = preparePublishUpdate(incomingRequest, existingCbPlan, userId, isCCA, userOrgId, response);
        if (MapUtils.isEmpty(updatedRequest)) {
            return;
        }
        executePublishTransaction(cbPlanId, planYear, updatedRequest, existingCbPlan, existingStatus, response);
    }

    /**
     * Builds the base publish fields, then dispatches to the LIVE-republish or
     * DRAFT-first-publish builder based on the plan's current status.
     *
     * @param incomingRequest publish request map (plan ID, comment)
     * @param existingCbPlan  existing CB Plan record
     * @param userId          caller's user ID
     * @param isCCA           whether the logged in org is CCA
     * @param userOrgId       caller's organization ID
     * @param response        API response object, populated with an error on failure
     * @return the full Cassandra update map, or empty map when validation failed
     * @throws JsonProcessingException if draftData parsing/serialization fails
     */
    private Map<String, Object> preparePublishUpdate(Map<String, Object> incomingRequest,
                                                      Map<String, Object> existingCbPlan, String userId,
                                                      boolean isCCA, String userOrgId, ApiResponse response)
            throws JsonProcessingException {
        String existingStatus = (String) existingCbPlan.get(Constants.STATUS);
        log.debug("CbPlanServiceV4Impl.preparePublishUpdate: existingStatus={}", existingStatus);
        String comment = (String) incomingRequest.get(Constants.COMMENT);
        Map<String, Object> updatedRequest = new HashMap<>();
        updatedRequest.put(Constants.PUBLISHED_AT, Instant.now());
        updatedRequest.put(Constants.PUBLISHED_BY, userId);
        updatedRequest.put(Constants.UPDATED_AT, Instant.now());
        updatedRequest.put(Constants.COMMENT, comment);
        updatedRequest.put(Constants.UPDATED_BY, userId);
        if (Constants.LIVE.equalsIgnoreCase(existingStatus)) {
            return handleLivePlanPublish(existingCbPlan, incomingRequest, isCCA, userOrgId, updatedRequest, response);
        } else if (Constants.DRAFT.equalsIgnoreCase(existingStatus)) {
            return handleDraftPlanPublish(existingCbPlan, isCCA, userOrgId, updatedRequest, response);
        } else {
            log.warn("CbPlanServiceV4Impl.preparePublishUpdate: Invalid state for publish - existingStatus={}", existingStatus);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.ERR_CB_PLAN_INVALID_STATE_FOR_PUBLISH + existingStatus);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return Collections.emptyMap();
        }
    }

    /**
     * Builds the publish update for a plan's first publish (DRAFT to LIVE):
     * flips status to LIVE and resolves the org scope from the plan's own
     * contextData (no draftData involved yet).
     *
     * @param existingCbPlan  existing DRAFT CB Plan record
     * @param isCCA           whether the logged in org is CCA
     * @param userOrgId       caller's organization ID
     * @param updatedRequest  base publish fields, populated further in place
     * @param response        API response object, populated with an error on failure
     * @return the full update map, or empty map when validation failed
     */
    private Map<String, Object> handleDraftPlanPublish(Map<String, Object> existingCbPlan, boolean isCCA,
                                                        String userOrgId, Map<String, Object> updatedRequest,
                                                        ApiResponse response) {
        Set<String> rootOrgIdsInCriteria = new HashSet<>();
        Set<String> ministryOrStateIdsInCriteria = new HashSet<>();
        updatedRequest.put(Constants.STATUS, Constants.LIVE);
        updatedRequest.put(Constants.END_DATE_REQUEST,
                dataTransformService.parseEndDate(existingCbPlan.get(Constants.END_DATE_REQUEST)));
        if (!validationService.validateContextDataForLivePlanV4(existingCbPlan, isCCA, userOrgId,
                rootOrgIdsInCriteria, ministryOrStateIdsInCriteria, response)) {
            return Collections.emptyMap();
        }
        updatedRequest.put(Constants.ORG_SCOPE, existingCbPlan.get(Constants.ORG_SCOPE));
        updatedRequest.put(Constants.NEW_ROOT_ORG_IDS, rootOrgIdsInCriteria);
        updatedRequest.put(Constants.EXISTING_ROOT_ORG_IDS, Collections.emptySet());
        updatedRequest.put(Constants.NEW_MINISTRY_OR_STATE_IDS, ministryOrStateIdsInCriteria);
        updatedRequest.put(Constants.EXISTING_MINISTRY_OR_STATE_IDS, Collections.emptySet());
        return updatedRequest;
    }

    /**
     * Builds the publish update for republishing an already-LIVE plan: validates
     * the outgoing (currently-live) org scope for the diff, merges in the fields
     * staged in {@code draftData}, re-validates the resulting org scope, and
     * clears {@code draftData} back to empty.
     *
     * @param existingCbPlan  existing LIVE CB Plan record
     * @param incomingRequest publish request map (plan ID, comment)
     * @param isCCA           whether the logged in org is CCA
     * @param userOrgId       caller's organization ID
     * @param updatedRequest  base publish fields, populated further in place
     * @param response        API response object, populated with an error on failure
     * @return the full update map, or empty map when validation failed
     * @throws JsonProcessingException if draftData parsing/serialization fails
     */
    private Map<String, Object> handleLivePlanPublish(Map<String, Object> existingCbPlan,
                                                       Map<String, Object> incomingRequest, boolean isCCA,
                                                       String userOrgId, Map<String, Object> updatedRequest,
                                                       ApiResponse response) throws JsonProcessingException {
        Set<String> existingRootOrgIdsInCriteria = new HashSet<>();
        Set<String> rootOrgIdsInCriteria = new HashSet<>();
        Set<String> existingMinistryOrStateIdsInCriteria = new HashSet<>();
        Set<String> ministryOrStateIdsInCriteria = new HashSet<>();
        if (!validationService.validateContextDataForLivePlanV4(existingCbPlan, isCCA, userOrgId,
                existingRootOrgIdsInCriteria, existingMinistryOrStateIdsInCriteria, response)) {
            return Collections.emptyMap();
        }
        updatedRequest.putAll(prepareCbPlanForRePublish(existingCbPlan, incomingRequest));
        if (updatedRequest.containsKey(Constants.CONTEXT_DATA_REQUEST)
                && !validationService.validateContextDataForLivePlanV4(updatedRequest, isCCA, userOrgId,
                        rootOrgIdsInCriteria, ministryOrStateIdsInCriteria, response)) {
            return Collections.emptyMap();
        }
        updatedRequest.remove(Constants.ROOT_ORG_IDS_IN_CONTEXT_DATA);
        updatedRequest.put(Constants.DRAFT_DATA, mapper.writeValueAsString(Collections.emptyMap()));
        updatedRequest.put(Constants.EXISTING_ROOT_ORG_IDS, existingRootOrgIdsInCriteria);
        updatedRequest.put(Constants.NEW_ROOT_ORG_IDS, rootOrgIdsInCriteria);
        updatedRequest.put(Constants.EXISTING_MINISTRY_OR_STATE_IDS, existingMinistryOrStateIdsInCriteria);
        updatedRequest.put(Constants.NEW_MINISTRY_OR_STATE_IDS, ministryOrStateIdsInCriteria);
        return updatedRequest;
    }

    /**
     * Reads the plan's staged {@code draftData} (if any) and extracts only the
     * known-safe fields, folding in the incoming request's comment.
     *
     * @param existingCbPlan  existing LIVE CB Plan record
     * @param incomingRequest publish request map, only its comment is used here
     * @return extracted draft fields, empty map when no draftData is staged
     * @throws JsonProcessingException if draftData parsing fails
     */
    private Map<String, Object> prepareCbPlanForRePublish(Map<String, Object> existingCbPlan,
                                                           Map<String, Object> incomingRequest)
            throws JsonProcessingException {
        Map<String, Object> dataInDraftObject = Objects.nonNull(existingCbPlan.get(Constants.DRAFT_DATA))
                ? mapper.readValue((String) existingCbPlan.get(Constants.DRAFT_DATA),
                new TypeReference<Map<String, Object>>() {
                })
                : new HashMap<>();
        if (MapUtils.isEmpty(dataInDraftObject)) {
            return dataInDraftObject;
        }
        Map<String, Object> extractedFields = extractDraftFields(dataInDraftObject);
        if (incomingRequest.containsKey(Constants.COMMENT)) {
            extractedFields.put(Constants.COMMENT, incomingRequest.get(Constants.COMMENT));
        }
        return extractedFields;
    }

    /**
     * Selectively copies only known, safe fields out of a parsed {@code draftData}
     * blob, preventing unexpected/malformed keys from reaching persistence.
     *
     * @param dataInDraftObject parsed draftData map
     * @return map containing only the recognised fields
     * @throws JsonProcessingException if re-serializing contextData fails
     */
    private Map<String, Object> extractDraftFields(Map<String, Object> dataInDraftObject)
            throws JsonProcessingException {
        Map<String, Object> extractedFields = new HashMap<>();
        copyDraftField(dataInDraftObject, extractedFields, Constants.IS_APAR);
        copyDraftField(dataInDraftObject, extractedFields, Constants.ORG_SCOPE);
        copyDraftField(dataInDraftObject, extractedFields, Constants.NAME);
        copyDraftField(dataInDraftObject, extractedFields, Constants.ROOT_ORG_IDS_IN_CONTEXT_DATA);
        copyDraftField(dataInDraftObject, extractedFields, Constants.CONTENT_LIST);
        copyDraftField(dataInDraftObject, extractedFields, Constants.PLAN_TYPE);
        if (dataInDraftObject.containsKey(Constants.CONTEXT_DATA_REQUEST)) {
            extractedFields.put(Constants.CONTEXT_DATA_REQUEST,
                    mapper.writeValueAsString(dataInDraftObject.get(Constants.CONTEXT_DATA_REQUEST)));
        }
        if (dataInDraftObject.containsKey(Constants.END_DATE_REQUEST)) {
            extractedFields.put(Constants.END_DATE_REQUEST,
                    dataTransformService.parseEndDate(dataInDraftObject.get(Constants.END_DATE_REQUEST)));
        }
        return extractedFields;
    }

    /**
     * Copies a single field from source to target only when present in source.
     *
     * @param source field's source map
     * @param target field's destination map
     * @param field  field key to copy
     */
    private void copyDraftField(Map<String, Object> source, Map<String, Object> target, String field) {
        if (source.containsKey(field)) {
            target.put(field, source.get(field));
        }
    }

    /**
     * Commits the publish update to Cassandra with an ES-update/rollback pair,
     * then updates the org/ministry lookup tables on success.
     *
     * @param cbPlanId       CB Plan ID
     * @param planYear       plan year
     * @param updatedRequest full publish update map, including org/ministry diff sets
     * @param existingCbPlan pre-publish plan record, used for ES rollback
     * @param existingStatus pre-publish plan status, decides whether lookup diffing runs
     * @param response       API response object, populated with an error on failure
     */
    private void executePublishTransaction(String cbPlanId, String planYear, Map<String, Object> updatedRequest,
                                           Map<String, Object> existingCbPlan, String existingStatus,
                                           ApiResponse response) {
        Set<String> existingRootOrgIds = (Set<String>) updatedRequest.get(Constants.EXISTING_ROOT_ORG_IDS);
        Set<String> newRootOrgIds = (Set<String>) updatedRequest.get(Constants.NEW_ROOT_ORG_IDS);
        Set<String> existingMinistryOrStateIds = (Set<String>) updatedRequest.get(Constants.EXISTING_MINISTRY_OR_STATE_IDS);
        Set<String> newMinistryOrStateIds = (Set<String>) updatedRequest.get(Constants.NEW_MINISTRY_OR_STATE_IDS);
        updatedRequest.remove(Constants.EXISTING_ROOT_ORG_IDS);
        updatedRequest.remove(Constants.NEW_ROOT_ORG_IDS);
        updatedRequest.remove(Constants.EXISTING_MINISTRY_OR_STATE_IDS);
        updatedRequest.remove(Constants.NEW_MINISTRY_OR_STATE_IDS);
        Map<String, Object> sanitizedMap = elasticSearchService.sanitizeForElastic(updatedRequest);
        // Deserialize contentList for ES indexing (ES expects nested objects, not JSON strings)
        Map<String, Object> sanitizedMapForEs = prepareDataForElasticsearch(sanitizedMap);
        Map<String, Object> sanitizedExisting = elasticSearchService.sanitizeForElastic(existingCbPlan);
        Map<String, Object> resp = cassandraOperation.updateRecord(
                serverProperties.getCbPlanV4Keyspace(),
                serverProperties.getCbPlanV4PlanTable(),
                updatedRequest,
                Map.of(Constants.PLAN_ID, cbPlanId),
                () -> Objects.nonNull(esUtilService.updateDocument(serverProperties.getCpPlanIndex(), Constants.INDEX_TYPE,
                        cbPlanId, sanitizedMapForEs, serverProperties.getElasticCbPlanJsonPath())),
                () -> rollbackElasticSearchDocument(cbPlanId, sanitizedExisting));
        if (Constants.SUCCESS.equals(resp.get(Constants.RESPONSE))) {
            log.info("CbPlanServiceV4Impl.executePublishTransaction: Published - cbPlanId={}, planYear={}", cbPlanId, planYear);
            updatedRequest.put(Constants.EXISTING_ROOT_ORG_IDS, existingRootOrgIds);
            updatedRequest.put(Constants.NEW_ROOT_ORG_IDS, newRootOrgIds);
            updatedRequest.put(Constants.EXISTING_MINISTRY_OR_STATE_IDS, existingMinistryOrStateIds);
            updatedRequest.put(Constants.NEW_MINISTRY_OR_STATE_IDS, newMinistryOrStateIds);
            updateOrgLookupTables(cbPlanId, planYear, updatedRequest, existingCbPlan, existingStatus, response);
            syncContentNodeAfterPublish(updatedRequest, existingCbPlan);
        } else {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr((String) resp.get(Constants.ERROR_MESSAGE) + " for cbPlanId: " + cbPlanId);
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }

    /**
     * Rolls the Elasticsearch document back to its pre-publish state after a
     * Cassandra commit failure. Logs an ES/Cassandra divergence error if the
     * rollback itself fails, since that leaves the two stores inconsistent.
     *
     * @param cbPlanId          CB Plan ID
     * @param sanitizedExisting pre-publish document to restore
     */
    private void rollbackElasticSearchDocument(String cbPlanId, Map<String, Object> sanitizedExisting) {
        // Deserialize contentList for ES rollback (ES expects nested objects, not JSON strings)
        Map<String, Object> sanitizedExistingForEs = prepareDataForElasticsearch(sanitizedExisting);
        String rollbackResult = esUtilService.updateDocument(serverProperties.getCpPlanIndex(),
                Constants.INDEX_TYPE, cbPlanId, sanitizedExistingForEs, serverProperties.getElasticCbPlanJsonPath());
        if (Objects.isNull(rollbackResult)) {
            log.error("CbPlanServiceV4Impl: ES_CASSANDRA_DIVERGENCE: failed to roll back ES document for cbPlanId={} "
                    + "after Cassandra commit failure - manual reconciliation required", cbPlanId);
        }
    }

    /**
     * Updates the org-scope and ministry-or-state-id lookup tables for the newly
     * published state, then reconciles removed entries when this was a republish
     * of an already-LIVE plan.
     *
     * @param cbPlanId       CB Plan ID
     * @param planYear       plan year
     * @param updatedRequest applied publish update, including org/ministry diff sets
     * @param existingCbPlan pre-publish plan record
     * @param existingStatus pre-publish plan status
     * @param response       API response object, populated with an error on failure
     */
    private void updateOrgLookupTables(String cbPlanId, String planYear, Map<String, Object> updatedRequest,
                                       Map<String, Object> existingCbPlan, String existingStatus,
                                       ApiResponse response) {
        String orgScope = (String) updatedRequest.getOrDefault(Constants.ORG_SCOPE, existingCbPlan.get(Constants.ORG_SCOPE));
        Instant endDate = (Instant) updatedRequest.getOrDefault(Constants.END_DATE_REQUEST, existingCbPlan.get(Constants.END_DATE_REQUEST));
        Set<String> newRootOrgIds = (Set<String>) updatedRequest.get(Constants.NEW_ROOT_ORG_IDS);
        Set<String> existingRootOrgIds = (Set<String>) updatedRequest.get(Constants.EXISTING_ROOT_ORG_IDS);
        Set<String> newMinistryOrStateIds = (Set<String>) updatedRequest.get(Constants.NEW_MINISTRY_OR_STATE_IDS);
        Set<String> existingMinistryOrStateIds = (Set<String>) updatedRequest.get(Constants.EXISTING_MINISTRY_OR_STATE_IDS);
        boolean hasMinistryOrStateId = CollectionUtils.isNotEmpty(newMinistryOrStateIds)
                || CollectionUtils.isNotEmpty(existingMinistryOrStateIds);
        upsertOrgScopeLookupTables(cbPlanId, planYear, orgScope, newRootOrgIds, endDate, hasMinistryOrStateId, response);
        if (CollectionUtils.isNotEmpty(newMinistryOrStateIds)) {
            insertMinistryOrStateIdLookup(cbPlanId, planYear, newMinistryOrStateIds, endDate, response);
        }
        if (Constants.LIVE.equalsIgnoreCase(existingStatus)) {
            log.info("updateOrgLookupTables: Handling LIVE plan republish - cbPlanId={}", cbPlanId);
            orgLookupService.handleOrgLookupChanges(cbPlanId, planYear, existingRootOrgIds, newRootOrgIds,
                    (String) existingCbPlan.get(Constants.ORG_SCOPE), hasMinistryOrStateId, response);
            orgLookupService.handleMinistryOrStateIdLookupChanges(cbPlanId, planYear, existingMinistryOrStateIds,
                    newMinistryOrStateIds, endDate, response);
        }
        triggerDictionaryCacheInvalidation(cbPlanId, planYear, orgScope, updatedRequest, existingCbPlan);
    }

    /**
     * Upserts the org-scope lookup table (custom/single org list, or the
     * all-org table) matching the plan's orgScope, unless ministryOrStateId
     * criteria is in play, in which case both are skipped.
     *
     * @param cbPlanId             CB Plan ID
     * @param planYear             plan year
     * @param orgScope             plan's org scope (SINGLE/CUSTOM/ALL)
     * @param newRootOrgIds        root org IDs to upsert for SINGLE/CUSTOM scope
     * @param endDate              plan end date
     * @param hasMinistryOrStateId true when ministryOrStateId criteria is used
     * @param response             API response object, populated with an error on failure
     */
    private void upsertOrgScopeLookupTables(String cbPlanId, String planYear, String orgScope,
                                            Set<String> newRootOrgIds, Instant endDate,
                                            boolean hasMinistryOrStateId, ApiResponse response) {
        ApiResponse lookupResp = null;
        if (Constants.SINGLE.equalsIgnoreCase(orgScope) || Constants.CUSTOM.equalsIgnoreCase(orgScope)) {
            lookupResp = orgLookupService.upsertCustomOrgLookup(cbPlanId, planYear, newRootOrgIds, endDate, true);
        } else if (Constants.ALL.equalsIgnoreCase(orgScope) && !hasMinistryOrStateId) {
            lookupResp = orgLookupService.upsertAllOrgLookup(cbPlanId, planYear, endDate, true);
        } else if (hasMinistryOrStateId) {
            log.info("upsertOrgScopeLookupTables: Skipping org/all_org tables (using ministryOrStateId) - cbPlanId={}", cbPlanId);
        }
        if (Objects.nonNull(lookupResp) && !Constants.SUCCESS.equals(lookupResp.get(Constants.RESPONSE))) {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(lookupResp.getParams().getErr());
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }

    /**
     * Inserts new ministry-or-state-id lookup entries for the published plan.
     *
     * @param cbPlanId           CB Plan ID
     * @param planYear           plan year
     * @param ministryOrStateIds ministryOrStateId values to insert
     * @param endDate            plan end date
     * @param response           API response object, populated with an error on failure
     */
    private void insertMinistryOrStateIdLookup(String cbPlanId, String planYear, Set<String> ministryOrStateIds,
                                               Instant endDate, ApiResponse response) {
        ApiResponse ministryLookupResp = orgLookupService.upsertMinistryOrStateIdLookup(
                cbPlanId, planYear, ministryOrStateIds, endDate, true);
        if (!Constants.SUCCESS.equals(ministryLookupResp.get(Constants.RESPONSE))) {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(ministryLookupResp.getParams().getErr());
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
            log.error("insertMinistryOrStateIdLookup: Failed to insert ministryOrStateId lookup for CB Plan: {}", cbPlanId);
        }
    }

    /**
     * Populates a 500 error response for any unhandled exception during publish.
     *
     * @param response  API response object to populate
     * @param userOrgId caller's organization ID
     * @param e         the unhandled exception
     */
    private void handlePublishException(ApiResponse response, String userOrgId, Exception e) {
        log.error("CbPlanServiceV4Impl.publishCbPlan: Failed to publish CB Plan V4 for orgId: {}", userOrgId, e);
        response.getParams().setStatus(Constants.FAILED);
        response.getParams().setErr(e.getMessage());
        response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
    }

    /**
     * Reads a CB Plan V4 by ID. Delegates to {@link CbPlanReadServiceV4Impl},
     * which renders contextData exactly as stored, matching V3's read behaviour.
     *
     * @param cbPlanId      the CB Plan ID to retrieve
     * @param authUserToken the authentication token
     * @return ApiResponse containing the CB Plan details or error
     */
    @Override
    public ApiResponse readCbPlan(String cbPlanId, String authUserToken) {
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CB_PLAN_V4_READ);
        log.info("CbPlanServiceV4Impl.readCbPlan: Starting - cbPlanId={}", cbPlanId);
        try {
            executeReadFlow(cbPlanId, response);
        } catch (JsonProcessingException e) {
            handleReadJsonException(e, cbPlanId, response);
        } catch (Exception e) {
            handleReadException(e, cbPlanId, response);
        }
        return response;
    }

    /**
     * Validates the plan ID, fetches the plan row, and builds the read response.
     *
     * @param cbPlanId CB Plan ID
     * @param response API response object, populated with the plan data or an error
     * @throws JsonProcessingException if draftData parsing fails downstream
     */
    private void executeReadFlow(String cbPlanId, ApiResponse response) throws JsonProcessingException {
        if (StringUtils.isEmpty(cbPlanId)) {
            log.warn("CbPlanServiceV4Impl.readCbPlan: Missing cbPlanId");
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.ERR_CB_PLAN_ID_MISSING);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return;
        }
        Map<String, Object> cbPlan = fetchExistingPlan(cbPlanId, response);
        if (MapUtils.isEmpty(cbPlan)) {
            return;
        }
        if (isDraftPlan(cbPlan)) {
            log.warn("CbPlanServiceV4Impl.readCbPlan: DRAFT plan not accessible via public read API - cbPlanId={}", cbPlanId);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.ERR_DRAFT_PLAN_NOT_ACCESSIBLE);
            response.setResponseCode(HttpStatus.OK);
            return;
        }
        CbPlanReadResponseDto enrichedData = readService.buildEnrichedPlanData(cbPlan, cbPlanId);
        enrichCreatedByName(enrichedData);
        enrichCreatedByOrgName(enrichedData);
        response.getResult().put(Constants.CONTENT, enrichedData);
        log.info("CbPlanServiceV4Impl.readCbPlan: Successfully retrieved CB Plan - cbPlanId={}", cbPlanId);
    }

    /**
     * Populates a 500 error response when parsing the plan's draftData fails during read.
     *
     * @param e        the JSON processing exception
     * @param cbPlanId CB Plan ID
     * @param response API response object to populate
     */
    private void handleReadJsonException(JsonProcessingException e, String cbPlanId, ApiResponse response) {
        log.error("CbPlanServiceV4Impl.readCbPlan: JSON processing failed - cbPlanId={}", cbPlanId, e);
        response.getParams().setStatus(Constants.FAILED);
        response.getParams().setErr(Constants.ERR_PROCESSING_CB_PLAN_DATA);
        response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
    }

    /**
     * Populates a 500 error response for any unhandled exception during read.
     *
     * @param e         the unhandled exception
     * @param cbPlanId  CB Plan ID
     * @param response  API response object to populate
     */
    private void handleReadException(Exception e, String cbPlanId, ApiResponse response) {
        log.error("CbPlanServiceV4Impl.readCbPlan: Failed to read CB Plan - cbPlanId={}", cbPlanId, e);
        response.getParams().setStatus(Constants.FAILED);
        response.getParams().setErr(e.getMessage());
        response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
    }

    /**
     * Admin read: Reads a CB Plan by ID regardless of status (DRAFT or LIVE).
     * Returns contextData exactly as stored, so it works for plans created by
     * either V3 (inline userGroupName) or V4 (userGroupId reference).
     *
     * @param cbPlanId      the CB Plan ID to retrieve
     * @param authUserToken the authentication token (not currently used)
     * @return ApiResponse containing the CB Plan details or error
     */
    @Override
    public ApiResponse readCbPlanAdmin(String cbPlanId, String authUserToken) {
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CB_PLAN_V4_ADMIN_READ);
        log.info("CbPlanServiceV4Impl.readCbPlanAdmin: Starting - cbPlanId={}", cbPlanId);
        try {
            executeReadFlowAdmin(cbPlanId, response);
        } catch (JsonProcessingException e) {
            handleReadJsonException(e, cbPlanId, response);
        } catch (Exception e) {
            handleReadException(e, cbPlanId, response);
        }
        return response;
    }

    /**
     * Validates the plan ID, fetches the plan row, and builds the admin read response.
     * Unlike regular read, this allows reading DRAFT plans (no status check).
     *
     * @param cbPlanId CB Plan ID
     * @param response API response object, populated with the plan data or an error
     * @throws JsonProcessingException if draftData parsing fails downstream
     */
    private void executeReadFlowAdmin(String cbPlanId, ApiResponse response) throws JsonProcessingException {
        if (StringUtils.isEmpty(cbPlanId)) {
            log.warn("CbPlanServiceV4Impl.readCbPlanAdmin: Missing cbPlanId");
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.ERR_CB_PLAN_ID_MISSING);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return;
        }
        Map<String, Object> cbPlan = fetchExistingPlan(cbPlanId, response);
        if (MapUtils.isEmpty(cbPlan)) {
            return;
        }
        CbPlanReadResponseDto enrichedData = readService.buildEnrichedPlanData(cbPlan, cbPlanId);
        enrichCreatedByName(enrichedData);
        enrichCreatedByOrgName(enrichedData);
        response.getResult().put(Constants.CONTENT, enrichedData);
        log.info("CbPlanServiceV4Impl.readCbPlanAdmin: Successfully retrieved CB Plan - cbPlanId={}", cbPlanId);
    }

    /**
     * Checks if a CB Plan is in DRAFT status.
     *
     * @param cbPlan CB Plan record from Cassandra
     * @return true if status is DRAFT, false otherwise
     */
    private boolean isDraftPlan(Map<String, Object> cbPlan) {
        String status = (String) cbPlan.get(Constants.STATUS);
        return Constants.DRAFT.equalsIgnoreCase(status);
    }

    /**
     * Serializes contentList in the API request from V4 format to JSON strings.
     * Modifies the request in place: replaces the contentList with JSON-serialized strings.
     * V4 format: [{"identifier": "do_123", "mandatory": true}]
     * Stored format: ['{"identifier":"do_123","mandatory":true}']
     *
     * @param request API request containing the CB Plan data
     */
    private void serializeContentListInRequest(ApiRequest request) {
        if (Objects.isNull(request) || Objects.isNull(request.getRequest())) {
            return;
        }

        Map<String, Object> requestBody = (Map<String, Object>) request.getRequest();
        if (!requestBody.containsKey(Constants.CONTENT_LIST)) {
            return;
        }

        Object contentListObj = requestBody.get(Constants.CONTENT_LIST);
        if (Objects.isNull(contentListObj)) {
            return;
        }

        if (contentListObj instanceof List) {
            List<?> rawList = (List<?>) contentListObj;
            if (CollectionUtils.isEmpty(rawList)) {
                return;
            }

            Object firstItem = rawList.get(0);
            if (firstItem instanceof Map) {
                List<Map<String, Object>> contentListV4 = (List<Map<String, Object>>) contentListObj;
                List<String> serialized = serializeContentListToJson(contentListV4);
                requestBody.put(Constants.CONTENT_LIST, serialized);
                log.debug("CbPlanServiceV4Impl.serializeContentListInRequest: Serialized {} content items to JSON",
                        serialized.size());
            }
        }
    }

    /**
     * Serializes V4 contentList objects to JSON strings for Cassandra storage.
     * Converts from: [{"identifier": "do_123", "mandatory": true}]
     * To: ['{"identifier":"do_123","mandatory":true}']
     *
     * @param contentList V4 contentList with identifier and mandatory fields
     * @return list of JSON strings, empty list if input is null/empty
     */
    private List<String> serializeContentListToJson(List<Map<String, Object>> contentList) {
        if (CollectionUtils.isEmpty(contentList)) {
            return Collections.emptyList();
        }

        List<String> jsonList = new java.util.ArrayList<>();
        for (Map<String, Object> item : contentList) {
            try {
                String json = mapper.writeValueAsString(item);
                jsonList.add(json);
            } catch (JsonProcessingException e) {
                log.error("CbPlanServiceV4Impl.serializeContentListToJson: Failed to serialize item: {}", item, e);
            }
        }
        return jsonList;
    }

    /**
     * Adds caLinkedId to the update map if present and non-blank in the incoming request.
     * This is a V4-specific field that is not handled by the V3 data transform service.
     * Uses CA_LINKED_ID for API field name and CA_LINKED_ID_DB for Cassandra column name.
     *
     * @param incomingRequest incoming update request (from API with "caLinkedId")
     * @param updatedRequest  prepared update map to modify (for Cassandra with "calinkedid")
     */
    private void addCaLinkedIdToUpdate(Map<String, Object> incomingRequest, Map<String, Object> updatedRequest) {
        if (incomingRequest.containsKey(Constants.CA_LINKED_ID)) {
            String caLinkedId = (String) incomingRequest.get(Constants.CA_LINKED_ID);
            if (StringUtils.isNotBlank(caLinkedId)) {
                updatedRequest.put(Constants.CA_LINKED_ID_DB, caLinkedId);
            }
        }
    }

    /**
     * Searches CB Plans. Client controls all filtering via the request body.
     * User org ID is extracted from the authentication token.
     *
     * @param request   the API request containing search parameters
     * @param authToken the authentication token
     * @return ApiResponse containing search results
     */
    @Override
    public ApiResponse searchCbPlan(ApiRequest request, String authToken) {
        log.info("CbPlanServiceV4Impl.searchCbPlan: Searching CB Plans");
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CBPLAN_V4_SEARCH);
        try {
            String userId = accessTokenValidator.fetchUserIdFromAccessToken(authToken, response);
            if (StringUtils.isEmpty(userId)) {
                return response;
            }
            Map<String, String> userProfile = userProfileUtil.buildUserProfile(userId, response);
            String userRootOrgId = userProfile.get(Constants.USER_ROOT_ORG_ID);
            if (StringUtils.isBlank(userRootOrgId)) {
                log.warn("CbPlanServiceV4Impl.searchCbPlan: Failed to fetch userRootOrgId for userId={}", userId);
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(Constants.ERR_USER_ORG_NOT_FOUND);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }
            log.info("CbPlanServiceV4Impl.searchCbPlan: userId={}, orgId={}", userId, userRootOrgId);
            return searchService.searchCbPlan(request, userRootOrgId, authToken);
        } catch (Exception e) {
            log.error("CbPlanServiceV4Impl.searchCbPlan: Failed to search CB Plans", e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(e.getMessage());
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
            return response;
        }
    }

    /**
     * Archives (retires) a CB Plan V4.
     * Delegates to V3 implementation as the archive logic is version-agnostic.
     * Both V3 and V4 plans use the same Cassandra table, ES index, and lookup tables.
     * User org ID and roles are extracted from the authentication token.
     *
     * @param request   the API request containing CB Plan ID and optional comment
     * @param authToken the authentication token
     * @return ApiResponse containing the archive status
     */
    @Override
    public ApiResponse retireCbPlan(ApiRequest request, String authToken) {
        log.info("CbPlanServiceV4Impl.retireCbPlan: Archiving CB Plan V4");
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CB_PLAN_RETIRE);
        try {
            String userId = validationService.validateAndExtractUserId(authToken, response);
            if (StringUtils.isEmpty(userId)) {
                return response;
            }
            Map<String, String> userProfile = userProfileUtil.buildUserProfile(userId, response);
            String userRootOrgId = extractAndValidateOrgId(userProfile, userId, response);
            if (StringUtils.isBlank(userRootOrgId)) {
                return response;
            }
            List<String> userRoles = extractRoles(userProfile);
            Map<String, Object> requestData = (Map<String, Object>) request.getRequest();
            String cbPlanId = extractPlanIdFromRequest(requestData, response);
            if (StringUtils.isEmpty(cbPlanId)) {
                return response;
            }
            String comment = (String) requestData.get(Constants.COMMENT);
            Map<String, Object> existingCbPlan = fetchExistingPlan(cbPlanId, response);
            if (MapUtils.isEmpty(existingCbPlan)) {
                return response;
            }
            if (validationService.isUnauthorizedToUpdate(userId, existingCbPlan, userRoles, response)) {
                return response;
            }
            if (isPlanAlreadyRetired(existingCbPlan, cbPlanId, response)) {
                return response;
            }
            executeRetirePlan(cbPlanId, comment, userId, existingCbPlan, response);
            addCaLinkedWarningIfApplicable(existingCbPlan, response);
        } catch (Exception e) {
            log.error("CbPlanServiceV4Impl.retireCbPlan: Failed to archive CB Plan", e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(e.getMessage());
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
        return response;
    }

    /**
     * Checks if the update request contains only caLinkedId (plus the mandatory id field).
     * Used to determine if a LIVE plan update can bypass draftData staging.
     *
     * @param updatedCbPlan incoming update request map from API
     * @return true if only id and caLinkedId are present, false otherwise
     */
    private boolean isCaLinkedIdOnlyUpdate(Map<String, Object> updatedCbPlan) {
        if (MapUtils.isEmpty(updatedCbPlan)) {
            return false;
        }
        Set<String> keysWithoutId = new HashSet<>(updatedCbPlan.keySet());
        keysWithoutId.remove(Constants.ID);
        return keysWithoutId.equals(Set.of(Constants.CA_LINKED_ID));
    }

    /**
     * Performs direct update of caLinkedId on a LIVE plan, bypassing draftData staging.
     * Updates Cassandra, Elasticsearch, and returns success response.
     * This is a shortcut flow for linking CA assessments to existing LIVE plans.
     *
     * @param cbPlanId   CB Plan ID
     * @param caLinkedId CA linked ID to set
     * @param userId     user performing the update
     * @param response   API response object, populated with success or error
     */
    private void executeDirectCaLinkedIdUpdate(String cbPlanId, String caLinkedId,
                                               String userId, ApiResponse response) {
        log.info("CbPlanServiceV4Impl.executeDirectCaLinkedIdUpdate: Updating caLinkedId directly - cbPlanId={}, caLinkedId={}",
                cbPlanId, caLinkedId);
        if (updateCaLinkedId(cbPlanId, caLinkedId, userId)) {
            response.getParams().setStatus(Constants.SUCCESS);
            response.setResponseCode(HttpStatus.OK);
            response.getResult().put(Constants.RESPONSE, "CB Plan caLinkedId updated successfully");
            response.getResult().put(Constants.PLAN_ID, cbPlanId);
            response.getResult().put(Constants.CA_LINKED_ID, caLinkedId);
            log.info("CbPlanServiceV4Impl.executeDirectCaLinkedIdUpdate: Success - cbPlanId={}, caLinkedId={}",
                    cbPlanId, caLinkedId);
        } else {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr("Failed to update caLinkedId");
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
            log.error("CbPlanServiceV4Impl.executeDirectCaLinkedIdUpdate: Failed - cbPlanId={}", cbPlanId);
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public boolean updateCaLinkedId(String cbPlanId, String caLinkedId, String updatedBy) {
        Map<String, Object> updateMap = new HashMap<>();
        updateMap.put(Constants.CA_LINKED_ID_DB, caLinkedId);
        updateMap.put(Constants.UPDATED_BY, updatedBy);
        updateMap.put(Constants.UPDATED_AT, Instant.now());
        Map<String, Object> resp = cassandraOperation.updateRecord(
                serverProperties.getCbPlanV4Keyspace(),
                serverProperties.getCbPlanV4PlanTable(),
                updateMap,
                Map.of(Constants.PLAN_ID, cbPlanId));
        if (!Constants.SUCCESS.equals(resp.get(Constants.RESPONSE))) {
            log.error("CbPlanServiceV4Impl.updateCaLinkedId: Cassandra update failed - cbPlanId={}, caLinkedId={}",
                    cbPlanId, caLinkedId);
            return false;
        }
        elasticSearchService.updateElasticSearchForPlan(cbPlanId, updateMap);
        cbPlanCacheMgrV4.invalidatePlan(cbPlanId);
        bumpVersionsForPlanId(cbPlanId);
        log.info("CbPlanServiceV4Impl.updateCaLinkedId: Updated - cbPlanId={}, caLinkedId={}, updatedBy={}",
                cbPlanId, caLinkedId, updatedBy);
        return true;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public ApiResponse getCBPlanDictionaryForUser(ApiRequest request, String authToken) {
        if (hasPreviousPostingFields(request)) {
            return dictionaryService.getCBPlanDictionaryForPreviousPosting(request, authToken);
        }
        return dictionaryService.getCBPlanDictionaryForUser(request, authToken);
    }

    @Override
    public ApiResponse getCBPlanDictionaryForAdmin(String userId, ApiRequest request) {
        return dictionaryService.getCBPlanDictionaryForAdmin(userId, request);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public ApiResponse getComprehensiveAssessmentEligibility(String doId, String authToken) {
        return dictionaryService.getComprehensiveAssessmentEligibility(doId, authToken);
    }

    /**
     * Prepares plan data for Elasticsearch indexing by deserializing contentList from JSON strings to objects.
     * ES mapping expects nested objects, not JSON strings.
     * Converts from: ['{"identifier":"do_123","mandatory":true}']
     * To: [{"identifier": "do_123", "mandatory": true}]
     *
     * @param planData plan data with contentList as JSON strings
     * @return plan data with contentList as objects for ES nested type
     */
    private Map<String, Object> prepareDataForElasticsearch(Map<String, Object> planData) {
        if (MapUtils.isEmpty(planData)) {
            return planData;
        }

        Map<String, Object> esData = new HashMap<>(planData);
        Object contentListObj = esData.get(Constants.CONTENT_LIST);

        if (Objects.isNull(contentListObj)) {
            return esData;
        }

        if (contentListObj instanceof List) {
            List<?> contentListRaw = (List<?>) contentListObj;
            if (CollectionUtils.isEmpty(contentListRaw)) {
                return esData;
            }

            Object firstItem = contentListRaw.get(0);
            if (firstItem instanceof String) {
                List<Map<String, Object>> deserializedList = deserializeContentListFromJson((List<String>) contentListRaw);
                esData.put(Constants.CONTENT_LIST, deserializedList);
                log.debug("CbPlanServiceV4Impl.prepareDataForElasticsearch: Deserialized {} content items for ES",
                        deserializedList.size());
            }
        }

        return esData;
    }

    /**
     * Deserializes contentList from JSON strings to objects for Elasticsearch nested type.
     * V4 JSON strings are deserialized to Maps; V3 plain IDs are wrapped with mandatory=false.
     *
     * @param jsonList list of contentList strings (V4 JSON or V3 plain IDs)
     * @return list of ES-compatible content objects
     */
    private List<Map<String, Object>> deserializeContentListFromJson(List<String> jsonList) {
        if (CollectionUtils.isEmpty(jsonList)) {
            return Collections.emptyList();
        }

        List<Map<String, Object>> objectList = new ArrayList<>();
        for (String item : jsonList) {
            objectList.add(toContentItem(item));
        }
        return objectList;
    }

    /**
     * ES-first create: indexes to Elasticsearch before inserting to Cassandra.
     * If Cassandra fails after ES succeeds, the ES document is deleted as rollback.
     *
     * @param request   the API request containing CB Plan details
     * @param userId    creator's user ID
     * @param userOrgId creator's organization ID, used only for error messages
     * @param response  API response object, populated with the created plan ID on success
     */
    private void executePlanCreationTransactional(ApiRequest request, String userId, String userOrgId, ApiResponse response) {
        try {
            Map<String, Object> planData = dataTransformService.prepareCbPlanForInsert(request, userId);
            String planId = String.valueOf(planData.get(Constants.PLAN_ID));
            Map<String, Object> planDataForEs = prepareDataForElasticsearch(planData);

            Map<String, Object> insertResult = cassandraOperation.insertRecord(
                    serverProperties.getCbPlanV4Keyspace(),
                    serverProperties.getCbPlanV4PlanTable(),
                    planData,
                    () -> elasticSearchService.tryIndexPlan(planId, planDataForEs),
                    () -> elasticSearchService.rollbackCreate(planId)
            );

            if (Constants.SUCCESS.equals(insertResult.get(Constants.RESPONSE))) {
                processSuccessfulCreationPostEsIndex(planData, planId, response);
            } else {
                processFailedCreation(userOrgId, response);
            }
        } catch (JsonProcessingException e) {
            handleJsonProcessingException(e, userOrgId, response);
        }
    }

    /**
     * Post-insert handler for ES-first create.
     * ES was already indexed by the preCommitValidator; only content-lookup and response are needed.
     *
     * @param planData inserted plan data
     * @param planId   CB Plan ID
     * @param response API response object to populate
     */
    private void processSuccessfulCreationPostEsIndex(Map<String, Object> planData, String planId, ApiResponse response) {
        List<String> contentListRaw = (List<String>) planData.get(Constants.CONTENT_LIST);
        List<String> identifiers = readService.extractIdentifiers(contentListRaw);
        Map<String, Object> planDataWithIds = new HashMap<>(planData);
        planDataWithIds.put(Constants.CONTENT_LIST, identifiers);
        contentLookupService.updateContentLookup(planId, planDataWithIds);
        populateSuccessResponse(response, planId);
    }

    /**
     * ES-first draft update: updates Elasticsearch before updating Cassandra.
     * If Cassandra fails after ES succeeds, the ES document is restored to its pre-update state.
     *
     * @param cbPlanId       CB Plan ID
     * @param updatedRequest prepared update data
     * @param existingCbPlan existing CB Plan record, used for content-lookup diff and ES rollback
     * @param response       API response object, populated with the update status
     */
    private void executeDraftPlanUpdateTransactional(String cbPlanId, Map<String, Object> updatedRequest,
                                                      Map<String, Object> existingCbPlan, ApiResponse response) {
        Map<String, Object> esReadyUpdate = prepareDataForElasticsearch(
                elasticSearchService.sanitizeForElastic(updatedRequest));
        Map<String, Object> esReadyExisting = prepareDataForElasticsearch(
                elasticSearchService.sanitizeForElastic(existingCbPlan));
        Map<String, Object> resp = cassandraOperation.updateRecord(
                serverProperties.getCbPlanV4Keyspace(),
                serverProperties.getCbPlanV4PlanTable(),
                updatedRequest,
                Map.of(Constants.PLAN_ID, cbPlanId),
                () -> Objects.nonNull(esUtilService.updateDocument(serverProperties.getCpPlanIndex(),
                        Constants.INDEX_TYPE, cbPlanId, esReadyUpdate, serverProperties.getElasticCbPlanJsonPath())),
                () -> {
                    String rollbackResult = esUtilService.updateDocument(serverProperties.getCpPlanIndex(),
                            Constants.INDEX_TYPE, cbPlanId, esReadyExisting, serverProperties.getElasticCbPlanJsonPath());
                    if (Objects.isNull(rollbackResult)) {
                        log.error("ES_CASSANDRA_DIVERGENCE: ES rollback for draft update failed for planId={} — manual reconciliation required", cbPlanId);
                    }
                }
        );
        if (Constants.SUCCESS.equals(resp.get(Constants.RESPONSE))) {
            processDraftUpdateSuccessPostEsUpdate(cbPlanId, updatedRequest, existingCbPlan, response);
        } else {
            processDraftUpdateFailure(cbPlanId, response);
        }
    }

    /**
     * Post-update handler for ES-first draft update.
     * ES was already updated by the preCommitValidator; only content-lookup and response are needed.
     *
     * @param cbPlanId       CB Plan ID
     * @param updatedRequest applied update data
     * @param existingCbPlan pre-update plan record, used to diff added/removed content
     * @param response       API response object to populate
     */
    private void processDraftUpdateSuccessPostEsUpdate(String cbPlanId, Map<String, Object> updatedRequest,
                                                        Map<String, Object> existingCbPlan, ApiResponse response) {
        contentLookupService.updateContentLookupForModifiedPlan(
                cbPlanId,
                withExtractedIds(updatedRequest),
                withExtractedIds(existingCbPlan));
        response.getResult().put(Constants.STATUS, Constants.UPDATED);
    }

    /**
     * Returns a shallow copy of {@code planData} with the contentList replaced by plain content
     * identifiers extracted via {@link CbPlanReadServiceV4Impl#extractIdentifiers}. Required before
     * passing V4 JSON-string contentList to shared V3 content-lookup methods that expect flat IDs.
     *
     * @param planData plan data map, not mutated
     * @return copy with contentList as plain identifiers
     */
    private Map<String, Object> withExtractedIds(Map<String, Object> planData) {
        List<String> rawList = (List<String>) planData.get(Constants.CONTENT_LIST);
        List<String> identifiers = readService.extractIdentifiers(rawList);
        Map<String, Object> copy = new HashMap<>(planData);
        copy.put(Constants.CONTENT_LIST, identifiers);
        return copy;
    }

    /**
     * Converts a single contentList item to an ES-compatible nested object.
     * V4 JSON string is deserialized to a Map; V3 plain ID is wrapped with mandatory=false.
     *
     * @param item raw contentList item
     * @return ES-compatible content object
     */
    private Map<String, Object> toContentItem(String item) {
        try {
            Object parsed = mapper.readValue(item, Object.class);
            if (parsed instanceof Map) {
                return (Map<String, Object>) parsed;
            }
        } catch (JsonProcessingException ignored) {
            log.debug("CbPlanServiceV4Impl.toContentItem: item is not JSON, treating as plain id: {}", item);
        }
        Map<String, Object> entry = new HashMap<>();
        entry.put(Constants.IDENTIFIER, item);
        entry.put(Constants.MANDATORY, false);
        return entry;
    }

    /**
     * Resolves the createdBy user ID to a display name and sets it on the DTO.
     *
     * @param dto read response DTO to enrich
     */
    private void enrichCreatedByName(CbPlanReadResponseDto dto) {
        String createdBy = dto.getCreatedBy();
        if (StringUtils.isBlank(createdBy)) {
            return;
        }
        Map<String, String> userIdToName = userProfileUtil.buildUserProfiles(List.of(createdBy));
        dto.setCreatedByName(userIdToName.getOrDefault(createdBy, StringUtils.EMPTY));
    }

    /**
     * Resolves the createdByOrgId to an org display name and sets it on the DTO.
     * Failures are swallowed — org name is best-effort, not required.
     *
     * @param dto read response DTO to enrich
     */
    private void enrichCreatedByOrgName(CbPlanReadResponseDto dto) {
        String createdByOrgId = dto.getCreatedByOrgId();
        if (StringUtils.isBlank(createdByOrgId)) {
            return;
        }
        try {
            List<Map<String, Object>> orgList = cassandraOperation.getRecordsByProperties(
                    Constants.KEYSPACE_SUNBIRD, Constants.ORG_TABLE,
                    Map.of(Constants.ID, List.of(createdByOrgId)),
                    List.of(Constants.ID, Constants.ORG_NAME), null);
            if (CollectionUtils.isNotEmpty(orgList)) {
                dto.setCreatedByOrgName((String) orgList.get(0).get(Constants.ORG_NAME));
            }
        } catch (Exception e) {
            log.warn("CbPlanServiceV4Impl.enrichCreatedByOrgName: Failed to fetch org name for orgId={}", createdByOrgId, e);
        }
    }


    /**
     * Reads the root org ID from the resolved user profile and sets a 400 error on the response if blank.
     *
     * @param userProfile resolved user profile map
     * @param userId      user ID, used only for the warning log
     * @param response    API response object, populated with a 400 on failure
     * @return root org ID, or null/blank when absent
     */
    private String extractAndValidateOrgId(Map<String, String> userProfile, String userId, ApiResponse response) {
        String userRootOrgId = userProfile.get(Constants.USER_ROOT_ORG_ID);
        if (StringUtils.isBlank(userRootOrgId)) {
            log.warn("CbPlanServiceV4Impl.extractAndValidateOrgId: userRootOrgId missing for userId={}", userId);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.ERR_USER_ORG_NOT_FOUND);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
        }
        return userRootOrgId;
    }

    /**
     * Parses the comma-separated roles string from the user profile into a list.
     * Returns an empty list when no roles are present.
     *
     * @param userProfile resolved user profile map
     * @return list of role strings, never null
     */
    private List<String> extractRoles(Map<String, String> userProfile) {
        String rolesStr = userProfile.get(Constants.ROLES);
        return StringUtils.isNotBlank(rolesStr) ? List.of(rolesStr.split(",")) : Collections.emptyList();
    }

    /**
     * Returns true when the plan's current status is RETIRE, setting a 400 error on the response.
     *
     * @param existingCbPlan existing CB Plan record from Cassandra
     * @param cbPlanId       plan ID, used in the error message
     * @param response       API response object, populated with a 400 on failure
     * @return true if already retired, false otherwise
     */
    private boolean isPlanAlreadyRetired(Map<String, Object> existingCbPlan, String cbPlanId, ApiResponse response) {
        String status = (String) existingCbPlan.get(Constants.STATUS);
        if (Constants.CB_RETIRE.equalsIgnoreCase(status)) {
            log.warn("CbPlanServiceV4Impl.isPlanAlreadyRetired: CB Plan {} is already retired", cbPlanId);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(String.format(Constants.ERR_CB_PLAN_ALREADY_RETIRED, cbPlanId));
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return true;
        }
        return false;
    }

    /**
     * Executes the retire flow: prepares the update payload, writes to Cassandra with an
     * ES commit lambda and an ES rollback lambda, then delegates to success or failure handlers.
     *
     * @param cbPlanId       plan ID to retire
     * @param comment        optional retirement comment
     * @param userId         user performing the retirement
     * @param existingCbPlan current plan data used for ES document preparation and lookup cleanup
     * @param response       API response object, populated with the outcome
     */
    private void executeRetirePlan(String cbPlanId, String comment, String userId,
                                   Map<String, Object> existingCbPlan, ApiResponse response) {
        Map<String, Object> updateData = dataTransformService.prepareArchiveUpdate(comment, userId);
        Map<String, Object> sanitizedForUpdate = buildRetireEsDocument(cbPlanId, existingCbPlan, updateData);
        Map<String, Object> sanitizedExisting = elasticSearchService.sanitizeForElastic(new HashMap<>(existingCbPlan));
        normalizeContentListForEs(sanitizedExisting);
        Map<String, Object> resp = cassandraOperation.updateRecord(
                serverProperties.getCbPlanV4Keyspace(),
                serverProperties.getCbPlanV4PlanTable(),
                updateData,
                Map.of(Constants.PLAN_ID, cbPlanId),
                () -> Objects.nonNull(esUtilService.updateDocument(serverProperties.getCpPlanIndex(),
                        Constants.INDEX_TYPE, cbPlanId, sanitizedForUpdate, serverProperties.getElasticCbPlanJsonPath())),
                () -> rollbackRetireEsDocument(cbPlanId, sanitizedExisting));
        if (Constants.SUCCESS.equals(resp.get(Constants.RESPONSE))) {
            onRetireSuccess(cbPlanId, existingCbPlan, response);
        } else {
            onRetireFailure(cbPlanId, resp, response);
        }
    }

    /**
     * Builds the Elasticsearch document for a retired plan by merging the existing plan,
     * the archive update fields, and forcing status to RETIRE. Sanitizes and normalizes
     * the contentList for ES nested-type mapping.
     *
     * @param cbPlanId       plan ID
     * @param existingCbPlan current plan data
     * @param updateData     archive fields (status, updatedBy, updatedAt, comment)
     * @return sanitized ES document ready for indexing
     */
    private Map<String, Object> buildRetireEsDocument(String cbPlanId, Map<String, Object> existingCbPlan,
                                                      Map<String, Object> updateData) {
        Map<String, Object> esDoc = new HashMap<>(existingCbPlan);
        esDoc.putAll(updateData);
        esDoc.put(Constants.ID, cbPlanId);
        esDoc.put(Constants.STATUS, Constants.CB_RETIRE);
        Map<String, Object> sanitized = elasticSearchService.sanitizeForElastic(esDoc);
        normalizeContentListForEs(sanitized);
        return sanitized;
    }

    /**
     * Best-effort ES rollback invoked when the Cassandra commit fails during retire.
     * Logs a divergence alert if the rollback itself also fails, requiring manual reconciliation.
     *
     * @param cbPlanId         plan ID
     * @param sanitizedExisting pre-retire ES document to restore
     */
    private void rollbackRetireEsDocument(String cbPlanId, Map<String, Object> sanitizedExisting) {
        if (Objects.isNull(esUtilService.updateDocument(serverProperties.getCpPlanIndex(),
                Constants.INDEX_TYPE, cbPlanId, sanitizedExisting, serverProperties.getElasticCbPlanJsonPath()))) {
            log.error("ES_CASSANDRA_DIVERGENCE: ES rollback failed for cbPlanId={} — manual reconciliation required", cbPlanId);
        }
    }

    /**
     * Handles post-retire cleanup after a successful Cassandra commit: removes plan references
     * from content lookup and deactivates org lookup entries, then sets the success result.
     *
     * @param cbPlanId       retired plan ID
     * @param existingCbPlan pre-retire plan data used for lookup cleanup
     * @param response       API response object, populated with the success result
     */
    private void onRetireSuccess(String cbPlanId, Map<String, Object> existingCbPlan, ApiResponse response) {
        String planYear = (String) existingCbPlan.get(Constants.PLAN_YEAR);
        contentLookupService.removeFromContentLookup(cbPlanId, existingCbPlan);
        orgLookupService.deactivateOrgLookupEntries(cbPlanId, planYear, existingCbPlan, response);
        bumpVersionsForPlanRecord(existingCbPlan);
        if (Constants.SUCCESS.equalsIgnoreCase(response.getParams().getStatus())
                || Objects.isNull(response.getParams().getStatus())) {
            response.getResult().put(Constants.STATUS, Constants.UPDATED);
            response.getResult().put(Constants.MESSAGE, "Archived cbPlan for cbPlanId: " + cbPlanId);
        }
    }

    /**
     * Sets a 400 failed response when the Cassandra retire update does not return SUCCESS.
     *
     * @param cbPlanId plan ID, appended to the error message for traceability
     * @param resp     Cassandra operation response containing the error message
     * @param response API response object to populate
     */
    private void onRetireFailure(String cbPlanId, Map<String, Object> resp, ApiResponse response) {
        response.getParams().setStatus(Constants.FAILED);
        response.getParams().setErr(String.format("%s for cbPlanId: %s", resp.get(Constants.ERROR_MESSAGE), cbPlanId));
        response.setResponseCode(HttpStatus.BAD_REQUEST);
    }

    /**
     * Normalizes the contentList field in an ES document for nested-type mapping.
     * V4 items are JSON strings that are deserialized to Map objects; V3 plain IDs are
     * wrapped as {@code {identifier, mandatory:false}}. No-op when contentList is absent,
     * empty, or already contains non-String items.
     *
     * @param esDocument ES document to normalize in place
     */
    private void normalizeContentListForEs(Map<String, Object> esDocument) {
        if (!(esDocument.get(Constants.CONTENT_LIST) instanceof List<?> raw)) {
            return;
        }
        if (CollectionUtils.isEmpty(raw) || !(raw.get(0) instanceof String)) {
            return;
        }
        List<Map<String, Object>> normalized = new ArrayList<>();
        for (Object item : raw) {
            try {
                Object parsed = mapper.readValue((String) item, Object.class);
                if (parsed instanceof Map) {
                    normalized.add((Map<String, Object>) parsed);
                    continue;
                }
            } catch (JsonProcessingException e) {
                log.debug("normalizeContentListForEs: plain ID item, wrapping - item={}", item);
            }
            normalized.add(Map.of(Constants.IDENTIFIER, item, Constants.MANDATORY, false));
        }
        esDocument.put(Constants.CONTENT_LIST, normalized);
    }

    /**
     * Extracts and validates the CB Plan ID from the request data map.
     * Sets {@code ERR_CB_PLAN_ID_MISSING} on the response and returns null when absent or blank.
     *
     * @param requestData flattened request body map
     * @param response    API response object, populated with a 400 on failure
     * @return CB Plan ID, or null when missing
     */
    private String extractPlanIdFromRequest(Map<String, Object> requestData, ApiResponse response) {
        Object planIdObj = requestData.get(Constants.ID);
        if (Objects.isNull(planIdObj)) {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.ERR_CB_PLAN_ID_MISSING);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return null;
        }
        String cbPlanId = planIdObj.toString();
        if (StringUtils.isBlank(cbPlanId)) {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.ERR_CB_PLAN_ID_MISSING);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return null;
        }
        return cbPlanId;
    }

    /**
     * Fires an async sync of the linked content node's {@code trainingPlan_v2} after a
     * successful publish. Only fires when {@code contentList} was staged in draftData
     * (i.e., it actually changed in this publish cycle).
     * Skips when the plan has no {@code caLinkedId} or contentList did not change.
     *
     * @param updatedRequest applied publish update map (contains contentList only when changed)
     * @param existingCbPlan pre-publish plan record
     */
    private void syncContentNodeAfterPublish(Map<String, Object> updatedRequest,
                                             Map<String, Object> existingCbPlan) {
        String caLinkedId = (String) existingCbPlan.get(Constants.CA_LINKED_ID_DB);
        if (StringUtils.isBlank(caLinkedId) || !updatedRequest.containsKey(Constants.CONTENT_LIST)) {
            return;
        }
        List<String> contentList = (List<String>) updatedRequest.get(Constants.CONTENT_LIST);
        contentSyncService.syncContentNodeTrainingPlan(caLinkedId, contentList);
    }

    /**
     * Updates {@code calinkedid} on the CB Plan in Cassandra and syncs the change to ElasticSearch.
     * Invalidates the per-plan Caffeine cache entry and bumps the publish-version counters of every
     * scope the plan targets, which makes all dependent per-user dictionary entries stale at once
     * (see {@link CbPlanVersionMgr}). {@code orgIdList} is now used for logging only.
     *
     * @param cbPlanId   CB Plan ID to update
     * @param caLinkedId CA content identifier to set, or {@code null} to clear the link
     * @param updatedBy  actor recorded in the {@code updatedBy} column (use {@code Constants.SYSTEM_USER} for consumer-driven updates)
     * @param orgIdList  orgIdList from the CB Plan record; {@code orgIdList[0]} is the owning org used to scope Redis invalidation
     * @return {@code true} when Cassandra and ElasticSearch were updated successfully; {@code false} on Cassandra failure
     */
    @Override
    public boolean updateCaLinkedIdV2(String cbPlanId, String caLinkedId, String updatedBy,
                                      List<String> orgIdList) {
        Map<String, Object> updateMap = new HashMap<>();
        updateMap.put(Constants.CA_LINKED_ID_DB, caLinkedId);
        updateMap.put(Constants.UPDATED_BY, updatedBy);
        updateMap.put(Constants.UPDATED_AT, Instant.now());
        Map<String, Object> resp = cassandraOperation.updateRecord(
                serverProperties.getCbPlanV4Keyspace(),
                serverProperties.getCbPlanV4PlanTable(),
                updateMap,
                Map.of(Constants.PLAN_ID, cbPlanId));
        if (!Constants.SUCCESS.equals(resp.get(Constants.RESPONSE))) {
            log.error("CbPlanServiceV4Impl.updateCaLinkedIdV2: Cassandra update failed - cbPlanId={}, caLinkedId={}",
                    cbPlanId, caLinkedId);
            return false;
        }
        elasticSearchService.updateElasticSearchForPlan(cbPlanId, updateMap);
        cbPlanCacheMgrV4.invalidatePlan(cbPlanId);
        bumpVersionsForPlanId(cbPlanId);
        String orgId = CollectionUtils.isNotEmpty(orgIdList) ? (String) orgIdList.get(0) : null;
        log.info("CbPlanServiceV4Impl.updateCaLinkedIdV2: Updated - cbPlanId={}, caLinkedId={}, updatedBy={}, orgId={}",
                cbPlanId, caLinkedId, updatedBy, orgId);
        return true;
    }

    private void addCaLinkedWarningIfApplicable(Map<String, Object> existingCbPlan, ApiResponse response) {
        String caLinkedId = (String) existingCbPlan.get(Constants.CA_LINKED_ID_DB);
        if (Constants.UPDATED.equals(response.getResult().get(Constants.STATUS)) && StringUtils.isNotBlank(caLinkedId)) {
            response.getResult().put(Constants.WARNING, serverProperties.getCbPlanV4CaLinkedRetireWarning());
        }
    }

    /**
     * Creates a CB Plan through the AI CBP admin flow using V4 logic.
     * targetedOrganisation from the request body becomes the effective org;
     * planType is forced to AICBP before delegating to the V4 create flow.
     *
     * @param request   the API request containing CB Plan details and targetedOrganisation
     * @param authToken the authentication token
     * @return ApiResponse containing the created plan ID and status
     */
    @Override
    public ApiResponse createCbPlanByAdmin(ApiRequest request, String authToken) {
        String targetedOrganisation = extractTargetedOrganisation(request);
        if (StringUtils.isBlank(targetedOrganisation)) {
            log.warn("CbPlanServiceV4Impl.createCbPlanByAdmin: {}", Constants.ERR_TARGETED_ORGANISATION_REQUIRED);
            ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CB_PLAN_V4_AICBP_CREATE);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.ERR_TARGETED_ORGANISATION_REQUIRED);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return response;
        }
        Map<String, Object> rawRequest = (Map<String, Object>) request.getRequest();
        rawRequest.put(Constants.ORG_ID_LIST, List.of(targetedOrganisation));
        rawRequest.put(Constants.PLAN_TYPE, Constants.PLAN_TYPE_AI_CBP);
        log.info("CbPlanServiceV4Impl.createCbPlanByAdmin: Creating AI CBP plan for targetedOrganisation={}", targetedOrganisation);
        return createCbPlan(request,targetedOrganisation, authToken);
    }

    /**
     * Publishes a CB Plan through the AI CBP admin flow using V4 logic.
     * Delegates to publishCbPlan, which requires AICBP_ADMIN in the token and uses
     * targetedOrganisation from the request body as the effective org.
     *
     * @param request   the API request containing CB Plan ID, comment and targetedOrganisation
     * @param authToken the authentication token
     * @return ApiResponse containing the publish status
     */
    @Override
    public ApiResponse publishCbPlanByAdmin(ApiRequest request, String authToken) {
        String targetedOrganisation = extractTargetedOrganisation(request);
        if (StringUtils.isBlank(targetedOrganisation)) {
            log.warn("CbPlanServiceV4Impl.publishCbPlanByAdmin: {}", Constants.ERR_TARGETED_ORGANISATION_REQUIRED);
            ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CB_PLAN_V4_AICBP_PUBLISH);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.ERR_TARGETED_ORGANISATION_REQUIRED);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return response;
        }
        log.info("CbPlanServiceV4Impl.publishCbPlanByAdmin: Publishing AI CBP plan for targetedOrganisation={}", targetedOrganisation);
        return publishCbPlan(request, authToken);
    }

    /**
     * Reads the targeted organisation from the request body.
     *
     * @param request the API request
     * @return targeted organisation ID, or null when absent
     */
    private String extractTargetedOrganisation(ApiRequest request) {
        Map<String, Object> rawRequest = (Map<String, Object>) request.getRequest();
        if (MapUtils.isEmpty(rawRequest)) {
            return null;
        }
        Object value = rawRequest.get(Constants.TARGETED_ORGANISATION);
        return Objects.nonNull(value) ? String.valueOf(value) : null;
    }

    /**
     * Invalidates the {@link CbPlanCacheMgrV4} entries after a publish. Whether the call is
     * fire-and-forget or blocking is controlled by {@code cbplan.v4.cache.invalidate.async}
     * (default: {@code true}), mirroring {@link CbPlanContentSyncServiceV4Impl#syncContentNodeTrainingPlan}.
     *
     * @param cbPlanId       CB Plan ID
     * @param planYear       plan year
     * @param newOrgScope    org scope being applied by this publish
     * @param updatedRequest applied publish update, including the org/ministry diff sets
     * @param existingCbPlan pre-publish plan record, used for the previous org scope
     */
    private void triggerDictionaryCacheInvalidation(String cbPlanId, String planYear, String newOrgScope,
                                                    Map<String, Object> updatedRequest, Map<String, Object> existingCbPlan) {
        if (serverProperties.isCbPlanV4CacheInvalidateAsync()) {
            CompletableFuture.runAsync(() ->
                            invalidateDictionaryCaches(cbPlanId, planYear, newOrgScope, updatedRequest, existingCbPlan))
                    .exceptionally(e -> {
                        log.error("triggerDictionaryCacheInvalidation: Async cache invalidation failed - cbPlanId={}", cbPlanId, e);
                        return null;
                    });
        } else {
            invalidateDictionaryCaches(cbPlanId, planYear, newOrgScope, updatedRequest, existingCbPlan);
        }
    }

    /**
     * Evicts the {@link CbPlanCacheMgrV4} entries made stale by this publish: the plan's own
     * cached row, the org-scope lookup list for every root org gained or lost (or the all-org
     * list, if either the new or previous org scope is ALL), and the ministry/state lookup list
     * for every ministryOrStateId gained or lost. Called unconditionally so a republish that
     * narrows or widens scope evicts both the old and new membership, not just the new one.
     * The org/ministry diff sets are read back from {@code updatedRequest} (populated earlier
     * in {@link #executePublishTransaction}) to keep the parameter count within Sonar's limit.
     *
     * @param cbPlanId       CB Plan ID
     * @param planYear       plan year
     * @param newOrgScope    org scope being applied by this publish
     * @param updatedRequest applied publish update, including the org/ministry diff sets
     * @param existingCbPlan pre-publish plan record, used for the previous org scope
     */
    private void invalidateDictionaryCaches(String cbPlanId, String planYear, String newOrgScope,
                                            Map<String, Object> updatedRequest, Map<String, Object> existingCbPlan) {
        String previousOrgScope = (String) existingCbPlan.get(Constants.ORG_SCOPE);
        Set<String> newRootOrgIds = (Set<String>) updatedRequest.get(Constants.NEW_ROOT_ORG_IDS);
        Set<String> existingRootOrgIds = (Set<String>) updatedRequest.get(Constants.EXISTING_ROOT_ORG_IDS);
        Set<String> newMinistryOrStateIds = (Set<String>) updatedRequest.get(Constants.NEW_MINISTRY_OR_STATE_IDS);
        Set<String> existingMinistryOrStateIds = (Set<String>) updatedRequest.get(Constants.EXISTING_MINISTRY_OR_STATE_IDS);
        cbPlanCacheMgrV4.invalidatePlan(cbPlanId);
        if (Constants.ALL.equalsIgnoreCase(newOrgScope) || Constants.ALL.equalsIgnoreCase(previousOrgScope)) {
            cbPlanCacheMgrV4.invalidateAllOrgLookup(planYear);
        }
        Set<String> affectedOrgIds = new HashSet<>();
        if (CollectionUtils.isNotEmpty(newRootOrgIds)) {
            affectedOrgIds.addAll(newRootOrgIds);
        }
        if (CollectionUtils.isNotEmpty(existingRootOrgIds)) {
            affectedOrgIds.addAll(existingRootOrgIds);
        }
        affectedOrgIds.forEach(orgId -> cbPlanCacheMgrV4.invalidateOrgLookup(orgId, planYear));
        Set<String> affectedMinistryIds = new HashSet<>();
        if (CollectionUtils.isNotEmpty(newMinistryOrStateIds)) {
            affectedMinistryIds.addAll(newMinistryOrStateIds);
        }
        if (CollectionUtils.isNotEmpty(existingMinistryOrStateIds)) {
            affectedMinistryIds.addAll(existingMinistryOrStateIds);
        }
        affectedMinistryIds.forEach(id -> cbPlanCacheMgrV4.invalidateMinistryLookup(id, planYear));
        boolean allScopeInvolved = Constants.ALL.equalsIgnoreCase(newOrgScope)
                || Constants.ALL.equalsIgnoreCase(previousOrgScope);
        versionMgr.bump(affectedOrgIds, affectedMinistryIds, allScopeInvolved, planYear);
        log.info("CbPlanServiceV4Impl.invalidateDictionaryCaches: cbPlanId={}, planYear={}, orgCount={}, ministryCount={}",
                cbPlanId, planYear, affectedOrgIds.size(), affectedMinistryIds.size());
    }

    /**
     * Bumps the publish-version counters for every scope a plan targets (its root orgs and
     * ministry/state IDs from contextData, plus the ALL scope when {@code orgScope} is ALL), so
     * per-user dictionary entries and other pods' Caffeine lists that include this plan are
     * rebuilt on their next read. Used for changes that alter a LIVE plan without going through
     * the publish transaction (retire, caLinkedId sync).
     *
     * @param plan full CB Plan record from Cassandra
     */
    private void bumpVersionsForPlanRecord(Map<String, Object> plan) {
        if (MapUtils.isEmpty(plan)) {
            return;
        }
        String planYear = (String) plan.get(Constants.PLAN_YEAR);
        String orgScope = (String) plan.get(Constants.ORG_SCOPE);
        Set<String> rootOrgIds = orgLookupService.resolveRootOrgIdsFromUserGroups(plan);
        Set<String> ministryOrStateIds = orgLookupService.resolveMinistryOrStateIdsFromUserGroups(plan);
        versionMgr.bump(rootOrgIds, ministryOrStateIds, Constants.ALL.equalsIgnoreCase(orgScope), planYear);
    }

    /**
     * Reads the plan record by ID and delegates to {@link #bumpVersionsForPlanRecord(Map)}.
     * A plan that cannot be read is logged and skipped; the affected entries then expire by TTL.
     *
     * @param cbPlanId CB Plan ID
     */
    private void bumpVersionsForPlanId(String cbPlanId) {
        try {
            List<Map<String, Object>> plans = cassandraOperation.getRecordsByProperties(
                    serverProperties.getCbPlanV4Keyspace(), serverProperties.getCbPlanV4PlanTable(),
                    Map.of(Constants.PLAN_ID, cbPlanId), null, serverProperties.getCassandraQueryLimitPrimaryKey());
            if (CollectionUtils.isEmpty(plans)) {
                log.warn("CbPlanServiceV4Impl.bumpVersionsForPlanId: CB Plan not found, skipping version bump - cbPlanId={}",
                        cbPlanId);
                return;
            }
            bumpVersionsForPlanRecord(plans.get(0));
        } catch (Exception e) {
            log.error("CbPlanServiceV4Impl.bumpVersionsForPlanId: Failed - cbPlanId={}", cbPlanId, e);
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public ApiResponse getCBPlanCourseListForUser(String userId, String userOrgId) {
        return lookupService.getCBPlanCourseListForUser(userId, userOrgId);
    }

    /**
     * Routing guard for {@link #getCBPlanDictionaryForUser(ApiRequest, String)}: true when the
     * request body carries a non-blank String value for either previousRootOrgId or
     * previousDesignation. A non-String value (e.g. a number) is treated as absent and routes to
     * the standard dictionary path.
     *
     * @param request the API request to inspect
     * @return true when either previous-posting field is present as a non-blank String
     */
    private boolean hasPreviousPostingFields(ApiRequest request) {
        if (!(request.getRequest() instanceof Map<?, ?> requestMap)) {
            return false;
        }
        return isNonBlankString(requestMap.get(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID))
                || isNonBlankString(requestMap.get(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION));
    }

    /**
     * Checks whether the given value is a String with non-blank content.
     *
     * @param value raw request field value
     * @return true when value is a String and not blank
     */
    private boolean isNonBlankString(Object value) {
        return value instanceof String str && StringUtils.isNotBlank(str);
    }

    /**
     * Checks that every course in the request's contentList is valid and Live before the plan is saved.
     * Each course is checked on its own, so one plan may contain both {@code do_} and {@code ext_} courses.
     * Status is read through the existing Redis-first content lookup
     * ({@link CbPlanContentLookupServiceV4Impl#getContentMetadata(String)}), which reads Redis and, on a miss,
     * calls the content service for {@code do_} ids and CIOS for {@code ext_} ids. Must run before serializeContentListInRequest, while contentList still
     * holds objects or plain identifiers rather than serialized JSON strings. Never throws.
     *
     * @param request  the incoming create/update request
     * @param response API response, populated with a 400 error when the content is rejected
     * @return true when the content is rejected; false when every course is Live or the list is empty
     */
    private boolean hasInvalidContent(ApiRequest request, ApiResponse response) {
        List<?> items = extractContentItems(request);
        if (CollectionUtils.isEmpty(items)) {
            return false;
        }
        if (hasMixedItemTypes(items)) {
            return rejectContent(response, Constants.ERR_CONTENT_LIST_ITEM_TYPE_MISMATCH);
        }
        List<String> contentIds = items.stream().map(this::toContentId).distinct().toList();
        String idError = findContentIdError(contentIds);
        if (StringUtils.isNotBlank(idError)) {
            return rejectContent(response, idError);
        }
        return hasNonLiveContent(contentIds, response);
    }

    /**
     * Extracts the raw contentList items from the request body.
     *
     * @param request the incoming request
     * @return the contentList items, or an empty list when the body or the list is absent
     */
    private List<?> extractContentItems(ApiRequest request) {
        if (Objects.isNull(request) || !(request.getRequest() instanceof Map<?, ?> body)) {
            return Collections.emptyList();
        }
        Object raw = body.get(Constants.CONTENT_LIST);
        return raw instanceof List<?> items ? items : Collections.emptyList();
    }

    /**
     * Checks how the items are written, not which kind of course they are: every item must be a course object
     * ({@code {"identifier":"do_1",...}}) or every item a plain identifier string ({@code "do_1"}). A list may
     * freely combine {@code do_} and {@code ext_} courses; each one is checked against its own system.
     *
     * @param items contentList items
     * @return true when objects and plain strings (or other values) are combined in one list
     */
    private boolean hasMixedItemTypes(List<?> items) {
        return !(items.stream().allMatch(String.class::isInstance) || items.stream().allMatch(Map.class::isInstance));
    }

    /**
     * Returns the identifier of a contentList item: the {@code identifier} field of an object,
     * or the item itself when it is a plain identifier.
     *
     * @param item contentList item, already known to be a Map or a String
     * @return the identifier, or null when an object has none
     */
    private String toContentId(Object item) {
        return item instanceof Map<?, ?> map ? MapUtils.getString(map, Constants.IDENTIFIER) : (String) item;
    }

    /**
     * Finds the first invalid identifier: blank, or not starting with a known prefix.
     *
     * @param contentIds identifiers to check
     * @return the error message for the first invalid identifier, or null when all are valid
     */
    private String findContentIdError(List<String> contentIds) {
        for (String contentId : contentIds) {
            if (StringUtils.isBlank(contentId)) {
                return Constants.ERR_CONTENT_ID_REQUIRED;
            }
            if (hasUnknownContentPrefix(contentId)) {
                return Constants.ERR_CONTENT_INVALID_IDENTIFIER + contentId;
            }
        }
        return null;
    }

    /**
     * An identifier is unknown unless it starts with {@code do_} or {@code ext_} and has characters after the prefix.
     *
     * @param contentId content identifier
     * @return true when the identifier has no known prefix
     */
    private boolean hasUnknownContentPrefix(String contentId) {
        return Constants.CONTENT_ID_PREFIXES.stream()
                .noneMatch(prefix -> contentId.startsWith(prefix) && contentId.length() > prefix.length());
    }

    /**
     * Reads the status of every course and rejects the request when any is not Live or could not be verified,
     * reporting all offending identifiers in one response.
     *
     * @param contentIds distinct identifiers to check
     * @param response   API response, populated with a 400 error when the content is rejected
     * @return true when any course is not Live or could not be verified
     */
    private boolean hasNonLiveContent(List<String> contentIds, ApiResponse response) {
        List<String> notLive = new ArrayList<>();
        List<String> unverifiable = new ArrayList<>();
        for (String contentId : contentIds) {
            String status = readContentStatus(contentId);
            if (StringUtils.isBlank(status)) {
                unverifiable.add(contentId);
            } else if (!Constants.LIVE.equalsIgnoreCase(status)) {
                notLive.add(contentId);
            }
        }
        if (CollectionUtils.isEmpty(notLive) && CollectionUtils.isEmpty(unverifiable)) {
            return false;
        }
        log.warn("CbPlanServiceV4Impl.hasNonLiveContent: notLive={}, unverifiable={}", notLive, unverifiable);
        return rejectContent(response, buildContentStatusError(notLive, unverifiable));
    }

    /**
     * Reads the status of one course through the existing Redis-first content lookup.
     *
     * @param contentId content identifier
     * @return the content status, or null when it could not be read
     */
    private String readContentStatus(String contentId) {
        try {
            return MapUtils.getString(contentLookupService.getContentMetadata(contentId), Constants.STATUS);
        } catch (JsonProcessingException e) {
            log.error("CbPlanServiceV4Impl.readContentStatus: failed to read contentId={}", contentId, e);
            return null;
        }
    }

    /**
     * Builds the error message, listing not-Live and unverifiable identifiers under their own labels.
     *
     * @param notLive      identifiers whose status is not Live
     * @param unverifiable identifiers whose status could not be read
     * @return the combined error message
     */
    private String buildContentStatusError(List<String> notLive, List<String> unverifiable) {
        List<String> parts = new ArrayList<>();
        if (CollectionUtils.isNotEmpty(notLive)) {
            parts.add(Constants.ERR_CONTENT_NOT_LIVE + notLive);
        }
        if (CollectionUtils.isNotEmpty(unverifiable)) {
            parts.add(Constants.ERR_CONTENT_NOT_VERIFIABLE + unverifiable);
        }
        return String.join(" ", parts);
    }

    /**
     * Sets a 400 BAD_REQUEST failure on the response.
     *
     * @param response     API response to populate
     * @param errorMessage the error message
     * @return always true (content rejected), so callers can return it directly
     */
    private boolean rejectContent(ApiResponse response, String errorMessage) {
        response.getParams().setStatus(Constants.FAILED);
        response.getParams().setErr(errorMessage);
        response.setResponseCode(HttpStatus.BAD_REQUEST);
        return true;
    }
}
