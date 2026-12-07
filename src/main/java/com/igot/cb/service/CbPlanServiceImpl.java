package com.igot.cb.service;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.igot.cb.user.UserUtilityService;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import com.datastax.oss.driver.api.core.uuid.Uuids;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.igot.cb.cassandra.CassandraOperation;
import com.igot.cb.cassandra.exceptions.CustomException;
import com.igot.cb.elasticsearch.dto.SearchCriteria;
import com.igot.cb.elasticsearch.dto.SearchResult;
import com.igot.cb.elasticsearch.service.EsUtilService;
import com.igot.cb.model.ApiRequest;
import com.igot.cb.model.ApiRespParam;
import com.igot.cb.model.ApiResponse;
import com.igot.cb.model.CbPlanDto;
import com.igot.cb.util.AccessTokenValidator;
import com.igot.cb.util.CbExtServerProperties;
import com.igot.cb.util.Constants;
import com.igot.cb.util.ProjectUtil;
import com.igot.cb.util.RequestValidator;

import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
public class CbPlanServiceImpl {

    private static final String PLAN_ID_COLUMN = "planid";
    private static final String FAILED_TO_CREATE_CB_PLAN_MSG = "Failed to Create CB Plan for OrgId: ";
    private static final String CB_PLAN_NOT_FOUND_MSG = "cbPlan is not found for id: ";
    private static final String FOR_CB_PLAN_ID_MSG = "for cbPlanId: ";

    private final AccessTokenValidator accessTokenValidator;

    // Configure a dedicated ObjectMapper with JavaTimeModule so Instant and other Java 8 date/time types serialize as ISO-8601
    private final ObjectMapper mapper = new ObjectMapper()
        .registerModule(new JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private final CassandraOperation cassandraOperation;

    private final CbExtServerProperties serverProperties;

    private final UserAndOrgServiceImpl userAndOrgService;

    private final ContentInfoServiceImpl contentService;

    private final EsUtilService esUtilService;

    private final RequestValidator requestValidator;


    public CbPlanServiceImpl(AccessTokenValidator accessTokenValidator, CassandraOperation cassandraOperation,
            CbExtServerProperties serverProperties, UserAndOrgServiceImpl userAndOrgService,
            ContentInfoServiceImpl contentService, EsUtilService esUtilService, RequestValidator requestValidator) {
        this.accessTokenValidator = accessTokenValidator;
        this.cassandraOperation = cassandraOperation;
        this.serverProperties = serverProperties;
        this.userAndOrgService = userAndOrgService;
        this.contentService = contentService;
        this.requestValidator = requestValidator;
        this.esUtilService = esUtilService;
    }

    public ApiResponse createCbPlan(ApiRequest request, String userOrgId, String authUserToken) {
        return createCbPlan(request, userOrgId, authUserToken, false);
    }

    /**
     * Admin (aicbp) entry point for create. targetedOrganisation is required here; its value is
     * assigned to orgIdList and forwarded as userOrgId into the existing createCbPlan, with isAdmin=true
     * only to skip the "criteria doesn't match logged-in user's orgId" check (there's no logged-in
     * user's orgId to match against for an admin request - the whole point is to target another org).
     */
    @SuppressWarnings("unchecked")
    public ApiResponse createCbPlanByAdmin(ApiRequest request, String authUserToken) {
        String targetedOrganisation = extractTargetedOrganisation(request);
        if (StringUtils.isBlank(targetedOrganisation)) {
            ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CB_PLAN_CREATE);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr("targetedOrganisation is required");
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return response;
        }
        ((Map<String, Object>) request.getRequest()).put(Constants.ORG_ID_LIST, List.of(targetedOrganisation));
        return createCbPlan(request, targetedOrganisation, authUserToken, true);
    }

    /**
     * @param isAdmin when true, skips the check that the criteria's ROOT_ORG_ID/targetedOrganisation
     *                matches the logged-in user's orgId (userOrgId is still used as-is otherwise).
     */
    public ApiResponse createCbPlan(ApiRequest request, String userOrgId, String authUserToken, boolean isAdmin) {
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CB_PLAN_CREATE);
        try {
            String userId = accessTokenValidator.fetchUserIdFromAccessToken(authUserToken, response);
            if (StringUtils.isEmpty(userId)) {
                return response;
            }

            String rootOrgId = getRootOrgFromUser(userId, response);
            if (Constants.FAILED.equalsIgnoreCase(response.getParams().getStatus())) {
                return response;
            }

            boolean isCCA = getCCAFromOrg(rootOrgId, response);
            if (Constants.FAILED.equalsIgnoreCase(response.getParams().getStatus())) {
                return response;
            }

            List<String> validations = requestValidator.validateCbPlanCreateRequest(request, isCCA, userOrgId, isAdmin);
            if (CollectionUtils.isNotEmpty(validations)) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(mapper.writeValueAsString(validations));
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }
            insertCbPlanAndRespond(request, userId, userOrgId, response);
        } catch (Exception e) {
            log.error(FAILED_TO_CREATE_CB_PLAN_MSG + userOrgId, e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(e.getMessage());
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
        return response;
    }

    @SuppressWarnings("unchecked")
    private void insertCbPlanAndRespond(ApiRequest request, String userId, String userOrgId, ApiResponse response) {
        try {
            Map<String, Object> requestMap = prepareCbPlanForInsert((Map<String, Object>) request.getRequest(),
                    userId);

            ApiResponse resp = (ApiResponse) cassandraOperation.insertRecord(Constants.KEYSPACE_SUNBIRD,
                    Constants.TABLE_CB_PLAN_V2, requestMap);
            if (Constants.SUCCESS.equals(resp.get(Constants.RESPONSE))) {
                String planId = String.valueOf(requestMap.get(Constants.PLAN_ID));
                requestMap.put(Constants.ID, planId);
                List<String> contentIds =
                        (List<String>) requestMap.get(Constants.CONTENT_LIST);
                if (CollectionUtils.isNotEmpty(contentIds)) {
                    upsertCbPlanContentLookup(planId, contentIds);
                }
                requestMap.put(Constants.ID, String.valueOf(requestMap.get(Constants.PLAN_ID)));
                Map<String, Object> sanitizedMap = sanitizeForElastic(requestMap);
                esUtilService.addDocument(serverProperties.getCpPlanIndex(), Constants.INDEX_TYPE,
                        String.valueOf(requestMap.get(Constants.PLAN_ID)),
                        sanitizedMap, serverProperties.getElasticCbPlanJsonPath());
                response.getResult().put(Constants.ID, String.valueOf(requestMap.get(Constants.PLAN_ID)));
                response.getResult().put(Constants.STATUS, Constants.CREATED);
            } else {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(FAILED_TO_CREATE_CB_PLAN_MSG + userOrgId + " message: "
                        + resp.getParams().getErr());
                response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
            }
        } catch (JsonProcessingException e) {
            log.error(FAILED_TO_CREATE_CB_PLAN_MSG + userOrgId, e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(e.getMessage());
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }

    public ApiResponse updateCbPlan(ApiRequest request, String userOrgId, String token, List<String> userRoles) {
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CB_PLAN_UPDATE);
        try {
            String userId = accessTokenValidator.fetchUserIdFromAccessToken(token, response);
            if (StringUtils.isEmpty(userId)) {
                return response;
            }
            Map<String, Object> updatedCbPlan = (Map<String, Object>) request.getRequest();
            String cbPlanId = (String) updatedCbPlan.get(Constants.ID);
            if (StringUtils.isBlank(cbPlanId)) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr("Required Param id is missing");
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }

            List<Map<String, Object>> cbPlanMapInfo = cassandraOperation.getRecordsByProperties(
                    Constants.KEYSPACE_SUNBIRD, Constants.TABLE_CB_PLAN_V2, Map.of(Constants.PLAN_ID, cbPlanId), null,
                    null);
            Map<String, Object> existingCbPlan = cbPlanMapInfo.get(0);
            if (MapUtils.isEmpty(existingCbPlan)) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(CB_PLAN_NOT_FOUND_MSG + cbPlanId);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }

            if (!isAuthorizedToUpdateCbPlan(userId, existingCbPlan, userRoles)) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr("Not Authorized to update cbp Plan");
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }

            String rootOrgId = getRootOrgFromUser(userId, response);
            if (Constants.FAILED.equalsIgnoreCase(response.getParams().getStatus())) {
                return response;
            }

            boolean isCCA = getCCAFromOrg(rootOrgId, response);
            if (Constants.FAILED.equalsIgnoreCase(response.getParams().getStatus())) {
                return response;
            }

            String existingPlanStatus = (String) existingCbPlan.get(Constants.STATUS);
            if (Constants.LIVE.equalsIgnoreCase(existingPlanStatus)) {
                // Any changes to live cb plan will make it to draft status
                // Nothing else can be changed
                // Verify only allowed fields are being changed
                handleUpdateOfLiveCbPlan(response, updatedCbPlan, existingCbPlan, userId, rootOrgId, isCCA);
            } else if (Constants.DRAFT.equalsIgnoreCase(existingPlanStatus)) {
                handleUpdateOfDraftCbPlan(new DraftCbPlanUpdateContext(request, isCCA, userOrgId, updatedCbPlan,
                        existingCbPlan, cbPlanId, userId), response);
            }

            return response;

        } catch (Exception e) {
            log.error("Failed to Update CB Plan for OrgId: " + userOrgId, e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(e.getMessage());
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }

        return response;
    }

    private boolean isAuthorizedToUpdateCbPlan(String userId, Map<String, Object> existingCbPlan,
            List<String> userRoles) {
        if (userId.equals(existingCbPlan.get(Constants.CREATED_BY))) {
            return true;
        }
        if (CollectionUtils.isEmpty(userRoles)) {
            return false;
        }
        return serverProperties.getCbPlanUpdatePublishAuthorizedRoles().stream().anyMatch(userRoles::contains);
    }

    private record DraftCbPlanUpdateContext(ApiRequest request, boolean isCCA, String userOrgId,
            Map<String, Object> updatedCbPlan, Map<String, Object> existingCbPlan, String cbPlanId, String userId) {}

    @SuppressWarnings("unchecked")
    private void handleUpdateOfDraftCbPlan(DraftCbPlanUpdateContext ctx, ApiResponse response)
            throws JsonProcessingException {
        List<String> validations = requestValidator.validateCbPlanCreateRequest(ctx.request(), ctx.isCCA(),
                ctx.userOrgId());
        if (CollectionUtils.isNotEmpty(validations)) {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(mapper.writeValueAsString(validations));
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return;
        }
        Map<String, Object> updatedRequest = prepareCbPlanForUpdate(ctx.updatedCbPlan(), ctx.userId());
        Map<String, Object> resp = cassandraOperation.updateRecord(Constants.KEYSPACE_SUNBIRD,
                Constants.TABLE_CB_PLAN_V2, updatedRequest, Map.of(Constants.PLAN_ID, ctx.cbPlanId()));
        if (resp.get(Constants.RESPONSE).equals(Constants.SUCCESS)) {
            List<String> contentIds =
                    (List<String>) updatedRequest.get(Constants.CONTENT_LIST);
            if (CollectionUtils.isNotEmpty(contentIds)) {
                // For the content Retirement validation Impl
                List<String> existingContentIds =
                        (List<String>) ctx.existingCbPlan().get(Constants.CONTENT_LIST);
                upsertCbPlanContentLookup(ctx.cbPlanId(), getAddedContent(existingContentIds, contentIds));
                removeCbPlanInfoForUpdateOrDeleteCbPlan(ctx.cbPlanId(), getDeletedContent(existingContentIds, contentIds));
            }

            Map<String, Object> sanitizedMap = sanitizeForElastic(updatedRequest);
            esUtilService.updateDocument(serverProperties.getCpPlanIndex(), Constants.INDEX_TYPE, ctx.cbPlanId(),
                    sanitizedMap, serverProperties.getElasticCbPlanJsonPath());
            response.getResult().put(Constants.STATUS, Constants.UPDATED);
        } else {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(CB_PLAN_NOT_FOUND_MSG + ctx.cbPlanId());
            response.setResponseCode(HttpStatus.BAD_REQUEST);
        }
    }

    public ApiResponse publishCbPlan(ApiRequest request, String userOrgId, String authUserToken,
            List<String> userRoles) {
        return publishCbPlan(request, userOrgId, authUserToken, userRoles, false);
    }

    /**
     * Admin (aicbp) entry point for publish - targetedOrganisation is required and forwarded as
     * userOrgId, same as createCbPlanByAdmin. No userRoles header for aicbp: isAdmin=true skips the
     * creator/authorized-role check entirely, so only a valid token is required.
     */
    public ApiResponse publishCbPlanByAdmin(ApiRequest request, String authUserToken) {
        String targetedOrganisation = extractTargetedOrganisation(request);
        if (StringUtils.isBlank(targetedOrganisation)) {
            ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CB_PLAN_PUBLISH);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr("targetedOrganisation is required");
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return response;
        }
        return publishCbPlan(request, targetedOrganisation, authUserToken, Collections.emptyList(), true);
    }

    /**
     * @param isAdmin when true, skips the creator/authorized-role check and the check that the
     *                criteria's ROOT_ORG_ID/targetedOrganisation matches the logged-in user's orgId.
     */
    public ApiResponse publishCbPlan(ApiRequest request, String userOrgId, String authUserToken,
            List<String> userRoles, boolean isAdmin) {
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CB_PLAN_PUBLISH);
        Map<String, Object> incomingRequest = (Map<String, Object>) request.getRequest();
        try {
            String userId = accessTokenValidator.fetchUserIdFromAccessToken(authUserToken, response);
            if (StringUtils.isEmpty(userId)) {
                return response;
            }
            String cbPlanId = (String) incomingRequest.get(Constants.ID);
            if (StringUtils.isBlank(cbPlanId)) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr("Required Param id is missing");
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }

            Map<String, Object> existingCbPlan = loadAndAuthorizePublishPlan(cbPlanId, userId, userRoles, isAdmin,
                    response);
            if (Constants.FAILED.equalsIgnoreCase(response.getParams().getStatus())) {
                return response;
            }

            String rootOrgId = getRootOrgFromUser(userId, response);
            if (Constants.FAILED.equalsIgnoreCase(response.getParams().getStatus())) {
                return response;
            }

            if (isAdmin){
                rootOrgId = userOrgId;
            }

            boolean isCCA = getCCAFromOrg(rootOrgId, response);
            if (Constants.FAILED.equalsIgnoreCase(response.getParams().getStatus())) {
                return response;
            }

            String comment = (String) incomingRequest.get(Constants.COMMENT);
            Map<String, Object> updatedRequest = new HashMap<>();
            updatedRequest.put(Constants.PUBLISHED_AT, Instant.now());
            updatedRequest.put(Constants.PUBLISHED_BY, userId);
            updatedRequest.put(Constants.UPDATED_AT, Instant.now());
            updatedRequest.put(Constants.COMMENT, comment);
            updatedRequest.put(Constants.UPDATED_BY, userId);
            String existingPlanStatus = (String) existingCbPlan.get(Constants.STATUS);
            Set<String> rootOrgIdsInCriteria = new HashSet<>();
            Set<String> existingRootOrgIdsInCriteria = new HashSet<>();
            String existingOrgScope = (String) existingCbPlan.get(Constants.ORG_SCOPE);

            List<String> errors = prepareAndValidatePublishRequest(new PublishRequestContext(existingCbPlan,
                    incomingRequest, updatedRequest, existingPlanStatus, isCCA, userOrgId, isAdmin,
                    rootOrgIdsInCriteria, existingRootOrgIdsInCriteria, cbPlanId), response);
            if (Constants.FAILED.equalsIgnoreCase(response.getParams().getStatus())) {
                return response;
            }

            if (CollectionUtils.isNotEmpty(errors)) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(mapper.writeValueAsString(errors));
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }
            // Set the orgScope again as we validate the contextData above
            finalizeOrgScopeForPublish(updatedRequest, existingCbPlan, existingPlanStatus);

            Map<String, Object> sanitizedMap = sanitizeForElastic(updatedRequest);
            Map<String, Object> sanitizedExisting = sanitizeForElastic(existingCbPlan);
            Map<String, Object> resp = cassandraOperation.updateRecord(Constants.KEYSPACE_SUNBIRD,
                    Constants.TABLE_CB_PLAN_V2, updatedRequest, Map.of(Constants.PLAN_ID, cbPlanId),
                    () -> esUtilService.updateDocument(serverProperties.getCpPlanIndex(), Constants.INDEX_TYPE,
                            cbPlanId, sanitizedMap, serverProperties.getElasticCbPlanJsonPath()) != null,
                    () -> {
                        String rollbackResult = esUtilService.updateDocument(serverProperties.getCpPlanIndex(), Constants.INDEX_TYPE,
                                cbPlanId, sanitizedExisting, serverProperties.getElasticCbPlanJsonPath());
                        if (rollbackResult == null) {
                            log.error("ES_CASSANDRA_DIVERGENCE: failed to roll back ES document for cbPlanId={} after Cassandra commit failure — manual reconciliation required", cbPlanId);
                        }
                    });
            handlePublishLookupUpdates(resp, updatedRequest, existingOrgScope, rootOrgIdsInCriteria,
                    existingRootOrgIdsInCriteria, cbPlanId, response);
        } catch (Exception e) {
            log.error("Failed to Publish CB Plan for OrgId: " + userOrgId, e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(e.getMessage());
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
        return response;
    }

    private Map<String, Object> loadAndAuthorizePublishPlan(String cbPlanId, String userId, List<String> userRoles,
            boolean isAdmin, ApiResponse response) {
        List<Map<String, Object>> cbPlanMapInfo = cassandraOperation.getRecordsByProperties(
                Constants.KEYSPACE_SUNBIRD, Constants.TABLE_CB_PLAN_V2, Map.of(Constants.PLAN_ID, cbPlanId), null,
                null);
        Map<String, Object> existingCbPlan = cbPlanMapInfo.get(0);
        if (MapUtils.isEmpty(existingCbPlan)) {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(CB_PLAN_NOT_FOUND_MSG + cbPlanId);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return existingCbPlan;
        }

        if (!isAdmin && !(userId.equals(existingCbPlan.get(Constants.CREATED_BY)) ||
                serverProperties.getCbPlanUpdatePublishAuthorizedRoles().stream().anyMatch(
                        roles -> CollectionUtils.isNotEmpty(userRoles) && userRoles.contains(roles)))) {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr("Not Authorized to update cbp Plan");
            response.setResponseCode(HttpStatus.BAD_REQUEST);
        }
        return existingCbPlan;
    }

    record PublishRequestContext(Map<String, Object> existingCbPlan, Map<String, Object> incomingRequest,
            Map<String, Object> updatedRequest, String existingPlanStatus, boolean isCCA, String userOrgId,
            boolean isAdmin, Set<String> rootOrgIdsInCriteria, Set<String> existingRootOrgIdsInCriteria,
            String cbPlanId) {}

    private List<String> prepareAndValidatePublishRequest(PublishRequestContext ctx, ApiResponse response)
            throws JsonProcessingException {
        List<String> errors = new ArrayList<>();
        if (Constants.LIVE.equalsIgnoreCase(ctx.existingPlanStatus())) {
            // This will initialize the existing rootOrgIds in the Criteria from contextData
            requestValidator.validateContextData(ctx.existingCbPlan(), ctx.isCCA(), ctx.userOrgId(),
                    ctx.existingRootOrgIdsInCriteria(), ctx.isAdmin());
            // Need to update live plan with draft data if any
            // Need to update lookup table entries
            ctx.updatedRequest().putAll(prepareCbPlanForRePublish(ctx.existingCbPlan(), ctx.incomingRequest()));
            if (ctx.updatedRequest().containsKey(Constants.CONTEXT_DATA_REQUEST)) {
                errors = requestValidator.validateContextData(ctx.updatedRequest(), ctx.isCCA(), ctx.userOrgId(),
                        ctx.rootOrgIdsInCriteria(), ctx.isAdmin());
            }
        } else if (Constants.DRAFT.equalsIgnoreCase(ctx.existingPlanStatus())) {
            // Need to update comment and then publish.
            // Need to update lookup table entries
            ctx.updatedRequest().put(Constants.STATUS, Constants.LIVE);
            ctx.updatedRequest().put(Constants.END_DATE_REQUEST,
                    parseEndDate(ctx.existingCbPlan().get(Constants.END_DATE_REQUEST)));
            errors = requestValidator.validateContextData(ctx.existingCbPlan(), ctx.isCCA(), ctx.userOrgId(),
                    ctx.rootOrgIdsInCriteria(), ctx.isAdmin());
        } else {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(
                    "CbPlan is in invalid state for ID: " + ctx.cbPlanId() + " current status: " + ctx.existingPlanStatus());
            response.setResponseCode(HttpStatus.BAD_REQUEST);
        }
        return errors;
    }

    private void finalizeOrgScopeForPublish(Map<String, Object> updatedRequest, Map<String, Object> existingCbPlan,
            String existingPlanStatus) throws JsonProcessingException {
        if (Constants.LIVE.equalsIgnoreCase(existingPlanStatus)) {
            updatedRequest.remove(Constants.ROOT_ORG_IDS_IN_CONTEXT_DATA);
            updatedRequest.put(Constants.DRAFT_DATA, mapper.writeValueAsString(Collections.emptyMap()));
        } else if (Constants.DRAFT.equalsIgnoreCase(existingPlanStatus)) {
            updatedRequest.put(Constants.ORG_SCOPE, existingCbPlan.get(Constants.ORG_SCOPE));
        }
    }

    private void handlePublishLookupUpdates(Map<String, Object> resp, Map<String, Object> updatedRequest,
            String existingOrgScope, Set<String> rootOrgIdsInCriteria, Set<String> existingRootOrgIdsInCriteria,
            String cbPlanId, ApiResponse response) {
        if (!resp.get(Constants.RESPONSE).equals(Constants.SUCCESS)) {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams()
                    .setErr((String) resp.get(Constants.ERROR_MESSAGE) + FOR_CB_PLAN_ID_MSG + cbPlanId);
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
            return;
        }
        if (!applyOrgScopeLookupUpdate(updatedRequest, rootOrgIdsInCriteria, cbPlanId, response)) {
            return;
        }
        if (!removeStaleCustomOrgLookups(existingOrgScope, rootOrgIdsInCriteria, existingRootOrgIdsInCriteria,
                cbPlanId, response)) {
            return;
        }
        removeAllScopeIfOrgsAdded(existingOrgScope, rootOrgIdsInCriteria, existingRootOrgIdsInCriteria, cbPlanId,
                response);
    }

    private boolean applyOrgScopeLookupUpdate(Map<String, Object> updatedRequest, Set<String> rootOrgIdsInCriteria,
            String cbPlanId, ApiResponse response) {
        if (Constants.SINGLE.equalsIgnoreCase((String) updatedRequest.get(Constants.ORG_SCOPE)) ||
                Constants.CUSTOM.equalsIgnoreCase((String) updatedRequest.get(Constants.ORG_SCOPE))) {
            ApiResponse lookupResp = upsertCustomOrgLookup(
                    String.valueOf(cbPlanId),
                    rootOrgIdsInCriteria,
                    parseEndDate(updatedRequest.get(Constants.END_DATE_REQUEST)),
                    true);
            if (!Constants.SUCCESS.equals(lookupResp.get(Constants.RESPONSE))) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(lookupResp.getParams().getErr());
                response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
                return false;
            }
        } else if (Constants.ALL.equalsIgnoreCase((String) updatedRequest.get(Constants.ORG_SCOPE))) {
            ApiResponse singleResp = upsertAllOrgLookup(String.valueOf(cbPlanId),
                    parseEndDate(updatedRequest.get(Constants.END_DATE_REQUEST)),
                    true);
            if (!Constants.SUCCESS.equals(singleResp.get(Constants.RESPONSE))) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(singleResp.getParams().getErr());
                response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
                return false;
            }
        }
        return true;
    }

    private boolean removeStaleCustomOrgLookups(String existingOrgScope, Set<String> rootOrgIdsInCriteria,
            Set<String> existingRootOrgIdsInCriteria, String cbPlanId, ApiResponse response) {
        Set<String> removed = new HashSet<>(existingRootOrgIdsInCriteria);
        removed.removeAll(rootOrgIdsInCriteria);
        if (CollectionUtils.isNotEmpty(removed) && (Constants.CUSTOM.equalsIgnoreCase(existingOrgScope)
                || Constants.SINGLE.equalsIgnoreCase(existingOrgScope))) {
            ApiResponse removeResp = upsertCustomOrgLookup(String.valueOf(cbPlanId), removed, null, false);
            if (!Constants.SUCCESS.equals(removeResp.get(Constants.RESPONSE))) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(removeResp.getParams().getErr());
                response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
                return false;
            }
        }
        return true;
    }

    private void removeAllScopeIfOrgsAdded(String existingOrgScope, Set<String> rootOrgIdsInCriteria,
            Set<String> existingRootOrgIdsInCriteria, String cbPlanId, ApiResponse response) {
        if (Constants.ALL.equalsIgnoreCase(existingOrgScope)) {
            // We had 'ALL' scope previously. So, let's check if anything is added.
            Set<String> newlyAdded = new HashSet<>(rootOrgIdsInCriteria);
            newlyAdded.removeAll(existingRootOrgIdsInCriteria);
            if (CollectionUtils.isNotEmpty(newlyAdded)) {
                //Yes, something is added. So, we need to remove the 'ALL' entry
                ApiResponse removeResp = upsertAllOrgLookup(String.valueOf(cbPlanId), null, false);
                if (!Constants.SUCCESS.equals(removeResp.get(Constants.RESPONSE))) {
                    response.getParams().setStatus(Constants.FAILED);
                    response.getParams().setErr(removeResp.getParams().getErr());
                    response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
                }
            }
        }
    }

    private Instant parseEndDate(Object endDateObj) {
        try {
            if (endDateObj instanceof Date date) {
                return date.toInstant();
            }
            if (endDateObj instanceof Instant instant) {
                return instant;
            }
            if (endDateObj instanceof Long longValue) {
                return Instant.ofEpochMilli(longValue);
            }
            if (endDateObj instanceof String endDateStr) {
                return parseEndDateString(endDateStr);
            }
        } catch (Exception e) {
            throw new IllegalStateException("Invalid endDate format: " + endDateObj, e);
        }
        return null;
    }

    private Instant parseEndDateString(String endDateStr) {
        try {
            // Try ISO_INSTANT first (e.g. 2025-12-31T10:15:30Z)
            return Instant.parse(endDateStr);
        } catch (DateTimeParseException e) {
            // Fallback: yyyy-MM-dd - parse as end of day in Asia/Kolkata
            LocalDate localDate = LocalDate.parse(endDateStr, DateTimeFormatter.ofPattern("yyyy-MM-dd"));
            ZoneId kolkata = ZoneId.of("Asia/Kolkata");
            return localDate.atTime(23, 59, 59).atZone(kolkata).toInstant();
        }
    }

    @SuppressWarnings("unchecked")
    private String extractTargetedOrganisation(ApiRequest request) {
        Map<String, Object> rawRequest = (Map<String, Object>) request.getRequest();
        Object value = rawRequest.get(Constants.TARGETED_ORGANISATION);
        return value != null ? String.valueOf(value) : null;
    }

    @SuppressWarnings("unchecked")
    private Set<String> extractUniqueRootOrgIds(Map<String, Object> rawRequest) {
        Set<String> orgIdSet = new HashSet<>();

        Object contextDataObj = rawRequest.get(Constants.CONTEXT_DATA_REQUEST);
        if (contextDataObj == null) {
            return orgIdSet; // nothing to extract
        }

        Map<String, Object> contextData = resolveContextDataForRootOrgExtraction(contextDataObj);
        if (MapUtils.isEmpty(contextData)) {
            return orgIdSet; // invalid type or parsing failed
        }

        Map<String, Object> accessControl = (Map<String, Object>) contextData.getOrDefault(Constants.ACCESS_CONTROL,
                new HashMap<>());
        List<Map<String, Object>> userGroups = (List<Map<String, Object>>) accessControl
                .getOrDefault(Constants.USER_GROUPS, new ArrayList<>());

        collectRootOrgIdsFromUserGroups(userGroups, orgIdSet);

        return orgIdSet;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> resolveContextDataForRootOrgExtraction(Object contextDataObj) {
        try {
            if (contextDataObj instanceof String contextDataStr) {
                ObjectMapper localMapper = new ObjectMapper();
                return localMapper.readValue(contextDataStr, Map.class);
            } else if (contextDataObj instanceof Map) {
                return (Map<String, Object>) contextDataObj;
            }
        } catch (Exception e) {
            return Collections.emptyMap(); // parsing failed
        }
        return Collections.emptyMap(); // invalid type
    }

    @SuppressWarnings("unchecked")
    private void collectRootOrgIdsFromUserGroups(List<Map<String, Object>> userGroups, Set<String> orgIdSet) {
        for (Map<String, Object> userGroup : userGroups) {
            List<Map<String, Object>> criteriaList = (List<Map<String, Object>>) userGroup
                    .get(Constants.USER_GROUP_CRITERIA_LIST);
            if (criteriaList != null && !criteriaList.isEmpty()) {
                collectRootOrgIdsFromCriteriaList(criteriaList, orgIdSet);
            }
        }
    }

    private void collectRootOrgIdsFromCriteriaList(List<Map<String, Object>> criteriaList, Set<String> orgIdSet) {
        for (Map<String, Object> criteria : criteriaList) {
            String criteriaKey = (String) criteria.get(Constants.CRITERIA_KEY);
            if (Constants.ROOT_ORG_ID.equalsIgnoreCase(criteriaKey)
                    || Constants.TARGETED_ORGANISATION.equalsIgnoreCase(criteriaKey)) {
                List<String> values = (List<String>) criteria.get(Constants.CRITERIA_VALUE);
                if (values != null && !values.isEmpty()) {
                    orgIdSet.addAll(values);
                }
            }
        }
    }

    /**
     * Safely converts an object to java.util.Date.
     * Supports String (ISO 8601), Instant, Timestamp, and Date types.
     *
     * @param endDateObj the object to convert
     * @return Date object or null if conversion fails
     */
    public Date parseToDate(Object endDateObj) {
        if (endDateObj == null)
            return null;

        try {
            if (endDateObj instanceof String str) {
                // ISO 8601 string, e.g., "2023-12-14T00:00:00Z"
                return parseDateString(str);
            } else if (endDateObj instanceof Instant instant) {
                return Date.from(instant);
            } else if (endDateObj instanceof java.sql.Timestamp timestamp) {
                return new Date(timestamp.getTime());
            } else if (endDateObj instanceof Date date) {
                return new Date(date.getTime());
            }
        } catch (Exception e) {
            log.error("Error parsing endDate: {}", endDateObj, e);
        }

        return null;
    }

    private Date parseDateString(String str) {
        try {
            // Try full ISO-8601 datetime first
            return Date.from(Instant.parse(str));
        } catch (DateTimeParseException e) {
            // Fallback for date-only strings "yyyy-MM-dd".
            // Business rule (updated): interpret the date using Asia/Kolkata zone and set
            // time to 23:59:59 in that zone.
            // Example: "2026-01-31" -> 2026-01-31T23:59:59+05:30 which is
            // 2026-01-31T18:29:59Z stored in Cassandra.
            LocalDate localDate = LocalDate.parse(str, DateTimeFormatter.ISO_LOCAL_DATE);
            ZoneId kolkata = ZoneId.of("Asia/Kolkata");
            return Date.from(localDate.atTime(23, 59, 59).atZone(kolkata).toInstant());
        }
    }

    public ApiResponse readCbPlan(String cbPlanId, String userOrgId) {
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CB_PLAN_READ_BY_ID);
        try {
            if (StringUtils.isEmpty(cbPlanId)) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr("CbPlanId is missing.");
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }
            Map<String, Object> cbPlanInfo = new HashMap<>();
            cbPlanInfo.put(Constants.PLAN_ID, cbPlanId);
            List<Map<String, Object>> cbPlanMap = cassandraOperation.getRecordsByProperties(
                    Constants.KEYSPACE_SUNBIRD, Constants.TABLE_CB_PLAN_V2, cbPlanInfo, null, null);

            if (CollectionUtils.isNotEmpty(cbPlanMap)) {
                Map<String, Object> cbPlan = cbPlanMap.get(0);
                Map<String, Object> enrichData = populateReadData(cbPlan);
                enrichData.put(Constants.ID, cbPlanId);
                response.getResult().put(Constants.CONTENT, enrichData);
            } else {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr("CbPlan is not exist for ID: " + cbPlanId);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
            }
        } catch (Exception e) {
            log.error("Failed to Read CB Plan for OrgId: " + userOrgId + "for CB PlanId: " + cbPlanId, e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(e.getMessage());
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
        return response;
    }

    private Map<String, Object> populateReadData(Map<String, Object> cbPlan) throws Exception {
        Map<String, Object> enrichData = new HashMap<>();
        List<String> contentTypeInfo;
        if ((StringUtils.isNotBlank((String) cbPlan.get(Constants.DRAFT_DATA)) && !((String)cbPlan.get(Constants.DRAFT_DATA)).equals("{}"))
                        && Constants.LIVE.equalsIgnoreCase((String) cbPlan.get(Constants.STATUS))) {
            CbPlanDto cbPlanDto = mapper.readValue((String) cbPlan.get(Constants.DRAFT_DATA), CbPlanDto.class);
            enrichData.put(Constants.NAME, cbPlanDto.getName());
            contentTypeInfo = cbPlanDto.getContentList();
            enrichData.put(Constants.END_DATE_REQUEST, cbPlanDto.getEndDate());
            enrichData.put(Constants.IS_APAR, cbPlanDto.getIsApar() != null && cbPlanDto.getIsApar());
        } else {
            enrichData.put(Constants.NAME, cbPlan.get(Constants.NAME));
            contentTypeInfo = (List<String>) cbPlan.get(Constants.CONTENT_LIST);
            enrichData.put(Constants.END_DATE_REQUEST, cbPlan.get(Constants.END_DATE_REQUEST));
            enrichData.put(Constants.CREATED_AT, cbPlan.get(Constants.CREATED_AT_REQ));
            enrichData.put(Constants.IS_APAR, cbPlan.getOrDefault(Constants.IS_APAR, false));
            if (StringUtils.isNotBlank((String) cbPlan.get(Constants.DRAFT_DATA))) {
                Map<String, Object> cbPlanDtoMap = mapper.readValue((String) cbPlan.get(Constants.DRAFT_DATA),
                        new TypeReference<Map<String, Object>>() {
                        });
                cbPlanDtoMap.remove(Constants.ID);
            }
        }
        enrichData.put(Constants.CONTENT_TYPE, cbPlan.get(Constants.CONTENT_TYPE));
        enrichData.put(Constants.PLAN_TYPE, cbPlan.get(Constants.PLAN_TYPE));
        enrichData.put(Constants.CREATED_AT, cbPlan.get(Constants.CREATED_AT_REQ));
        enrichData.put(Constants.CB_PUBLISHED_AT, cbPlan.get(Constants.CB_PUBLISHED_AT));
        enrichData.put(Constants.STATUS, cbPlan.get(Constants.STATUS));
        Object contextData = cbPlan.get(Constants.CONTEXT_DATA_REQUEST);
        if (contextData != null) {
            try {
                JsonNode contextDataNode = mapper.readTree(contextData.toString());
                enrichData.put(Constants.CONTEXT_DATA_REQUEST, contextDataNode);
            } catch (Exception ex) {
                log.error("Failed to parse contextDataRequest: {}", contextData, ex);
            }
        } else {
            enrichData.put(Constants.CONTEXT_DATA_REQUEST, null); // or skip putting if you prefer
        }
        String createdBy = (String) cbPlan.get(Constants.CREATED_BY);
        if (StringUtils.isNotBlank(createdBy)) {
            String createdByUserName = "";
            enrichData.put(Constants.CREATED_BY_NAME, createdByUserName);
        }
        enrichData.put(Constants.CREATED_BY, createdBy);
        enrichData.put(Constants.CONTENT_LIST, contentService.enrichContentInfoForCBPlan(contentTypeInfo));
        return enrichData;
    }

    public ApiResponse searchCbPlan(SearchCriteria searchCriteria, String token) {
        log.info("CbPlanService:searchCbPlan::inside method");
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_COMMUNITY_SEARCH);
        try {
            String userId = accessTokenValidator.fetchUserIdFromAccessToken(token, response);
            if (StringUtils.isEmpty(userId)) {
                return response;
            }
            SearchResult searchResult = esUtilService.searchDocuments(serverProperties.getCpPlanIndex(),
                    searchCriteria, serverProperties.getElasticCbPlanJsonPath());
            if (!searchResult.getData().isEmpty()) {
                List<Map<String, Object>> dataNode = searchResult.getData();

                if (dataNode != null) {
                    List<Map<String, Object>> enrichedData = new ArrayList<>();

                    for (Map<String, Object> item : dataNode) {
                        enrichedData.add(enrichSearchResultItem(item));
                    }

                    // 🔑 Replace original data with enrichedData
                    searchResult.setData(enrichedData);

                    response.getResult().put(Constants.RESULT, searchResult);
                    createSuccessResponse(response);
                    return response;
                }
            }

        } catch (Exception e) {
            log.error("Error occured while searching:", e);
            throw new CustomException(Constants.ERROR, "error while processing",
                    HttpStatus.INTERNAL_SERVER_ERROR);
        }
        return response;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> enrichSearchResultItem(Map<String, Object> item) {
        // Create a copy of item so we don’t mutate original
        Map<String, Object> enrichedItem = new HashMap<>(item);

        if (item.containsKey(Constants.CREATED_BY) && item.get(Constants.CREATED_BY) != null) {
            enrichCreatedByInfo(item, enrichedItem);
        }

        if (item.containsKey(Constants.CONTENT_LIST) && item.get(Constants.CONTENT_LIST) != null) {
            Object contentListObj = item.get(Constants.CONTENT_LIST);

            if (contentListObj instanceof List) {
                enrichedItem.put(Constants.CONTENT_LIST,
                        contentService.enrichContentInfoForCBPlan((List<String>) contentListObj));
            }
        }

        return enrichedItem;
    }

    private void enrichCreatedByInfo(Map<String, Object> item, Map<String, Object> enrichedItem) {
        Object createdByObj = item.get(Constants.CREATED_BY);
        if (createdByObj instanceof String str && !str.trim().isEmpty()) {
            // fetch user details from DB
            Map<String, Object> userInfoMap = userAndOrgService.readUserProfile(
                    (String) item.get(Constants.CREATED_BY),
                    Arrays.asList(Constants.FIRSTNAME, Constants.USER_ID)
            );
            if (userInfoMap != null) {
                enrichedItem.put(Constants.CREATED_BY_NAME, userInfoMap.get(Constants.FIRSTNAME));
                enrichedItem.put(Constants.CREATED_BY, item.get(Constants.CREATED_BY));
            }
        }
    }

    private void createSuccessResponse(ApiResponse response) {
        response.setParams(new ApiRespParam());
        response.getParams().setStatus(Constants.SUCCESS);
        response.setResponseCode(HttpStatus.OK);
    }

    public ApiResponse retireCbPlan(ApiRequest request, String userOrgId, String token, List<String> userRoles) {
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CB_PLAN_RETIRE);
        Map<String, Object> requestData = (Map<String, Object>) request.getRequest();
        try {
            String userId = accessTokenValidator.fetchUserIdFromAccessToken(token, response);
            if (StringUtils.isBlank(userId)) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(Constants.USER_ID_DOESNT_EXIST);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }
            String cbPlanId = requestData.get(Constants.ID).toString();
            String comment = (String) requestData.get(Constants.COMMENT);
            if (StringUtils.isBlank(cbPlanId)) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr("CbPlanId is missing.");
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }
            Map<String, Object> cbPlanInfo = new HashMap<>();
            cbPlanInfo.put(Constants.PLAN_ID, cbPlanId);
            List<Map<String, Object>> cbPlanMap = cassandraOperation.getRecordsByProperties(
                    Constants.KEYSPACE_SUNBIRD, Constants.TABLE_CB_PLAN_V2, cbPlanInfo, null, null);

            if (CollectionUtils.isNotEmpty(cbPlanMap)) {
                retireExistingCbPlan(cbPlanMap.get(0), cbPlanInfo, cbPlanId, userId, comment, userRoles, response);
            } else {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr("CbPlan is not exist for ID: " + cbPlanId);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
            }
        } catch (Exception e) {
            log.error("Failed to Retire CB Plan for OrgId: " + userOrgId, e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(e.getMessage());
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
        return response;
    }

    private void retireExistingCbPlan(Map<String, Object> cbPlan, Map<String, Object> cbPlanInfo, String cbPlanId,
            String userId, String comment, List<String> userRoles, ApiResponse response) {
        if (!(userId.equals(cbPlan.get(Constants.CREATED_BY)) ||
                serverProperties.getCbPlanUpdatePublishAuthorizedRoles().stream().anyMatch(
                        roles -> CollectionUtils.isNotEmpty(userRoles) && userRoles.contains(roles)))) {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr("Not Authorized to delete cbp Plan");
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return;
        }
        if (Constants.CB_RETIRE.equalsIgnoreCase((String) cbPlan.get(Constants.STATUS))) {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr("CbPlan is already archived for ID: " + cbPlanId);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return;
        }

        cbPlan.put(Constants.UPDATED_AT, Instant.now());
        cbPlan.put(Constants.UPDATED_BY, userId);
        cbPlan.put(Constants.STATUS, Constants.CB_RETIRE);
        if (StringUtils.isNoneBlank(comment)) {
            cbPlan.put(Constants.COMMENT, comment);
        }
        cbPlan.remove(Constants.PLAN_ID);
        cbPlan.put(Constants.CB_PUBLISHED_AT, Instant.now());
        Map<String, Object> resp = cassandraOperation.updateRecord(Constants.KEYSPACE_SUNBIRD,
                Constants.TABLE_CB_PLAN_V2, cbPlan, cbPlanInfo);
        if (!resp.get(Constants.RESPONSE).equals(Constants.SUCCESS)) {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams()
                    .setErr((String) resp.get(Constants.ERROR_MESSAGE) + FOR_CB_PLAN_ID_MSG + cbPlanId);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return;
        }
        finalizeRetiredCbPlan(cbPlan, cbPlanId, response);
    }

    @SuppressWarnings("unchecked")
    private void finalizeRetiredCbPlan(Map<String, Object> cbPlan, String cbPlanId, ApiResponse response) {
        cbPlan.put(Constants.ID, cbPlanId);
        cbPlan.put(Constants.STATUS, Constants.CB_RETIRE);
        List<String> contentIds =
                (List<String>) cbPlan.get(Constants.CONTENT_LIST);
        if (CollectionUtils.isNotEmpty(contentIds)) {
            removeCbPlanInfoForUpdateOrDeleteCbPlan(cbPlanId, contentIds);
        }
        Map<String, Object> sanitizedMap = sanitizeForElastic(cbPlan);
        // TO DO : need to use upsert method instead of addDocument
        esUtilService.addDocument(serverProperties.getCpPlanIndex(), Constants.INDEX_TYPE,
                cbPlanId, sanitizedMap, serverProperties.getElasticCbPlanJsonPath());
        Set<String> existingRootOrgIdsInCriteria = extractUniqueRootOrgIds(cbPlan);
        String orgScope = (String) cbPlan.get(Constants.ORG_SCOPE);

        if (Constants.SINGLE.equalsIgnoreCase(orgScope)
                || Constants.CUSTOM.equalsIgnoreCase(orgScope)) {
            ApiResponse lookupResp = upsertCustomOrgLookup(cbPlanId, existingRootOrgIdsInCriteria, null, false);
            if (!Constants.SUCCESS.equals(lookupResp.get(Constants.RESPONSE))) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(lookupResp.getParams().getErr());
                response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
                return;
            }
        }
        if (Constants.ALL.equalsIgnoreCase(orgScope)) {
            ApiResponse lookupResp = upsertAllOrgLookup(cbPlanId, null, false);
            if (!Constants.SUCCESS.equals(lookupResp.get(Constants.RESPONSE))) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr((String) lookupResp.get(Constants.ERROR_MESSAGE));
                response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
                return;
            }
        }
        response.getResult().put(Constants.STATUS, Constants.UPDATED);
        response.getResult().put(Constants.MESSAGE, "Archived cbPlan for cbPlanId: " + cbPlanId);
    }

    private ApiResponse archiveCustomOrgLookup(String cbPlanId, List<String> orgIdList) {
        ApiResponse response = new ApiResponse();
        try {
            if (CollectionUtils.isEmpty(orgIdList)) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr("orgIdList is empty. Cannot archive lookup entries.");
                return response;
            }

            for (String orgId : orgIdList) {
                // attributes to update
                Map<String, Object> updateAttributes = new HashMap<>();
                updateAttributes.put(Constants.IS_ACTIVE, false);
                // primary/composite key for lookup
                Map<String, Object> compositeKey = new HashMap<>();
                compositeKey.put(Constants.PLAN_ID_RQST, cbPlanId);
                compositeKey.put(Constants.ORG_ID_RQST, orgId);

                Map<String, Object> updateResp = cassandraOperation.updateRecord(
                        Constants.KEYSPACE_SUNBIRD,
                        Constants.TABLE_CB_PLAN_V2_LOOKUP_BY_ORG,
                        updateAttributes,
                        compositeKey);

                if (!Constants.SUCCESS.equals(updateResp.get(Constants.RESPONSE))) {
                    response.getParams().setStatus(Constants.FAILED);
                    response.getParams().setErr("Failed to archive record for orgId: " + orgId);
                    return response;
                }
            }
            response.put(Constants.RESPONSE, Constants.SUCCESS);
            response.getParams().setStatus(Constants.SUCCESS);
            response.getResult().put("message", "Lookup entries archived successfully for all orgIds");

        } catch (Exception e) {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr("Exception while archiving org lookup entries: " + e.getMessage());
            log.error("Error archiving org lookup entries for CB Plan: " + cbPlanId, e);
        }

        return response;
    }

    private Map<String, Object> prepareCbPlanForInsert(Map<String, Object> incomingRequest, String userId)
            throws JsonProcessingException {
        Map<String, Object> cbPlan = new HashMap<>();

        cbPlan.put(Constants.PLAN_ID, String.valueOf(Uuids.timeBased()));
        cbPlan.put(Constants.CREATED_BY, userId);
        cbPlan.put(Constants.CREATED_AT, Instant.now());
        cbPlan.put(Constants.STATUS, Constants.DRAFT);
        cbPlan.put(Constants.IS_APAR, incomingRequest.getOrDefault(Constants.IS_APAR, false));
        cbPlan.put(Constants.ORG_ID_LIST, incomingRequest.get(Constants.ORG_ID_LIST));
        cbPlan.put(Constants.ORG_SCOPE, incomingRequest.get(Constants.ORG_SCOPE));
        cbPlan.put(Constants.CONTENT_LIST, incomingRequest.get(Constants.CONTENT_LIST));
        cbPlan.put(Constants.NAME, incomingRequest.get(Constants.NAME));
        cbPlan.put(Constants.COMMENT, incomingRequest.get(Constants.COMMENT));
        cbPlan.put(Constants.CONTENT_TYPE, incomingRequest.get(Constants.CONTENT_TYPE));
        cbPlan.put(Constants.END_DATE_REQUEST,
                parseEndDate(incomingRequest.get(Constants.END_DATE_REQUEST)));
        cbPlan.put(Constants.IS_APAR, incomingRequest.get(Constants.IS_APAR));
        cbPlan.put(Constants.CONTEXT_DATA_REQUEST,
                serializeContextData(incomingRequest.get(Constants.CONTEXT_DATA_REQUEST)));
        if (incomingRequest.containsKey(Constants.PLAN_TYPE)) {
            cbPlan.put(Constants.PLAN_TYPE, incomingRequest.get(Constants.PLAN_TYPE));
        }
        return cbPlan;
    }


    /**
     * Serializes contextData to a JSON string. A value that is already a
     * serialized JSON string is returned as-is, so it is never double-encoded
     * (a draft stores contextData as a string; publish/update must not wrap it
     * into a quoted JSON string literal again).
     */
    private String serializeContextData(Object contextData) throws JsonProcessingException {
        if (contextData instanceof String str) {
            return str;
        }
        return mapper.writeValueAsString(contextData);
    }

    private Map<String, Object> prepareCbPlanForUpdate(Map<String, Object> incomingRequest,
            String userId) throws JsonProcessingException {
        Map<String, Object> updatedRequest = new HashMap<>();
        updatedRequest.put(Constants.UPDATED_BY, userId);
        updatedRequest.put(Constants.UPDATED_AT, Instant.now());
        updatedRequest.put(Constants.IS_APAR, incomingRequest.getOrDefault(Constants.IS_APAR, false));
        updatedRequest.put(Constants.ORG_ID_LIST, incomingRequest.get(Constants.ORG_ID_LIST));
        updatedRequest.put(Constants.ORG_SCOPE, incomingRequest.get(Constants.ORG_SCOPE));
        updatedRequest.put(Constants.CONTENT_LIST, incomingRequest.get(Constants.CONTENT_LIST));
        updatedRequest.put(Constants.NAME, incomingRequest.get(Constants.NAME));
        updatedRequest.put(Constants.COMMENT, incomingRequest.get(Constants.COMMENT));
        updatedRequest.put(Constants.CONTENT_TYPE, incomingRequest.get(Constants.CONTENT_TYPE));
        updatedRequest.put(Constants.END_DATE_REQUEST,
                parseEndDate(incomingRequest.get(Constants.END_DATE_REQUEST)));
        updatedRequest.put(Constants.IS_APAR, incomingRequest.get(Constants.IS_APAR));
        updatedRequest.put(Constants.CONTEXT_DATA_REQUEST,
                serializeContextData(incomingRequest.get(Constants.CONTEXT_DATA_REQUEST)));
        if (incomingRequest.containsKey(Constants.PLAN_TYPE)) {
            updatedRequest.put(Constants.PLAN_TYPE, incomingRequest.get(Constants.PLAN_TYPE));
        }
        return updatedRequest;
    }

    private Map<String, Object> prepareCbPlanForRePublish(Map<String, Object> existingCbPlan,
            Map<String, Object> incomingRequest) throws JsonProcessingException {
        Map<String, Object> dataInDraftObject = existingCbPlan.get(Constants.DRAFT_DATA) != null
                ? mapper.readValue((String) existingCbPlan.get(Constants.DRAFT_DATA),
                        new TypeReference<Map<String, Object>>() {
                        })
                : new HashMap<>();
        if (MapUtils.isEmpty(dataInDraftObject)) {
            return dataInDraftObject;
        }
        Map<String, Object> updatedRequest = new HashMap<>();

        if (dataInDraftObject.containsKey(Constants.IS_APAR)) {
            updatedRequest.put(Constants.IS_APAR, dataInDraftObject.get(Constants.IS_APAR));
        }
        if (dataInDraftObject.containsKey(Constants.ORG_SCOPE)) {
            updatedRequest.put(Constants.ORG_SCOPE, dataInDraftObject.get(Constants.ORG_SCOPE));
        }
        if (dataInDraftObject.containsKey(Constants.NAME)) {
            updatedRequest.put(Constants.NAME, dataInDraftObject.get(Constants.NAME));
        }
        if (dataInDraftObject.containsKey(Constants.CONTEXT_DATA_REQUEST)) {
            updatedRequest.put(Constants.CONTEXT_DATA_REQUEST,
                    serializeContextData(dataInDraftObject.get(Constants.CONTEXT_DATA_REQUEST)));
        }
        if (dataInDraftObject.containsKey(Constants.END_DATE_REQUEST)) {
            updatedRequest.put(Constants.END_DATE_REQUEST,
                    parseEndDate(dataInDraftObject.get(Constants.END_DATE_REQUEST)));
        }
        if (dataInDraftObject.containsKey(Constants.ROOT_ORG_IDS_IN_CONTEXT_DATA)) {
            updatedRequest.put(Constants.ROOT_ORG_IDS_IN_CONTEXT_DATA,
                    dataInDraftObject.get(Constants.ROOT_ORG_IDS_IN_CONTEXT_DATA));
        }
        if (dataInDraftObject.containsKey(Constants.CONTENT_LIST)) {
            updatedRequest.put(Constants.CONTENT_LIST,
                    dataInDraftObject.get(Constants.CONTENT_LIST));
        }
        if (dataInDraftObject.containsKey(Constants.PLAN_TYPE)) {
            updatedRequest.put(Constants.PLAN_TYPE, dataInDraftObject.get(Constants.PLAN_TYPE));
        }
        updatedRequest.put(Constants.COMMENT, incomingRequest.get(Constants.COMMENT));

        return updatedRequest;
    }

    public static Map<String, Object> sanitizeForElastic(Map<String, Object> input) {
        Map<String, Object> sanitized = new HashMap<>();
        for (Map.Entry<String, Object> entry : input.entrySet()) {
            Object value = entry.getValue();
            if (value instanceof Instant instant) {
                // Convert Instant → ISO String (e.g., 2025-09-02T09:30:56.446Z)
                sanitized.put(entry.getKey(), DateTimeFormatter.ISO_INSTANT.format(instant));
            } else {
                sanitized.put(entry.getKey(), value);
            }
        }
        return sanitized;
    }

    private ApiResponse upsertCustomOrgLookup(String cbPlanId, Set<String> orgIdList, Instant endDate, boolean isActive) {
        ApiResponse response = new ApiResponse();
        try {
            if (CollectionUtils.isEmpty(orgIdList)) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr("orgIdList is empty. Cannot create lookup entries.");
                return response;
            }

            // Prepare all lookup maps
            List<Map<String, Object>> lookupMaps = new ArrayList<>();
            for (String orgId : orgIdList) {
                Map<String, Object> lookupMap = new HashMap<>();
                lookupMap.put(PLAN_ID_COLUMN, cbPlanId);
                lookupMap.put("orgid", orgId);
                if (endDate != null) {
                    lookupMap.put("enddate", endDate);
                }
                lookupMap.put("isactive", isActive);
                lookupMaps.add(lookupMap);
            }

            // Call bulk insertion (batching handled inside insertBulkRecord)
            response = cassandraOperation.insertBulkRecord(
                    Constants.KEYSPACE_SUNBIRD,
                    Constants.TABLE_CB_PLAN_V2_LOOKUP_BY_ORG,
                    lookupMaps);

            if (!Constants.SUCCESS.equals(response.getParams().getStatus())) {
                return response; // return on first failure
            }

            response.getParams().setStatus(Constants.SUCCESS);
            response.getResult().put("message", "Lookup entries created successfully for all orgIds");

        } catch (Exception e) {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr("Exception while creating org lookup entries: " + e.getMessage());
            log.error("Error inserting org lookup entries for CB Plan: " + cbPlanId, e);
        }

        return response;
    }

    private ApiResponse upsertAllOrgLookup(String cbPlanId, Instant endDate, boolean isActive) {
        ApiResponse response = new ApiResponse();
        try {
            Map<String, Object> allOrgMap = new HashMap<>();
            allOrgMap.put("planyear", "ALL");
            allOrgMap.put(Constants.PLAN_ID, cbPlanId);
            if (endDate != null) {
                allOrgMap.put(Constants.END_DATE, endDate); // Instant directly for Cassandra timestamp
            }
            allOrgMap.put("isactive", isActive);

            response = (ApiResponse) cassandraOperation.insertRecord(
                    Constants.KEYSPACE_SUNBIRD,
                    Constants.TABLE_CB_PLAN_V2_LOOKUP_BY_ALL_ORG,
                    allOrgMap);

        } catch (Exception e) {
            response.getParams().setStatus(Constants.FAILED);
            response.put(Constants.RESPONSE, Constants.FAILED);
            response.getParams().setErr("Exception while inserting SINGLE org lookup: " + e.getMessage());
            log.error("Error inserting SINGLE org lookup for CB Plan: " + cbPlanId, e);
        }

        return response;
    }

    private String getRootOrgFromUser(String userId, ApiResponse response) {
        return ProjectUtil.getRootOrgFromUser(userAndOrgService, userId, response);
    }

    private boolean getCCAFromOrg(String orgId, ApiResponse response) {
        boolean isCCA = false;
        Map<String, Object> orgMap = userAndOrgService.readOrgFromDB(orgId, null);
        if (MapUtils.isEmpty(orgMap)) {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams()
                    .setErrMsg("Failed to read org details from DB. OrgId: " + orgId);
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
            return false;
        }

        if (orgMap.containsKey(Constants.IS_CCA)
                && orgMap.get(Constants.IS_CCA) != null) {
            isCCA = Boolean.parseBoolean(orgMap.get(Constants.IS_CCA).toString());
        }
        return isCCA;
    }

    private void handleUpdateOfLiveCbPlan(ApiResponse response, Map<String, Object> incomingCbPlanRequest,
            Map<String, Object> existingCbPlan, String userId, String rootOrgId, boolean isCCA) {
        try {
            Set<String> rootOrgIdsInContextData = new HashSet<>();
            List<String> errors = requestValidator.validateContextData(incomingCbPlanRequest, isCCA, rootOrgId,
                    rootOrgIdsInContextData);
            if (!errors.isEmpty()) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr("Validation errors: " + String.join("; ", errors));
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return;
            }

            List<String> allowedFields = serverProperties.getCbPlanUpdateAllowedFields();

            Map<String, Object> updatedCbPlan = new HashMap<>();
            if (!populateUpdatedCbPlanFields(allowedFields, incomingCbPlanRequest, existingCbPlan, updatedCbPlan,
                    response)) {
                return;
            }

            updatedCbPlan.put(Constants.UPDATED_AT, Instant.now());
            updatedCbPlan.put(Constants.UPDATED_BY, userId);
            // Add rootOrgIdsInContextData to orgIdList if not already present
            updatedCbPlan.put(Constants.ROOT_ORG_IDS_IN_CONTEXT_DATA, new ArrayList<>(rootOrgIdsInContextData));
            // Save current live state as draft
            String draftData = mapper.writeValueAsString(updatedCbPlan);

            Map<String, Object> resp = cassandraOperation.updateRecord(Constants.KEYSPACE_SUNBIRD,
                    Constants.TABLE_CB_PLAN_V2, Map.of(Constants.DRAFT_DATA, draftData),
                    Map.of(Constants.PLAN_ID, existingCbPlan.get(Constants.PLAN_ID)));
            if (resp.get(Constants.RESPONSE).equals(Constants.SUCCESS)) {
                response.getResult().put(Constants.STATUS, Constants.UPDATED);
                response.getResult().put(Constants.MESSAGE,
                        "Updated cbPlan as draft for cbPlanId: " + existingCbPlan.get(Constants.PLAN_ID)
                                + ". Publish to make it live.");
            } else {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams()
                        .setErr((String) resp.get(Constants.ERROR_MESSAGE) + FOR_CB_PLAN_ID_MSG
                                + existingCbPlan.get(Constants.PLAN_ID));
                response.setResponseCode(HttpStatus.BAD_REQUEST);
            }
        } catch (JsonProcessingException e) {
            log.error("Error serializing existing CB Plan for draft storage", e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr("Error processing existing CB Plan data");
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }

    private boolean populateUpdatedCbPlanFields(List<String> allowedFields, Map<String, Object> incomingCbPlanRequest,
            Map<String, Object> existingCbPlan, Map<String, Object> updatedCbPlan, ApiResponse response) {
        for (String field : allowedFields) {
            if (!incomingCbPlanRequest.containsKey(field)) {
                continue;
            }
            if (Constants.IS_APAR.equalsIgnoreCase(field)) {
                boolean existingIsApar = existingCbPlan.get(Constants.IS_APAR) != null
                        && (Boolean) existingCbPlan.get(Constants.IS_APAR);
                // If existing is true, we cannot allow update to false
                Object incomingIsAparValue = incomingCbPlanRequest.get(field);
                boolean incomingIsAparProvided = incomingIsAparValue != null;
                boolean incomingIsApar = incomingIsAparProvided && (Boolean) incomingIsAparValue;
                if (existingIsApar && incomingIsAparProvided && !incomingIsApar) {
                    response.getParams().setStatus(Constants.FAILED);
                    response.getParams().setErr("Cannot change isApar from true to false.");
                    response.setResponseCode(HttpStatus.BAD_REQUEST);
                    return false;
                }
            }
            Object value = incomingCbPlanRequest.get(field);
            if (value == null) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr("Field '" + field + "' cannot be null.");
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return false;
            }
            updatedCbPlan.put(field, value);
        }
        return true;
    }

    private void upsertCbPlanContentLookup(String planId, List<String> contentIds) {

        for (String contentId : contentIds) {

            Map<String, Object> where = new HashMap<>();
            where.put("contentid", contentId);

            Set<String> planIds = new HashSet<>();

            List<Map<String, Object>> rows =
                    cassandraOperation.getRecordsByProperties(
                            Constants.KEYSPACE_SUNBIRD,
                            Constants.TABLE_CB_PLAN_V2_CONTENT_LOOKUP,
                            where,
                            Arrays.asList(PLAN_ID_COLUMN),
                            1
                    );

            if (CollectionUtils.isNotEmpty(rows)) {
                Object existing = rows.get(0).get("planId");
                if (existing instanceof Set) {
                    planIds.addAll((Set<String>) existing);
                }
            }

            if (!planIds.contains(planId)) {
                planIds.add(planId);

                Map<String, Object> update = new HashMap<>();
                update.put(PLAN_ID_COLUMN, planIds);

                cassandraOperation.updateRecord(
                        Constants.KEYSPACE_SUNBIRD,
                        Constants.TABLE_CB_PLAN_V2_CONTENT_LOOKUP,
                        update,
                        where
                );
            }
        }
    }

    private void removeCbPlanInfoForUpdateOrDeleteCbPlan(String cbPlanId, List<String> contentIds) {
        for (String contentId : contentIds) {
            processContentLookupRemoval(cbPlanId, contentId);
        }
    }

    @SuppressWarnings("unchecked")
    private void processContentLookupRemoval(String cbPlanId, String contentId) {
        Map<String, Object> where = new HashMap<>();
        where.put("contentid", contentId);

        List<Map<String, Object>> rows =
                cassandraOperation.getRecordsByProperties(
                        Constants.KEYSPACE_SUNBIRD,
                        Constants.TABLE_CB_PLAN_V2_CONTENT_LOOKUP,
                        where,
                        Arrays.asList(PLAN_ID_COLUMN),
                        1
                );

        if (CollectionUtils.isEmpty(rows)) {
            log.debug("No row found for contentId {}", contentId);
            return; // Skip processing if no rows found
        }

        Object existing = rows.get(0).get("planId");
        if (!(existing instanceof Set)) {
            log.warn("Invalid planid data for contentId {}", contentId);
            return; // Skip processing if data type is invalid
        }

        Set<String> planIds = new HashSet<>((Set<String>) existing);

        // Case 1: only one planId and it matches → DELETE row
        if (planIds.size() == 1 && planIds.contains(cbPlanId)) {

            cassandraOperation.deleteRecord(
                    Constants.KEYSPACE_SUNBIRD,
                    Constants.TABLE_CB_PLAN_V2_CONTENT_LOOKUP,
                    where
            );

            log.info(
                    "Deleted row for contentId {} (only cbPlanId {} existed)",
                    contentId, cbPlanId
            );
        }

        // Case 2: multiple planIds and contains cbPlanId → REMOVE & UPDATE
        if (planIds.size() > 1 && planIds.contains(cbPlanId)) {

            planIds.remove(cbPlanId);

            Map<String, Object> update = new HashMap<>();
            update.put(PLAN_ID_COLUMN, planIds);

            cassandraOperation.updateRecord(
                    Constants.KEYSPACE_SUNBIRD,
                    Constants.TABLE_CB_PLAN_V2_CONTENT_LOOKUP,
                    update,
                    where
            );

            log.info(
                    "Removed cbPlanId {} from contentId {}. Remaining plans={}",
                    cbPlanId, contentId, planIds
            );
        }
    }

    private List<String> getAddedContent(List<String> existingContent, List<String> updatedContent) {

        Set<String> existingSet =
                new HashSet<>(existingContent == null ? List.of() : existingContent);

        Set<String> updatedSet =
                new HashSet<>(updatedContent == null ? List.of() : updatedContent);

        updatedSet.removeAll(existingSet);
        return new ArrayList<>(updatedSet);
    }

    private List<String> getDeletedContent(List<String> existingContent, List<String> updatedContent) {

        Set<String> existingSet =
                new HashSet<>(existingContent == null ? List.of() : existingContent);

        Set<String> updatedSet =
                new HashSet<>(updatedContent == null ? List.of() : updatedContent);

        existingSet.removeAll(updatedSet);
        return new ArrayList<>(existingSet);
    }
}