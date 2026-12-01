package com.igot.cb.usergroups.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.cache.UserGroupCacheMgrV4;
import com.igot.cb.cassandra.CassandraOperation;
import com.igot.cb.model.ApiRequest;
import com.igot.cb.model.ApiResponse;
import com.igot.cb.usergroups.model.CriteriaItem;
import com.igot.cb.usergroups.model.UserGroupEntity;
import com.igot.cb.usergroups.model.UserGroupRequest;
import com.igot.cb.usergroups.service.UserGroupService;
import com.igot.cb.util.AccessTokenValidator;
import com.igot.cb.util.Constants;
import com.igot.cb.util.ProjectUtil;
import com.igot.cb.util.UserProfileUtil;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.function.BooleanSupplier;

/**
 * Main User Group service implementation.
 * Orchestrates validation, transformation, Cassandra, and Elasticsearch operations.
 */
@Service
public class UserGroupServiceImpl implements UserGroupService {

    private static final Logger log = LoggerFactory.getLogger(UserGroupServiceImpl.class);

    private final CassandraOperation cassandraOperation;
    private final UserGroupValidationServiceImpl validationService;
    private final UserGroupDataTransformServiceImpl dataTransformService;
    private final UserGroupElasticSearchServiceImpl esService;
    private final AccessTokenValidator accessTokenValidator;
    private final UserProfileUtil userProfileUtil;
    private final ObjectMapper objectMapper;
    private final UserGroupCacheMgrV4 userGroupCacheMgrV4;

    public UserGroupServiceImpl(CassandraOperation cassandraOperation,
                                UserGroupValidationServiceImpl validationService,
                                UserGroupDataTransformServiceImpl dataTransformService,
                                UserGroupElasticSearchServiceImpl esService,
                                AccessTokenValidator accessTokenValidator,
                                UserProfileUtil userProfileUtil,
                                ObjectMapper objectMapper,
                                UserGroupCacheMgrV4 userGroupCacheMgrV4) {
        this.cassandraOperation = cassandraOperation;
        this.validationService = validationService;
        this.dataTransformService = dataTransformService;
        this.esService = esService;
        this.accessTokenValidator = accessTokenValidator;
        this.userProfileUtil = userProfileUtil;
        this.objectMapper = objectMapper;
        this.userGroupCacheMgrV4 = userGroupCacheMgrV4;
    }


    @Override
    public ApiResponse createUserGroup(ApiRequest request, String authToken) {
        log.info("createUserGroup: starting");
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_USER_GROUP_CREATE);

        try {
            String userId = accessTokenValidator.fetchUserIdFromAccessToken(authToken, response);
            if (StringUtils.isEmpty(userId)) {
                return response;
            }

            Map<String, String> userProfile = userProfileUtil.buildUserProfile(userId, response);
            String userRootOrgId = userProfile.get(Constants.USER_ROOT_ORG_ID);
            String userRoles = userProfile.get(Constants.ROLES);
            if (StringUtils.isBlank(userRootOrgId)) {
                log.warn("createUserGroup: Failed to fetch userRootOrgId for userId={}", userId);
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(Constants.ERR_USER_ORG_NOT_FOUND);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }

            log.info("createUserGroup: userId={}, userRootOrgId={}", userId, userRootOrgId);

            UserGroupRequest userGroupRequest = parseRequest(request, response);
            if (userGroupRequest == null || Constants.FAILED.equals(response.getParams().getStatus())) {
                return response;
            }

            String userGroupName = userGroupRequest.userGroupName();
            List<CriteriaItem> criteria = userGroupRequest.criteria();

            if (!validationService.validateCreateRequest(userGroupName, criteria, userRootOrgId, userRoles, response)) {
                return response;
            }

            if (esService.isDuplicateGroupName(userGroupName, userRootOrgId, null)) {
                log.warn("createUserGroup: Duplicate group name rejected: name={}, orgId={}", userGroupName, userRootOrgId);
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(Constants.MSG_USERGROUP_NAME_EXISTS);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }

            String userGroupId = UUID.randomUUID().toString();
            UserGroupEntity entity = dataTransformService.buildEntityForCreate(userGroupId, userGroupName, criteria, userRootOrgId, userId);

            if (transactionalInsertFailed(entity, response)) {
                return response;
            }
            log.info("User group created successfully: usergroupid={}", userGroupId);
            response.getParams().setStatus(Constants.SUCCESSFUL);
            response.setResponseCode(HttpStatus.CREATED);
            response.putAll(dataTransformService.entityToResponseMap(entity));
        } catch (Exception e) {
            handleException(response, e);
        }
        return response;
    }

    @Override
    public ApiResponse readUserGroup(String userGroupId, String authToken) {
        log.info("readUserGroup: userGroupId={}", userGroupId);
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_USER_GROUP_READ);

        try {
            String userId = accessTokenValidator.fetchUserIdFromAccessToken(authToken, response);
            if (StringUtils.isEmpty(userId)) {
                return response;
            }

            Map<String, String> userProfile = userProfileUtil.buildUserProfile(userId, response);
            String userRootOrgId = userProfile.get(Constants.USER_ROOT_ORG_ID);
            if (StringUtils.isBlank(userRootOrgId)) {
                log.warn("readUserGroup: Failed to fetch userRootOrgId for userId={}", userId);
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(Constants.ERR_USER_ORG_NOT_FOUND);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }

            if (!validationService.validateUserGroupId(userGroupId, response)) {
                return response;
            }

            UserGroupEntity entity = fetchUserGroupById(userGroupId, userRootOrgId, response);
            if (entity == null) {
                return response;
            }
            response.getParams().setStatus(Constants.SUCCESSFUL);
            response.setResponseCode(HttpStatus.OK);
            response.putAll( dataTransformService.entityToResponseMap(entity));
        } catch (Exception e) {
            handleException(response, e);
        }
        return response;
    }

    @Override
    public ApiResponse updateUserGroup(ApiRequest request, String authToken) {
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_USER_GROUP_UPDATE);

        try {
            String userId = accessTokenValidator.fetchUserIdFromAccessToken(authToken, response);
            if (StringUtils.isEmpty(userId)) {
                return response;
            }

            Map<String, String> userProfile = userProfileUtil.buildUserProfile(userId, response);
            String userRootOrgId = userProfile.get(Constants.USER_ROOT_ORG_ID);
            String userRoles = userProfile.get(Constants.ROLES);
            if (StringUtils.isBlank(userRootOrgId)) {
                log.warn("updateUserGroup: Failed to fetch userRootOrgId for userId={}", userId);
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(Constants.ERR_USER_ORG_NOT_FOUND);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }

            UserGroupRequest userGroupRequest = parseRequest(request, response);
            if (userGroupRequest == null || Constants.FAILED.equals(response.getParams().getStatus())) {
                return response;
            }

            String userGroupId = userGroupRequest.userGroupId();
            String userGroupName = userGroupRequest.userGroupName();
            List<CriteriaItem> criteria = userGroupRequest.criteria();
            log.info("updateUserGroup: userGroupId={}", userGroupId);

            if (!validationService.validateUpdateRequest(userGroupId, userGroupName, criteria, userRootOrgId, userRoles, response)) {
                return response;
            }

            UserGroupEntity existingEntity = fetchUserGroupById(userGroupId, userRootOrgId, response);
            if (existingEntity == null) {
                return response;
            }

            if (!validationService.validateUpdateAuthorization(
                    userId, userRootOrgId, userRoles,
                    existingEntity.getCreatedBy(), existingEntity.getOrgId(), response)) {
                return response;
            }

            if (StringUtils.isNotBlank(userGroupName)
                    && esService.isDuplicateGroupName(userGroupName, existingEntity.getOrgId(), userGroupId)) {
                log.warn("updateUserGroup: Duplicate group name rejected: name={}, orgId={}, groupId={}", userGroupName, existingEntity.getOrgId(), userGroupId);
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(Constants.MSG_USERGROUP_NAME_EXISTS);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }

            Map<String, Object> updateProps = dataTransformService.buildUpdateProperties(userGroupName, criteria, userId);
            Map<String, Object> esSnapshot = dataTransformService.entityToResponseMap(existingEntity);
            if (transactionalUpdateFailed(userGroupId, userRootOrgId, updateProps,
                    () -> esService.tryUpdateDocument(userGroupId, new HashMap<>(updateProps)),
                    () -> esService.rollbackUpdate(userGroupId, esSnapshot),
                    response)) {
                return response;
            }
            userGroupCacheMgrV4.invalidateUserGroup(userRootOrgId, userGroupId);
            log.info("User group updated successfully: usergroupid={}", userGroupId);
            response.getParams().setStatus(Constants.SUCCESSFUL);
            response.setResponseCode(HttpStatus.OK);
            UserGroupEntity updatedEntity = applyUpdateProps(existingEntity, updateProps);
            response.putAll(dataTransformService.entityToResponseMap(updatedEntity));
        } catch (Exception e) {
            handleException(response, e);
        }
        return response;
    }

    @Override
    public ApiResponse deleteUserGroup(String userGroupId, String authToken) {
        log.info("deleteUserGroup: userGroupId={}", userGroupId);
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_USER_GROUP_DELETE);

        try {
            String userId = accessTokenValidator.fetchUserIdFromAccessToken(authToken, response);
            if (StringUtils.isEmpty(userId)) {
                return response;
            }

            Map<String, String> userProfile = userProfileUtil.buildUserProfile(userId, response);
            String userRootOrgId = userProfile.get(Constants.USER_ROOT_ORG_ID);
            if (StringUtils.isBlank(userRootOrgId)) {
                log.warn("deleteUserGroup: Failed to fetch userRootOrgId for userId={}", userId);
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(Constants.ERR_USER_ORG_NOT_FOUND);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }

            if (!validationService.validateUserGroupId(userGroupId, response)) {
                return response;
            }

            UserGroupEntity entity = fetchUserGroupById(userGroupId, userRootOrgId, response);
            if (entity == null) {
                return response;
            }

            if (!validationService.validateUserGroupNotInUse(userGroupId, response)) {
                return response;
            }

            Map<String, Object> archiveProps = Map.of(Constants.COL_STATUS, Constants.ARCHIVED);
            Map<String, Object> esSnapshot = dataTransformService.entityToResponseMap(entity);
            if (transactionalUpdateFailed(userGroupId, userRootOrgId, archiveProps,
                    () -> esService.tryUpdateDocument(userGroupId, new HashMap<>(archiveProps)),
                    () -> esService.rollbackUpdate(userGroupId, esSnapshot),
                    response)) {
                return response;
            }
            userGroupCacheMgrV4.invalidateUserGroup(userRootOrgId, userGroupId);
            log.info("User group archived successfully: usergroupid={}", userGroupId);
            response.getParams().setStatus(Constants.SUCCESSFUL);
            response.setResponseCode(HttpStatus.OK);
            response.put(Constants.RESPONSE, Constants.MSG_USER_GROUP_ARCHIVED);
        } catch (Exception e) {
            handleException(response, e);
        }
        return response;
    }

    @Override
    public ApiResponse searchUserGroups(ApiRequest request, String authToken) {
        log.info("searchUserGroups: starting");
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_USER_GROUP_SEARCH);

        try {
            String userId = accessTokenValidator.fetchUserIdFromAccessToken(authToken, response);
            if (StringUtils.isEmpty(userId)) {
                return response;
            }

            Map<String, String> userProfile = userProfileUtil.buildUserProfile(userId, response);
            String userRootOrgId = userProfile.get(Constants.USER_ROOT_ORG_ID);
            if (StringUtils.isBlank(userRootOrgId)) {
                log.warn("searchUserGroups: Failed to fetch userRootOrgId for userId={}", userId);
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(Constants.ERR_USER_ORG_NOT_FOUND);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }

            Map<String, Object> filters = extractSearchFilters(request, userRootOrgId);
            int pageSize = extractPageSize(request);
            int pageNumber = extractPageNumber(request);
            String sortBy = extractSortField(request);
            String sortOrder = extractSortOrder(request);

            Map<String, Object> searchResult = esService.searchUserGroups(filters, pageSize, pageNumber, sortBy, sortOrder);
            enrichSearchResultWithUserNames(searchResult);

            response.getParams().setStatus(Constants.SUCCESSFUL);
            response.setResponseCode(HttpStatus.OK);
            response.putAll(searchResult);
        } catch (Exception e) {
            handleException(response, e);
        }
        return response;
    }

    /**
     * Parses API request to UserGroupRequest object.
     *
     * @param request API request
     * @return parsed UserGroupRequest
     */
    private UserGroupRequest parseRequest(ApiRequest request, ApiResponse response) {
        try {
            return objectMapper.convertValue(request.getRequest(), UserGroupRequest.class);
        } catch (Exception e) {
            log.error("Failed to parse request: {}", e.getMessage());
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.MSG_INVALID_REQUEST_FORMAT);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return null;
        }
    }

    /**
     * Fetches user group by ID from Cassandra.
     *
     * @param userGroupId user group ID
     * @param userOrgId   organization ID
     * @return user group entity
     */
    private UserGroupEntity fetchUserGroupById(String userGroupId, String userOrgId, ApiResponse response) {
        try {
            List<Map<String, Object>> results = cassandraOperation.getRecordsByProperties(
                    Constants.KEYSPACE_SUNBIRD,
                    Constants.TABLE_USER_GROUP_INFO,
                    Map.of(Constants.COL_ORGID, userOrgId, Constants.COL_USERGROUPID, userGroupId),
                    List.of(),
                    null
            );

            if (CollectionUtils.isEmpty(results)) {
                log.warn("User group not found: usergroupid={}, orgid={}", userGroupId, userOrgId);
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(Constants.MSG_USER_GROUP_NOT_FOUND);
                response.setResponseCode(HttpStatus.NOT_FOUND);
                return null;
            }

            return mapToEntity(results.get(0));
        } catch (Exception e) {
            log.error("Failed to fetch user group from Cassandra: usergroupid={}", userGroupId, e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.MSG_FAILED_FETCH_USER_GROUP);
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
            return null;
        }
    }

    /**
     * Builds the post-update entity in-memory from the pre-update entity and the applied
     * update properties, avoiding a second Cassandra read to return the updated state.
     *
     * @param existingEntity entity as it was before the update
     * @param updateProps    properties actually written to Cassandra
     * @return entity reflecting the updated state
     */
    private UserGroupEntity applyUpdateProps(UserGroupEntity existingEntity, Map<String, Object> updateProps) {
        return UserGroupEntity.builder()
                .orgId(existingEntity.getOrgId())
                .userGroupId(existingEntity.getUserGroupId())
                .userGroupName(updateProps.containsKey(Constants.COL_USERGROUPNAME)
                        ? (String) updateProps.get(Constants.COL_USERGROUPNAME)
                        : existingEntity.getUserGroupName())
                .createdBy(existingEntity.getCreatedBy())
                .createdDate(existingEntity.getCreatedDate())
                .updatedBy((String) updateProps.get(Constants.COL_UPDATEDBY))
                .updatedDate((String) updateProps.get(Constants.COL_UPDATEDDATE))
                .criteria(updateProps.containsKey(Constants.COL_CRITERIA)
                        ? (List<Map<String, List<String>>>) updateProps.get(Constants.COL_CRITERIA)
                        : existingEntity.getCriteria())
                .status(existingEntity.getStatus())
                .build();
    }

    /**
     * Maps Cassandra row to UserGroupEntity.
     * orgid/createdby/updatedby are read back via Constants.ORG_ID/CREATED_BY/UPDATED_BY
     * (not the lowercase COL_* constants) because CassandraUtil's shared column mapping
     * renames those three columns to camelCase for every table; the other columns have
     * no entry in cassandratablecolumn.properties so they stay lowercase.
     *
     * @param row Cassandra row data
     * @return user group entity
     */
    private UserGroupEntity mapToEntity(Map<String, Object> row) {
        return UserGroupEntity.builder()
                .orgId((String) row.get(Constants.ORG_ID))
                .userGroupId((String) row.get(Constants.COL_USERGROUPID))
                .userGroupName((String) row.get(Constants.COL_USERGROUPNAME))
                .createdBy((String) row.get(Constants.CREATED_BY))
                .createdDate((String) row.get(Constants.COL_CREATEDDATE))
                .updatedBy((String) row.get(Constants.UPDATED_BY))
                .updatedDate((String) row.get(Constants.COL_UPDATEDDATE))
                .criteria((List<Map<String, List<String>>>) row.get(Constants.COL_CRITERIA))
                .status((String) row.get(Constants.COL_STATUS))
                .build();
    }

    /**
     * Extracts search filters from request and adds organization filter.
     *
     * @param request   API request
     * @param userOrgId user organization ID
     * @return search filters map
     */
    private Map<String, Object> extractSearchFilters(ApiRequest request, String userOrgId) {
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.COL_ORGID, userOrgId);

        Map<String, Object> requestMap = (Map<String, Object>) request.getRequest();
        if (MapUtils.isNotEmpty(requestMap) && requestMap.containsKey(Constants.FILTERS)) {
            Map<String, Object> requestFilters = (Map<String, Object>) requestMap.get(Constants.FILTERS);
            if (MapUtils.isNotEmpty(requestFilters)) {
                filters.putAll(requestFilters);
            }
        }

        filters.putIfAbsent(Constants.COL_STATUS, List.of(Constants.ACTIVE, Constants.INACTIVE));

        return filters;
    }

    /**
     * Extracts page size from request with default value.
     *
     * @param request API request
     * @return page size (default 10)
     */
    private int extractPageSize(ApiRequest request) {
        Map<String, Object> requestMap = (Map<String, Object>) request.getRequest();
        if (MapUtils.isNotEmpty(requestMap) && requestMap.containsKey(Constants.PAGE_SIZE)) {
            return Math.min((Integer) requestMap.get(Constants.PAGE_SIZE), 50);
        }
        return 20;
    }

    /**
     * Extracts page number from request with default value.
     *
     * @param request API request
     * @return page number (default 0)
     */
    private int extractPageNumber(ApiRequest request) {
        Map<String, Object> requestMap = (Map<String, Object>) request.getRequest();
        if (MapUtils.isNotEmpty(requestMap) && requestMap.containsKey(Constants.PAGE_NUMBER)) {
            return (Integer) requestMap.get(Constants.PAGE_NUMBER);
        }
        return 0;
    }

    /**
     * Extracts sort field from request with default value.
     *
     * @param request API request
     * @return sort field (default "createddate")
     */
    private String extractSortField(ApiRequest request) {
        Map<String, Object> requestMap = (Map<String, Object>) request.getRequest();
        if (MapUtils.isNotEmpty(requestMap) && requestMap.containsKey("sortBy")) {
            return (String) requestMap.get("sortBy");
        }
        return Constants.COL_UPDATEDDATE;
    }

    /**
     * Extracts sort order from request with default value.
     *
     * @param request API request
     * @return sort order (default "desc")
     */
    private String extractSortOrder(ApiRequest request) {
        Map<String, Object> requestMap = (Map<String, Object>) request.getRequest();
        if (MapUtils.isNotEmpty(requestMap) && requestMap.containsKey("sortOrder")) {
            return (String) requestMap.get("sortOrder");
        }
        return Constants.DESC;
    }

    private void handleException(ApiResponse response, Exception e) {
        log.error("UserGroupService: Exception occurred", e);
        response.getParams().setStatus(Constants.FAILED);
        response.getParams().setErr(e.getMessage());
        response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
    }

    /**
     * Enriches each user group in the search result with {@code createdByName} and {@code updatedByName}
     * using a single batch Cassandra fetch for all unique user IDs.
     *
     * @param searchResult map containing {@code content} list from ES
     */
    private void enrichSearchResultWithUserNames(Map<String, Object> searchResult) {
        List<Map<String, Object>> content = (List<Map<String, Object>>) searchResult.get(Constants.CONTENT);
        if (CollectionUtils.isEmpty(content)) {
            return;
        }
        Set<String> userIds = new HashSet<>();
        for (Map<String, Object> item : content) {
            String createdBy = (String) item.get(Constants.COL_CREATEDBY);
            String updatedBy = (String) item.get(Constants.COL_UPDATEDBY);
            if (StringUtils.isNotBlank(createdBy)) {
                userIds.add(createdBy);
            }
            if (StringUtils.isNotBlank(updatedBy)) {
                userIds.add(updatedBy);
            }
        }
        if (userIds.isEmpty()) {
            return;
        }
        Map<String, String> userIdToName = userProfileUtil.buildUserProfiles(new ArrayList<>(userIds));
        for (Map<String, Object> item : content) {
            String createdBy = (String) item.get(Constants.COL_CREATEDBY);
            String updatedBy = (String) item.get(Constants.COL_UPDATEDBY);
            if (StringUtils.isNotBlank(createdBy)) {
                item.put(Constants.CREATED_BY_NAME, userIdToName.getOrDefault(createdBy, StringUtils.EMPTY));
            }
            if (StringUtils.isNotBlank(updatedBy)) {
                item.put(Constants.UPDATED_BY_NAME, userIdToName.getOrDefault(updatedBy, StringUtils.EMPTY));
            }
        }
        log.debug("enrichSearchResultWithUserNames: Enriched {} items, resolved {} unique users",
                content.size(), userIdToName.size());
    }

    /**
     * Atomically updates Cassandra and Elasticsearch: ES update runs as the pre-commit validator,
     * so Cassandra only commits if ES succeeds. If Cassandra throws after ES already succeeded,
     * the rollback lambda reverts ES to the previous state.
     *
     * @param esUpdate   pre-commit validator — returns true if ES update succeeded
     * @param esRollback best-effort compensation invoked on Cassandra commit failure
     */
    private boolean transactionalUpdateFailed(String userGroupId, String userOrgId,
            Map<String, Object> updateProps, BooleanSupplier esUpdate, Runnable esRollback,
            ApiResponse response) {
        Map<String, Object> result = cassandraOperation.updateRecord(
                Constants.KEYSPACE_SUNBIRD,
                Constants.TABLE_USER_GROUP_INFO,
                updateProps,
                Map.of(Constants.COL_ORGID, userOrgId, Constants.COL_USERGROUPID, userGroupId),
                esUpdate,
                esRollback
        );
        if (Constants.SUCCESS.equals(result.get(Constants.RESPONSE))) {
            log.debug("Transactional update succeeded for usergroupid={}", userGroupId);
            return false;
        }
        log.error("Transactional update failed for usergroupid={}", userGroupId);
        response.getParams().setStatus(Constants.FAILED);
        response.getParams().setErr(Constants.MSG_FAILED_UPDATE_USER_GROUP);
        response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        return true;
    }


    /**
     * Atomically inserts into Cassandra and Elasticsearch: ES index runs as the pre-commit validator,
     * so Cassandra only inserts if ES succeeds. If Cassandra throws after ES already succeeded,
     * the rollback lambda deletes the ES document.
     *
     * @param entity   user group entity to insert
     * @param response API response to populate on failure
     * @return true if the transactional insert failed
     */
    private boolean transactionalInsertFailed(UserGroupEntity entity, ApiResponse response) {
        Map<String, Object> result = cassandraOperation.insertRecord(
                Constants.KEYSPACE_SUNBIRD,
                Constants.TABLE_USER_GROUP_INFO,
                buildInsertMap(entity),
                () -> esService.tryIndexUserGroup(entity),
                () -> esService.rollbackCreate(entity.getUserGroupId())
        );
        if (Constants.SUCCESS.equals(result.get(Constants.RESPONSE))) {
            log.debug("Transactional insert succeeded for usergroupid={}", entity.getUserGroupId());
            return false;
        }
        log.error("Transactional insert failed for usergroupid={}", entity.getUserGroupId());
        response.getParams().setStatus(Constants.FAILED);
        response.getParams().setErr(Constants.MSG_FAILED_CREATE_USER_GROUP);
        response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        return true;
    }


    /**
     * Builds the Cassandra insert map from the entity.
     *
     * @param entity user group entity
     * @return column map for Cassandra insert
     */
    private Map<String, Object> buildInsertMap(UserGroupEntity entity) {
        Map<String, Object> insertMap = new HashMap<>();
        insertMap.put(Constants.COL_ORGID, entity.getOrgId());
        insertMap.put(Constants.COL_USERGROUPID, entity.getUserGroupId());
        insertMap.put(Constants.COL_USERGROUPNAME, entity.getUserGroupName());
        insertMap.put(Constants.COL_CREATEDBY, entity.getCreatedBy());
        insertMap.put(Constants.COL_CREATEDDATE, entity.getCreatedDate());
        insertMap.put(Constants.COL_UPDATEDBY, entity.getUpdatedBy());
        insertMap.put(Constants.COL_UPDATEDDATE, entity.getUpdatedDate());
        insertMap.put(Constants.COL_CRITERIA, entity.getCriteria());
        insertMap.put(Constants.COL_STATUS, entity.getStatus());
        return insertMap;
    }

    @Override
    public ApiResponse searchUserGroupsV2(ApiRequest request, String authToken) {
        log.info("searchUserGroupsV2: starting");
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_USER_GROUP_SEARCH);
        try {
            String userId = accessTokenValidator.fetchUserIdFromAccessToken(authToken, response);
            if (StringUtils.isEmpty(userId)) {
                return response;
            }
            Map<String, Object> filters = extractSearchFiltersV2(request, response);
            if (Constants.FAILED.equals(response.getParams().getStatus())) {
                return response;
            }
            int pageSize = extractPageSize(request);
            int pageNumber = extractPageNumber(request);
            String sortBy = extractSortField(request);
            String sortOrder = extractSortOrder(request);
            Map<String, Object> searchResult = esService.searchUserGroups(filters, pageSize, pageNumber, sortBy, sortOrder);
            long count = searchResult.containsKey(Constants.COUNT) ? ((Number) searchResult.get(Constants.COUNT)).longValue() : 0;
            if (count == 0) {
                log.warn("searchUserGroupsV2: No user group found with userGroupName={}, orgId={}",
                        filters.get(Constants.COL_USERGROUPNAME), filters.get(Constants.COL_ORGID));
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(Constants.MSG_USERGROUP_NOT_FOUND_BY_NAME_ORG);
                response.setResponseCode(HttpStatus.NOT_FOUND);
                return response;
            }
            enrichSearchResultWithUserNames(searchResult);
            response.getParams().setStatus(Constants.SUCCESSFUL);
            response.setResponseCode(HttpStatus.OK);
            response.putAll(searchResult);
        } catch (Exception e) {
            handleException(response, e);
        }
        return response;
    }

    /**
     * Extracts search filters for V2 API (without forcing user's orgId).
     * Validates that userGroupName and rootOrgId are present in the request.
     * Status is always forced to ACTIVE from backend.
     *
     * @param request  API request
     * @param response API response (for error reporting)
     * @return filters map
     */
    private Map<String, Object> extractSearchFiltersV2(ApiRequest request, ApiResponse response) {
        Map<String, Object> filters = new HashMap<>();
        Map<String, Object> requestMap = (Map<String, Object>) request.getRequest();
        if (MapUtils.isEmpty(requestMap) || !requestMap.containsKey(Constants.FILTERS)) {
            log.warn("searchUserGroupsV2: filters are required in request");
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.MSG_SEARCH_FILTERS_REQUIRED);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return filters;
        }
        Map<String, Object> requestFilters = (Map<String, Object>) requestMap.get(Constants.FILTERS);
        if (MapUtils.isEmpty(requestFilters)) {
            log.warn("searchUserGroupsV2: filters cannot be empty");
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.MSG_SEARCH_FILTERS_EMPTY);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return filters;
        }
        if (!requestFilters.containsKey(Constants.COL_USERGROUPNAME)) {
            log.warn("searchUserGroupsV2: userGroupName is required in filters");
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.MSG_USERGROUPNAME_REQUIRED_IN_FILTERS);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return filters;
        }
        if (!requestFilters.containsKey(Constants.COL_ORGID)) {
            log.warn("searchUserGroupsV2: rootOrgId is required in filters");
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.MSG_ORGID_REQUIRED_IN_FILTERS);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return filters;
        }
        filters.putAll(requestFilters);
        filters.put(Constants.COL_STATUS, Constants.ACTIVE);
        log.debug("searchUserGroupsV2: filters extracted: userGroupName={}, orgId={}, status=ACTIVE (forced)",
                  filters.get(Constants.COL_USERGROUPNAME), filters.get(Constants.COL_ORGID));
        return filters;
    }

    @Override
    public ApiResponse createUserGroupAdmin(ApiRequest request, String authToken) {
        log.info("createUserGroupAdmin: starting");
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_USER_GROUP_ADMIN_CREATE);

        try {
            String userId = accessTokenValidator.fetchUserIdFromAccessToken(authToken, response);
            if (StringUtils.isEmpty(userId)) {
                return response;
            }

            Map<String, String> userProfile = userProfileUtil.buildUserProfile(userId, response);
            String userRoles = userProfile.get(Constants.ROLES);

            String targetRootOrgId = extractRootOrgIdFromBody(request, response);
            if (StringUtils.isBlank(targetRootOrgId)) {
                return response;
            }

            UserGroupRequest userGroupRequest = parseRequest(request, response);
            if (userGroupRequest == null || Constants.FAILED.equals(response.getParams().getStatus())) {
                return response;
            }

            String userGroupName = userGroupRequest.userGroupName();
            List<CriteriaItem> criteria = userGroupRequest.criteria();
            log.info("createUserGroupAdmin: userId={}, targetRootOrgId={}", userId, targetRootOrgId);

            if (!validationService.validateCreateRequest(userGroupName, criteria, targetRootOrgId, userRoles, response)) {
                return response;
            }

            if (esService.isDuplicateGroupName(userGroupName, targetRootOrgId, null)) {
                log.warn("createUserGroupAdmin: Duplicate group name rejected: name={}, orgId={}", userGroupName, targetRootOrgId);
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErr(Constants.MSG_USERGROUP_NAME_EXISTS);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }

            String userGroupId = UUID.randomUUID().toString();
            UserGroupEntity entity = dataTransformService.buildEntityForCreate(userGroupId, userGroupName, criteria, targetRootOrgId, userId);

            if (transactionalInsertFailed(entity, response)) {
                return response;
            }
            log.info("createUserGroupAdmin: User group created successfully: usergroupid={}, orgid={}", userGroupId, targetRootOrgId);
            response.getParams().setStatus(Constants.SUCCESSFUL);
            response.setResponseCode(HttpStatus.CREATED);
            response.putAll(dataTransformService.entityToResponseMap(entity));
        } catch (Exception e) {
            handleException(response, e);
        }
        return response;
    }

    /**
     * Extracts {@code rootOrgId} from the raw request map. Sets a 400 error on the response
     * when the field is missing or blank, and returns null in that case.
     *
     * @param request  API request
     * @param response API response, populated with an error when extraction fails
     * @return rootOrgId value, or null when missing/blank
     */
    private String extractRootOrgIdFromBody(ApiRequest request, ApiResponse response) {
        Map<String, Object> requestMap = (Map<String, Object>) request.getRequest();
        if (MapUtils.isEmpty(requestMap)) {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.MSG_ROOTORGID_REQUIRED_IN_BODY);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return null;
        }
        Object raw = requestMap.get(Constants.ROOT_ORG_ID);
        String rootOrgId = raw instanceof String str ? str : null;
        if (StringUtils.isBlank(rootOrgId)) {
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr(Constants.MSG_ROOTORGID_REQUIRED_IN_BODY);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return null;
        }
        return rootOrgId;
    }

}
