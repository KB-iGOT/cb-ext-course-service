package com.igot.cb.cassandra;


import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.*;
import com.datastax.oss.driver.api.querybuilder.QueryBuilder;
import com.datastax.oss.driver.api.querybuilder.delete.Delete;
import com.datastax.oss.driver.api.querybuilder.relation.Relation;
import com.datastax.oss.driver.api.querybuilder.select.Select;
import com.datastax.oss.driver.api.querybuilder.term.Term;
import com.datastax.oss.driver.api.querybuilder.update.Assignment;
import com.datastax.oss.driver.api.querybuilder.update.UpdateStart;
import com.datastax.oss.driver.api.querybuilder.update.UpdateWithAssignments;
import com.igot.cb.model.ApiResponse;
import com.igot.cb.util.Constants;

import lombok.extern.slf4j.Slf4j;

import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections.MapUtils;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.Collectors;


/**
 * @author Mahesh RV
 * @author Ruksana
 */
@Component
@Slf4j
public class CassandraOperationImpl implements CassandraOperation {
    private final CassandraConnectionManager connectionManager;

    public CassandraOperationImpl(CassandraConnectionManager connectionManager) {
        this.connectionManager = connectionManager;
    }

    private com.datastax.oss.driver.api.querybuilder.select.Select processQuery(String keyspaceName, String tableName, Map<String, Object> propertyMap,
                                                                                List<String> fields) {
        com.datastax.oss.driver.api.querybuilder.select.Select select;
        if (CollectionUtils.isNotEmpty(fields)) {
            select = QueryBuilder.selectFrom(keyspaceName, tableName).columns(fields);
        } else {
            select = QueryBuilder.selectFrom(keyspaceName, tableName).all();
        }
        if (MapUtils.isEmpty(propertyMap)) {
            return select; // Build and return the query
        }
        for (Map.Entry<String, Object> entry : propertyMap.entrySet()) {
            String columnName = entry.getKey();
            Object value = entry.getValue();
            if (value instanceof List) {
                List<?> valueList = (List<?>) value;
                if (CollectionUtils.isNotEmpty(valueList)) {
                    List<Term> terms = valueList.stream()
                            .map(com.datastax.oss.driver.api.querybuilder.QueryBuilder::literal)
                            .collect(Collectors.toList());
                    select = select.whereColumn(columnName).in(terms);
                }
            } else {
                select = select.whereColumn(columnName).isEqualTo(com.datastax.oss.driver.api.querybuilder.QueryBuilder.literal(value));
            }
        }
        return select;
    }

    @Override
    public Object insertRecord(String keyspaceName, String tableName, Map<String, Object> request) {
        ApiResponse response = new ApiResponse();
        try {
            String query = CassandraUtil.getPreparedStatement(keyspaceName, tableName, request);
            CqlSession session = connectionManager.getSession(keyspaceName);
            PreparedStatement statement = session.prepare(query);
            BoundStatement boundStatement = statement.bind(request.values().toArray());
            session.execute(boundStatement);
            response.put(Constants.RESPONSE, Constants.SUCCESS);
        } catch (Exception e) {
            String errMsg = String.format("Exception occurred while inserting record to %s %s", tableName, e.getMessage());
            log.error("Error inserting record into {}: {}", tableName, e.getMessage(), e);
            response.put(Constants.RESPONSE, Constants.FAILED);
            response.put(Constants.ERROR_MESSAGE, errMsg);
        }
        return response;
    }

    @Override
    public List<Map<String, Object>> getRecordsByProperties(String keyspaceName, String tableName, Map<String, Object> propertyMap, List<String> fields, Integer limit) {
        List<Map<String, Object>> response = new ArrayList<>();
        try {
            Select selectQuery = null;
            selectQuery = processQuery(keyspaceName, tableName, propertyMap, fields);

            if (limit != null) selectQuery = selectQuery.limit(limit);
            String queryString = selectQuery.toString();
            SimpleStatement statement = SimpleStatement.newInstance(queryString);
            ResultSet results = connectionManager.getSession(keyspaceName).execute(statement);
            response = CassandraUtil.createResponse(results);

        } catch (Exception e) {
            log.error("Error fetching records from {}: {}", tableName, e.getMessage(), e);
        }
        return response;
    }

    @Override
    public Map<String,Object> updateRecord(String keyspaceName, String tableName, Map<String, Object> updateAttributes,
                                           Map<String, Object> compositeKey) {
        Map<String, Object> response = new HashMap<>();
        CqlSession session = null;
        try {
            session = connectionManager.getSession(keyspaceName);
            UpdateStart updateStart = QueryBuilder.update(keyspaceName, tableName);
            UpdateWithAssignments updateWithAssignments = updateStart.set(updateAttributes.entrySet().stream()
                    .map(entry -> Assignment.setColumn(entry.getKey(), QueryBuilder.literal(entry.getValue())))
                    .toArray(Assignment[]::new));
            com.datastax.oss.driver.api.querybuilder.update.Update update = updateWithAssignments.where(compositeKey.entrySet().stream()
                    .map(entry -> Relation.column(entry.getKey()).isEqualTo(QueryBuilder.literal(entry.getValue())))
                    .toArray(Relation[]::new));
            SimpleStatement statement = update.build();
            session.execute(statement);
            response.put(Constants.RESPONSE, Constants.SUCCESS);
        } catch (Exception e) {
            String errMsg = String.format("Exception occurred while updating record to %s: %s", tableName, e.getMessage());
            log.error(errMsg, e);
            response.put(Constants.RESPONSE, Constants.FAILED);
            response.put(Constants.ERROR_MESSAGE, errMsg);
            throw e;
        }
        return response;
    }

    @Override
    public Map<String, Object> updateRecord(String keyspaceName, String tableName, Map<String, Object> updateAttributes,
                                             Map<String, Object> compositeKey, BooleanSupplier preCommitValidator,
                                             Runnable onCommitFailureRollback) {
        Map<String, Object> response = new HashMap<>();
        boolean validationPassed = false;
        try {
            UpdateStart updateStart = QueryBuilder.update(keyspaceName, tableName);
            UpdateWithAssignments updateWithAssignments = updateStart.set(updateAttributes.entrySet().stream()
                    .map(entry -> Assignment.setColumn(entry.getKey(), QueryBuilder.literal(entry.getValue())))
                    .toArray(Assignment[]::new));
            com.datastax.oss.driver.api.querybuilder.update.Update update = updateWithAssignments.where(compositeKey.entrySet().stream()
                    .map(entry -> Relation.column(entry.getKey()).isEqualTo(QueryBuilder.literal(entry.getValue())))
                    .toArray(Relation[]::new));
            SimpleStatement statement = update.build();

            if (!preCommitValidator.getAsBoolean()) {
                String abortMsg = String.format("Update aborted for %s: pre-commit validation failed", tableName);
                log.error(abortMsg);
                response.put(Constants.RESPONSE, Constants.FAILED);
                response.put(Constants.ERROR_MESSAGE, abortMsg);
                return response;
            }
            validationPassed = true;

            connectionManager.getSession(keyspaceName).execute(statement);
            response.put(Constants.RESPONSE, Constants.SUCCESS);
        } catch (Exception e) {
            if (validationPassed) {
                log.error("ES_CASSANDRA_DIVERGENCE: Cassandra commit failed for {} after pre-commit validation already succeeded — attempting rollback. Cause: {}",
                        tableName, e.getMessage());
                runRollbackSafely(tableName, onCommitFailureRollback);
            }
            String errMsg = String.format("Exception occurred while updating record to %s: %s", tableName, e.getMessage());
            log.error(errMsg, e);
            response.put(Constants.RESPONSE, Constants.FAILED);
            response.put(Constants.ERROR_MESSAGE, errMsg);
            throw e;
        }
        return response;
    }

    private void runRollbackSafely(String tableName, Runnable onCommitFailureRollback) {
        if (onCommitFailureRollback == null) {
            return;
        }
        try {
            onCommitFailureRollback.run();
        } catch (Exception rollbackEx) {
            log.error("ES_CASSANDRA_DIVERGENCE: rollback also failed for {} — manual reconciliation required. Cause: {}",
                    tableName, rollbackEx.getMessage(), rollbackEx);
        }
    }

    @Override
    public ApiResponse insertBulkRecord(String keyspaceName, String tableName, List<Map<String, Object>> requestList) {
        ApiResponse response = new ApiResponse();

        try {
            int batchSize = 10;
            List<Map<String, Object>> tempBatch = new ArrayList<>();
            CqlSession session = connectionManager.getSession(keyspaceName);

            for (int i = 0; i < requestList.size(); i++) {
                tempBatch.add(requestList.get(i));

                // If batch size reached or it's the last element, execute the batch
                if (tempBatch.size() == batchSize || i == requestList.size() - 1) {
                    BatchStatementBuilder batchBuilder = BatchStatement.builder(DefaultBatchType.LOGGED);

                    for (Map<String, Object> requestMap : tempBatch) {
                        // Build INSERT query for this request
                        String query = CassandraUtil.getPreparedStatement(keyspaceName, tableName, requestMap);

                        // Prepare and bind values in order
                        PreparedStatement preparedStatement = session.prepare(query);
                        BoundStatement boundStatement = preparedStatement.bind(requestMap.values().toArray());

                        // Add statement to batch
                        batchBuilder.addStatement(boundStatement);
                    }

                    // Execute batch insert
                    session.execute(batchBuilder.build());
                    tempBatch.clear(); // reset for next batch
                }
            }

            response.put(Constants.RESPONSE, Constants.SUCCESS);

        } catch (Exception e) {
            String errMsg = String.format("Exception occurred while inserting bulk record to %s: %s", tableName, e.getMessage());
            log.error(errMsg, e);
            response.put(Constants.RESPONSE, Constants.FAILED);
            response.put(Constants.ERROR_MESSAGE, errMsg);
        }

        return response;
    }


    @Override
    public void deleteRecord(String keyspaceName, String tableName, Map<String, Object> compositeKeyMap) {
        Delete delete = null;
        try {
            CqlSession session = connectionManager.getSession(keyspaceName);
            delete = (Delete) QueryBuilder.deleteFrom(keyspaceName, tableName);

            for (Map.Entry<String, Object> entry : compositeKeyMap.entrySet()) {
                delete = delete.whereColumn(entry.getKey()).isEqualTo(QueryBuilder.literal(entry.getValue()));
            }
            session.execute(delete.build());
        } catch (Exception e) {
            log.error(String.format("CassandraOperationImpl: deleteRecord by composite key. %s %s %s",
                    Constants.EXCEPTION_MSG_DELETE, tableName, e.getMessage()));
            throw e;
        }
    }

    /**
     * Inserts a record into Cassandra with a composite primary key.
     *
     * @param keyspaceName     The name of the keyspace containing the table.
     * @param tableName        The name of the table into which to insert the record.
     * @param primaryKeyColumn The name of the primary key column.
     * @param primaryKeyValue  The value of the primary key.
     * @param compositeKey     A map representing the composite key fields and their values.
     * @param otherFields      A map representing other fields and their values to be inserted.
     * @return An object representing the result of the insertion operation.
     */
    @Override
    public Object insertRecord(
            String keyspaceName,
            String tableName,
            String primaryKeyColumn,
            String primaryKeyValue,
            Map<String, Object> compositeKey,
            Map<String, Object> otherFields) {
        ApiResponse response = new ApiResponse();
        try {
            Map<String, Object> request = new LinkedHashMap<>();
            request.put(primaryKeyColumn, primaryKeyValue);
            if (MapUtils.isNotEmpty(compositeKey)) {
                request.putAll(compositeKey);
            }
            if (MapUtils.isNotEmpty(otherFields)) {
                request.putAll(otherFields);
            }
            String query = CassandraUtil.getPreparedStatement(keyspaceName, tableName, request);
            CqlSession session = connectionManager.getSession(keyspaceName);
            SimpleStatement simpleStatement = SimpleStatement.builder(query)
                    .addPositionalValues(request.values())
                    .build();
            session.execute(simpleStatement);
            response.put(Constants.RESPONSE, Constants.SUCCESS);
        } catch (Exception e) {
            String errMsg = String.format(
                    "Exception occurred while inserting record into %s. Error: %s",
                    tableName, e.getMessage());
            log.error("Error inserting record into {}: {}", tableName, e.getMessage(), e);
            response.put(Constants.RESPONSE, Constants.FAILED);
            response.put(Constants.ERROR_MESSAGE, errMsg);
        }
        return response;
    }

    @Override
    public void forEachRecordByProperties(String keyspaceName, String tableName,
                                          Map<String, Object> propertyMap, List<String> fields,
                                          Integer pageSize, Integer maxRows,
                                          Consumer<Map<String, Object>> rowConsumer) {
        try {
            Select selectQuery = processQuery(keyspaceName, tableName, propertyMap, fields);
            SimpleStatementBuilder statementBuilder = SimpleStatement.builder(selectQuery.build());
            if (pageSize != null && pageSize > 0) {
                statementBuilder.setPageSize(pageSize);
            }
            ResultSet results = connectionManager.getSession(keyspaceName).execute(statementBuilder.build());
            Map<String, String> columnsMapping = CassandraUtil.fetchColumnsMapping(results);
            int rowsProcessed = 0;
            for (Row row : results) {
                if (maxRows != null && maxRows > 0 && rowsProcessed >= maxRows) {
                    break;
                }
                Map<String, Object> rowMap = new HashMap<>();
                columnsMapping.forEach((key, value) -> rowMap.put(key, row.getObject(value)));
                rowConsumer.accept(rowMap);
                rowsProcessed++;
            }
        } catch (Exception e) {
            log.error("Error iterating records from {}: {}", tableName, e.getMessage(), e);
        }
    }

    @Override
    public List<Map<String, Object>> getRecordsByIdsWithGivenPartitionKey(BatchQueryParams params) {
        List<Map<String, Object>> response = new ArrayList<>();
        try {
            if (CollectionUtils.isEmpty(params.getClusteringValues())) {
                log.debug("getRecordsByIdsWithGivenPartitionKey: Empty clusteringValues for {}.{}",
                        params.getKeyspaceName(), params.getTableName());
                return response;
            }
            Select select;
            if (CollectionUtils.isNotEmpty(params.getFields())) {
                select = QueryBuilder.selectFrom(params.getKeyspaceName(), params.getTableName())
                        .columns(params.getFields());
            } else {
                select = QueryBuilder.selectFrom(params.getKeyspaceName(), params.getTableName()).all();
            }
            select = select.whereColumn(params.getPartitionKeyColumn())
                    .isEqualTo(QueryBuilder.literal(params.getPartitionKeyValue()));
            List<Term> terms = params.getClusteringValues().stream()
                    .map(QueryBuilder::literal)
                    .collect(Collectors.toList());
            select = select.whereColumn(params.getClusteringColumn()).in(terms);
            if (Objects.nonNull(params.getLimit())) {
                select = select.limit(params.getLimit());
            }
            String queryString = select.toString();
            log.debug("getRecordsByIdsWithGivenPartitionKey: Executing query: {}", queryString);
            SimpleStatement statement = SimpleStatement.newInstance(queryString);
            ResultSet results = connectionManager.getSession(params.getKeyspaceName()).execute(statement);
            response = CassandraUtil.createResponse(results);
            log.debug("getRecordsByIdsWithGivenPartitionKey: Fetched {} records from {}.{}",
                    response.size(), params.getKeyspaceName(), params.getTableName());
        } catch (Exception e) {
            log.error("getRecordsByIdsWithGivenPartitionKey: Error fetching records from {}.{}: {}",
                    params.getKeyspaceName(), params.getTableName(), e.getMessage(), e);
        }
        return response;
    }

    @Override
    public Map<String, Object> insertRecord(String keyspaceName, String tableName,
                                            Map<String, Object> request, BooleanSupplier preCommitValidator,
                                            Runnable onCommitFailureRollback) {
        Map<String, Object> response = new HashMap<>();
        boolean validationPassed = false;
        try {
            String query = CassandraUtil.getPreparedStatement(keyspaceName, tableName, request);
            CqlSession session = connectionManager.getSession(keyspaceName);
            PreparedStatement statement = session.prepare(query);
            BoundStatement boundStatement = statement.bind(request.values().toArray());

            if (!preCommitValidator.getAsBoolean()) {
                String abortMsg = String.format("Insert aborted for %s: pre-commit validation failed", tableName);
                log.error(abortMsg);
                response.put(Constants.RESPONSE, Constants.FAILED);
                response.put(Constants.ERROR_MESSAGE, abortMsg);
                return response;
            }
            validationPassed = true;

            session.execute(boundStatement);
            response.put(Constants.RESPONSE, Constants.SUCCESS);
        } catch (Exception e) {
            if (validationPassed) {
                log.error("ES_CASSANDRA_DIVERGENCE: Cassandra insert failed for {} after pre-commit validation already succeeded — attempting rollback. Cause: {}",
                        tableName, e.getMessage());
                runRollbackSafely(tableName, onCommitFailureRollback);
            }
            String errMsg = String.format("Exception occurred while inserting record to %s: %s", tableName, e.getMessage());
            log.error(errMsg, e);
            response.put(Constants.RESPONSE, Constants.FAILED);
            response.put(Constants.ERROR_MESSAGE, errMsg);
        }
        return response;
    }
}
