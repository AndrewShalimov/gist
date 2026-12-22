package com.accelario.masking.services;

import com.accelario.masking.enums.*;
import com.accelario.masking.exceptions.ConflictException;
import com.accelario.masking.exceptions.DataMaskingException;
import com.accelario.masking.handlers.DB2As400Handler;
import com.accelario.masking.handlers.DataSourceHandler;
import com.accelario.masking.handlers.DataSourceHandlerFactory;
import com.accelario.masking.model.storage.DatabaseConnectionParameters;
import com.accelario.masking.jobs.Job;
import com.accelario.masking.managed.broadcast.StatusMessage;
import com.accelario.masking.model.*;
import com.accelario.masking.model.representation.*;
import com.accelario.masking.model.representation.request.ClearAllColumnRulesRequest;
import com.accelario.masking.model.representation.request.SetColumnRuleRequest;
import com.accelario.masking.model.representation.request.UpdateColumnsRequest;
import com.accelario.masking.model.representation.request.UpdateTablesRequest;
import com.accelario.masking.model.representation.response.EnvironmentTreeResponse;
import com.accelario.masking.model.storage.Column;
import com.accelario.masking.model.storage.ColumnDataStructure;
import com.accelario.masking.model.storage.ForeignKeyMetadata;
import com.accelario.masking.model.storage.Parameter;
import com.accelario.masking.model.storage.Schema;
import com.accelario.masking.model.storage.record.DataSourceRecord;
import com.accelario.masking.model.storage.record.EnvironmentRecord;
import com.accelario.masking.model.storage.record.RuleRecord;
import com.accelario.masking.model.storage.record.TableRecord;
import com.accelario.masking.utils.CollectionUtils;
import com.accelario.masking.utils.ExceptionUtils;
import com.accelario.masking.utils.StringUtils;
import com.accelario.masking.utils.XmlUtils;
import com.mchange.util.DuplicateElementException;
import lombok.extern.slf4j.Slf4j;

import javax.inject.Inject;
import javax.validation.ValidationException;
import javax.ws.rs.NotFoundException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static com.accelario.masking.enums.DataSourceType.*;
import static com.accelario.masking.utils.StringUtils.isEmpty;
import static java.text.MessageFormat.format;

/**
 * @author ashalimov
 */
@Slf4j
public class TableService extends BaseService {

  private static final int COLUMN_SAMPLE_VALUES_COUNT = 10;
  private static final String SCHEMA_NAME_IS_REQUIRED = "Schema name is required";
  private static final String ENVIRONMENT_WITH_ID_WAS_NOT_FOUND = "Environment with ID ''{0}'' was not found";
  private static final Set<DataSourceType> DB_TYPES_FOR_CALCULATION = EnumSet.of(ORACLE, DB2_ZOS, MSSQL, DB2_AS400);
  private static final ConcurrentMap<String, Object> ENVIRONMENT_LOCKS = new ConcurrentHashMap<>();
  // the type the UI lists rules for when it picks a rule for an embedded key, so the PUT accepts exactly what the UI offers
  private static final String EMBEDDED_KEY_COLUMN_TYPE = "CHAR";

  private static Object environmentLock(String environmentId) {
    return ENVIRONMENT_LOCKS.computeIfAbsent(String.valueOf(environmentId), id -> new Object());
  }

  private final EnvironmentService environmentService;
  private final RuleService ruleService;
  private final DataSourceService dataSourceService;

  private final ExecutionManager executionManager;

  @Inject
  public TableService(EventService eventService, DataSourceService dataSourceService, EnvironmentService environmentService,
                      RuleService ruleService, ExecutionManager executionManager) {
    super(eventService);
    this.environmentService = environmentService;
    this.ruleService = ruleService;
    this.dataSourceService = dataSourceService;
    this.executionManager = executionManager;
    logger.debug("{} created", getClass().getSimpleName());
  }

  public List<TableRecord> getTables(String environmentId, String schemaName) {
    logger.debug("getTables environmentId = '{}', schemaName = '{}'", environmentId, schemaName);
    if (isEmpty(schemaName)) {
      throw new NotFoundException(SCHEMA_NAME_IS_REQUIRED);
    }
    Environment environment = environmentService.getOrThrow(environmentId);
    Schema schema = CollectionUtils.getObjectWithNameOrThrow(environment.getSchemas(), schemaName, false);
    return schema.getTables();
  }

  public List<TableRecord> getTablesByIds(String environmentId, List<String> tableIds) {
    logger.debug("getTablesByIds environmentId = '{}', tableIds = '{}'", environmentId, tableIds);
    Environment environment = environmentService.getOrThrow(environmentId);
    Set<String> idSet = new HashSet<>(tableIds);
    return environment.getSchemas().stream()
      .flatMap(schema -> schema.getTables().stream())
      .filter(table -> idSet.contains(table.getId()))
      .collect(Collectors.toList());
  }

  public EnvironmentTreeResponse getTablesInfoTree(String environmentId) {
    logger.debug("getTablesInfoList environmentId = '{}'", environmentId);
    Environment environment = environmentService.getOrThrow(environmentId);
    List<SchemaWithTableTreeItems> results = new ArrayList<>();
    for (Schema schema : environment.getSchemas()) {
      List<TableTreeItem> tables = schema.getTables().stream()
        .map(table -> {
          boolean mask = false;
          boolean containForeignKeys = false;
          for (Column column : table.getColumns()) {
            if (mask
              && containForeignKeys) {
              break;
            }

            if (!mask
              && column.isOkForMasking()) {
              mask = true;
            }
            if (!containForeignKeys
              && column.isForeignKey()) {
              containForeignKeys = true;
            }
          }
          boolean where = !isEmpty(table.getWhereClause());
          return new TableTreeItem(table.getId(), table.getName(), table.isActive(), mask, where, containForeignKeys);
        })
        .collect(Collectors.toList());

      results.add(new SchemaWithTableTreeItems(schema.getName(), tables));
    }

    calculateTotalDataToMaskSize(environment, false);
    return new EnvironmentTreeResponse(results, environment.getTotalDataToMaskSize(), environment.getTotalDataToMaskError());
  }

  public void calculateTotalDataToMaskSize(Environment environment, boolean forceCalculate) {
    try {
      if (environment.getTotalDataToMaskSize() != null && !forceCalculate) {
        return;
      }

      if (!DB_TYPES_FOR_CALCULATION.contains(environment.getDataSource().getDataSourceType())) {
        environment.setTotalDataToMaskSize(-2L);
      }

      Set<TableRecord> tablesForMasking = environment.getSchemas().stream()
              .map(Schema::getTables)
              .flatMap(Collection::stream)
              .filter(TableRecord::isActive)
              .filter(t -> t.getColumns().stream().anyMatch(Column::isOkForMasking))
              .collect(Collectors.toCollection(HashSet::new));

      if (tablesForMasking.isEmpty()) {
        environment.setTotalDataToMaskSize(-2L);
      } else {
        String dataSourceName = environment.getDataSource().getName();
        DataSourceRecord dataSource = dataSourceService.getByName(dataSourceName);
        if (dataSource == null) {
          throw new NotFoundException(format("DataSource was not defined for Environment ''{0}'' ", environment.getName()));
        }
        DataSourceHandler dataSourceHandler = DataSourceHandlerFactory.createHandler(dataSource);
        if (dataSourceHandler == null) {
          throw new NotFoundException(format("DataSource handler was not defined for Environment ''{0}'' ", environment.getName()));
        }

        DataSize dataSize = dataSourceHandler.calculateTotalSizeBy(tablesForMasking);
        environment.setTotalDataToMaskSize(dataSize.getBytes());
        environment.setTotalDataToMaskError(dataSize.getErrorMessage());
      }
      if (!forceCalculate) {
        environmentService.saveWithoutTables(environment);
      }
    } catch (Exception e) {
      logger.error("Could not calculate total data to masking due to error", e);
      environment.setTotalDataToMaskSize(-1L);
      environment.setTotalDataToMaskError(e.getMessage());
    }

  }

  public TableRecord getTable(String environmentId, String schemaName, String tableId) {
    logger.debug("getTable environmentId = '{}', schemaName = '{}', tableId = '{}'", environmentId, schemaName, tableId);
    if (isEmpty(schemaName)) {
      throw new IllegalArgumentException(SCHEMA_NAME_IS_REQUIRED);
    }
    Environment environment = environmentService.getOrThrow(environmentId);
    Schema schema = CollectionUtils.getObjectWithName(environment.getSchemas(), schemaName, false)
      .orElseThrow(() ->
        new NotFoundException(format("Schema with name ''{0}'' was not found in Environment with ID ''{1}''", schemaName, environmentId)));
    return schema.getTables().stream()
      .filter(t -> t.getId().equals(tableId))
      .findFirst()
      .orElseThrow(() ->
        new NotFoundException(format("Table with ID ''{0}'' was not found in Environment with ID ''{1}''", tableId, environmentId)));
  }

  public int setRuleToColumn(SetColumnRuleRequest request, String userInfo) throws ConflictException, DuplicateElementException {
    synchronized (environmentLock(request.getEnvironmentId())) {
      return doSetRuleToColumn(request, userInfo);
    }
  }

  private int doSetRuleToColumn(SetColumnRuleRequest request, String userInfo) throws ConflictException, DuplicateElementException {
    logger.debug("setRuleToColumn {}", request);
    String environmentName = null;
    AtomicInteger affectedColumnsCount = new AtomicInteger(0);
    try {
      Environment environment = environmentService.getOrThrow(request.getEnvironmentId());
      environmentName = environment.getName();
      Optional<Job> conflictJob = executionManager.getConflictJobByEnvironmentId(request.getEnvironmentId());
      if (conflictJob.isPresent()) {
        throw new ConflictException(
          format("Apply a rule operation cannot be performed on an Environment with an active job: {0}", conflictJob.get().getDetails().getType()));
      }
      if (request.isApplyToAll()) {
        List<Column> columnsForRuleApply =
          environment.getSchemas().stream()
            .flatMap(schema -> schema.getTables().stream())
            .flatMap(table -> table.getColumns().stream())
            .filter(column -> column.getName().equals(request.getColumnName()))
            .collect(Collectors.toList());
        columnsForRuleApply.forEach(column -> {
          if (null == request.getDataStructure()) {
            setRuleToUsualColumn(request, column, environment);
          } else {
            setRulesToEmbeddedColumns(request, column, environment.getDataSourceType());
          }
          affectedColumnsCount.incrementAndGet();
        });
      } else {
        Column column =
          environment.getColumn(request.getSchemaName(), request.getTableName(), request.getColumnName())
            .orElseThrow(() ->
              new NotFoundException(
                format("Column ''{0}.{1}.{2}'' was not found in Environment with ID ''{3}''", request.getSchemaName(),
                  request.getTableName(), request.getColumnName(), request.getEnvironmentId())));
      /*if (environment.getLastSearchRunParameters().isExcludeNonBusinessColumns()
        && ColumnSpecialAttention.isNonBusinessColumn(column.getSpecialAttentions())) {
        throw new ValidationException("Can not set a rule to non-business column");
      }*/ // commented because user can change parameters of rule which already set
        if (null == request.getDataStructure()) {
          setRuleToUsualColumn(request, column, environment);
        } else {
          setRulesToEmbeddedColumns(request, column, environment.getDataSourceType());
        }
        affectedColumnsCount.incrementAndGet();
      }

      long numRules = environment.getSchemas().stream()
              .filter(s -> s.getName().equals(request.getSchemaName()))
              .map(Schema::getTables)
              .flatMap(Collection::stream)
              .filter(t -> t.getName().equals(request.getTableName()))
              .map(TableRecord::getColumns)
              .flatMap(Collection::stream)
              .filter(Column::isOkForMasking)
              .count();

      if ((numRules == 0 && isEmpty(request.getRuleId())) || (numRules == 1 && !isEmpty(request.getRuleId()))) {
        calculateTotalDataToMaskSize(environment, true);
      }

      environmentService.save(environment);
    } catch (Exception e) {
      ErrorUI error = new ErrorUI(0, e.getMessage(), ExceptionUtils.getStackTrace(e));
      eventService.createEvent(
        new Event(format("Failed to apply masking rule to environment ''{0}'' due to ''{1}''", environmentName, e.getMessage()),
          SeverityType.ERROR, ComponentType.ENVIRONMENTS, EventAction.UPDATE_MASKING, environmentName, request.getEnvironmentId(),
          StatusMessage.Status.FAIL.name(), userInfo),
        error
      );
      throw e;
    }

    return affectedColumnsCount.get();
  }

  public void clearAllColumnRules(ClearAllColumnRulesRequest request, String userInfo) throws ConflictException {
    synchronized (environmentLock(request.getEnvironmentId())) {
      doClearAllColumnRules(request, userInfo);
    }
  }

  private void doClearAllColumnRules(ClearAllColumnRulesRequest request, String userInfo) throws ConflictException {
    logger.debug("clearAllColumnRules {}", request);
    String environmentName = null;
    try {
      Environment environment = environmentService.getOrThrow(request.getEnvironmentId());
      environmentName = environment.getName();
      Optional<Job> conflictJob = executionManager.getConflictJobByEnvironmentId(request.getEnvironmentId());
      if (conflictJob.isPresent()) {
        throw new ConflictException(
          format("Clear all rules operation cannot be performed on an Environment with an active job: {0}",
            conflictJob.get().getDetails().getType()));
      }
      TableRecord table = environment.getTableOrThrow(request.getSchemaName(), request.getTableName());
      for (Column column : table.getColumns()) {
        column.setRule(null);
        column.setParameters(null);
      }
      if (request.isFkApply()) {
        for (ForeignKeyMetadata fk : environment.getForeignKeys()) {
          if (fk.getMasterSchemaName().equalsIgnoreCase(request.getSchemaName())
            && fk.getMasterTableName().equalsIgnoreCase(request.getTableName())) {
            environment.getTable(fk.getSchemaName(), fk.getTableName())
              .flatMap(referencingTable -> referencingTable.getColumns().stream()
                .filter(col -> col.getName().equalsIgnoreCase(fk.getColumn()))
                .findFirst())
              .ifPresent(col -> {
                col.setRule(null);
                col.setParameters(null);
              });
          }
        }
      }
      calculateTotalDataToMaskSize(environment, true);
      environmentService.save(environment);
    } catch (Exception e) {
      ErrorUI error = new ErrorUI(0, e.getMessage(), ExceptionUtils.getStackTrace(e));
      eventService.createEvent(
        new Event(format("Failed to clear all masking rules for environment ''{0}'' due to ''{1}''", environmentName, e.getMessage()),
          SeverityType.ERROR, ComponentType.ENVIRONMENTS, EventAction.UPDATE_MASKING, environmentName, request.getEnvironmentId(),
          StatusMessage.Status.FAIL.name(), userInfo),
        error
      );
      throw e;
    }
  }

  private void setRuleToUsualColumn(SetColumnRuleRequest request, Column column, Environment environment) {
    RuleRecord rule = null;
    if (!isEmpty(request.getRuleId())) {
      if (column.isComputed()) {
        throw new ValidationException(format(
          "Masking cannot be configured on computed column ''{0}''. Its value is derived by the database and cannot be modified.",
          column.getName()));
      }
      if (column.isNotMaskable()) {
        throw new ValidationException(format("Masking cannot be configured on column ''{0}'': it does not support any masking rule", column.getName()));
      }
      rule = ruleService.get(request.getRuleId());
      if (null == rule) {
        throw new NotFoundException(format("Rule with ID ''{0}'' was not found", request.getRuleId()));
      }
      if (!ruleService.isRuleAssignableToColumn(rule, column, environment.getDataSourceType())) {
        throw new ValidationException(format(
          "Masking rule ''{0}'' is not compatible with column ''{1}'' of type {2}({3})",
          rule.getName(), column.getName(), column.getType(), column.getSize()));
      }
    }

    column.setDataStorage(null);
    column.setRule(rule);
    column.setParameters(request.getParameters());
    if (request.isFkApply()) { // another columns should be changed consistently
      Set<ColumnMetadata> allFkColumnsExceptCurrent =
        environment.getAllFkColumns(request.getSchemaName(), request.getTableName(), request.getColumnName());
      if (null != rule) {
        for (ColumnMetadata curColumnMd : allFkColumnsExceptCurrent) {
          Column fkColumn = environment.getColumnOrThrow(curColumnMd.getSchema(), curColumnMd.getTable(), curColumnMd.getColumn());
          if (!ruleService.isRuleAssignableToColumn(rule, fkColumn, environment.getDataSourceType())) {
            throw new ValidationException(format(
              "Masking rule ''{0}'' is not compatible with foreign-key column ''{1}.{2}.{3}'' of type {4}({5})",
              rule.getName(), curColumnMd.getSchema(), curColumnMd.getTable(), curColumnMd.getColumn(), fkColumn.getType(), fkColumn.getSize()));
          }
        }
      }
      for (ColumnMetadata curColumnMd : allFkColumnsExceptCurrent) {
        Column fkColumn = environment.getColumnOrThrow(curColumnMd.getSchema(), curColumnMd.getTable(), curColumnMd.getColumn());
        fkColumn.setRule(rule);
        fkColumn.setParameters(request.getParameters());
      }
    }
  }

  private void setRulesToEmbeddedColumns(SetColumnRuleRequest setColumnRuleRequest, Column column, DataSourceType dataSourceType) {
    validateEmbeddedKeyNames(setColumnRuleRequest.getDataStructure());
    Map<String, RuleRecord> rulesCache = new HashMap<>();
    validateEmbeddedKeyRules(setColumnRuleRequest.getDataStructure(), column, rulesCache, dataSourceType);
    column.setRule(null);
    column.setParameters(null);
    if (null == column.getDataStorage()) {
      column.setDataStorage(
        new ColumnDataStructure()
          .setType(setColumnRuleRequest.getDataStructure().getType())
      );
    }
    List<Column> columnsToRemove = new ArrayList<>();

    // change embedded columns
    for (Column oldEmbeddedColumn : column.getDataStorage().getColumns()) {
      Optional<ColumnUI> embeddedColumnOptional =
        CollectionUtils.getObjectWithName(setColumnRuleRequest.getDataStructure().getColumns(), oldEmbeddedColumn.getName(), false);
      if (embeddedColumnOptional.isPresent()) {
        ColumnUI newEmbeddedColumn = embeddedColumnOptional.get();
        RuleRecord rule = null;
        List<Parameter> parameters = null;
        if (!isEmpty(newEmbeddedColumn.getRuleId())) {
          rule = getRuleById(newEmbeddedColumn.getRuleId(), rulesCache);
          parameters = newEmbeddedColumn.getParameters();
        }
        oldEmbeddedColumn.setRule(rule);
        oldEmbeddedColumn.setParameters(parameters);
      } else {
        columnsToRemove.add(oldEmbeddedColumn);
      }
    }

    // remove embedded columns
    column.getDataStorage().getColumns()
      .removeAll(columnsToRemove);

    // add embedded columns
    for (ColumnUI columnUI : setColumnRuleRequest.getDataStructure().getColumns()) {
      Optional<Column> columnOptional = CollectionUtils.getObjectWithName(column.getDataStorage().getColumns(), columnUI.getName(), false);
      if (!columnOptional.isPresent()) {
        Column columnToAdd =
          new Column(columnUI.getName(), column.getType(), column.getOriginalType(), column.getSize(), column.getScale(),
            column.getSpecialAttentions());
        RuleRecord rule = null;
        List<Parameter> parameters = null;
        if (!isEmpty(columnUI.getRuleId())) {
          rule = getRuleById(columnUI.getRuleId(), rulesCache);
          parameters = columnUI.getParameters();
        }
        columnToAdd.setRule(rule);
        columnToAdd.setParameters(parameters);
        column.getDataStorage().getColumns().add(columnToAdd);
      }
    }
  }

  // only a new or changed assignment is checked, so a rule saved earlier never blocks saving the other keys of the column
  private void validateEmbeddedKeyRules(ColumnDataStructureUI dataStructure, Column column, Map<String, RuleRecord> rulesCache, DataSourceType dataSourceType) {
    Column embeddedKeyColumn = new Column(column.getName(), EMBEDDED_KEY_COLUMN_TYPE, column.getSize(), column.getScale());
    for (ColumnUI embeddedKey : dataStructure.getColumns()) {
      if (isEmpty(embeddedKey.getRuleId())) {
        continue;
      }
      RuleRecord rule = getRuleById(embeddedKey.getRuleId(), rulesCache);
      if (!isRuleAssignedToEmbeddedKey(column, embeddedKey.getName(), rule)
        && !ruleService.isRuleCompatibleWithColumn(rule, embeddedKeyColumn, dataSourceType)) {
        throw new ValidationException(format("Masking rule ''{0}'' is not compatible with embedded key ''{1}'' of column ''{2}''",
          rule.getName(), embeddedKey.getName(), column.getName()));
      }
    }
  }

  private boolean isRuleAssignedToEmbeddedKey(Column column, String keyName, RuleRecord rule) {
    if (null == column.getDataStorage()) {
      return false;
    }
    Optional<Column> storedKey = CollectionUtils.getObjectWithName(column.getDataStorage().getColumns(), keyName, false);
    return storedKey.isPresent() && null != storedKey.get().getRule() && Objects.equals(storedKey.get().getRule().getId(), rule.getId());
  }

  private void validateEmbeddedKeyNames(ColumnDataStructureUI dataStructure) {
    if (DataStorageType.DATA_STORAGE_XML != dataStructure.getType()) {
      return;
    }
    for (ColumnUI embeddedColumn : dataStructure.getColumns()) {
      String keyName = null == embeddedColumn.getName() ? "" : embeddedColumn.getName().trim();
      if (keyName.indexOf(XmlUtils.PATH_SEPARATOR) < 0) {
        continue;
      }
      if (XmlUtils.isEmbeddedStringPath(keyName)) {
        throw new ValidationException(format(
          "Key name ''{0}'' combines a ''{1}'' path with an embedded JSON/XML path, which is not supported. Use one or the other.",
          keyName, XmlUtils.PATH_SEPARATOR));
      }
      if (XmlUtils.hasEmptyPathSegment(keyName)) {
        throw new ValidationException(format("Key name ''{0}'' has an empty ''{1}'' path segment and would address nothing.",
          keyName, XmlUtils.PATH_SEPARATOR));
      }
    }
  }

  private RuleRecord getRuleById(String ruleId, Map<String, RuleRecord> rulesCache) {
    RuleRecord rule = rulesCache.get(ruleId);
    if (null == rule) {
      rule = ruleService.get(ruleId);
      rulesCache.put(ruleId, rule);
      if (null == rule) {
        throw new NotFoundException(format("Rule with ID ''{0}'' was not found", ruleId));
      }
    }
    return rule;
  }

  public void updateTables(UpdateTablesRequest request) throws NotFoundException, ConflictException {
    synchronized (environmentLock(request.getEnvironmentId())) {
      doUpdateTables(request);
    }
  }

  private void doUpdateTables(UpdateTablesRequest request) throws NotFoundException, ConflictException {
    logger.debug("updateAllTables {}", request);
    Environment environment = environmentService.getEnvironmentLightById(request.getEnvironmentId());
    if (null == environment) {
      throw new NotFoundException(format(ENVIRONMENT_WITH_ID_WAS_NOT_FOUND, request.getEnvironmentId()));
    }
    Optional<Job> conflictJob = executionManager.getConflictJobByEnvironmentId(request.getEnvironmentId());
    if (conflictJob.isPresent()) {
      throw new ConflictException(
        format("Set a table active status operation cannot be performed on an Environment with an active job: {0}",
          conflictJob.get().getDetails().getType()));
    }

    Set<ColumnMetadata> allFkTables = new HashSet<>();
    for (SchemaWithTableNames schemaWithTables : request.getSchemas()) {
      for (String tableName : schemaWithTables.getTableNames()) {
        TableRecord table = environment.getTableOrThrow(schemaWithTables.getName(), tableName);
        table.setActive(request.isActive());

        if (request.isFkApply()) { // collect fk tables
          for (Column column : table.getColumns()) {
            allFkTables.addAll(environment.getAllFkColumns(schemaWithTables.getName(), tableName, column.getName()).stream()
              .map(columnMetadata -> new ColumnMetadata(columnMetadata.getSchema(), columnMetadata.getTable(), null))
              .collect(Collectors.toSet()));
          }
        }
      }
    }
    for (ColumnMetadata tableMetadata : allFkTables) { // another tables should be changed consistently
      try {
        TableRecord table = environment.getTableOrThrow(tableMetadata.getSchema(), tableMetadata.getTable());
        table.setActive(request.isActive());
      } catch (Exception e) {
        logger.warn("Unable to update state for FK table '{}.{}': {}. Probably it wasn't added to Environment: name='{}', id='{}'.",
          tableMetadata.getSchema(), tableMetadata.getTable(), e.getMessage(), environment.getName(), environment.getId());
      }
    }

    calculateTotalDataToMaskSize(environment, true);
    environmentService.saveLight(environment);
  }

  public void updateTableColumns(UpdateColumnsRequest request) throws NotFoundException, ConflictException {
    synchronized (environmentLock(request.getEnvironmentId())) {
      doUpdateTableColumns(request);
    }
  }

  private void doUpdateTableColumns(UpdateColumnsRequest request) throws NotFoundException, ConflictException {
    logger.debug("updateTableColumns {}", request);

    Environment environment = environmentService.getEnvironmentLightById(request.getEnvironmentId());
    if (environment == null) {
      throw new NotFoundException(format(ENVIRONMENT_WITH_ID_WAS_NOT_FOUND, request.getEnvironmentId()));
    }
    Optional<Job> conflictJob = executionManager.getConflictJobByEnvironmentId(request.getEnvironmentId());
    if (conflictJob.isPresent()) {
      throw new ConflictException(
              format("Set a table active status operation cannot be performed on an Environment with an active job: {0}",
                      conflictJob.get().getDetails().getType()));
    }

    for (TableWithColumnNames tableWithColumnNames: request.getColumns()) {
      Set<String> columnNames = tableWithColumnNames.getColumnNames();
      TableRecord table = environment.getTableOrThrow(request.getSchemaName(), tableWithColumnNames.getTableName());
      List<Column> columnsToUpdate = table.getColumns();
      if (columnNames != null && columnNames.isEmpty()) {
        continue;
      } else if (!CollectionUtils.isEmpty(columnNames)) {
        columnsToUpdate = table.getColumns().stream()
                .filter(c -> columnNames.contains(c.getName()))
                .collect(Collectors.toList());
      }

      columnsToUpdate.forEach(column -> column.setActive(request.isActive()));
    }

    calculateTotalDataToMaskSize(environment, true);
    environmentService.saveLight(environment);
  }

  public void setWhereClause(String environmentId, String schemaName, String tableName, String whereClause) throws DataMaskingException,
    ConflictException {
    synchronized (environmentLock(environmentId)) {
      doSetWhereClause(environmentId, schemaName, tableName, whereClause);
    }
  }

  private void doSetWhereClause(String environmentId, String schemaName, String tableName, String whereClause) throws DataMaskingException,
    ConflictException {
    logger.debug("setWhereClauseRequest environmentId = '{}', schemaName = '{}', tableName = '{}', whereClause = '{}'", environmentId, schemaName, tableName, whereClause);
    validateWhereClauseRequest(environmentId, schemaName, tableName, whereClause);
    Environment environment = environmentService.getOrThrow(environmentId);
    Optional<Job> conflictJob = executionManager.getConflictJobByEnvironmentId(environmentId);
    if (conflictJob.isPresent()) {
      throw new ConflictException(
        format("Set a where clause operation cannot be performed on an Environment with an active job: {0}",
          conflictJob.get().getDetails().getType()));
    }

    TableRecord table = environment.getTable(schemaName, tableName)
      .orElseThrow(() -> new NotFoundException(format("Table with name ''{1}'' in schema ''{0}'' was not found", schemaName, tableName)));
    table.setWhereClause(whereClause);
    environmentService.save(environment);
  }

  public void setSpecialHebrewTreatment(String environmentId, String schemaName, String tableName,
    boolean useSpecialHebrewTreatmentDb2As400) throws DataMaskingException, ConflictException {
    synchronized (environmentLock(environmentId)) {
      doSetSpecialHebrewTreatment(environmentId, schemaName, tableName, useSpecialHebrewTreatmentDb2As400);
    }
  }

  private void doSetSpecialHebrewTreatment(String environmentId, String schemaName, String tableName,
    boolean useSpecialHebrewTreatmentDb2As400) throws DataMaskingException, ConflictException {
    logger.debug("setSpecialHebrewTreatment environmentId = '{}', schemaName = '{}', tableName = '{}', value = '{}'",
      environmentId, schemaName, tableName, useSpecialHebrewTreatmentDb2As400);
    Objects.requireNonNull(environmentId, "EnvironmentId " + Constants.MUST_NOT_BE_NULL);
    Objects.requireNonNull(tableName, "TableName " + Constants.MUST_NOT_BE_NULL);
    if (isEmpty(schemaName)) {
      throw new DataMaskingException(SCHEMA_NAME_IS_REQUIRED);
    }
    Environment environment = environmentService.getOrThrow(environmentId);
    Optional<Job> conflictJob = executionManager.getConflictJobByEnvironmentId(environmentId);
    if (conflictJob.isPresent()) {
      throw new ConflictException(
        format("Set a special Hebrew treatment operation cannot be performed on an Environment with an active job: {0}",
          conflictJob.get().getDetails().getType()));
    }

    TableRecord table = environment.getTable(schemaName, tableName)
      .orElseThrow(() -> new NotFoundException(format("Table with name ''{1}'' in schema ''{0}'' was not found", schemaName, tableName)));
    table.setUseSpecialHebrewTreatmentDb2As400(useSpecialHebrewTreatmentDb2As400);
    environmentService.save(environment);
  }

  public int testWhereClause(String environmentId, String schemaName, String tableName, String whereClause) throws DataMaskingException {
    logger.debug("testWhereClause environmentId = '{}', schemaName = '{}', tableName = '{}', whereClause = '{}'", environmentId, schemaName, tableName, whereClause);
    validateWhereClauseRequest(environmentId, schemaName, tableName, whereClause);
    String dataSourceName = null;
    DataSourceRecord dataSource = null;
    EnvironmentRecord environmentRecord = null;
    try {
      environmentRecord = environmentService.get(environmentId);
      dataSourceName = environmentRecord.getDataSourceName();
      dataSource = dataSourceService.getByName(dataSourceName);
    } catch (Exception e) {
      logger.error(ExceptionUtils.getStackTrace(e));
    }
    if (null == environmentRecord) {
      throw new NotFoundException(format(ENVIRONMENT_WITH_ID_WAS_NOT_FOUND, environmentId));
    }
    if (null == dataSource) {
      if (isEmpty(dataSourceName)) {
        throw new NotFoundException(format("DataSource was not defined for Environment ''{0}'' ", environmentRecord.getName()));
      } else {
        throw new NotFoundException(format("DataSource with name ''{0}'' was not found", dataSourceName));
      }
    }

    if (DataSourceType.isFileType(dataSource.getDataSourceType())) {
      throw new DataMaskingException("Where clause is not supported for file-based data sources");
    }

    int result = 0;
    DataSourceHandler dataSourceHandler = DataSourceHandlerFactory.createHandler(dataSource);
    if (dataSourceHandler instanceof DB2As400Handler) {
      DatabaseConnectionParameters dbParameters = dataSource.getDbParameters();
      String existingCustomProperty = dbParameters.getCustomProperty();
      if (isEmpty(existingCustomProperty) || !existingCustomProperty.contains("errors=")) {
        String newCustomProperty = isEmpty(existingCustomProperty)
          ? "errors=basic"
          : existingCustomProperty + ";errors=basic";
        dbParameters.setCustomProperty(newCustomProperty);
      }
    }
    if (Arrays.asList(ATLAS_MONGODB, MONGODB, QDRANT).contains(dataSourceHandler.getDataSource().getDataSourceType())) {
      result = (int) dataSourceHandler.getRowsCount(schemaName, tableName, whereClause);
    } else {
      String selectSql = dataSourceHandler.getTableRowsCountQuery(schemaName, tableName, whereClause);
      try (Connection connection = dataSourceHandler.createConnection();
           PreparedStatement preparedStatementSelect = connection.prepareStatement(selectSql);
           ResultSet resultSet = preparedStatementSelect.executeQuery()) {
        if (resultSet.next()) {
          result = resultSet.getInt("ROWCOUNT");
        }
      } catch (SQLException e) {
        throw new DataMaskingException(e.getMessage());
      }

      catch (Exception e) {
        logger.error(ExceptionUtils.getStackTrace(e));
        String exceptionMessage;
        try {
          exceptionMessage = "Syntax error: " + whereClause.split("=")[1] + " is not valid in the context where it is used";
        } catch (Exception ex) {
          exceptionMessage = e.getMessage();
        }
        throw new DataMaskingException(exceptionMessage);
      }
    }
    return result;
  }

  private void validateWhereClauseRequest(String environmentId, String schemaName, String tableName, String whereClause) throws DataMaskingException {
    Objects.requireNonNull(environmentId, "EnvironmentId " + Constants.MUST_NOT_BE_NULL);
    Objects.requireNonNull(tableName, "TableName " + Constants.MUST_NOT_BE_NULL);
    Objects.requireNonNull(whereClause, "WhereClause " + Constants.MUST_NOT_BE_NULL);
    if (isEmpty(schemaName)) {
      throw new DataMaskingException(SCHEMA_NAME_IS_REQUIRED);
    }
  }

  public Map<String, List<String>> getColumnSampleValues(String environmentId, String schemaName, String tableName, String columnName) throws DataMaskingException {
    logger.debug("getColumnSampleValues environmentId='{}', schemaName='{}', tableName='{}', columnName='{}'", environmentId, schemaName, tableName, columnName);
    EnvironmentRecord environmentRecord = environmentService.get(environmentId);
    if (null == environmentRecord) {
      throw new NotFoundException(format(ENVIRONMENT_WITH_ID_WAS_NOT_FOUND, environmentId));
    }
    DataSourceRecord dataSource = dataSourceService.getByName(environmentRecord.getDataSourceName());
    if (null == dataSource) {
      throw new NotFoundException(format("DataSource ''{0}'' was not found", environmentRecord.getDataSourceName()));
    }
    Environment environment = environmentService.buildEnvironmentFromStorage(environmentRecord);
    TableRecord table = environment.getTable(schemaName, tableName)
      .orElseThrow(() -> new NotFoundException(format("Table ''{0}.{1}'' was not found", schemaName, tableName)));
    Column column = table.getColumns().stream()
      .filter(c -> c.getName().equals(columnName))
      .findFirst()
      .orElseThrow(() ->
        new NotFoundException(format("Column ''{0}'' was not found in table ''{1}.{2}''", columnName, schemaName, tableName)));
    boolean isXmlWithDataStorage = column.getDataStorage() != null
        && column.getDataStorage().getType() == DataStorageType.DATA_STORAGE_XML;
    boolean isJsonWithDataStorage = column.getDataStorage() != null
        && column.getDataStorage().getType() == DataStorageType.DATA_STORAGE_JSON;
    boolean isWithDataStorage = isXmlWithDataStorage || isJsonWithDataStorage;
    if (column.getOriginalType().toUpperCase().contains("XML")
        && !isXmlWithDataStorage) {
      Map<String, List<String>> result = new LinkedHashMap<>();
      result.put(columnName, Collections.singletonList("Cannot show XML datatype"));
      return result;
    }
    if (column.getOriginalType().toUpperCase().contains("JSON")
        && !isJsonWithDataStorage) {
      Map<String, List<String>> result = new LinkedHashMap<>();
      result.put(columnName, Collections.singletonList("Cannot show JSON datatype"));
      return result;
    }
    if (DataSourceType.isFileType(dataSource.getDataSourceType())) {
      throw new DataMaskingException("View values is not supported for file-based data sources");
    }
    DataSourceHandler handler = DataSourceHandlerFactory.createHandler(dataSource);
    try {
      DataSample dataSample = handler.getDataSample(table, Collections.singletonList(column), COLUMN_SAMPLE_VALUES_COUNT, SearchOptimizationType.PERFORMANCE, COLUMN_SAMPLE_VALUES_COUNT);
      Map<String, List<String>> result = new LinkedHashMap<>();
      if (isWithDataStorage) {
        for (Column embeddedColumn : column.getDataStorage().getColumns()) {
          String internalKey = columnName + ColumnIdentity.DELIMITER + embeddedColumn.getName();
          String displayKey = embeddedColumn.getName();
          result.put(displayKey, dataSample.getColumnsData().getOrDefault(internalKey, Collections.emptyList())
              .stream()
              .limit(COLUMN_SAMPLE_VALUES_COUNT)
              .map(Object::toString)
              .collect(Collectors.toList()));
        }
      } else {
        result.put(columnName, dataSample.getColumnsData().getOrDefault(columnName, Collections.emptyList())
            .stream()
            .limit(COLUMN_SAMPLE_VALUES_COUNT)
            .map(Object::toString)
            .collect(Collectors.toList()));
      }
      return result;
    } catch (SQLException e) {
      throw new DataMaskingException(e.getMessage());
    } finally {
      handler.close();
    }
  }
}