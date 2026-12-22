package com.accelario.masking.jobs;

import com.accelario.masking.enums.Constants;
import com.accelario.masking.enums.DataSourceType;
import com.accelario.masking.exceptions.AppExceptionRuntime;
import com.accelario.masking.jobs.mask.MaskJob;
import com.accelario.masking.jobs.mask.MongoDBMaskJob;
import com.accelario.masking.jobs.mask.vector.QdrantMaskJob;
import com.accelario.masking.jobs.mask.application.AppMaskJob;
import com.accelario.masking.jobs.mask.file.FileMaskJob;
import com.accelario.masking.jobs.mask.sql.SQLMaskJob;
import com.accelario.masking.jobs.refresh.*;
import com.accelario.masking.jobs.search.SQLEnvironmentSearchJob;
import com.accelario.masking.jobs.search.SearchJob;

import static java.text.MessageFormat.format;

public class JobFactory {

  private JobFactory() {
    // to prevent create such object
  }

  public static RefreshJob createRefreshJob(DataSourceType dataSourceType) {
    if (DataSourceType.isSQLType(dataSourceType)) {
      return new SQLEnvironmentRefreshJob();
    } else if (DataSourceType.isFileType(dataSourceType)) {
      return new FileEnvironmentRefreshJob();
    } else if (DataSourceType.isApplicationType(dataSourceType)) {
      return new SalesforceEnvironmentRefreshJob();
    } else if (DataSourceType.isMongoDBType(dataSourceType)) {
      return new MongoDBEnvironmentRefreshJob();
    } else if (DataSourceType.isVectorType(dataSourceType)) {
      return new QdrantEnvironmentRefreshJob();
    } else {
      throw new AppExceptionRuntime(format(Constants.DATASOURCE_NOT_SUPPORTED, dataSourceType));
    }
  }

  public static SearchJob createSearchJob(DataSourceType dataSourceType) {
    if (DataSourceType.isSQLType(dataSourceType)) {
      return new SQLEnvironmentSearchJob();
    } else if (DataSourceType.isFileType(dataSourceType)) {
      return new SQLEnvironmentSearchJob(); // the handler of a file type samples the scanned file
    } else if (DataSourceType.isMongoDBType(dataSourceType)) {
      return new SQLEnvironmentSearchJob(); // for current moment almost all logics are the same
    } else if (DataSourceType.isVectorType(dataSourceType)) {
      return null; // no SDS for Qdrant (IM-3929 metadata only)
    } else {
      throw new AppExceptionRuntime(format(Constants.DATASOURCE_NOT_SUPPORTED, dataSourceType));
    }
  }

  public static MaskJob createMaskJob(DataSourceType dataSourceType) {
    if (DataSourceType.isSearchOnlyType(dataSourceType)) {
      return null; // masking is not supported, rejected by JobService before any dereference
    } else if (DataSourceType.isSQLType(dataSourceType)) {
      return new SQLMaskJob();
    } else if (DataSourceType.isFileType(dataSourceType)) {
      return new FileMaskJob();
    } else if (DataSourceType.isNoSQLType(dataSourceType)) {
      return new MongoDBMaskJob();
    } else if (DataSourceType.isApplicationType(dataSourceType)) {
      return new AppMaskJob();
    } else if (DataSourceType.isMongoDBType(dataSourceType)) {
      return new MongoDBMaskJob();
    } else if (DataSourceType.isVectorType(dataSourceType)) {
      return new QdrantMaskJob();
    } else {
      throw new AppExceptionRuntime(format(Constants.DATASOURCE_NOT_SUPPORTED, dataSourceType));
    }
  }

  public static PrivacyAssuranceAnalysisJob createPrivacyAssuranceAnalysisJob() {
    return new PrivacyAssuranceAnalysisJob();
  }
}
