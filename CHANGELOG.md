# Release notes
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/) and this project adheres to 
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased
### Changed
- Update supported hosts for Amazon Keyspaces: add `ap-east-2`, `ap-northeast-3`, `ap-southeast-3`, `ap-southeast-4`,
  `ap-southeast-5`, `ap-southeast-6`, `ap-southeast-7`, `ca-west-1`, `eu-central-2`, `eu-south-1`, `eu-south-2`, 
  `il-central-1`, and `mx-central-1`.

## [5.0.7] - 2026-12-22
### Changed
- Update Jackson dependencies to version 3.3.1.
- Update Semver4j to version 6.2.0.
- Update AWS Secrets Manager SDK to version 2.61.3.
### Fixed
- Fix a vulnerability that allowed CQL injection via quote-edge bypass in `Statement.enquoteIdentifier()` and
  non-lexical query processing in `CassandraStatement.splitStatements()`
  ([GHSA-p3f7-wprw-6gqp](https://github.com/ing-bank/cassandra-jdbc-wrapper/security/advisories/GHSA-p3f7-wprw-6gqp),
  reported by [@boy00720](https://github.com/boy00720)).
- Fix a vulnerability that allowed bypassing the redaction of sensitive values in logs by using case variants of URL 
  parameter names
  ([GHSA-659c-qvp5-jjq4](https://github.com/ing-bank/cassandra-jdbc-wrapper/security/advisories/GHSA-659c-qvp5-jjq4),
  reported by [@bschoening](https://github.com/bschoening)).
- Include `awsSecretName` parameter in the list of values redacted in logs.

## [5.0.6] - 2026-12-14
### Changed
- Update Apache Commons Lang to version 3.22.0.
- Update Jackson dependencies to version 3.3.0.
- Update Semver4j to version 6.1.0.
- Update AWS Secrets Manager SDK to version 2.60.4.
### Fixed
- Fix a vulnerability that exposed the password and Astra token contained within the JDBC URL, when logged at the 
  `trace` level in `JdbcUrlUtil`
  ([GHSA-4f37-f578-947q](https://github.com/ing-bank/cassandra-jdbc-wrapper/security/advisories/GHSA-4f37-f578-947q),
  reported by [@arpitjain099](https://github.com/arpitjain099)).

## [5.0.5] - 2026-11-01
### Changed
- Update Java Driver for Apache Cassandra® to version 4.19.4.
- Update Caffeine to version 3.3.1.
- Update Jackson dependencies to version 3.2.4.
- Update AWS Secrets Manager SDK to version 2.57.7.
### Fixed
- Return expected values when calling
  `CassandraResultSet.getObject(int|String, BigInteger|ByteBuffer|List|Map|Set|TupleValue|UdtValue.class)` instead of 
  throwing an `SQLException` (see issue [#96](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/96)).

## [5.0.4] - 2026-10-07
### Changed
- Update Apache Commons Lang to version 3.21.0.
- Update Caffeine to version 3.3.0.
- Update Jackson dependencies to version 3.2.3.
- Update AWS Secrets Manager SDK to version 2.55.11.
### Fixed
- Exclude old Datastax Java Driver Core, brought by `aws-sigv4-auth-cassandra-java-driver-plugin` dependency, from the 
  classpath (see issue [#93](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/93),
  pull request [#94](https://github.com/ing-bank/cassandra-jdbc-wrapper/pull/94)).
- Return expected value when calling `CassandraResultSet.getObject(int|String, InetAddress.class)` instead of throwing
  an `SQLException` (see issue [#95](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/95)).

## [5.0.3] - 2026-08-25
### Changed
- Update Apache Commons Collections to version 4.6.0.
- Update Astra SDK to version 2.3.2.
- Update Jackson dependencies to version 3.2.2.
- Update AWS Secrets Manager SDK to version 2.53.3.
### Fixed
- Use an extended implementation of `TupleValue`, including a string representation of the value, for tuple values 
  returned by `CassandraResultSet.getObject(String|int)` methods (see issue
  [#92](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/92)). This allows a human-readable string 
  representation of tuple values in tools such as DBeaver.

## [5.0.2] - 2026-07-08
### Changed
- Update Astra SDK to version 2.3.0.
- Update AWS Secrets Manager SDK to version 2.46.21.
### Fixed
- Fix vulnerability exposing AstraDB authentication token in debug logs
  ([CVE-2026-73504](https://www.cve.org/CVERecord?id=CVE-2026-73504) /
  [GHSA-jc42-994r-vvwp](https://github.com/ing-bank/cassandra-jdbc-wrapper/security/advisories/GHSA-jc42-994r-vvwp), 
  reported by [@dyingman1](https://github.com/dyingman1)).

## [5.0.1] - 2026-06-13
### Changed
- Update Java Driver for Apache Cassandra® to version 4.19.3.
- Update Jackson dependencies to version 3.2.0.
- Update AWS Secrets Manager SDK to version 2.46.8.
### Fixed
- Fix issue [#90](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/90): `NullPointerException` was thrown when
  closing empty result sets returned by some methods of `CassandraDatabaseMetaData`.

## [5.0.0] - 2026-05-31
### Added
- Implement methods `createArrayOf(String, Objects[])` and `createBlob()` in `CassandraConnection` and 
  `ManagedConnection` classes.
- Implement methods `closeOnCompletion()` and `isCloseOnCompletion()` in `CassandraStatement` and 
  `ManagedPreparedStatement`. The behavior of `CassandraResultSet.close()` method has been adapted in consequence.
- Implement methods `absolute(int)`, `afterLast()`, `beforeFirst()`, `first()`, `last()`, `previous()` and 
  `relative(int)` in `CassandraResultSet`.
- `PooledCassandraDataSource` now implements `ConnectionPoolDataSource` interface and `getConnection(String, String)`.
- Implement some JDBC API 4.3 methods:
  - in `CassandraDatabaseMetaData`: `getMaxLogicalLobSize()`, `supportsRefCursors()` and `supportsSharding()`.
  - in `CassandraDataSource`: `createConnectionBuilder()`.
  - in `Statement` implementations: methods `enquoteIdentifier(String, boolean)` and `isSimpleIdentifier(String)` are
    adapted to Cassandra-specific rules.
- Add methods `getLocalTime(int | String)` and `getLocalDate(String)` in `CassandraResultSet`.
- Add methods `getLocalTime(int | String)` and `getLocalDate(int | String)` in `CassandraMetadataResultSet`.
- Add support for `BOOLSTYLE` and `DATETIMEFORMAT` options in special CQL commands `COPY FROM` and `COPY TO`.
### Changed
- **BREAKING CHANGE**: upgrade minimal required JRE to 17.
- Update supported hosts for Amazon Keyspaces: add `me-central-1` and dual-stack endpoints (`*.api.aws`).
- Update Apache Commons IO to version 2.22.0.
- Update Apache Commons Lang to version 3.20.0.
- Update Jackson dependencies to version 3.1.3.
- Update Caffeine to version 3.2.4.
- Update Semver4j to version 6.0.0.
- Update Astra SDK to version 2.2.2.
- Update AWS Secrets Manager SDK to version 2.45.0.
- Replace Javax JSR-305 dependency by Jakarta Annotations™ API 3.0.0.
- Return an empty result set instead of a `SQLFeatureNotSupportedException` for the following methods of 
  `CassandraDatabaseMetaData` to respect JDBC API specifications:
  - `getClientInfoProperties()`
  - `getColumnPrivileges(String, String, String, String)`
  - `getCrossReference(String, String, String, String, String, String)`
  - `getExportedKeys(String, String, String)`
  - `getImportedKeys(String, String, String)`
  - `getProcedureColumns(String, String, String, String)`
  - `getProcedures(String, String, String)`
  - `getPseudoColumns(String, String, String, String)`
  - `getSuperTables(String, String, String)`
  - `getSuperTypes(String, String, String)`
  - `getTablePrivileges(String, String, String)`
  - `getVersionColumns(String, String, String)`
### Fixed
- Add missing keywords in the list returned by `CassandraDatabaseMetaData.getSQLKeywords()` method.
- Fix issue [#88](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/88): `CassandraResultSet.getTime()` methods 
  now preserve milliseconds precision and `CassandraResultSet.getObject(x, LocalTime.class)` returns a 
  `java.time.LocalTime` as expected.
### Removed
- Remove deprecated protocol `jdbc:cassandra:dbaas`.
- Remove deprecated `CassandraDataSource` constructors.

## [4.16.9] - 2026-12-22
### Changed
- Update Jackson dependencies to version 2.23.1.
- Update AWS Secrets Manager SDK to version 2.61.3.
### Fixed
- Fix a vulnerability that allowed CQL injection via non-lexical query processing in
  `CassandraStatement.splitStatements()`
  ([GHSA-p3f7-wprw-6gqp](https://github.com/ing-bank/cassandra-jdbc-wrapper/security/advisories/GHSA-p3f7-wprw-6gqp),
  reported by [@boy00720](https://github.com/boy00720)).
- Fix a vulnerability that allowed bypassing the redaction of sensitive values in logs by using case variants of URL
  parameter names
  ([GHSA-659c-qvp5-jjq4](https://github.com/ing-bank/cassandra-jdbc-wrapper/security/advisories/GHSA-659c-qvp5-jjq4),
  reported by [@bschoening](https://github.com/bschoening)).
- Include `awsSecretName` parameter in the list of values redacted in logs.

## [4.16.8] - 2026-12-14
### Changed
- Update Apache Commons Lang to version 3.22.0.
- Update Jackson dependencies to version 2.23.0.
- Update AWS Secrets Manager SDK to version 2.60.4.
### Fixed
- Fix a vulnerability that exposed the password and Astra token contained within the JDBC URL, when logged at the
  `trace` level in `JdbcUrlUtil`
  ([GHSA-4f37-f578-947q](https://github.com/ing-bank/cassandra-jdbc-wrapper/security/advisories/GHSA-4f37-f578-947q),
  reported by [@arpitjain099](https://github.com/arpitjain099)).

## [4.16.7] - 2026-11-01
### Changed
- Update Java Driver for Apache Cassandra® to version 4.19.4.
- Update Jackson dependencies to version 2.22.4.
- Update AWS Secrets Manager SDK to version 2.57.7.

## [4.16.6] - 2026-10-07
### Changed
- Update Apache Commons Lang to version 3.21.0.
- Update Jackson dependencies to version 2.22.3.
- Update AWS Secrets Manager SDK to version 2.55.11.
### Fixed
- Exclude old Datastax Java Driver Core, brought by `aws-sigv4-auth-cassandra-java-driver-plugin` dependency, from the
  classpath (see issue [#93](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/93)).
- Fix connection to Amazon Keyspaces using password from AWS Secret manager.

## [4.16.5] - 2026-08-25
### Changed
- Update Apache Commons Collections to version 4.6.0.
- Update Jackson dependencies to version 2.22.2.
- Update AWS Secrets Manager SDK to version 2.53.3.

## [4.16.4] - 2026-07-08
### Changed
- Update Java Driver for Apache Cassandra® to version 4.19.3.
- Update Apache Commons IO to version 2.22.0.
- Update Apache Commons Lang to version 3.20.0.
- Update Jackson dependencies to version 2.22.0.
- Update AWS Secrets Manager SDK to version 2.46.21.
### Fixed
- Fix vulnerability exposing AstraDB authentication token in debug logs
  ([CVE-2026-73504](https://www.cve.org/CVERecord?id=CVE-2026-73504) /
  [GHSA-jc42-994r-vvwp](https://github.com/ing-bank/cassandra-jdbc-wrapper/security/advisories/GHSA-jc42-994r-vvwp),
  reported by [@dyingman1](https://github.com/dyingman1)).

## [4.16.3] - 2026-03-18
### Changed
- Update Jackson dependencies to version 2.21.1 to fix vulnerability specified in issue
  [#87](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/87).

## [4.16.2] - 2026-02-14
### Changed
- Update Java Driver for Apache Cassandra® to version 4.19.2.
### Fixed
- Fix issue [#86](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/86): return the expected value for
  `Statement.getUpdateCount()` method in accordance with the selected compliance mode.

## [4.16.1] - 2025-10-25
### Changed
- Update Java Driver for Apache Cassandra® to version 4.19.1.
- Update Apache Commons Lang to version 3.19.0.
- Update Jackson dependencies to version 2.20.0.
- Update Semver4j to version 5.8.0.
- Update AWS Secrets Manager SDK to version 2.36.1.
### Fixed
- Fix issue [#85](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/85) when checking the validity of a 
  connection to AstraDB with `CassandraConnection.isValid(int)`.

## [4.16.0] - 2025-08-09
### Added
- Add new specific protocol `jdbc:cassandra:astra` for support of Datastax AstraDB without specifying a secure connect
  bundle.
- Add a parameter `customcodecs` to configure additional custom codecs for the Cassandra session.
### Changed
- Deprecate protocol `jdbc:cassandra:dbaas`, to be replaced by `jdbc:cassandra:astra` protocol in a future release.
- Update Apache Commons Collections to version 4.5.0.
- Update Apache Commons IO to version 2.20.0.
- Update Apache Commons Lang to version 3.18.0.
- Update Jackson dependencies to version 2.19.2.
- Update AWS Secrets Manager SDK to version 2.32.18.
- Update OpenCSV to version 5.12.0.
### Fixed
- Fix implementation of `CassandraDatabaseMetaData.getStringFunctions()`.
- Fix issue [#79](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/79) setting username and password to `null`
  when calling `CassandraDataSource.getConnection()`.
- Fix `NullPointerException` when setting non-String properties in `CassandraDataSource` (see issue 
  [#80](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/80)).

## [4.15.0] - 2025-04-20
### Added
- Add support for the following special CQL commands in `CassandraStatement`:
  - `SOURCE <filename>`
  - `COPY <tableName>[(<columns>)] TO|FROM <target>[ WITH <options>[ AND <options>...]]`
- Add a method `CassandraConnection.setOptionSet(OptionSet)` to programmatically define a custom compliance mode option
  set on a pre-existing connection.
### Changed
- Update Java Driver for Apache Cassandra® to version 4.19.0.
- Allow any type in `vector` since it's now supported by the Java Driver for Apache Cassandra® (see the
  [related issue](https://datastax-oss.atlassian.net/browse/JAVA-3143)).
- Update Apache Commons IO to version 2.19.0.
- Update Jackson dependencies to version 2.18.3.
- Update Semver4j to version 5.6.0.
- Update AWS Secrets Manager SDK to version 2.31.21.
### Fixed
- Add codec for conversion between `Short` and CQL type `tinyint` (see issue
  [#76](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/76)).
- Handle lists of User-Defined Types (UDT) properly when using `CassandraResultSet.getObject(String|int)` methods (see 
  issue [#76](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/76)).
- Use an extended implementation of `UdtValue`, including a string representation of the value, for UDT values returned
  by `CassandraResultSet.getObject(String|int)` methods (see issue 
  [#76](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/76)).
- Add support for collections of `timestamp`, `date` and `time` values (see issue
  [#77](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/77)) by adding specific codecs for 
  `java.sql.Timestamp`, `java.sql.Date` and `java.sql.Time` types.
- Fix `NullPointerException` when checking if the connection using a pre-existing CQL session is done to an Amazon  
  Keyspaces instance (see issue [#78](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/78)) and also improve  
  the implementation of the method `CassandraConnection.isNotConnectedToAmazonKeyspaces()`. 

## [4.14.0] - 2024-12-24
### Added
- Add support for IPv6 addresses in JDBC URL (see pull request [#62](https://github.com/ing-bank/cassandra-jdbc-wrapper/pull/62)).
- Add implementation for the method `CassandraPreparedStatement.setArray(int, Array)`.
- Add a parameter `serialconsistency` to specify the default serial consistency level used by the connection.
- Add support for the special CQL command `SERIAL CONSISTENCY [level]` in `CassandraStatement`.
- Add support for Amazon Keyspaces:
  - Add specific `jdbc:cassandra:aws` protocol to ease connection to Amazon Keyspaces.
  - Add support for Amazon Signature V4 authentication provider.
  - Add support to retrieve connection password from Amazon Secrets manager.
### Changed
- Update Apache Commons IO to version 2.18.0.
- Update Apache Commons Lang to version 3.17.0.
- Update Jackson dependencies to version 2.18.2.
- Update Semver4j to version 5.4.1.
### Fixed
- Do not try to register codecs again (if already done previously) on a pre-existing session to avoid warnings in logs.
- Fix some logging in `SessionHolder` to not leak connection credentials.
- Fix `CodecNotFoundException` when getting complex objects, e.g. collections of collections, from a result set (see
  issue [#75](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/75)).

## [4.13.1] - 2024-09-04
### Fixed
- Fix implementation of `CassandraConnection.toString()` to not leak connection password (see issue 
  [#71](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/71)).

## [4.13.0] - 2024-07-27
### Added
- Add support for switching execution profiles.
- Add implementation for the methods `CassandraResultSet.getArray(int | String)` (see pull request 
  [#55](https://github.com/ing-bank/cassandra-jdbc-wrapper/pull/55)).
- Add support for the special CQL command `CONSISTENCY [level]` in `CassandraStatement` (inspired by pull request
  [#56](https://github.com/ing-bank/cassandra-jdbc-wrapper/pull/56)). 
- Add a method `setComplianceMode(String)` in `CassandraDataSource` to specify a specific compliance mode when getting
  the connection from a `DataSource` (see issue [#68](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/68), 
  pull request [#69](https://github.com/ing-bank/cassandra-jdbc-wrapper/pull/69)).
### Changed
- Update Java Driver for Apache Cassandra® to version 4.18.1.
- Update Apache Commons Lang to version 3.15.0.
- Update Jackson dependencies to version 2.17.2.
- Modify the scale value returned for the type `TIMESTAMP` (see pull request
  [#58](https://github.com/ing-bank/cassandra-jdbc-wrapper/pull/58)).
- Refactor handling of user-defined types and tuples in `CassandraResultSet.getObject(int | String)` (see pull request
  [#60](https://github.com/ing-bank/cassandra-jdbc-wrapper/pull/60)).
- Fully implement `CassandraDriver.getPropertyInfo(String, Properties)` (see issue
  [#66](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/66)).
### Fixed
- Fix implementation of the methods `CassandraStatement.execute(String)` and `CassandraPreparedStatement.execute()` to
  return `true` even when the result set is empty (see 
  pull request [#54](https://github.com/ing-bank/cassandra-jdbc-wrapper/pull/54)).
- Fix fetching null values in `CassandraResultSet.getObject(int | String)` (see pull request 
  [#57](https://github.com/ing-bank/cassandra-jdbc-wrapper/pull/57)).
- Fix handling of `VARINT` values in `CassandraResultSet.getObject(int | String)` and 
  `CassandraMetadataResultSet.getObject(int | String)` (see pull request 
  [#59](https://github.com/ing-bank/cassandra-jdbc-wrapper/pull/59)).
- Fix return value of `CassandraDatabaseMetaData.supportsBatchUpdates()` (see pull request
  [#61](https://github.com/ing-bank/cassandra-jdbc-wrapper/pull/61)).
- Fix implementation of `Statement.executeBatch()` (see issue 
  [#63](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/63)) to conform with JDBC specifications: 
  - throws a `BatchUpdateException` when at least one statement in the batch fails or attempts to return a result set.
  - the returned array contains `SUCCESS_NO_INFO` for successful statements and `EXECUTE_FAILED` for statements that
    threw a `BatchUpdateException`.
- Fix connection issues to AstraDB when using protocol `jdbc:cassandra:dbaas` without specifying a hostname (see issue 
  [#67](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/67)).

## [4.12.0] - 2024-05-05
### Added
- Add a parameter `fetchsize` to specify a default fetch size for all the queries returning result sets. This value is 
  the number of rows the server will return in each network frame (see 
  [paging documentation](https://docs.datastax.com/en/developer/java-driver/latest/manual/core/paging/)).
- Add support for Kerberos authentication provider.
### Changed
- Modify the types of some columns in the result sets of the following methods of `CassandraDatabaseMetadata` to respect
  the JDBC API specifications:
  - `getAttributes(String, String, String, String)`
  - `getBestRowIdentifier(String, String, String, int, boolean)`
  - `getColumns(String, String, String, String)` 
  - `getFunctions(String, String, String)` 
  - `getFunctionColumns(String, String, String, String)` 
  - `getIndexInfo(String, String, String, boolean, boolean)`
  - `getPrimaryKeys(String, String, String)`
  - `getTypeInfo()`
  - `getUDTs(String, String, String, int[])` 
- In prepared statements, force the page size to the configured one (from JDBC URL or configuration file if present), or 
  the default page size. 
- Update Apache Commons IO to version 2.16.1.
- Update Jackson dependencies to version 2.17.0.
- Update Semver4j to version 5.3.0.
### Removed
- Remove the parameter `version` (CQL version) in JDBC URL and the deprecated constructors of `CassandraDataSource`
  using this parameter.
### Fixed
- Fix issue preventing a correct usage of `DCInferringLoadBalancingPolicy` (see pull request 
  [#49](https://github.com/ing-bank/cassandra-jdbc-wrapper/pull/49)).

## [4.11.1] - 2023-12-28
### Fixed
- Fix issue [#50](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/50) preventing a correct execution of
  multiple statements separated by semicolon characters (`;`) when at least one of the CQL queries contains a semicolon
  character which is not a query separator.

## [4.11.0] - 2023-12-03
### Added
- Add support for connections with multiple contact points using different ports (see feature request 
  [#41](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/41)).
- Handle additional types and conversions in the methods `CassandraPreparedStatement.setObject()`:
  - JDBC types `BLOB`, `CLOB`, `NCLOB` and Java types `java.sql.Blob`, `java.sql.Clob`, and `java.sql.NClob` handled as
    arrays of bytes (CQL type `blob`)
  - JDBC types `LONGVARCHAR`, `NCHAR`, `NVARCHAR`, `LONGNVARCHAR` and `DATALINK` and Java type `java.net.URL` handled
    as string (CQL types `text`, `varchar` and `ascii`)
  - JDBC type `TIME_WITH_TIMEZONE` and Java types `java.time.OffsetTime` and `java.time.LocalTime` handled as
    `LocalTime` (CQL type `time`)
  - JDBC type `TIMESTAMP_WITH_TIMEZONE` and Java types `java.util.OffsetDateTime`, `java.time.LocalDateTime`,
    `java.util.Date` and `java.util.Calendar` handled as `Instant` (CQL type `timestamp`)
  - Java type `java.time.LocalDate` (CQL type `date`)
  - JDBC type `BIT` handled as boolean (CQL type `boolean`)
  - JDBC type `NUMERIC` handled as `BigDecimal` (CQL type `decimal`)
  - JDBC type `REAL` handled as float number (CQL type `float`)
- Handle `java.util.Calendar` in the methods `CassandraResultSet.getObject(int | String, Class)`.
- Implement the following methods in `CassandraResultSet`: `getAsciiStream(int | String)`, 
  `getCharacterStream(int | String)`, `getClob(int | String)`, `getNClob(int | String)`.
### Changed
- Deprecate the parameter `version` (CQL version) in JDBC URL because this one is purely informational and has no 
  effect. This will be removed in the next release.
- The index type returned by `CassandraDatabaseMetaData.getIndexInfo(String, String, String, boolean, boolean)` is
  now always `tableIndexOther`.
- Improve the accuracy of the JDBC metadata of the collection types (`list`, `map`, `set` and `vector`).
- Update the following methods of `CassandraDatabaseMetaData`: `getNumericFunctions()`, `getSQLKeywords()`,
  `getSystemFunctions()`, `getTimeDateFunctions()` and `getTypeInfo()` to add the new math, date/time and
  [data masking](https://cwiki.apache.org/confluence/display/CASSANDRA/CEP-20%3A+Dynamic+Data+Masking) 
  functions introduced in Cassandra 5.0 and take into account the version of the database the driver in connected to.
- Update Apache Commons IO to version 2.15.0.
- Update Apache Commons Lang to version 3.14.0.
- Update Jackson dependencies to version 2.16.0.
- Use Apache Cassandra® 5.0 image to run tests.
- Replace references to "DataStax Java driver" by "Java Driver for Apache Cassandra®" following the transfer of the 
  codebase to Apache Software Foundation (see: 
  [IP clearance status](https://incubator.apache.org/ip-clearance/cassandra-java-driver.html) and
  [CEP-8](https://cwiki.apache.org/confluence/x/5Y1rDQ))
### Fixed
- Fix `NullPointerException` issue [#38](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/38) when a null 
  type name pattern is specified in a call to `CassandraDatabaseMetaData.getUDTs(String, String, String, int[])`.
- Fix issue [#39](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/39): return `false` when the method 
  `isSearchable(int)` is called on the metadata of a result set without table or schema name (typically on 
  `CassandraMetadataResultSet`s).
- Fix incorrect consistency level used to execute simple prepared statements.
- Fix issue preventing to retrieve the metadata of an empty `CassandraMetadataResultSet`.
- Add null safety on some methods of `CassandraResultSet` and `CassandraMetadataResultSet`.

## [4.10.2] - 2023-11-01
### Fixed
- Fix issue [#33](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/33) to handle `VARBINARY` and 
  `LONGVARBINARY` types with either `ByteArrayInputStream` or `byte[]` in the methods
  `CassandraPreparedStatement.setObject()`.
- Fix issue [#35](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/35): configuration of the local
  datacenter using the one from the configuration file when such a file is used.

## [4.10.1] - 2023-10-07
### Changed
- Update Apache Commons IO to version 2.14.0.
- Harmonize logging.
### Fixed
- Fix multiple issues related to the method `findColumn(String)` of `CassandraResultSet` and 
  `CassandraMetadataResultSet`:
  - Fix issue [#31](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/31) to return a 1-based index value.
  - Return a result even if there's no row in the result set but the column exist in the statement.
  - Fix the exception thrown by the method when the given column name does not exist in the result set (was an
    `IllegalArgumentException` instead of an `SQLException`).

## [4.10.0] - 2023-09-30
### Added
- Add support for new [`vector` CQL type](https://datastax-oss.atlassian.net/browse/JAVA-3060)
  defined in [CEP-30](https://cwiki.apache.org/confluence/x/OQ40Dw). 
  Also see pull request [#27](https://github.com/ing-bank/cassandra-jdbc-wrapper/pull/27).
- Implement the method `getWarnings()` in `CassandraResultSet`.
- Implement the following methods of `CassandraDatabaseMetaData`: 
  `getBestRowIdentifier(String, String, String, int, boolean)` and `getAttributes(String, String, String, String)`.
### Changed
- Update DataStax Java Driver for Apache Cassandra® to version 4.17.0.
- Update Apache Commons IO to version 2.13.0.
- Update Apache Commons Lang to version 3.13.0.
- Update Jackson dependencies to version 2.15.2.
- Packages refactoring: utility classes, types and database metadata management have been moved to dedicated packages.
### Removed
- Remove the legacy package `org.apache.cassandra2.cql.jdbc`: only `com.ing.data.cassandra.jdbc.CassandraDriver` should
  be used now as `java.sql.Driver` implementation.

## [4.9.1] - 2023-09-03
### Fixed
- Fix issue [#25](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/25) causing failure when running with
  Liquibase. The fix includes several changes:
  - fixes result sets and statements closing.
  - introduces a new behavior in Liquibase compliance mode to run multiple queries in the same statement synchronously
    (by default, they are executed asynchronously).
  - returns the schema name instead of `null` when the method `CassandraConnection.getCatalog()` is called in Liquibase
    compliance mode.
  - does not throw `SQLFeatureNotSupportedException` when `CassandraConnection.rollback()` is called in Liquibase
    compliance mode.

## [4.9.0] - 2023-04-15
### Added
- Add non-JDBC standard [JSON support](https://cassandra.apache.org/doc/latest/cassandra/cql/json.html) with the 
  methods `getObjectFromJson(int | String, Class)` and `getObjectFromJson(Class)` in `CassandraResultSet` and
  `setJson(int, Object)` in `CassandraPreparedStatement`.
- Add query parameter `hostnameverification` to specify whether the hostname verification must be enabled or not when 
  SSL connection is used. See the discussion [#20](https://github.com/ing-bank/cassandra-jdbc-wrapper/discussions/20).
- Add some socket options thanks to the additional query parameters: `connecttimeout`, `tcpnodelay` and `keepalive`. 
  It fixes the issue [#16](https://github.com/adejanovski/cassandra-jdbc-wrapper/issues/16) of the [original project].
- Implement the methods `isSigned()` and `isSearchable()` in the different `ResultSetMetaData` implementations.
- Implement the method `isValid(int)` in `CassandraConnection`.
- Implement the following methods of `CassandraDatabaseMetaData`: `getFunctions(String, String, String)`,
  `getFunctionColumns(String, String, String, String)`, `getNumericFunctions()`, `getSQLKeywords()`, 
  `getStringFunctions()`, `getSystemFunctions()`, `getTimeDateFunctions()`, `getTypeInfo()` and 
  `getUDTs(String, String, String, int[])`.
### Changed
- Harmonize the implementations of `Wrapper` interface.
- Rewrite the tests using Testcontainers with Apache Cassandra® 4.1.0 image.
- Modify the implementation of `setQueryTimeout(int)` and `getQueryTimeout()` in `CassandraStatement` to update the
  request timeout on a specific statement.
### Removed
- Remove vulnerable Guava compile dependency and replace it by standard Java, Apache Commons libraries and Caffeine
  for sessions caching.
### Fixed
- Fix the JDBC driver version returned by the methods of the classes `CassandraDriver` and `CassandraDatabaseMetaData` 
  to be consistent with the version of the JDBC wrapper artifact (see issue 
  [#19](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/19)).
- Fix an issue on collections of tuples and UDTs that threw `NullPointerException` in result sets when calling methods
  such as `getList()`, `getSet()` and `getMap()`.

## [4.8.0] - 2023-01-12
### Added
- Implement the methods `getMetaData()` and `getParameterMetaData()` into the implementation class
  `CassandraPreparedStatement` of `PreparedStatement` interface. It fixes the issue
  [#19](https://github.com/adejanovski/cassandra-jdbc-wrapper/issues/19) of the [original project].
### Changed
- Update DataStax Java Driver for Apache Cassandra® to version 4.15.0.
- Fully implement methods from `Wrapper` interface for Cassandra connections, results sets and statements (see pull 
  request [#14](https://github.com/ing-bank/cassandra-jdbc-wrapper/pull/14)).
### Fixed
- Fix the implementations of the methods `getInt(int)` and `getLong(int)` in `MetadataRow` and used in the class
  `CassandraMetadataResultSet` to be compliant with the JDBC API specifications (see pull request
  [#12](https://github.com/ing-bank/cassandra-jdbc-wrapper/pull/12), issue 
  [#10](https://github.com/ing-bank/cassandra-jdbc-wrapper/issues/10)).

## [4.7.0] - 2022-09-23
### Added
- Add a system of compliance mode with the query parameter `compliancemode`: for some usages (for example with 
  Liquibase), some default behaviors of the JDBC implementation have to be adapted. See the readme file for details 
  about the overridable behaviors and the available compliance modes. See pull request
  [#8](https://github.com/ing-bank/cassandra-jdbc-wrapper/pull/8).
- Add an additional `CassandraConnection` constructor using a pre-existing session (see pull request
  [#8](https://github.com/ing-bank/cassandra-jdbc-wrapper/pull/8)).
### Changed
- Update DataStax Java Driver for Apache Cassandra® to version 4.14.1.

## [4.6.0] - 2022-03-20
### Added
- Add support for connecting to Cassandra DBaaS cluster with secure connect bundle. 
  See the feature request [#1](https://github.com/ing-bank/cassandra-jdbc-wrapper/discussions/1).
- Add query parameter `configfile` to use a configuration file instead of the settings defined in the JDBC URL. 
- Add query parameter `requesttimeout` to specify a non-default timeout for queries. 
  See the feature request [#5](https://github.com/ing-bank/cassandra-jdbc-wrapper/discussions/5).
### Changed
- Update DataStax Java Driver for Apache Cassandra® to version 4.14.0.
- Update Apache Commons Lang to version 3.12.0.
### Removed
- Remove `cassandra-all` and `libthrift` dependencies to limit exposure to vulnerable libraries (see pull request
  [#6](https://github.com/ing-bank/cassandra-jdbc-wrapper/pull/6)).
### Fixed
- User credentials parameters in the connection string were ignored.

## [4.5.0] - 2021-04-13
### Added
- Manage additional CQL types: `duration`, `smallint` and `tinyint`.
- Add support for SSL between the driver and the Cassandra cluster.
- Implement the methods `getSchema()`, `setSchema(String)` and `getTypeMap()` in the class `ManagedConnection`.
- Implement the methods `getPrecision(int)` and `getScale(int)` into the implementations of the interface 
  `ResultSetMetaData` for the classes `CassandraResultSet` and `CassandraMetadataResultSet`.
- Implement the methods `getURL(int|String)` in the classes `CassandraResultSet` and `CassandraMetadataResultSet`. The 
  URL values are handled as `String` values.
- Add codecs for conversions between `Integer` and CQL types `varint`, `smallint` and `tinyint`. It also fixes the issue
  [#33](https://github.com/adejanovski/cassandra-jdbc-wrapper/issues/33) of the [original project].
### Changed
- Update DataStax Java Driver for Apache Cassandra® to version 4.10.0.
- Update `cassandra-all` to version 3.11.9.
- Improve documentation and code quality (refactoring, removing dead code, adding tests, ...).
- Improve the implementation of the metadata precision/size for the columns.
### Fixed
- Fix values returned by some methods in `CassandraDatabaseMetaData` according to the capabilities described into the
  CQL3 documentation.
- Fix issue [#24](https://github.com/adejanovski/cassandra-jdbc-wrapper/issues/24) of the [original project]
  by correctly implementing JDBC API regarding the result returned by the methods `CassandraStatement.execute(String)`
  and `CassandraPreparedStatement.execute()`.
- Fix `CassandraResultSet.getLong(int | String)` implementations to return 0 when the stored value is SQL `NULL`.  
- Add null-safety into the methods `CassandraResultSet.getString(int | String)`,
  `CassandraMetadataResultSet.getBigDecimal(int | String, int)`, 
  `CassandraMetadataResultSet.getBinaryStream(int | String)`, `CassandraMetadataResultSet.getBlob(int | String)`, 
  `CassandraMetadataResultSet.getByte(int | String)`, `CassandraMetadataResultSet.getBytes(int | String)` and 
  `CassandraMetadataResultSet.getString(int | String)`.
- Validate column existence when calling the methods `CassandraResultSet.getBytes(int | String)`.

## 4.4.0 - 2020-12-23
For this version, the changelog lists the main changes comparatively to the latest version of the [original project].
### Changed
- Update DataStax Java Driver for Apache Cassandra® to version 4.9.0.
- Update `cassandra-all` to version 3.11.8.
- Force using `libthrift` 0.13.0 instead of the vulnerable version included into `cassandra-all`.
- Manage separately the type `LocalDate` in `CassandraResultSet`.
### Removed
- Remove deprecated load balancing policy (`DCAwareRoundRobinPolicy`).
### Fixed
- Fix issue [#27](https://github.com/adejanovski/cassandra-jdbc-wrapper/issues/27) of the [original project] 
  by implementing the method `CassandraResultSet.getObject(String, Class<>)`.
- Fix logs in `CassandraConnection` constructor.

[original project]: https://github.com/adejanovski/cassandra-jdbc-wrapper/
[5.0.7]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v5.0.6...v5.0.7
[5.0.6]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v5.0.5...v5.0.6
[5.0.5]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v5.0.4...v5.0.5
[5.0.4]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v5.0.3...v5.0.4
[5.0.3]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v5.0.2...v5.0.3
[5.0.2]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v5.0.1...v5.0.2
[5.0.1]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v5.0.0...v5.0.1
[5.0.0]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.16.3...v5.0.0
[4.16.9]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.16.8...v4.16.9
[4.16.8]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.16.7...v4.16.8
[4.16.7]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.16.6...v4.16.7
[4.16.6]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.16.5...v4.16.6
[4.16.5]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.16.4...v4.16.5
[4.16.4]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.16.3...v4.16.4
[4.16.3]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.16.2...v4.16.3
[4.16.2]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.16.1...v4.16.2
[4.16.1]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.16.0...v4.16.1
[4.16.0]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.15.0...v4.16.0
[4.15.0]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.14.0...v4.15.0
[4.14.0]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.13.1...v4.14.0
[4.13.1]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.13.0...v4.13.1
[4.13.0]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.12.0...v4.13.0
[4.12.0]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.11.1...v4.12.0
[4.11.1]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.11.0...v4.11.1
[4.11.0]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.10.2...v4.11.0
[4.10.2]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.10.1...v4.10.2
[4.10.1]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.10.0...v4.10.1
[4.10.0]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.9.1...v4.10.0
[4.9.1]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.9.0...v4.9.1
[4.9.0]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.8.0...v4.9.0
[4.8.0]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.7.0...v4.8.0
[4.7.0]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.6.0...v4.7.0
[4.6.0]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.5.0...v4.6.0
[4.5.0]: https://github.com/ing-bank/cassandra-jdbc-wrapper/compare/v4.4.0...v4.5.0
