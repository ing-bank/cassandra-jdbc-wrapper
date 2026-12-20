/*
 *   Licensed under the Apache License, Version 2.0 (the "License");
 *   you may not use this file except in compliance with the License.
 *   You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *   Unless required by applicable law or agreed to in writing, software
 *   distributed under the License is distributed on an "AS IS" BASIS,
 *   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *   See the License for the specific language governing permissions and
 *   limitations under the License.
 */
package com.ing.data.cassandra.jdbc;

import com.datastax.oss.driver.api.core.ConsistencyLevel;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.ing.data.cassandra.jdbc.optionset.OptionSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.sql.SQLException;
import java.util.List;
import java.util.stream.Stream;

import static com.ing.data.cassandra.jdbc.utils.ErrorConstants.INVALID_CQL_IDENTIFIER;
import static org.apache.commons.lang3.StringUtils.EMPTY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CassandraStatementUnitTest {

    private CqlSession mockSession;
    private CassandraStatement statement;

    @BeforeEach
    void setUp() throws SQLException {
        final CassandraConnection mockConnection = mock(CassandraConnection.class);
        final OptionSet mockOptionSet = mock(OptionSet.class);
        final DriverExecutionProfile mockProfile = mock(DriverExecutionProfile.class);
        final ResultSet mockDriverResultSet = mock(ResultSet.class);
        final ColumnDefinitions mockColumns = mock(ColumnDefinitions.class);
        this.mockSession = mock(CqlSession.class);

        when(mockConnection.getConsistencyLevel()).thenReturn(ConsistencyLevel.LOCAL_ONE);
        when(mockConnection.getSerialConsistencyLevel()).thenReturn(ConsistencyLevel.SERIAL);
        when(mockConnection.getDefaultFetchSize()).thenReturn(100);
        when(mockConnection.getActiveExecutionProfile()).thenReturn(mockProfile);
        when(mockConnection.getOptionSet()).thenReturn(mockOptionSet);
        when(mockConnection.getSession()).thenReturn(this.mockSession);
        when(mockOptionSet.executeMultipleQueriesByStatementAsync()).thenReturn(false);
        when(mockDriverResultSet.getColumnDefinitions()).thenReturn(mockColumns);
        when(this.mockSession.execute(any(SimpleStatement.class))).thenReturn(mockDriverResultSet);

        this.statement = new CassandraStatement(mockConnection);
    }

    static Stream<Arguments> validIdentifierTestCases() {
        return Stream.of(
            Arguments.of("Hello", false, "Hello"),
            Arguments.of("Hello", true, "\"Hello\""),
            Arguments.of("G'day", false, "\"G'day\""),
            Arguments.of("1234567890", false, "\"1234567890\""),
            Arguments.of("1234567890", true, "\"1234567890\""),
            Arguments.of("GoodDay123$", false, "\"GoodDay123$\""),
            Arguments.of("\"a\"", false, "\"a\""),
            Arguments.of("\"Bruce Wayne\"", false, "\"Bruce Wayne\""),
            Arguments.of("\"Bruce Wayne\"", true, "\"Bruce Wayne\""),
            Arguments.of("\"Valid\"\"identifier\"", false, "\"Valid\"\"identifier\""),
            Arguments.of("a".repeat(48), false, "a".repeat(48)),
            Arguments.of("\"" + "a".repeat(46) + "\"", false, "\"" + "a".repeat(46) + "\"")
        );
    }

    @ParameterizedTest
    @MethodSource("validIdentifierTestCases")
    void givenValidIdentifier_whenEnquoteIdentifier_returnExpectedIdentifier(final String identifier,
                                                                             final boolean alwaysQuote,
                                                                             final String expectedIdentifier)
        throws SQLException {
        assertEquals(expectedIdentifier, this.statement.enquoteIdentifier(identifier, alwaysQuote));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        EMPTY,
        "\"",
        "\"\"",
        "\"leading_only",
        "trailing_only\"",
        "\"a; DROP TABLE t",
        "a; DROP TABLE t\"",
        "Hello\"World",
        "\"Hello\"World\"",
        "\"a\"; DROP TABLE t; --\"",
        "\"a\" OR \"b\"",
        "A\u0000bc_123",
        "\"\u0000\"",
        "Abcdefghikj1234567890klmnopqrst1234567890uvwxyz_1"
    })
    void givenInvalidIdentifier_whenEnquoteIdentifier_throwSqlException(final String identifier) {
        final SQLException exAlwaysQuote = assertThrows(
            SQLException.class,
            () -> this.statement.enquoteIdentifier(identifier, true)
        );
        assertEquals(INVALID_CQL_IDENTIFIER, exAlwaysQuote.getMessage());

        final SQLException exConditionalQuote = assertThrows(
            SQLException.class,
            () -> this.statement.enquoteIdentifier(identifier, false)
        );
        assertEquals(INVALID_CQL_IDENTIFIER, exConditionalQuote.getMessage());
    }

    @Test
    void givenNullIdentifier_whenEnquoteIdentifier_throwNullPointerException() {
        assertThrows(NullPointerException.class, () -> this.statement.enquoteIdentifier(null, false));
    }

    static Stream<Arguments> singleStatementWithProtectedSemicolonsTestCases() {
        return Stream.of(
            Arguments.of("SELECT * FROM ks.t WHERE v = 'a;b'"),
            Arguments.of("SELECT * FROM ks.t WHERE v = 'it''s;still;one'"),
            Arguments.of("SELECT \"col;name\" FROM \"ks;1\".\"tbl;1\""),
            Arguments.of("SELECT \"a\"\"; DROP TABLE t; --\" FROM ks.t"),
            Arguments.of("SELECT * FROM ks.t WHERE v = $$a; 'b; DROP TABLE t;$$"),
            Arguments.of("SELECT * FROM ks.t -- ; DROP TABLE t"),
            Arguments.of("SELECT * FROM ks.t // ; DROP TABLE t"),
            Arguments.of("SELECT /* '; DROP TABLE t; */ * FROM ks.t"),
            Arguments.of("SELECT * FROM ks.t WHERE v = '-- ; /* ; */ $$ ;'"),
            Arguments.of("SELECT * FROM ks.t WHERE v = 'a;b';   ")
        );
    }

    @ParameterizedTest
    @MethodSource("singleStatementWithProtectedSemicolonsTestCases")
    void givenSingleStatementWithProtectedSemicolons_whenExecute_executeSingleStatement(final String cql)
        throws SQLException {
        this.statement.execute(cql);

        final ArgumentCaptor<SimpleStatement> captor = ArgumentCaptor.forClass(SimpleStatement.class);
        verify(this.mockSession, times(1)).execute(captor.capture());
        verify(this.mockSession, never()).executeAsync(any(SimpleStatement.class));
        assertEquals(cql, captor.getValue().getQuery());
    }

    static Stream<Arguments> multipleStatementsTestCases() {
        return Stream.of(
            Arguments.of(
                "SELECT 1; SELECT 2",
                List.of("SELECT 1", " SELECT 2")
            ),
            Arguments.of(
                "INSERT INTO ks.t (k, v) VALUES ('a', 'x;y'); SELECT * FROM ks.t WHERE k = 'a';",
                List.of("INSERT INTO ks.t (k, v) VALUES ('a', 'x;y')", " SELECT * FROM ks.t WHERE k = 'a'")
            ),
            Arguments.of(
                "INSERT INTO ks.t (k, v) VALUES ('a', $$x;y$$); INSERT INTO ks.t (k, v) VALUES ('b', 'z')",
                List.of(
                    "INSERT INTO ks.t (k, v) VALUES ('a', $$x;y$$)",
                    " INSERT INTO ks.t (k, v) VALUES ('b', 'z')"
                )
            ),
            Arguments.of(
                "SELECT 1 -- ; ignored\n; SELECT 2",
                List.of("SELECT 1 -- ; ignored\n", " SELECT 2")
            ),
            Arguments.of(
                "SELECT \"a;b\" /* ; */ FROM ks.t; SELECT 2",
                List.of("SELECT \"a;b\" /* ; */ FROM ks.t", " SELECT 2")
            ),
            Arguments.of(
                "SELECT 1; ;   SELECT 2; ",
                List.of("SELECT 1", "   SELECT 2")
            )
        );
    }

    @ParameterizedTest
    @MethodSource("multipleStatementsTestCases")
    void givenMultipleStatements_whenExecute_splitOnlyOnTopLevelSemicolons(final String cql,
                                                                           final List<String> expectedQueries)
        throws SQLException {
        this.statement.execute(cql);

        final ArgumentCaptor<SimpleStatement> captor = ArgumentCaptor.forClass(SimpleStatement.class);
        verify(this.mockSession, times(expectedQueries.size())).execute(captor.capture());
        verify(this.mockSession, never()).executeAsync(any(SimpleStatement.class));
        final List<String> actualQueries = captor.getAllValues().stream()
            .map(SimpleStatement::getQuery)
            .toList();
        assertEquals(expectedQueries, actualQueries);
    }
}
