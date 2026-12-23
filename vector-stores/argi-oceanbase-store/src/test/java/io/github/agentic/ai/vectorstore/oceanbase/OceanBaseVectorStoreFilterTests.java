/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.agentic.ai.vectorstore.oceanbase;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;

import javax.sql.DataSource;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.ai.embedding.EmbeddingModel;
import org.springframework.ai.vectorstore.SearchRequest;
import org.springframework.ai.vectorstore.filter.Filter.Expression;
import org.springframework.ai.vectorstore.filter.Filter.ExpressionType;
import org.springframework.ai.vectorstore.filter.Filter.Key;
import org.springframework.ai.vectorstore.filter.Filter.Value;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Verifies {@link OceanBaseVectorStore} applies consistent parameterized filter handling
 * across delete, vector search, and hybrid fulltext search without requiring a live
 * database.
 */
class OceanBaseVectorStoreFilterTests {

	@Test
	void deleteBindsJsonPathAndValueAndRejectsMaliciousKeysBeforeJdbc() throws Exception {
		DataSource dataSource = mock(DataSource.class);
		Connection connection = mock(Connection.class);
		PreparedStatement statement = mock(PreparedStatement.class);
		when(dataSource.getConnection()).thenReturn(connection);
		when(connection.prepareStatement(anyString())).thenReturn(statement);
		when(connection.getAutoCommit()).thenReturn(true);
		when(statement.executeUpdate()).thenReturn(1);

		OceanBaseVectorStore store = OceanBaseVectorStore
			.builder("test_docs", dataSource, mock(EmbeddingModel.class))
			.build();

		Expression malicious = new Expression(ExpressionType.EQ, new Key("tag')) OR 1=1 -- "), new Value("secret"));
		assertThatThrownBy(() -> store.delete(malicious)).isInstanceOf(IllegalArgumentException.class);
		verify(dataSource, never()).getConnection();

		Expression valid = new Expression(ExpressionType.EQ, new Key("meta.doc-id"), new Value("secret-val"));
		store.delete(valid);

		ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);
		verify(connection).prepareStatement(sqlCaptor.capture());
		assertThat(sqlCaptor.getValue())
			.isEqualTo("DELETE FROM test_docs WHERE JSON_UNQUOTE(JSON_EXTRACT(metadata, ?)) = ?");
		assertThat(sqlCaptor.getValue()).doesNotContain("secret-val").doesNotContain("doc-id");
		verify(statement).setString(1, "$.meta.\"doc-id\"");
		verify(statement).setString(2, "secret-val");
	}

	@Test
	void vectorSearchBindsFilterParametersInOrderWithThresholdAndRejectsUnsafeKeys() throws Exception {
		DataSource dataSource = mock(DataSource.class);
		Connection connection = mock(Connection.class);
		PreparedStatement indexStatement = mock(PreparedStatement.class);
		PreparedStatement searchStatement = mock(PreparedStatement.class);
		ResultSet emptyResultSet = mock(ResultSet.class);
		when(emptyResultSet.next()).thenReturn(false);
		when(dataSource.getConnection()).thenReturn(connection);
		when(connection.prepareStatement(anyString())).thenAnswer(invocation -> {
			String sql = invocation.getArgument(0);
			return sql.startsWith("SELECT ") ? searchStatement : indexStatement;
		});
		when(indexStatement.executeQuery()).thenReturn(emptyResultSet);
		when(searchStatement.executeQuery()).thenReturn(emptyResultSet);

		EmbeddingModel embeddingModel = mock(EmbeddingModel.class);
		when(embeddingModel.embed("query")).thenReturn(new float[] { 1.0f, 0.0f });

		OceanBaseVectorStore store = OceanBaseVectorStore.builder("test_docs", dataSource, embeddingModel).build();

		Expression malicious = new Expression(ExpressionType.EQ, new Key("tag' OR 1=1 -- "), new Value("secret"));
		SearchRequest badRequest = SearchRequest.builder()
			.query("query")
			.topK(5)
			.filterExpression(malicious)
			.build();
		assertThatThrownBy(() -> store.similaritySearch(badRequest)).isInstanceOf(IllegalArgumentException.class);
		verify(dataSource, never()).getConnection();

		Expression valid = new Expression(ExpressionType.EQ, new Key("category"), new Value("secret-cat"));
		SearchRequest request = SearchRequest.builder()
			.query("query")
			.topK(5)
			.similarityThreshold(0.5)
			.filterExpression(valid)
			.build();
		store.similaritySearch(request);

		ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);
		verify(connection, times(3)).prepareStatement(sqlCaptor.capture());
		String selectSql = sqlCaptor.getAllValues().stream().filter(s -> s.startsWith("SELECT ")).findFirst().orElseThrow();
		assertThat(selectSql).contains("WHERE JSON_UNQUOTE(JSON_EXTRACT(metadata, ?)) = ?");
		assertThat(selectSql).doesNotContain("secret-cat").doesNotContain("$.category");

		verify(searchStatement).setString(1, "[1.0, 0.0]");
		verify(searchStatement).setString(2, "$.category");
		verify(searchStatement).setString(3, "secret-cat");
		verify(searchStatement).setString(4, "[1.0, 0.0]");
		verify(searchStatement).setString(5, "[1.0, 0.0]");
		verify(searchStatement).setInt(6, 5);
	}

	@Test
	void hybridFulltextSearchUsesSameParameterizedValidationAcrossBothQueries() throws Exception {
		DataSource dataSource = mock(DataSource.class);
		Connection connection = mock(Connection.class);
		PreparedStatement indexStatement = mock(PreparedStatement.class);
		PreparedStatement selectStatement = mock(PreparedStatement.class);
		ResultSet emptyResultSet = mock(ResultSet.class);
		when(emptyResultSet.next()).thenReturn(false);
		when(dataSource.getConnection()).thenReturn(connection);
		List<String> executedSelectSql = new ArrayList<>();
		when(connection.prepareStatement(anyString())).thenAnswer(invocation -> {
			String sql = invocation.getArgument(0);
			if (sql.startsWith("SELECT ")) {
				executedSelectSql.add(sql);
				return selectStatement;
			}
			return indexStatement;
		});
		when(indexStatement.executeQuery()).thenReturn(emptyResultSet);
		when(selectStatement.executeQuery()).thenReturn(emptyResultSet);

		EmbeddingModel embeddingModel = mock(EmbeddingModel.class);
		when(embeddingModel.embed("hello")).thenReturn(new float[] { 0.5f, 0.5f });

		OceanBaseVectorStore store = OceanBaseVectorStore.builder("test_docs", dataSource, embeddingModel)
			.hybridSearchType(OceanBaseVectorStore.HYBRID_SEARCH_TYPE_FULLTEXT)
			.build();

		Expression malicious = new Expression(ExpressionType.EQ, new Key("a\\b"), new Value("val"));
		assertThatThrownBy(() -> store.similaritySearch(
				SearchRequest.builder().query("hello").topK(3).filterExpression(malicious).build()))
			.isInstanceOf(IllegalArgumentException.class);
		verify(dataSource, never()).getConnection();

		Expression valid = new Expression(ExpressionType.EQ, new Key("文档.标签"), new Value("隐私值"));
		store.similaritySearch(SearchRequest.builder().query("hello").topK(3).filterExpression(valid).build());

		assertThat(executedSelectSql).hasSize(2);
		assertThat(executedSelectSql).allSatisfy(sql -> {
			assertThat(sql).contains("JSON_UNQUOTE(JSON_EXTRACT(metadata, ?)) = ?");
			assertThat(sql).doesNotContain("隐私值").doesNotContain("文档");
		});
		verify(selectStatement).setString(3, "$.\"文档\".\"标签\"");
		verify(selectStatement).setString(4, "隐私值");
		verify(selectStatement).setInt(6, 6);
	}

}
