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

import org.jspecify.annotations.Nullable;
import org.springframework.ai.vectorstore.filter.Filter;
import org.springframework.ai.vectorstore.filter.Filter.Expression;
import org.springframework.ai.vectorstore.filter.Filter.Group;
import org.springframework.ai.vectorstore.filter.Filter.Key;
import org.springframework.ai.vectorstore.filter.converter.AbstractFilterExpressionConverter;
import org.springframework.util.Assert;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * OceanBase filter expression converter.
 * Converts filter expressions to SQL WHERE clauses, handling metadata fields via JSON_EXTRACT.
 *
 * <p>Prefer {@link #convertParameterized(Expression)} when executing SQL so JSON paths and
 * filter values are bound as JDBC parameters across SQL modes (including
 * {@code NO_BACKSLASH_ESCAPES}).
 *
 * @author xxsc0529
 */
public class OceanBaseVectorFilterExpressionConverter extends AbstractFilterExpressionConverter {

	private static final Map<String, String> TABLE_COLUMNS = Map.of(
		"id", "id",
		"embedding", "embedding",
		"document", "document",
		"metadata", "metadata",
		"timestamp", "timestamp"
	);

	private static final Pattern SIMPLE_IDENTIFIER = Pattern.compile("\\A[A-Za-z_][A-Za-z0-9_]*\\z");

	private static final Pattern ALLOWED_SEGMENT = Pattern.compile("\\A[\\p{L}\\p{N}_-]+\\z");

	private final ThreadLocal<@Nullable List<Object>> currentParameters = new ThreadLocal<>();

	/**
	 * Convert a filter expression into a SQL predicate with {@code ?} placeholders for
	 * metadata JSON paths and filter values.
	 * @param expression filter expression to convert
	 * @return parameterized SQL predicate and ordered JDBC parameter values
	 */
	public ParameterizedFilter convertParameterized(Expression expression) {
		Assert.notNull(expression, "Filter expression must not be null");
		List<Object> parameters = new ArrayList<>();
		List<Object> previous = this.currentParameters.get();
		this.currentParameters.set(parameters);
		try {
			String sql = convertExpression(expression);
			return new ParameterizedFilter(sql, List.copyOf(parameters));
		}
		finally {
			if (previous == null) {
				this.currentParameters.remove();
			}
			else {
				this.currentParameters.set(previous);
			}
		}
	}

	@Override
	protected void doExpression(Expression expression, StringBuilder context) {
		if (expression.type() == Filter.ExpressionType.IN) {
			handleIn(expression, context);
		}
		else if (expression.type() == Filter.ExpressionType.NIN) {
			handleNotIn(expression, context);
		}
		else {
			this.convertOperand(expression.left(), context);
			context.append(getOperationSymbol(expression));
			Assert.state(expression.right() != null, "expected an expression with a right operand");
			this.convertOperand(expression.right(), context);
		}
	}

	private void handleIn(Expression expression, StringBuilder context) {
		context.append("(");
		convertToConditions(expression, context);
		context.append(")");
	}

	@SuppressWarnings("unchecked")
	private void convertToConditions(Expression expression, StringBuilder context) {
		Assert.state(expression.right() != null, "expected an expression with a right operand");
		Filter.Value right = (Filter.Value) expression.right();
		Object value = right.value();
		if (!(value instanceof List)) {
			throw new IllegalArgumentException("Expected a List, but got: " + value.getClass().getSimpleName());
		}
		List<Object> values = (List<Object>) value;
		if (values.isEmpty()) {
			throw new IllegalArgumentException("Filter value list must not be empty for " + expression.type());
		}
		for (int i = 0; i < values.size(); i++) {
			this.convertOperand(expression.left(), context);
			context.append(" = ");
			this.doSingleValue(values.get(i), context);
			if (i < values.size() - 1) {
				context.append(" OR ");
			}
		}
	}

	private void handleNotIn(Expression expression, StringBuilder context) {
		context.append("!(");
		convertToConditions(expression, context);
		context.append(")");
	}

	private String getOperationSymbol(Expression exp) {
		switch (exp.type()) {
			case AND:
				return " AND ";
			case OR:
				return " OR ";
			case EQ:
				return " = ";
			case NE:
				return " != ";
			case LT:
				return " < ";
			case LTE:
				return " <= ";
			case GT:
				return " > ";
			case GTE:
				return " >= ";
			default:
				throw new RuntimeException("Not supported expression type: " + exp.type());
		}
	}

	@Override
	protected void doKey(Key key, StringBuilder context) {
		String keyName = key != null ? key.key() : null;
		if (keyName == null || keyName.isEmpty()) {
			throw new IllegalArgumentException("Filter key must not be null or empty");
		}
		String tableColumn = TABLE_COLUMNS.get(keyName.toLowerCase(Locale.ROOT));
		if (tableColumn != null) {
			context.append(tableColumn);
			return;
		}
		String jsonPath = toJsonPath(keyName);
		List<Object> parameters = this.currentParameters.get();
		if (parameters != null) {
			context.append("JSON_UNQUOTE(JSON_EXTRACT(metadata, ?))");
			parameters.add(jsonPath);
		}
		else {
			context.append("JSON_UNQUOTE(JSON_EXTRACT(metadata, '").append(jsonPath).append("'))");
		}
	}

	private String toJsonPath(String keyName) {
		String[] segments = keyName.split("\\.", -1);
		StringBuilder path = new StringBuilder("$");
		for (String segment : segments) {
			if (segment.isEmpty()) {
				throw new IllegalArgumentException("Invalid metadata filter key: empty path segment");
			}
			if (!ALLOWED_SEGMENT.matcher(segment).matches()) {
				throw new IllegalArgumentException(
						"Invalid metadata filter key: unsupported character in path segment");
			}
			path.append(".");
			if (SIMPLE_IDENTIFIER.matcher(segment).matches()) {
				path.append(segment);
			}
			else {
				path.append('"').append(segment).append('"');
			}
		}
		return path.toString();
	}

	@Override
	protected void doSingleValue(Object value, StringBuilder context) {
		List<Object> parameters = this.currentParameters.get();
		if (parameters != null) {
			if (value == null) {
				context.append("NULL");
			}
			else if (value instanceof String || value instanceof Number || value instanceof Boolean) {
				context.append("?");
				parameters.add(value);
			}
			else {
				context.append("?");
				parameters.add(value.toString());
			}
			return;
		}
		if (value == null) {
			context.append("NULL");
		}
		else if (value instanceof String s) {
			context.append("'").append(escapeSqlStringLiteral(s)).append("'");
		}
		else if (value instanceof Number || value instanceof Boolean) {
			context.append(value);
		}
		else {
			context.append("'").append(escapeSqlStringLiteral(value.toString())).append("'");
		}
	}

	private String escapeSqlStringLiteral(String value) {
		return value.replace("\\", "\\\\").replace("'", "''").replace("\0", "\\0");
	}

	@Override
	protected void doStartGroup(Group group, StringBuilder context) {
		context.append("(");
	}

	@Override
	protected void doEndGroup(Group group, StringBuilder context) {
		context.append(")");
	}

	/**
	 * Parameterized SQL predicate and ordered values to bind with a
	 * {@link java.sql.PreparedStatement}.
	 * @param sql SQL WHERE predicate containing {@code ?} placeholders
	 * @param parameters ordered non-null JDBC parameter values
	 */
	public record ParameterizedFilter(String sql, List<Object> parameters) {

	}

}
