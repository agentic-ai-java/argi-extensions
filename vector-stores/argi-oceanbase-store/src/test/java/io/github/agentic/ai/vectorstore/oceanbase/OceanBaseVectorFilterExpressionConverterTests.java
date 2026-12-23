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

import java.util.List;
import java.util.Locale;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.ai.vectorstore.filter.Filter.Expression;
import org.springframework.ai.vectorstore.filter.Filter.ExpressionType;
import org.springframework.ai.vectorstore.filter.Filter.Group;
import org.springframework.ai.vectorstore.filter.Filter.Key;
import org.springframework.ai.vectorstore.filter.Filter.Value;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Deterministic unit tests for {@link OceanBaseVectorFilterExpressionConverter}.
 */
class OceanBaseVectorFilterExpressionConverterTests {

	private final OceanBaseVectorFilterExpressionConverter converter = new OceanBaseVectorFilterExpressionConverter();

	@Test
	void convertsBuiltInColumnsUsingCanonicalNames() {
		Expression expr = new Expression(ExpressionType.EQ, new Key("ID"), new Value("doc-1"));

		Locale previous = Locale.getDefault();
		Locale.setDefault(Locale.forLanguageTag("tr-TR"));
		try {
			assertThat(this.converter.convertExpression(expr)).isEqualTo("id = 'doc-1'");
			OceanBaseVectorFilterExpressionConverter.ParameterizedFilter parameterized =
					this.converter.convertParameterized(expr);
			assertThat(parameterized.sql()).isEqualTo("id = ?");
			assertThat(parameterized.parameters()).containsExactly("doc-1");
		}
		finally {
			Locale.setDefault(previous);
		}
	}

	@Test
	void convertsSimpleNestedHyphenDigitAndUnicodeMetadataKeys() {
		Expression simple = new Expression(ExpressionType.EQ, new Key("category"), new Value("books"));
		assertThat(this.converter.convertExpression(simple))
			.isEqualTo("JSON_UNQUOTE(JSON_EXTRACT(metadata, '$.category')) = 'books'");

		Expression nested = new Expression(ExpressionType.EQ, new Key("user.profile.name"), new Value("alice"));
		assertThat(this.converter.convertExpression(nested))
			.isEqualTo("JSON_UNQUOTE(JSON_EXTRACT(metadata, '$.user.profile.name')) = 'alice'");

		Expression hyphenAndDigit = new Expression(ExpressionType.EQ, new Key("meta.doc-id.2024"), new Value("v1"));
		OceanBaseVectorFilterExpressionConverter.ParameterizedFilter hyphenParameterized =
				this.converter.convertParameterized(hyphenAndDigit);
		assertThat(hyphenParameterized.sql()).isEqualTo("JSON_UNQUOTE(JSON_EXTRACT(metadata, ?)) = ?");
		assertThat(hyphenParameterized.parameters()).containsExactly("$.meta.\"doc-id\".\"2024\"", "v1");

		Expression unicode = new Expression(ExpressionType.EQ, new Key("文档.分类"), new Value("技术"));
		assertThat(this.converter.convertExpression(unicode))
			.isEqualTo("JSON_UNQUOTE(JSON_EXTRACT(metadata, '$.\"文档\".\"分类\"')) = '技术'");
	}

	@ParameterizedTest
	@ValueSource(strings = {
			"tag')) OR 1=1 -- ",
			"a'b",
			"a\"b",
			"a\\b",
			"tag\n",
			"tag\r",
			"a b",
			"a\0b",
			"",
			".leading",
			"trailing.",
			"empty..segment",
			"$.nested",
			"items[0]",
			"meta.*",
			"a;DROP TABLE docs",
			"id' OR '1'='1"
	})
	void rejectsUnsafeOrUnsupportedMetadataKeys(String invalidKey) {
		Expression expr = new Expression(ExpressionType.EQ, new Key(invalidKey), new Value("expected"));

		assertThatThrownBy(() -> this.converter.convertExpression(expr))
			.isInstanceOf(IllegalArgumentException.class)
			.satisfies(ex -> {
				if (!invalidKey.isEmpty()) {
					assertThat(ex.getMessage()).doesNotContain(invalidKey);
				}
			});

		assertThatThrownBy(() -> this.converter.convertParameterized(expr))
			.isInstanceOf(IllegalArgumentException.class);
	}

	@Test
	void escapesQuotesBackslashesAndNulInInlineLiteralsAndPreservesValuesWhenParameterized() {
		String trickyValue = "a'b\\c\0d";
		Expression expr = new Expression(ExpressionType.EQ, new Key("tag"), new Value(trickyValue));

		assertThat(this.converter.convertExpression(expr))
			.isEqualTo("JSON_UNQUOTE(JSON_EXTRACT(metadata, '$.tag')) = 'a''b\\\\c\\0d'");

		OceanBaseVectorFilterExpressionConverter.ParameterizedFilter parameterized =
				this.converter.convertParameterized(expr);
		assertThat(parameterized.sql()).isEqualTo("JSON_UNQUOTE(JSON_EXTRACT(metadata, ?)) = ?");
		assertThat(parameterized.parameters()).containsExactly("$.tag", trickyValue);
	}

	@Test
	void handlesGroupsInNotInNullAndThreadLocalCleanup() {
		Expression inExpr = new Expression(ExpressionType.IN, new Key("tag"), new Value(List.of("a", "b")));
		Expression nullExpr = new Expression(ExpressionType.EQ, new Key("note"), new Value(null));
		Expression combined = new Expression(ExpressionType.AND, new Group(inExpr), nullExpr);

		OceanBaseVectorFilterExpressionConverter.ParameterizedFilter parameterized =
				this.converter.convertParameterized(combined);
		assertThat(parameterized.sql()).isEqualTo(
				"((JSON_UNQUOTE(JSON_EXTRACT(metadata, ?)) = ? OR JSON_UNQUOTE(JSON_EXTRACT(metadata, ?)) = ?))"
						+ " AND JSON_UNQUOTE(JSON_EXTRACT(metadata, ?)) = NULL");
		assertThat(parameterized.parameters()).containsExactly("$.tag", "a", "$.tag", "b", "$.note");

		Expression badExpr = new Expression(ExpressionType.EQ, new Key("bad'key"), new Value("x"));
		assertThatThrownBy(() -> this.converter.convertParameterized(badExpr))
			.isInstanceOf(IllegalArgumentException.class);

		Expression simple = new Expression(ExpressionType.EQ, new Key("tag"), new Value("ok"));
		assertThat(this.converter.convertExpression(simple))
			.isEqualTo("JSON_UNQUOTE(JSON_EXTRACT(metadata, '$.tag')) = 'ok'");

		Expression emptyIn = new Expression(ExpressionType.IN, new Key("tag"), new Value(List.of()));
		assertThatThrownBy(() -> this.converter.convertParameterized(emptyIn))
			.isInstanceOf(IllegalArgumentException.class);
	}

}
