/*
 * Copyright 2025-2026 the original author or authors.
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

package io.github.agentic.ai.mcp.router.core.vectorstore;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import io.github.agentic.ai.mcp.router.model.McpServerInfo;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.ai.document.Document;
import org.springframework.ai.embedding.EmbeddingModel;
import org.springframework.ai.embedding.EmbeddingRequest;
import org.springframework.ai.embedding.EmbeddingResponse;

import static org.assertj.core.api.Assertions.assertThat;

class SimpleMcpServerVectorStoreTests {

	private final TestEmbeddings embeddings = new TestEmbeddings();

	private final SimpleMcpServerVectorStore store = new SimpleMcpServerVectorStore(embeddings);

	@BeforeEach
	void indexTwoServers() {
		for (String name : new String[] { "target", "other" }) {
			assertThat(store.addServer(server(name, name + " service"))).isTrue();
		}
		assertThat(store.getAllServers()).extracting(McpServerInfo::getName)
			.containsExactlyInAnyOrder("target", "other");
	}

	@Test
	void getServerFindsExactNameWhenAnotherServerRanksFirst() {
		assertThat(store.getServer("target")).isNotNull().extracting(McpServerInfo::getName).isEqualTo("target");
	}

	@Test
	void removeServerDeletesOnlyTheExactNameWhenAnotherServerRanksFirst() {
		assertThat(store.search("unrelated", 2)).extracting(McpServerInfo::getName).containsExactly("other", "target");
		assertThat(store.removeServer("target")).isTrue();
		assertThat(store.search("unrelated", 2)).extracting(McpServerInfo::getName).containsExactly("other");
		assertThat(store.getAllServers()).extracting(McpServerInfo::getName).containsExactly("other");
	}

	@Test
	void missingNameDoesNotMatchOrDeleteTheNearestServer() {
		assertThat(store.getServer("missing")).isNull();
		assertThat(store.removeServer("missing")).isFalse();
		assertThat(store.getAllServers()).extracting(McpServerInfo::getName)
			.containsExactlyInAnyOrder("target", "other");
	}

	@Test
	void directoryOperationsNeverEmbedQueries() {
		assertThat(store.getServer("target")).isNotNull();
		assertThat(store.removeServer("other")).isTrue();
		assertThat(store.size()).isOne();
		store.clear();
		assertThat(store.getAllServers()).isEmpty();
		assertThat(store.size()).isZero();
		assertThat(embeddings.queries).isZero();
		assertThat(store.search("unrelated", 2)).isEmpty();
	}

	@Test
	void addingTheSameNameReplacesBothCopiesWithoutSharingMutableTags() {
		var replacement = server("target", "updated");
		var tags = new ArrayList<>(List.of("new"));
		replacement.setTags(tags);
		assertThat(store.addServer(replacement)).isTrue();
		assertThat(store.addServer(replacement)).isTrue();
		tags.clear();
		store.getServer("target").getTags().clear();

		assertThat(store.size()).isEqualTo(2);
		assertThat(store.getServer("target").getTags()).containsExactly("new");
		assertThat(store.getServer("target").getDescription()).isEqualTo("updated");
		assertThat(store.search("unrelated", 3)).extracting(McpServerInfo::getDescription)
			.containsExactly("other service", "updated");
	}

	@Test
	void failedEmbeddingDoesNotPublishAnUpdateOrANewServer() {
		embeddings.beforeEmbed = document -> {
			throw new IllegalStateException("Embedding unavailable");
		};
		assertThat(store.addServer(server("target", "updated"))).isFalse();
		assertThat(store.addServer(server("new", "new service"))).isFalse();
		assertThat(store.getServer("target").getDescription()).isEqualTo("target service");
		assertThat(store.getServer("new")).isNull();
		assertThat(store.search("unrelated", 3)).extracting(McpServerInfo::getDescription)
			.containsExactly("other service", "target service");
	}

	@Test
	void readersSeeTheLastSuccessfulVersionWhileAnUpdateIsInFlight() throws Exception {
		var started = new CountDownLatch(1);
		var resume = new CountDownLatch(1);
		embeddings.beforeEmbed = document -> {
			started.countDown();
			try {
				if (!resume.await(5, TimeUnit.SECONDS)) {
					throw new AssertionError("Update was not released");
				}
			}
			catch (InterruptedException ex) {
				Thread.currentThread().interrupt();
				throw new AssertionError(ex);
			}
		};
		var executor = Executors.newSingleThreadExecutor();
		try {
			var update = executor.submit(() -> store.addServer(server("target", "updated")));
			assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
			assertThat(store.getServer("target").getDescription()).isEqualTo("target service");
			resume.countDown();
			assertThat(update.get(5, TimeUnit.SECONDS)).isTrue();
			assertThat(store.getServer("target").getDescription()).isEqualTo("updated");
		}
		finally {
			resume.countDown();
			executor.shutdownNow();
		}
	}

	@Test
	void directoryWorksWithoutAnEmbeddingModelButSemanticSearchIsDisabled() {
		var directory = new SimpleMcpServerVectorStore(null);
		assertThat(directory.addServer(server("target", "local"))).isTrue();
		assertThat(directory.getServer("target").getDescription()).isEqualTo("local");
		assertThat(directory.search("target", 1)).isEmpty();
		assertThat(directory.removeServer("target")).isTrue();
		assertThat(directory.size()).isZero();
	}

	private static McpServerInfo server(String name, String description) {
		var server = new McpServerInfo();
		server.setName(name);
		server.setDescription(description);
		return server;
	}

	private static class TestEmbeddings implements EmbeddingModel {

		private int queries;

		private Consumer<Document> beforeEmbed = document -> {
		};

		@Override
		public int dimensions() {
			return 2;
		}

		@Override
		public float[] embed(String text) {
			queries++;
			return new float[] { 1, 0 };
		}

		@Override
		public float[] embed(Document document) {
			beforeEmbed.accept(document);
			// All queries rank "other" (1.0) ahead of "target" (0.6).
			return "target".equals(document.getId()) ? new float[] { 3, 4 } : new float[] { 1, 0 };
		}

		@Override
		public EmbeddingResponse call(EmbeddingRequest request) {
			throw new UnsupportedOperationException();
		}

	}

}
