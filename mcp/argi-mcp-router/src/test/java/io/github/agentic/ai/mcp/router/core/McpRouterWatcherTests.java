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

package io.github.agentic.ai.mcp.router.core;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import io.github.agentic.ai.mcp.router.core.discovery.McpServiceDiscovery;
import io.github.agentic.ai.mcp.router.core.vectorstore.McpServerVectorStore;
import io.github.agentic.ai.mcp.router.model.McpServerInfo;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class McpRouterWatcherTests {

	private final McpServiceDiscovery discovery = mock(McpServiceDiscovery.class);

	private final McpServerVectorStore store = mock(McpServerVectorStore.class);

	@Test
	void missingFirstServiceDoesNotPreventRefreshingTheNextService() {
		var next = new McpServerInfo();
		next.setName("B");
		when(discovery.getService("A")).thenReturn(null);
		when(discovery.getService("B")).thenReturn(next);
		when(store.addServer(next)).thenReturn(true);

		new McpRouterWatcher(discovery, store, List.of("A", "B")).handleChange();

		verify(discovery).getService("B");
		verify(store).addServer(next);
	}

	@Test
	void discoveryFailurePreservesTheExistingRecord() {
		var existing = new McpServerInfo();
		existing.setName("A");
		Map<String, McpServerInfo> records = new HashMap<>(Map.of("A", existing));
		when(store.removeServer("A")).thenAnswer(invocation -> records.remove("A") != null);
		when(store.getServer("A")).thenAnswer(invocation -> records.get("A"));
		when(discovery.getService("A")).thenThrow(new IllegalStateException("Registry temporarily unavailable"));

		new McpRouterWatcher(discovery, store, List.of("A")).handleChange();

		verify(discovery).getService("A");
		assertThat(store.getServer("A")).as("previously indexed service A after discovery failure").isSameAs(existing);
	}

}
