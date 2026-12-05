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
package io.github.agentic.ai.mcp.discovery.client.tool;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import io.github.agentic.ai.mcp.discovery.client.transport.DistributedAsyncMcpClient;
import io.modelcontextprotocol.spec.McpSchema;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Sinks;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DistributedAsyncMcpToolCallbackProviderTests {

	private DistributedAsyncMcpToolCallbackProvider providerWithEmptyToolList() {
		var client = mock(DistributedAsyncMcpClient.class);
		when(client.toolDiscoveryUpdates()).thenCallRealMethod();
		var response = mock(McpSchema.ListToolsResult.class);
		when(response.tools()).thenReturn(List.of());
		when(client.listTools()).thenReturn(Mono.delay(Duration.ofMillis(10)).thenReturn(response));
		return new DistributedAsyncMcpToolCallbackProvider(List.of(client));
	}

	@Test
	void readsToolCallbacksOnAnOrdinaryThread() {
		assertThat(providerWithEmptyToolList().getToolCallbacks()).isEmpty();
	}

	@Test
	void readsToolCallbacksOnAReactorNonBlockingThread() throws Exception {
		var provider = providerWithEmptyToolList();
		var callbacks = Mono.fromCallable(() -> {
			assertThat(Schedulers.isInNonBlockingThread()).isTrue();
			return provider.getToolCallbacks();
		}).subscribeOn(Schedulers.parallel()).toFuture();

		// Only the JUnit thread waits for completion.
		assertThat(callbacks.get(5, TimeUnit.SECONDS)).isEmpty();
	}

	@Test
	void publishesOnlyPreparedToolsAndClearsThemWhenEndpointsAreRemoved() {
		var client = mock(DistributedAsyncMcpClient.class);
		var changes = Sinks.many().replay().latestOrDefault(true);
		var pending = Sinks.<McpSchema.ListToolsResult>one();
		when(client.toolDiscoveryUpdates()).thenReturn(changes.asFlux());
		when(client.getServerName()).thenReturn("server");
		when(client.listTools()).thenReturn(pending.asMono());
		try (var provider = new DistributedAsyncMcpToolCallbackProvider(List.of(client))) {
			assertThat(provider.getToolCallbacks()).isEmpty();
			pending.emitValue(tools("first"), Sinks.EmitFailureHandler.FAIL_FAST);
			await().untilAsserted(() -> assertThat(provider.getToolCallbacks()).hasSize(1));
			var copy = provider.getToolCallbacks();
			copy[0] = null;
			assertThat(provider.getToolCallbacks()[0].getToolDefinition().name()).endsWith("first");
			changes.emitNext(false, Sinks.EmitFailureHandler.FAIL_FAST);
			assertThat(provider.getToolCallbacks()).isEmpty();
			verify(client).listTools();
		}
		assertThat(changes.currentSubscriberCount()).isZero();
	}

	@Test
	void keepsTheLastGoodSnapshotUntilAFailedRefreshRecovers() {
		var client = mock(DistributedAsyncMcpClient.class);
		var changes = Sinks.many().replay().latestOrDefault(true);
		when(client.getServerName()).thenReturn("server");
		when(client.toolDiscoveryUpdates()).thenReturn(changes.asFlux());
		var retry = Sinks.<McpSchema.ListToolsResult>one();
		var initial = tools("old");
		when(client.listTools()).thenReturn(Mono.just(initial))
				.thenReturn(Mono.error(new IllegalStateException("temporarily unavailable")))
				.thenReturn(retry.asMono());
		try (var provider = new DistributedAsyncMcpToolCallbackProvider(List.of(client))) {
			await().untilAsserted(() -> assertThat(provider.getToolCallbacks()).hasSize(1));
			changes.emitNext(true, Sinks.EmitFailureHandler.FAIL_FAST);
			await().until(() -> retry.currentSubscriberCount() == 1);
			assertThat(provider.getToolCallbacks()[0].getToolDefinition().name()).endsWith("old");
			retry.emitValue(tools("new"), Sinks.EmitFailureHandler.FAIL_FAST);
			await().untilAsserted(() ->
					assertThat(provider.getToolCallbacks()[0].getToolDefinition().name()).endsWith("new"));
		}
	}

	@Test
	void rejectsDuplicateNamesAndAcceptsTheNextValidUpdate() {
		var client = mock(DistributedAsyncMcpClient.class);
		var changes = Sinks.many().replay().latestOrDefault(true);
		var pending = Sinks.<McpSchema.ListToolsResult>one();
		when(client.getServerName()).thenReturn("server");
		when(client.toolDiscoveryUpdates()).thenReturn(changes.asFlux());
		var initial = tools("first");
		var next = tools("next");
		when(client.listTools()).thenReturn(Mono.just(initial)).thenReturn(pending.asMono()).thenReturn(Mono.just(next));
		try (var provider = new DistributedAsyncMcpToolCallbackProvider(List.of(client))) {
			await().untilAsserted(() -> assertThat(provider.getToolCallbacks()).hasSize(1));
			changes.emitNext(true, Sinks.EmitFailureHandler.FAIL_FAST);
			await().until(() -> pending.currentSubscriberCount() == 1);
			pending.emitValue(tools("duplicate", "duplicate"), Sinks.EmitFailureHandler.FAIL_FAST);
			assertThat(provider.getToolCallbacks()[0].getToolDefinition().name()).endsWith("first");
			changes.emitNext(true, Sinks.EmitFailureHandler.FAIL_FAST);
			await().untilAsserted(() ->
					assertThat(provider.getToolCallbacks()[0].getToolDefinition().name()).endsWith("next"));
		}
	}

	private McpSchema.ListToolsResult tools(String... names) {
		var schema = new McpSchema.JsonSchema("object", Map.of(), List.of(), null, null, null);
		var tools = java.util.Arrays.stream(names).map(name ->
				new McpSchema.Tool.Builder().name(name).description(name).inputSchema(schema).build()).toList();
		var response = mock(McpSchema.ListToolsResult.class);
		when(response.tools()).thenReturn(tools);
		return response;
	}

}
