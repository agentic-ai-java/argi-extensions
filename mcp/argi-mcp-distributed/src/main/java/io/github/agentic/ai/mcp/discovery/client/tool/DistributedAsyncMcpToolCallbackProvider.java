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

import io.github.agentic.ai.mcp.discovery.client.transport.DistributedAsyncMcpClient;
import io.modelcontextprotocol.client.McpAsyncClient;
import io.modelcontextprotocol.spec.McpSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.tool.ToolCallback;
import org.springframework.ai.tool.ToolCallbackProvider;
import org.springframework.ai.tool.support.ToolUtils;
import org.springframework.util.Assert;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.function.BiPredicate;

/**
 * @author yingzi
 * @since 2025/10/25
 */

public class DistributedAsyncMcpToolCallbackProvider implements ToolCallbackProvider, AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(DistributedAsyncMcpToolCallbackProvider.class);

    private static final ToolCallback[] EMPTY = new ToolCallback[0];

    private volatile ToolCallback[] snapshot = EMPTY;

    private final Disposable discovery;

    private final BiPredicate<McpAsyncClient, McpSchema.Tool> toolFilter;

    public DistributedAsyncMcpToolCallbackProvider(BiPredicate<McpAsyncClient, McpSchema.Tool> toolFilter, List<DistributedAsyncMcpClient> mcpClients) {
        Assert.notNull(mcpClients, "mcpClients cannot be null");
        Assert.notNull(toolFilter, "toolFilter cannot be null");
        this.toolFilter = toolFilter;
        this.discovery = Flux.combineLatest(mcpClients.stream().map(this::watchTools).toList(),
                        lists -> Arrays.stream(lists).flatMap(list -> Arrays.stream((ToolCallback[]) list))
                                .toArray(ToolCallback[]::new))
                .subscribe(this::publishSnapshot, error -> logger.warn("MCP tool discovery stopped", error));
    }

    public DistributedAsyncMcpToolCallbackProvider(List<DistributedAsyncMcpClient> mcpClients) {
        this((mcpClient, tool) -> true, mcpClients);
    }

    private Flux<ToolCallback[]> watchTools(DistributedAsyncMcpClient client) {
        return client.toolDiscoveryUpdates()
                .switchMap(available -> available ? loadTools(client) : Mono.just(EMPTY))
                .startWith(Mono.just(EMPTY));
    }

    private Mono<ToolCallback[]> loadTools(DistributedAsyncMcpClient client) {
        return Mono.defer(client::listTools)
                        .switchIfEmpty(Mono.error(() -> new IllegalStateException("No MCP tool list returned")))
                        .map(response -> response.tools().stream()
                                .filter(tool -> this.toolFilter.test(client.getMcpAsyncClient(), tool))
                                .map(tool -> new DistributedAsyncMcpToolCallback(client, tool))
                                .toArray(ToolCallback[]::new))
                        .subscribeOn(Schedulers.boundedElastic())
                        .retryWhen(Retry.backoff(Long.MAX_VALUE, Duration.ofSeconds(1))
                                .maxBackoff(Duration.ofMinutes(1))
                                .doBeforeRetry(retry -> logger.warn("Retrying tool discovery for {}",
                                        client.getServerName(), retry.failure())));
    }

    private void publishSnapshot(ToolCallback[] callbacks) {
        try {
            List<String> duplicates = ToolUtils.getDuplicateToolNames(callbacks);
            if (duplicates.isEmpty()) {
                this.snapshot = callbacks;
            }
            else {
                logger.warn("Keeping previous MCP tool snapshot: duplicate tool names {}", duplicates);
            }
        }
        catch (RuntimeException error) {
            logger.warn("Keeping previous MCP tool snapshot: invalid tool definition", error);
        }
    }

    /** Returns the last valid snapshot; initially empty until discovery succeeds. */
    @Override
    public ToolCallback[] getToolCallbacks() {
        return this.snapshot.clone();
    }

    @Override
    public void close() {
        this.discovery.dispose();
    }
}
