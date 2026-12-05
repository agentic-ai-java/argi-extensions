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

package io.github.agentic.ai.mcp.discovery.client.transport;

import java.util.ArrayList;
import java.util.List;

import com.alibaba.nacos.api.ai.constant.AiConstants;
import com.alibaba.nacos.api.ai.model.mcp.McpEndpointInfo;
import com.alibaba.nacos.api.ai.model.mcp.McpServerDetailInfo;
import com.alibaba.nacos.api.ai.model.mcp.McpServerRemoteServiceConfig;
import com.alibaba.nacos.api.ai.model.mcp.registry.ServerVersionDetail;
import io.github.agentic.ai.mcp.discovery.client.transport.sse.SseWebFluxDistributedAsyncMcpClient;
import io.github.agentic.ai.mcp.discovery.client.transport.streamable.StreamWebFluxDistributedAsyncMcpClient;
import io.github.agentic.ai.mcp.nacos.service.NacosMcpOperationService;
import io.github.agentic.ai.mcp.nacos.service.NacosMcpSubscriber;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.ai.mcp.client.common.autoconfigure.configurer.McpAsyncClientConfigurer;
import org.springframework.ai.mcp.client.common.autoconfigure.properties.McpClientCommonProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.web.reactive.function.client.WebClient;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class NacosToolDiscoveryUpdatesTests {

	@ParameterizedTest
	@ValueSource(strings = {AiConstants.Mcp.MCP_PROTOCOL_SSE, AiConstants.Mcp.MCP_PROTOCOL_STREAMABLE})
	void signalsMetadataChangesEvenWhenEndpointsRemainTheSame(String protocol) {
		var registry = mock(NacosMcpOperationService.class);
		var context = mock(ApplicationContext.class);
		var properties = new McpClientCommonProperties();
		properties.setInitialized(false);
		when(context.getBean(McpClientCommonProperties.class)).thenReturn(properties);
		when(context.getBean(McpAsyncClientConfigurer.class)).thenReturn(new McpAsyncClientConfigurer(List.of()));
		when(context.getBean(WebClient.Builder.class)).thenReturn(WebClient.builder());
		when(context.getBean(JsonMapper.class)).thenReturn(JsonMapper.shared());
		DistributedAsyncMcpClient client = AiConstants.Mcp.MCP_PROTOCOL_SSE.equals(protocol)
				? new SseWebFluxDistributedAsyncMcpClient("server", "1", registry, context, true)
				: new StreamWebFluxDistributedAsyncMcpClient("server", "1", registry, context, true);
		client.subscribe();
		var subscriber = ArgumentCaptor.forClass(NacosMcpSubscriber.class);
		verify(registry).subscribeNacosMcpServer(eq("server::1"), subscriber.capture());

		var events = new ArrayList<Boolean>();
		var subscription = client.toolDiscoveryUpdates().subscribe(events::add);
		try {
			var details = new McpServerDetailInfo();
			details.setProtocol(protocol);
			var version = new ServerVersionDetail();
			version.setVersion("1");
			details.setVersionDetail(version);
			var config = new McpServerRemoteServiceConfig();
			config.setExportPath("/mcp");
			details.setRemoteServerConfig(config);
			var endpoint = new McpEndpointInfo();
			endpoint.setAddress("localhost");
			endpoint.setPort(8080);
			details.setBackendEndpoints(List.of(endpoint));
			subscriber.getValue().receive(details);
			subscriber.getValue().receive(details);
			details.setBackendEndpoints(List.of());
			subscriber.getValue().receive(details);
			assertThat(events).containsExactly(false, true, true, false);
		}
		finally {
			subscription.dispose();
		}
	}
}
