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
package io.github.agentic.ai.graph.persistence.redis;

import io.github.agentic.ai.graph.execution.DelegationScope;
import io.github.agentic.ai.graph.execution.ExecutionBudget;
import io.github.agentic.ai.graph.execution.PrincipalReference;
import io.github.agentic.ai.graph.execution.TenantReference;
import io.github.agentic.ai.graph.execution.TrustedExecutionContext;
import io.github.agentic.ai.graph.execution.definition.DefinitionKind;
import io.github.agentic.ai.graph.execution.definition.DefinitionReference;
import io.github.agentic.ai.graph.execution.run.RunNamespace;
import io.github.agentic.ai.graph.execution.run.RunPayload;
import io.github.agentic.ai.graph.execution.run.RunSpec;
import io.github.agentic.ai.graph.execution.run.RunState;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Offline unit tests for {@link RedisRunKeys#fingerprint(RunSpec)} and
 * {@link RedisRunRecordCodec} compatibility across {@code GRAPH}, {@code AGENT}, and
 * {@code WORKFLOW} definitions.
 */
class RedisRunKeysTest {

	@Test
	void graphV1AndV2MatchLegacyFingerprintEncoding() throws Exception {
		RunPayload input = payload("{\"a\":1}");
		TrustedExecutionContext ctx = context("run-1", "tenant", "user");
		RunSpec graphV1 = RunSpec.from(ctx, "app", "session", "key", "same-id", "1", input);
		RunSpec graphV2 = RunSpec.from(ctx, "app", "session", "key",
				DefinitionReference.of(DefinitionKind.GRAPH, "same-id", "1"), input);

		String legacyEncoded = lengthPrefixed(input.inputHash()) + lengthPrefixed("same-id") + lengthPrefixed("1")
				+ lengthPrefixed("iam") + lengthPrefixed("user");
		String expectedLegacyFp = HexFormat.of()
			.formatHex(MessageDigest.getInstance("SHA-256").digest(legacyEncoded.getBytes(StandardCharsets.UTF_8)));

		assertThat(RedisRunKeys.fingerprint(graphV1)).isEqualTo(expectedLegacyFp);
		assertThat(RedisRunKeys.fingerprint(graphV2)).isEqualTo(expectedLegacyFp);
	}

	@Test
	void distinctDefinitionKindsWithSameIdAndVersionProduceDistinctFingerprints() {
		RunPayload input = payload("{\"a\":1}");
		TrustedExecutionContext ctx = context("run-1", "tenant", "user");
		RunSpec graph = RunSpec.from(ctx, "app", "session", "key",
				DefinitionReference.of(DefinitionKind.GRAPH, "same-id", "1"), input);
		RunSpec agent = RunSpec.from(ctx, "app", "session", "key",
				DefinitionReference.of(DefinitionKind.AGENT, "same-id", "1"), input);
		RunSpec workflow = RunSpec.from(ctx, "app", "session", "key",
				DefinitionReference.of(DefinitionKind.WORKFLOW, "same-id", "1"), input);

		assertThat(RedisRunKeys.fingerprint(graph)).isNotEqualTo(RedisRunKeys.fingerprint(agent));
		assertThat(RedisRunKeys.fingerprint(graph)).isNotEqualTo(RedisRunKeys.fingerprint(workflow));
		assertThat(RedisRunKeys.fingerprint(agent)).isNotEqualTo(RedisRunKeys.fingerprint(workflow));
	}

	@Test
	void codecAcceptsLegacyGraphAndNeutralDefinitionsAndRejectsMismatchedFingerprint() {
		RedisRunRecordCodec codec = new RedisRunRecordCodec();
		RunPayload input = payload("{\"k\":\"v\"}");
		TrustedExecutionContext ctx = context("run-1", "tenant", "user");
		RunSpec legacyGraph = RunSpec.from(ctx, "app", "session", "key", "shared", "1", input);
		RunSpec agent = RunSpec.from(ctx, "app", "session", "key",
				DefinitionReference.of(DefinitionKind.AGENT, "shared", "1"), input);
		RunSpec workflow = RunSpec.from(ctx, "app", "session", "key",
				DefinitionReference.of(DefinitionKind.WORKFLOW, "shared", "1"), input);

		String graphFp = RedisRunKeys.fingerprint(legacyGraph);
		String agentFp = RedisRunKeys.fingerprint(agent);
		String workflowFp = RedisRunKeys.fingerprint(workflow);

		// Legacy pre-migration graph record decodes cleanly using the same v1 hash layout.
		assertThat(decode(codec, legacyGraph, graphFp).spec()).isEqualTo(legacyGraph);
		assertThat(decode(codec, agent, agentFp).spec()).isEqualTo(agent);
		assertThat(decode(codec, workflow, workflowFp).spec()).isEqualTo(workflow);

		// Cross-kind fingerprint swap is rejected as corrupt.
		assertThatThrownBy(() -> decode(codec, agent, graphFp))
			.isInstanceOf(IllegalStateException.class)
			.hasMessageContaining("corrupt");
		assertThatThrownBy(() -> decode(codec, legacyGraph, agentFp))
			.isInstanceOf(IllegalStateException.class)
			.hasMessageContaining("corrupt");
	}

	private static io.github.agentic.ai.graph.execution.run.RunSnapshot decode(RedisRunRecordCodec codec, RunSpec spec,
			String fp) {
		RunNamespace namespace = spec.namespace();
		List<Object> keys = new RedisRunKeys("argi:test:run:v1").runKeys(namespace, spec.runId());
		Map<String, String> runHash = Map.of(RedisRunRecordCodec.V, "1", RedisRunRecordCodec.SPEC,
				codec.encodeSpec(spec), RedisRunRecordCodec.FP, fp, RedisRunRecordCodec.REVISION, "0",
				RedisRunRecordCodec.STATE, RunState.PENDING.name());
		return codec.decode(namespace, spec.runId(), keys, runHash, Map.of(), Map.of(), Map.of());
	}

	private static String lengthPrefixed(String value) {
		return value.getBytes(StandardCharsets.UTF_8).length + ":" + value;
	}

	private static RunPayload payload(String json) {
		return new RunPayload(1, "test.input", json);
	}

	private static TrustedExecutionContext context(String runId, String tenant, String user) {
		return TrustedExecutionContext.builder()
			.tenant(new TenantReference("iam", tenant))
			.principal(new PrincipalReference("iam", user))
			.runId(runId)
			.correlationId("trace")
			.budget(new ExecutionBudget(Map.of("tokens", 100L)))
			.delegationScope(new DelegationScope(Set.of("read")))
			.build();
	}

}
