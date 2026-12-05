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
package io.github.agentic.ai.memory.redis;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Stream;

import io.github.agentic.ai.memory.redis.builder.RedisChatMemoryBuilder;
import io.lettuce.core.SslVerifyMode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.redisson.config.SslVerificationMode;
import org.springframework.boot.ssl.DefaultSslBundleRegistry;
import org.springframework.boot.ssl.NoSuchSslBundleException;
import org.springframework.boot.ssl.SslBundle;
import org.springframework.data.redis.connection.jedis.JedisClientConfiguration;
import org.springframework.data.redis.connection.jedis.JedisConnectionFactory;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;

class RedisSslConfigurationTest {

	private static final List<String> NODES = List.of("localhost:7000", "localhost:7001");

	static Stream<Arguments> settings() {
		return Stream.of(false, true).flatMap(cluster -> Stream.of(Arguments.of(cluster, true, null),
				Arguments.of(cluster, true, " "), Arguments.of(cluster, true, "registered"),
				Arguments.of(cluster, false, "not-looked-up")));
	}

	private static <T extends RedisChatMemoryBuilder<T>> T configure(T builder, boolean cluster, boolean ssl,
			String bundle) {
		if (cluster) {
			builder.nodes(NODES);
		}
		if (bundle != null) {
			builder.bundle(bundle).sslBundles(new DefaultSslBundleRegistry("registered", SslBundle.systemDefault()));
		}
		return builder.host("localhost").port(6379).useSsl(ssl);
	}

	@ParameterizedTest
	@MethodSource("settings")
	void redisson(boolean cluster, boolean ssl, String bundle) {
		String scheme = ssl ? "rediss://" : "redis://";
		var client = mock(RedissonClient.class);
		try (var redisson = mockStatic(Redisson.class)) {
			redisson.when(() -> Redisson.create(any(Config.class))).thenReturn(client);
			configure(RedissonRedisChatMemoryRepository.builder(), cluster, ssl, bundle).build();
			var captured = ArgumentCaptor.forClass(Config.class);
			redisson.verify(() -> Redisson.create(captured.capture()));
			Config config = captured.getValue();
			if (cluster) {
				assertThat(config.useClusterServers().getNodeAddresses())
					.containsExactly(scheme + NODES.get(0), scheme + NODES.get(1));
			}
			else {
				assertThat(config.useSingleServer().getAddress()).isEqualTo(scheme + "localhost:6379");
			}
			if (ssl) {
				var servers = cluster ? config.useClusterServers() : config.useSingleServer();
				assertThat(servers.getSslVerificationMode()).isEqualTo(SslVerificationMode.STRICT);
			}
		}
	}

	@ParameterizedTest
	@MethodSource("settings")
	void jedis(boolean cluster, boolean ssl, String bundle) {
		var captured = new AtomicReference<JedisClientConfiguration>();
		try (var factories = mockConstruction(JedisConnectionFactory.class,
				(mock, context) -> captured.set((JedisClientConfiguration) context.arguments().get(1)))) {
			configure(JedisRedisChatMemoryRepository.builder(), cluster, ssl, bundle).build();
			assertThat(factories.constructed()).hasSize(1);
			assertThat(captured.get().isUseSsl()).isEqualTo(ssl);
			if (ssl) {
				assertThat(captured.get().getSslParameters()).hasValueSatisfying(parameters ->
						assertThat(parameters.getEndpointIdentificationAlgorithm()).isEqualTo("HTTPS"));
			}
		}
	}

	@ParameterizedTest
	@MethodSource("settings")
	void lettuce(boolean cluster, boolean ssl, String bundle) {
		var captured = new AtomicReference<LettuceClientConfiguration>();
		try (var factories = mockConstruction(LettuceConnectionFactory.class,
				(mock, context) -> captured.set((LettuceClientConfiguration) context.arguments().get(1)))) {
			configure(LettuceRedisChatMemoryRepository.builder(), cluster, ssl, bundle).build();
			assertThat(factories.constructed()).hasSize(1);
			assertThat(captured.get().isUseSsl()).isEqualTo(ssl);
			if (ssl) {
				assertThat(captured.get().getVerifyMode()).isEqualTo(SslVerifyMode.FULL);
			}
		}
	}

	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void unknownBundleIsRejected(boolean cluster) {
		assertUnknownBundle(cluster, RedissonRedisChatMemoryRepository.builder(),
				RedissonRedisChatMemoryRepository.RedissonBuilder::build);
		assertUnknownBundle(cluster, JedisRedisChatMemoryRepository.builder(),
				JedisRedisChatMemoryRepository.RedisBuilder::build);
		assertUnknownBundle(cluster, LettuceRedisChatMemoryRepository.builder(),
				LettuceRedisChatMemoryRepository.RedisBuilder::build);
	}

	private static <T extends RedisChatMemoryBuilder<T>> void assertUnknownBundle(boolean cluster, T builder,
			Function<T, ?> build) {
		assertThatExceptionOfType(NoSuchSslBundleException.class)
			.isThrownBy(() -> build.apply(configure(builder, cluster, true, "missing")))
			.extracting(NoSuchSslBundleException::getBundleName).isEqualTo("missing");
		assertThatIllegalStateException().isThrownBy(() -> build.apply(builder.sslBundles(null)))
			.withMessageContaining("missing");
	}

	@Test
	void suppliedRedissonConfigTakesPrecedenceOverBuilderSettings() {
		Config custom = new Config();
		custom.useSingleServer().setAddress("rediss://localhost:6380");
		var client = mock(RedissonClient.class);
		try (var redisson = mockStatic(Redisson.class)) {
			redisson.when(() -> Redisson.create(custom)).thenReturn(client);
			RedissonRedisChatMemoryRepository.builder().useSsl(true).bundle("missing").redissonConfig(custom).build();
			redisson.verify(() -> Redisson.create(custom));
		}
	}

}
