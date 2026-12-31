package com.example.gatewayservice;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

import com.example.gatewayservice.RateLimitDemoGatewayFilterFactory.Config;
import com.example.gatewayservice.RateLimitDemoGatewayFilterFactory.Strategy;

class RateLimitEngineTests {

	private final AtomicLong now = new AtomicLong(1000);
	private final RateLimitEngine engine = new RateLimitEngine(now::get);

	@Test
	void fixedWindowRejectsRequestsAboveLimit() {
		Config config = config(Strategy.FIXED_WINDOW);
		config.setLimit(1);

		assertThat(acquire(config, "ip-1", "user-1")).isTrue();
		assertThat(acquire(config, "ip-1", "user-1")).isFalse();
		now.addAndGet(10000);
		assertThat(acquire(config, "ip-1", "user-1")).isTrue();
	}

	@Test
	void slidingWindowRetainsRequestsAcrossFixedWindowBoundary() {
		Config config = config(Strategy.SLIDING_WINDOW);
		config.setLimit(1);
		now.set(9999);

		assertThat(acquire(config, "ip-1", "user-1")).isTrue();
		now.set(10001);
		assertThat(acquire(config, "ip-1", "user-1")).isFalse();
		now.set(20000);
		assertThat(acquire(config, "ip-1", "user-1")).isTrue();
	}

	@Test
	void leakyBucketRejectsWhenCapacityIsReached() {
		Config config = config(Strategy.LEAKY_BUCKET);
		config.setCapacity(1);
		config.setLeakIntervalMillis(1000);

		assertThat(acquire(config, "ip-1", "user-1")).isTrue();
		assertThat(acquire(config, "ip-1", "user-1")).isFalse();
		now.addAndGet(1000);
		assertThat(acquire(config, "ip-1", "user-1")).isTrue();
	}

	@Test
	void concurrencyLimitReleasesPermitAfterRequestCompletes() {
		assertThat(engine.tryEnter("ip-1", 1)).isTrue();
		assertThat(engine.tryEnter("ip-1", 1)).isFalse();
		engine.leave("ip-1");
		assertThat(engine.tryEnter("ip-1", 1)).isTrue();
		engine.leave("ip-1");
	}

	@Test
	void localTokenBucketRefillsTokensOverTime() {
		Config config = config(Strategy.LOCAL_TOKEN_BUCKET);
		config.setCapacity(1);
		config.setRefillIntervalMillis(1000);

		assertThat(acquire(config, "ip-1", "user-1")).isTrue();
		assertThat(acquire(config, "ip-1", "user-1")).isFalse();
		now.addAndGet(1000);
		assertThat(acquire(config, "ip-1", "user-1")).isTrue();
	}

	@Test
	void tieredLimitSeparatesUsersAndEnforcesPerUserQuota() {
		Config config = config(Strategy.TIERED);
		config.setGlobalLimit(2);
		config.setPerUserLimit(1);

		assertThat(acquire(config, "ip-1", "user-1")).isTrue();
		assertThat(acquire(config, "ip-1", "user-1")).isFalse();
		assertThat(acquire(config, "ip-1", "user-2")).isTrue();
		assertThat(acquire(config, "ip-1", "user-3")).isFalse();
	}

	private boolean acquire(Config config, String clientIp, String userId) {
		return engine.tryAcquire(config, "test-route", clientIp, userId);
	}

	private Config config(Strategy strategy) {
		Config config = new Config();
		config.setStrategy(strategy);
		return config;
	}
}
