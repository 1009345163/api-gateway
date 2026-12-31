package com.example.gatewayservice;

import java.util.ArrayDeque;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import org.springframework.stereotype.Component;

import com.example.gatewayservice.RateLimitDemoGatewayFilterFactory.Config;
import com.example.gatewayservice.RateLimitDemoGatewayFilterFactory.Strategy;

@Component
final class RateLimitEngine {

	private final LongSupplier clock;
	private final ConcurrentHashMap<String, WindowState> fixedWindows = new ConcurrentHashMap<>();
	private final ConcurrentHashMap<String, SlidingWindowState> slidingWindows = new ConcurrentHashMap<>();
	private final ConcurrentHashMap<String, BucketState> leakyBuckets = new ConcurrentHashMap<>();
	private final ConcurrentHashMap<String, BucketState> tokenBuckets = new ConcurrentHashMap<>();
	private final ConcurrentHashMap<String, AtomicInteger> inFlight = new ConcurrentHashMap<>();
	private final Object tieredLock = new Object();

	RateLimitEngine() {
		this(System::currentTimeMillis);
	}

	RateLimitEngine(LongSupplier clock) {
		this.clock = clock;
	}

	boolean tryAcquire(Config config, String routeId, String clientIp, String userId) {
		String key = routeId + ":" + clientIp;
		return switch (config.getStrategy()) {
			case FIXED_WINDOW -> tryFixedWindow(key, config.getLimit(), config.getWindowMillis());
			case SLIDING_WINDOW -> trySlidingWindow(key, config.getLimit(), config.getWindowMillis());
			case LEAKY_BUCKET -> tryLeakyBucket(key, config.getCapacity(), config.getLeakIntervalMillis());
			case LOCAL_TOKEN_BUCKET -> tryTokenBucket(key, config.getCapacity(), config.getRefillIntervalMillis());
			case TIERED -> tryTiered(routeId, clientIp, userId, config);
			case CONCURRENCY -> throw new IllegalArgumentException(
					"Use tryEnter for the concurrency strategy");
		};
	}

	boolean tryEnter(String key, int limit) {
		AtomicInteger count = inFlight.computeIfAbsent(key, ignored -> new AtomicInteger());
		if (count.incrementAndGet() <= limit) {
			return true;
		}
		count.decrementAndGet();
		return false;
	}

	void leave(String key) {
		AtomicInteger count = inFlight.get(key);
		if (count == null || count.decrementAndGet() < 0) {
			throw new IllegalStateException("Concurrency permit released without acquisition");
		}
	}

	private boolean tryFixedWindow(String key, int limit, long windowMillis) {
		long now = clock.getAsLong();
		long window = Math.floorDiv(now, windowMillis);
		AtomicBoolean allowed = new AtomicBoolean();
		fixedWindows.compute(key, (ignored, state) -> {
			if (state == null || state.window != window) {
				allowed.set(true);
				return new WindowState(window, 1);
			}
			if (state.count >= limit) {
				return state;
			}
			allowed.set(true);
			return new WindowState(window, state.count + 1);
		});
		return allowed.get();
	}

	private boolean trySlidingWindow(String key, int limit, long windowMillis) {
		long now = clock.getAsLong();
		AtomicBoolean allowed = new AtomicBoolean();
		slidingWindows.compute(key, (ignored, state) -> {
			SlidingWindowState current = state == null ? new SlidingWindowState() : state;
			while (!current.timestamps.isEmpty()
					&& current.timestamps.peekFirst() <= now - windowMillis) {
				current.timestamps.removeFirst();
			}
			if (current.timestamps.size() < limit) {
				current.timestamps.addLast(now);
				allowed.set(true);
			}
			return current;
		});
		return allowed.get();
	}

	private boolean tryLeakyBucket(String key, int capacity, long leakIntervalMillis) {
		long now = clock.getAsLong();
		AtomicBoolean allowed = new AtomicBoolean();
		leakyBuckets.compute(key, (ignored, state) -> {
			double level = state == null
					? 0
					: Math.max(0, state.level - (now - state.updatedAt) / (double) leakIntervalMillis);
			if (level < capacity) {
				level += 1;
				allowed.set(true);
			}
			return new BucketState(level, now);
		});
		return allowed.get();
	}

	private boolean tryTokenBucket(String key, int capacity, long refillIntervalMillis) {
		long now = clock.getAsLong();
		AtomicBoolean allowed = new AtomicBoolean();
		tokenBuckets.compute(key, (ignored, state) -> {
			double tokens = state == null
					? capacity
					: Math.min(capacity,
							state.level + (now - state.updatedAt) / (double) refillIntervalMillis);
			if (tokens >= 1) {
				tokens -= 1;
				allowed.set(true);
			}
			return new BucketState(tokens, now);
		});
		return allowed.get();
	}

	private boolean tryTiered(String routeId, String clientIp, String userId, Config config) {
		long now = clock.getAsLong();
		long window = Math.floorDiv(now, config.getWindowMillis());
		String globalKey = routeId + ":global";
		String userKey = routeId + ":user:" + (userId == null || userId.isBlank() ? clientIp : userId);
		synchronized (tieredLock) {
			if (!fixedWindowAvailable(globalKey, config.getGlobalLimit(), window)
					|| !fixedWindowAvailable(userKey, config.getPerUserLimit(), window)) {
				return false;
			}
			consumeFixedWindow(globalKey, window);
			consumeFixedWindow(userKey, window);
			return true;
		}
	}

	private boolean fixedWindowAvailable(String key, int limit, long window) {
		WindowState state = fixedWindows.get(key);
		return state == null || state.window != window || state.count < limit;
	}

	private void consumeFixedWindow(String key, long window) {
		fixedWindows.compute(key, (ignored, state) ->
				state == null || state.window != window
						? new WindowState(window, 1)
						: new WindowState(window, state.count + 1));
	}

	private record WindowState(long window, int count) {
	}

	private static final class SlidingWindowState {
		private final ArrayDeque<Long> timestamps = new ArrayDeque<>();
	}

	private record BucketState(double level, long updatedAt) {
	}
}
