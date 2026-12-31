package com.example.gatewayservice;

import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.cloud.gateway.filter.factory.AbstractGatewayFilterFactory;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

@Component
public class RateLimitDemoGatewayFilterFactory
		extends AbstractGatewayFilterFactory<RateLimitDemoGatewayFilterFactory.Config> {

	private final RateLimitEngine rateLimitEngine;

	public RateLimitDemoGatewayFilterFactory(RateLimitEngine rateLimitEngine) {
		super(Config.class);
		this.rateLimitEngine = rateLimitEngine;
	}

	@Override
	public GatewayFilter apply(Config config) {
		config.validate();
		return (exchange, chain) -> {
			String clientIp = ClientIpResolver.resolve(exchange);
			String userId = exchange.getRequest().getHeaders().getFirst("X-User-Id");
			Route route = exchange.getAttribute(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR);
			String routeId = route == null ? exchange.getRequest().getURI().getPath() : route.getId();
			String key = routeId + ":" + clientIp;
			exchange.getResponse().getHeaders().set("X-RateLimit-Strategy", config.getStrategy().name());

			if (config.getStrategy() == Strategy.CONCURRENCY) {
				if (!rateLimitEngine.tryEnter(key, config.getConcurrencyLimit())) {
					return reject(exchange, config.getStrategy());
				}
				return chain.filter(exchange)
						.doFinally(signal -> rateLimitEngine.leave(key));
			}

			if (!rateLimitEngine.tryAcquire(config, routeId, clientIp, userId)) {
				return reject(exchange, config.getStrategy());
			}
			return chain.filter(exchange);
		};
	}

	private Mono<Void> reject(ServerWebExchange exchange, Strategy strategy) {
		exchange.getResponse().setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
		exchange.getResponse().getHeaders().set("X-RateLimit-Strategy", strategy.name());
		return exchange.getResponse().setComplete();
	}

	public enum Strategy {
		FIXED_WINDOW,
		SLIDING_WINDOW,
		LEAKY_BUCKET,
		CONCURRENCY,
		LOCAL_TOKEN_BUCKET,
		TIERED
	}

	public static class Config {
		private Strategy strategy;
		private int limit = 5;
		private long windowMillis = 10000;
		private int capacity = 5;
		private long leakIntervalMillis = 1000;
		private long refillIntervalMillis = 1000;
		private int concurrencyLimit = 2;
		private int globalLimit = 20;
		private int perUserLimit = 3;

		public Strategy getStrategy() {
			return strategy;
		}

		public void setStrategy(Strategy strategy) {
			this.strategy = strategy;
		}

		public int getLimit() {
			return limit;
		}

		public void setLimit(int limit) {
			this.limit = limit;
		}

		public long getWindowMillis() {
			return windowMillis;
		}

		public void setWindowMillis(long windowMillis) {
			this.windowMillis = windowMillis;
		}

		public int getCapacity() {
			return capacity;
		}

		public void setCapacity(int capacity) {
			this.capacity = capacity;
		}

		public long getLeakIntervalMillis() {
			return leakIntervalMillis;
		}

		public void setLeakIntervalMillis(long leakIntervalMillis) {
			this.leakIntervalMillis = leakIntervalMillis;
		}

		public long getRefillIntervalMillis() {
			return refillIntervalMillis;
		}

		public void setRefillIntervalMillis(long refillIntervalMillis) {
			this.refillIntervalMillis = refillIntervalMillis;
		}

		public int getConcurrencyLimit() {
			return concurrencyLimit;
		}

		public void setConcurrencyLimit(int concurrencyLimit) {
			this.concurrencyLimit = concurrencyLimit;
		}

		public int getGlobalLimit() {
			return globalLimit;
		}

		public void setGlobalLimit(int globalLimit) {
			this.globalLimit = globalLimit;
		}

		public int getPerUserLimit() {
			return perUserLimit;
		}

		public void setPerUserLimit(int perUserLimit) {
			this.perUserLimit = perUserLimit;
		}

		private void validate() {
			if (strategy == null) {
				throw new IllegalArgumentException("Rate limit strategy is required");
			}
			if ((strategy == Strategy.FIXED_WINDOW || strategy == Strategy.SLIDING_WINDOW)
					&& (limit < 1 || windowMillis < 1)) {
				throw new IllegalArgumentException("Window limit and duration must be positive");
			}
			if ((strategy == Strategy.LEAKY_BUCKET || strategy == Strategy.LOCAL_TOKEN_BUCKET)
					&& capacity < 1) {
				throw new IllegalArgumentException("Bucket capacity must be positive");
			}
			if (strategy == Strategy.LEAKY_BUCKET && leakIntervalMillis < 1) {
				throw new IllegalArgumentException("Leak interval must be positive");
			}
			if (strategy == Strategy.LOCAL_TOKEN_BUCKET && refillIntervalMillis < 1) {
				throw new IllegalArgumentException("Refill interval must be positive");
			}
			if (strategy == Strategy.CONCURRENCY && concurrencyLimit < 1) {
				throw new IllegalArgumentException("Concurrency limit must be positive");
			}
			if (strategy == Strategy.TIERED
					&& (globalLimit < 1 || perUserLimit < 1 || windowMillis < 1)) {
				throw new IllegalArgumentException("Tiered limits and duration must be positive");
			}
		}
	}
}
