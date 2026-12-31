package com.example.gatewayservice;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.route.RouteLocator;
import java.util.List;

@SpringBootTest(properties = {
		"eureka.client.enabled=false",
		"spring.data.redis.password=test"
})
class RateLimitConfigurationTests {

	@Autowired
	private RouteLocator routeLocator;

	@Autowired
	private KeyResolver remoteAddressKeyResolver;

	@Test
	void localTest02RouteIsConfiguredWithRateLimiter() {
		var route = routeLocator.getRoutes()
				.filter(candidate -> candidate.getId().equals("local-test02-api"))
				.blockFirst();

		assertThat(route).isNotNull();
		assertThat(route.getFilters()).hasSize(1);
		assertThat(remoteAddressKeyResolver).isNotNull();
	}

	@Test
	void eachRateLimitDemoEndpointHasItsOwnGatewayRoute() {
		List<String> routeIds = List.of(
				"ratelimit-fixed-window",
				"ratelimit-sliding-window",
				"ratelimit-leaky-bucket",
				"ratelimit-concurrency",
				"ratelimit-local-token-bucket",
				"ratelimit-tiered");

		for (String routeId : routeIds) {
			Route route = routeLocator.getRoutes()
					.filter(candidate -> candidate.getId().equals(routeId))
					.blockFirst();
			assertThat(route).as(routeId).isNotNull();
			assertThat(route.getFilters()).as(routeId).hasSize(2);
		}
	}
}
