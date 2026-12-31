package com.example.gatewayservice;

import java.util.Map;
import org.springframework.boot.web.error.ErrorAttributeOptions;
import org.springframework.boot.web.reactive.error.DefaultErrorAttributes;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.server.ServerRequest;

@Component
public class GatewayErrorAttributes extends DefaultErrorAttributes {

	@Override
	public Map<String, Object> getErrorAttributes(ServerRequest request, ErrorAttributeOptions options) {
		Map<String, Object> attributes = super.getErrorAttributes(request, options);
		String requestId = request.headers().firstHeader(GatewayRequestLoggingFilter.REQUEST_ID_HEADER);
		if (requestId != null) {
			attributes.put("requestId", requestId);
		}
		return attributes;
	}
}
