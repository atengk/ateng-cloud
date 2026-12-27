package io.github.atengk.cloud.feign.decoder;

import com.fasterxml.jackson.databind.ObjectMapper;
import feign.Request;
import feign.RequestTemplate;
import feign.Response;
import feign.Target;
import feign.codec.Decoder;
import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.feign.properties.AtengFeignClientProperties;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.openfeign.FeignClient;

import java.nio.charset.StandardCharsets;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Feign 解码器与异常解码器单元测试
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengFeignDecoderUnitTest {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final AtengFeignErrorDecoder errorDecoder = new AtengFeignErrorDecoder(objectMapper);

    @Test
    @DisplayName("测试 ErrorDecoder 提取 JSON 报文中的业务错误码并保留因果链")
    void testDecodeJsonBusinessError() {
        String json = "{\"code\":6001,\"message\":\"账户余额不足\",\"data\":null}";
        Request request = Request.create(Request.HttpMethod.GET, "/api/test", Collections.emptyMap(), null, StandardCharsets.UTF_8, null);
        Response response = Response.builder()
                .status(400)
                .reason("Bad Request")
                .request(request)
                .headers(Collections.emptyMap())
                .body(json, StandardCharsets.UTF_8)
                .build();

        Exception ex = errorDecoder.decode("TestClient#test()", response);
        assertTrue(ex instanceof BusinessException);
        BusinessException be = (BusinessException) ex;
        assertEquals(6001, be.getCode());
        assertEquals("账户余额不足", be.getMsg());
        assertNotNull(be.getCause(), "原始因果链 cause 不可为空");
    }

    @Test
    @DisplayName("测试 ErrorDecoder 对非 JSON 响应依据 HTTP 状态码映射标准错误码")
    void testDecodeHttpFallbackError() {
        Request request = Request.create(Request.HttpMethod.GET, "/api/test", Collections.emptyMap(), null, StandardCharsets.UTF_8, null);
        Response response = Response.builder()
                .status(503)
                .reason("Service Unavailable")
                .request(request)
                .headers(Collections.emptyMap())
                .body("Downstream Service Unavailable", StandardCharsets.UTF_8)
                .build();

        Exception ex = errorDecoder.decode("TestClient#test()", response);
        assertTrue(ex instanceof BusinessException);
        BusinessException be = (BusinessException) ex;
        assertEquals(CommonResultCode.SERVICE_UNAVAILABLE.getCode(), be.getCode());
        assertNotNull(be.getCause());
    }

    @Test
    @DisplayName("测试 FeignResultSupport 契约识别与字段提取能力")
    void testFeignResultSupport() throws Exception {
        String jsonMsg = "{\"code\":200,\"msg\":\"成功\",\"data\":\"ok\"}";
        var nodeMsg = objectMapper.readTree(jsonMsg);
        assertTrue(FeignResultSupport.isResultObject(nodeMsg));
        assertEquals(200, FeignResultSupport.extractCode(nodeMsg));
        assertEquals("成功", FeignResultSupport.extractMessage(nodeMsg));

        String jsonMessage = "{\"code\":500,\"message\":\"系统错误\"}";
        var nodeMessage = objectMapper.readTree(jsonMessage);
        assertTrue(FeignResultSupport.isResultObject(nodeMessage));
        assertEquals(500, FeignResultSupport.extractCode(nodeMessage));
        assertEquals("系统错误", FeignResultSupport.extractMessage(nodeMessage));

        String nonResult = "{\"status\":200,\"data\":\"ok\"}";
        var nodeNonResult = objectMapper.readTree(nonResult);
        assertFalse(FeignResultSupport.isResultObject(nodeNonResult));
        assertEquals("", FeignResultSupport.extractMessage(nodeNonResult));
    }

    @Test
    @DisplayName("测试 AtengFeignDecoder 对原生基本类型返回 null 载荷实施 Fail-Fast 阻断")
    void testPrimitiveNullThrowsExceptionAcrossAllPrimitives() {
        feign.codec.Decoder delegate = (resp, type) -> null;
        io.github.atengk.cloud.feign.properties.AtengFeignProperties properties = new io.github.atengk.cloud.feign.properties.AtengFeignProperties();
        AtengFeignDecoder decoder = new AtengFeignDecoder(delegate, properties, objectMapper);

        String jsonNull = "{\"code\":200,\"msg\":\"成功\",\"data\":null}";
        Request request = Request.create(Request.HttpMethod.GET, "/api/test", Collections.emptyMap(), null, StandardCharsets.UTF_8, null);

        Class<?>[] primitives = new Class<?>[]{
                byte.class, short.class, int.class, long.class,
                float.class, double.class, boolean.class, char.class
        };

        for (Class<?> primitiveType : primitives) {
            Response response = Response.builder()
                    .status(200)
                    .reason("OK")
                    .request(request)
                    .headers(Collections.emptyMap())
                    .body(jsonNull, StandardCharsets.UTF_8)
                    .build();

            BusinessException ex = assertThrows(BusinessException.class,
                    () -> decoder.decode(response, primitiveType),
                    "原生基本类型 [" + primitiveType.getName() + "] 遇到 null 载荷必须抛出 BusinessException");
            assertEquals(CommonResultCode.INTERNAL_SERVER_ERROR.getCode(), ex.getCode());
            assertTrue(ex.getMsg().contains("无法接收 null 载荷"));
        }
    }

    @Test
    @DisplayName("测试 AtengFeignDecoder 对 HTTP 204 与空响应体在原生基本类型下统一 Fail-Fast")
    void testPrimitiveNullOn204AndEmptyBody() {
        feign.codec.Decoder delegate = (resp, type) -> null;
        io.github.atengk.cloud.feign.properties.AtengFeignProperties properties = new io.github.atengk.cloud.feign.properties.AtengFeignProperties();
        AtengFeignDecoder decoder = new AtengFeignDecoder(delegate, properties, objectMapper);
        Request request = Request.create(Request.HttpMethod.GET, "/api/test", Collections.emptyMap(), null, StandardCharsets.UTF_8, null);

        // 1. HTTP 204 No Content
        Response response204 = Response.builder()
                .status(204)
                .reason("No Content")
                .request(request)
                .headers(Collections.emptyMap())
                .build();
        BusinessException ex204 = assertThrows(BusinessException.class,
                () -> decoder.decode(response204, boolean.class));
        assertEquals(CommonResultCode.INTERNAL_SERVER_ERROR.getCode(), ex204.getCode());
        assertTrue(ex204.getMsg().contains("boolean"));

        // 2. HTTP 200 空响应体 (0 字节)
        Response responseEmpty = Response.builder()
                .status(200)
                .reason("OK")
                .request(request)
                .headers(Collections.emptyMap())
                .body(new byte[0])
                .build();
        BusinessException exEmpty = assertThrows(BusinessException.class,
                () -> decoder.decode(responseEmpty, long.class));
        assertEquals(CommonResultCode.INTERNAL_SERVER_ERROR.getCode(), exEmpty.getCode());
        assertTrue(exEmpty.getMsg().contains("long"));
    }

    @Test
    @DisplayName("测试 AtengFeignDecoder 对包装类型与 void 正常放行 null 载荷")
    void testWrapperTypesAndVoidAllowNull() throws Exception {
        feign.codec.Decoder delegate = (resp, type) -> null;
        io.github.atengk.cloud.feign.properties.AtengFeignProperties properties = new io.github.atengk.cloud.feign.properties.AtengFeignProperties();
        AtengFeignDecoder decoder = new AtengFeignDecoder(delegate, properties, objectMapper);
        Request request = Request.create(Request.HttpMethod.GET, "/api/test", Collections.emptyMap(), null, StandardCharsets.UTF_8, null);

        String jsonNull = "{\"code\":200,\"msg\":\"成功\",\"data\":null}";
        Response response = Response.builder()
                .status(200)
                .reason("OK")
                .request(request)
                .headers(Collections.emptyMap())
                .body(jsonNull, StandardCharsets.UTF_8)
                .build();

        // 包装类正常接收 null
        assertNull(decoder.decode(response, Long.class));
        assertNull(decoder.decode(response, Boolean.class));
        assertNull(decoder.decode(response, Integer.class));

        // void 正常返回 null
        assertNull(decoder.decode(response, void.class));
        assertNull(decoder.decode(response, Void.class));
    }

    @FeignClient(name = "order-service", contextId = "orderReadClient")
    interface OrderReadClient {
    }

    @FeignClient(name = "order-service", contextId = "orderWriteClient")
    interface OrderWriteClient {
    }

    record SamplePayload(Long id, String name) {
    }

    private Response createResultResponseForClient(Class<?> clientType, String serviceName) {
        String json = "{\"code\":200,\"msg\":\"成功\",\"data\":{\"id\":101,\"name\":\"unwrapped\"}}";
        RequestTemplate template = new RequestTemplate();
        template.feignTarget(new Target.HardCodedTarget<>(clientType, serviceName, "http://" + serviceName));
        Request request = Request.create(Request.HttpMethod.GET, "/api/orders/101", Collections.emptyMap(), null, StandardCharsets.UTF_8, template);
        return Response.builder()
                .status(200)
                .reason("OK")
                .request(request)
                .headers(Collections.emptyMap())
                .body(json, StandardCharsets.UTF_8)
                .build();
    }

    @Test
    @DisplayName("测试 exclude-clients 优先匹配 @FeignClient(contextId) 且未命中时平滑回退匹配服务名 name")
    void testExcludeClientsContextIdPrecedenceAndNameFallback() throws Exception {
        Decoder delegate = (resp, type) -> new SamplePayload(999L, "raw-delegate");

        // 1. 仅排除 contextId = orderReadClient，同服务的 orderWriteClient 仍保持解包
        AtengFeignProperties propsByContextId = new AtengFeignProperties();
        propsByContextId.getAdaptiveUnwrap().getExcludeClients().add("orderReadClient");
        AtengFeignDecoder decoderByContextId = new AtengFeignDecoder(delegate, propsByContextId, objectMapper);

        SamplePayload readRes = (SamplePayload) decoderByContextId.decode(
                createResultResponseForClient(OrderReadClient.class, "order-service"), SamplePayload.class);
        assertEquals(999L, readRes.id(), "命中 exclude-clients 中的 contextId 时应跳过解包交由 delegate 处理");

        SamplePayload writeRes = (SamplePayload) decoderByContextId.decode(
                createResultResponseForClient(OrderWriteClient.class, "order-service"), SamplePayload.class);
        assertEquals(101L, writeRes.id(), "未命中 exclude-clients 的同服务另一 contextId 应正常执行解包");

        // 2. 排除服务名 order-service，未配置 contextId 规则时平滑回退匹配服务名排除
        AtengFeignProperties propsByServiceName = new AtengFeignProperties();
        propsByServiceName.getAdaptiveUnwrap().getExcludeClients().add("order-service");
        AtengFeignDecoder decoderByServiceName = new AtengFeignDecoder(delegate, propsByServiceName, objectMapper);

        SamplePayload fallbackRes = (SamplePayload) decoderByServiceName.decode(
                createResultResponseForClient(OrderReadClient.class, "order-service"), SamplePayload.class);
        assertEquals(999L, fallbackRes.id(), "未命中 contextId 时应回退匹配服务名 order-service 排除解包");
    }

    @Test
    @DisplayName("测试 clients.<contextId>.adaptive-unwrap 优先覆盖 exclude-clients 与服务名配置")
    void testClientConfigAdaptiveUnwrapContextIdOverride() throws Exception {
        Decoder delegate = (resp, type) -> new SamplePayload(999L, "raw-delegate");

        // 1. 服务名在 exclude-clients 中，但按 contextId 显式开启 adaptive-unwrap=true -> 必须解包
        AtengFeignProperties propsOverrideExclude = new AtengFeignProperties();
        propsOverrideExclude.getAdaptiveUnwrap().getExcludeClients().add("order-service");
        AtengFeignClientProperties readProps = new AtengFeignClientProperties();
        readProps.setAdaptiveUnwrap(true);
        propsOverrideExclude.getClients().put("orderReadClient", readProps);

        AtengFeignDecoder decoder1 = new AtengFeignDecoder(delegate, propsOverrideExclude, objectMapper);
        SamplePayload unwrapped = (SamplePayload) decoder1.decode(
                createResultResponseForClient(OrderReadClient.class, "order-service"), SamplePayload.class);
        assertEquals(101L, unwrapped.id(), "contextId 级 adaptive-unwrap=true 应覆盖服务名级别 exclude-clients");

        // 2. 服务名设置 adaptive-unwrap=true，但 contextId 设置 adaptive-unwrap=false -> contextId 优先禁用
        AtengFeignProperties propsOverrideName = new AtengFeignProperties();
        AtengFeignClientProperties serviceProps = new AtengFeignClientProperties();
        serviceProps.setAdaptiveUnwrap(true);
        AtengFeignClientProperties ctxDisableProps = new AtengFeignClientProperties();
        ctxDisableProps.setAdaptiveUnwrap(false);
        propsOverrideName.getClients().put("order-service", serviceProps);
        propsOverrideName.getClients().put("orderReadClient", ctxDisableProps);

        AtengFeignDecoder decoder2 = new AtengFeignDecoder(delegate, propsOverrideName, objectMapper);
        SamplePayload bypassed = (SamplePayload) decoder2.decode(
                createResultResponseForClient(OrderReadClient.class, "order-service"), SamplePayload.class);
        assertEquals(999L, bypassed.id(), "contextId 级 adaptive-unwrap=false 应优先于服务名级 adaptive-unwrap=true");

        // 3. 同服务另一 contextId 未单独配置 adaptive-unwrap -> 平滑回退匹配服务名级 adaptive-unwrap=false
        AtengFeignProperties propsFallbackToName = new AtengFeignProperties();
        AtengFeignClientProperties serviceDisable = new AtengFeignClientProperties();
        serviceDisable.setAdaptiveUnwrap(false);
        propsFallbackToName.getClients().put("order-service", serviceDisable);
        propsFallbackToName.getClients().put("orderReadClient", new AtengFeignClientProperties()); // 未设置 adaptiveUnwrap

        AtengFeignDecoder decoder3 = new AtengFeignDecoder(delegate, propsFallbackToName, objectMapper);
        SamplePayload fallbackDisabled = (SamplePayload) decoder3.decode(
                createResultResponseForClient(OrderReadClient.class, "order-service"), SamplePayload.class);
        assertEquals(999L, fallbackDisabled.id(), "contextId 配置中未指定 adaptiveUnwrap 时应回退继承服务名配置");
    }

    @Test
    @DisplayName("测试非 200 业务异常回填 Result.traceId 并支持回退响应头 X-Trace-Id")
    void testBusinessExceptionTraceIdExtractionAndHeaderFallback() {
        Decoder delegate = (resp, type) -> null;
        AtengFeignProperties properties = new AtengFeignProperties();
        AtengFeignDecoder decoder = new AtengFeignDecoder(delegate, properties, objectMapper);
        Request request = Request.create(Request.HttpMethod.GET, "/api/orders/1", Collections.emptyMap(), null, StandardCharsets.UTF_8, null);

        // 1. JSON body 含 traceId（优先级高于响应头）
        Response bodyTraceResp = Response.builder()
                .status(200)
                .reason("OK")
                .request(request)
                .headers(Collections.singletonMap("X-Trace-Id", Collections.singletonList("header-trace-ignored")))
                .body("{\"code\":4221,\"msg\":\"库存不足\",\"traceId\":\"body-trace-101\"}", StandardCharsets.UTF_8)
                .build();
        BusinessException exFromBody = assertThrows(BusinessException.class,
                () -> decoder.decode(bodyTraceResp, SamplePayload.class));
        assertEquals("body-trace-101", exFromBody.getTraceId());

        // 2. JSON body 无 traceId 时回退提取 X-Trace-Id 响应头
        Response headerTraceResp = Response.builder()
                .status(200)
                .reason("OK")
                .request(request)
                .headers(Collections.singletonMap("x-trace-id", Collections.singletonList("header-trace-202")))
                .body("{\"code\":4222,\"msg\":\"账户冻结\"}", StandardCharsets.UTF_8)
                .build();
        BusinessException exFromHeader = assertThrows(BusinessException.class,
                () -> decoder.decode(headerTraceResp, SamplePayload.class));
        assertEquals("header-trace-202", exFromHeader.getTraceId());

        // 3. 清洗 "null" 脏字面量：JSON 为 "null" 时回退响应头；响应头也为 "null" 时置空
        Response dirtyBodyResp = Response.builder()
                .status(200)
                .reason("OK")
                .request(request)
                .headers(Collections.singletonMap("X-Trace-Id", Collections.singletonList("clean-header-303")))
                .body("{\"code\":4223,\"msg\":\"脏字面量\",\"traceId\":\"null\"}", StandardCharsets.UTF_8)
                .build();
        BusinessException exCleanFallback = assertThrows(BusinessException.class,
                () -> decoder.decode(dirtyBodyResp, SamplePayload.class));
        assertEquals("clean-header-303", exCleanFallback.getTraceId());

        Response dirtyBothResp = Response.builder()
                .status(200)
                .reason("OK")
                .request(request)
                .headers(Collections.singletonMap("X-Trace-Id", Collections.singletonList("NULL")))
                .body("{\"code\":4224,\"msg\":\"双脏字面量\",\"traceId\":\" null \"}", StandardCharsets.UTF_8)
                .build();
        BusinessException exNullBoth = assertThrows(BusinessException.class,
                () -> decoder.decode(dirtyBothResp, SamplePayload.class));
        assertNull(exNullBoth.getTraceId());
    }

    @Test
    @DisplayName("测试 Optional<T> 自适应解包：非空值、null data、204 空响应均安全返回 Optional，非 200 仍抛 BusinessException")
    void testOptionalAdaptiveUnwrap() throws Exception {
        ObjectMapper fullMapper = new ObjectMapper().findAndRegisterModules();
        Decoder delegate = (resp, type) -> null;
        AtengFeignDecoder decoder = new AtengFeignDecoder(delegate, new AtengFeignProperties(), fullMapper);
        Request request = Request.create(Request.HttpMethod.GET, "/api/opt", Collections.emptyMap(), null, StandardCharsets.UTF_8, null);

        java.lang.reflect.Type optionalPayloadType = new org.springframework.core.ParameterizedTypeReference<java.util.Optional<SamplePayload>>() {
        }.getType();

        // 1. 正常 Result.success(data) -> Optional.of(SamplePayload)
        Response okResp = Response.builder()
                .status(200).reason("OK").request(request).headers(Collections.emptyMap())
                .body("{\"code\":200,\"msg\":\"ok\",\"data\":{\"id\":7,\"name\":\"opt-val\"}}", StandardCharsets.UTF_8)
                .build();
        Object decodedOk = decoder.decode(okResp, optionalPayloadType);
        assertInstanceOf(java.util.Optional.class, decodedOk);
        java.util.Optional<?> optOk = (java.util.Optional<?>) decodedOk;
        assertTrue(optOk.isPresent());
        assertEquals(new SamplePayload(7L, "opt-val"), optOk.get());

        // 2. data == null -> Optional.empty()（严禁返回 Java null 引发 NPE）
        Response nullDataResp = Response.builder()
                .status(200).reason("OK").request(request).headers(Collections.emptyMap())
                .body("{\"code\":200,\"msg\":\"ok\",\"data\":null}", StandardCharsets.UTF_8)
                .build();
        assertEquals(java.util.Optional.empty(), decoder.decode(nullDataResp, optionalPayloadType));

        // 3. HTTP 204 No Content -> Optional.empty()
        Response resp204 = Response.builder()
                .status(204).reason("No Content").request(request).headers(Collections.emptyMap())
                .build();
        assertEquals(java.util.Optional.empty(), decoder.decode(resp204, optionalPayloadType));

        // 4. 非 200 业务码 -> 抛出 BusinessException
        Response errResp = Response.builder()
                .status(200).reason("OK").request(request).headers(Collections.emptyMap())
                .body("{\"code\":4500,\"msg\":\"无权访问\"}", StandardCharsets.UTF_8)
                .build();
        BusinessException ex = assertThrows(BusinessException.class, () -> decoder.decode(errResp, optionalPayloadType));
        assertEquals(4500, ex.getCode());
    }

    @Test
    @DisplayName("测试 ResponseEntity<T> 与 HttpEntity<T> 自适应解包保留 HTTP 状态码与响应头，且显式 ResponseEntity<Result<T>> 原样透传")
    void testResponseEntityAndHttpEntityUnwrap() throws Exception {
        ObjectMapper fullMapper = new ObjectMapper().findAndRegisterModules();
        Decoder jsonDelegate = (resp, type) -> {
            byte[] bytes = resp.body().asInputStream().readAllBytes();
            return fullMapper.readValue(bytes, fullMapper.getTypeFactory().constructType(type));
        };
        Decoder delegate = new org.springframework.cloud.openfeign.support.ResponseEntityDecoder(jsonDelegate);
        AtengFeignDecoder decoder = new AtengFeignDecoder(delegate, new AtengFeignProperties(), fullMapper);
        Request request = Request.create(Request.HttpMethod.GET, "/api/entity", Collections.emptyMap(), null, StandardCharsets.UTF_8, null);

        java.util.Map<String, java.util.Collection<String>> respHeaders = java.util.Map.of(
                "X-Custom-Resp", java.util.List.of("v1"),
                "Content-Type", java.util.List.of("application/json")
        );

        // 1. ResponseEntity<SamplePayload> -> 解包 Result 并保留状态码 201 与响应头
        java.lang.reflect.Type responseEntityType =
                new org.springframework.core.ParameterizedTypeReference<org.springframework.http.ResponseEntity<SamplePayload>>() {
                }.getType();
        Response resp201 = Response.builder()
                .status(201).reason("Created").request(request).headers(respHeaders)
                .body("{\"code\":200,\"msg\":\"ok\",\"data\":{\"id\":11,\"name\":\"entity-ok\"}}", StandardCharsets.UTF_8)
                .build();
        Object decodedEntity = decoder.decode(resp201, responseEntityType);
        assertInstanceOf(org.springframework.http.ResponseEntity.class, decodedEntity);
        org.springframework.http.ResponseEntity<?> re = (org.springframework.http.ResponseEntity<?>) decodedEntity;
        assertEquals(201, re.getStatusCode().value());
        assertEquals("v1", re.getHeaders().getFirst("X-Custom-Resp"));
        assertEquals(new SamplePayload(11L, "entity-ok"), re.getBody());

        // 2. HttpEntity<SamplePayload> -> 解包 Result 并保留响应头
        java.lang.reflect.Type httpEntityType =
                new org.springframework.core.ParameterizedTypeReference<org.springframework.http.HttpEntity<SamplePayload>>() {
                }.getType();
        Response respHttpEntity = Response.builder()
                .status(200).reason("OK").request(request).headers(respHeaders)
                .body("{\"code\":200,\"msg\":\"ok\",\"data\":{\"id\":12,\"name\":\"http-entity\"}}", StandardCharsets.UTF_8)
                .build();
        Object decodedHttpEntity = decoder.decode(respHttpEntity, httpEntityType);
        assertInstanceOf(org.springframework.http.HttpEntity.class, decodedHttpEntity);
        org.springframework.http.HttpEntity<?> he = (org.springframework.http.HttpEntity<?>) decodedHttpEntity;
        assertEquals("v1", he.getHeaders().getFirst("X-Custom-Resp"));
        assertEquals(new SamplePayload(12L, "http-entity"), he.getBody());

        // 3. ResponseEntity<Result<SamplePayload>> -> 不解包，完整保留 Result 信封与响应头
        java.lang.reflect.Type responseEntityResultType =
                new org.springframework.core.ParameterizedTypeReference<org.springframework.http.ResponseEntity<io.github.atengk.boot.core.model.Result<SamplePayload>>>() {
                }.getType();
        Response respResultEntity = Response.builder()
                .status(200).reason("OK").request(request).headers(respHeaders)
                .body("{\"code\":200,\"msg\":\"ok\",\"data\":{\"id\":13,\"name\":\"wrapped\"}}", StandardCharsets.UTF_8)
                .build();
        Object decodedWrapped = decoder.decode(respResultEntity, responseEntityResultType);
        assertInstanceOf(org.springframework.http.ResponseEntity.class, decodedWrapped);
        org.springframework.http.ResponseEntity<?> wrappedRe = (org.springframework.http.ResponseEntity<?>) decodedWrapped;
        assertEquals("v1", wrappedRe.getHeaders().getFirst("X-Custom-Resp"));
        assertInstanceOf(io.github.atengk.boot.core.model.Result.class, wrappedRe.getBody());
    }

    @Test
    @DisplayName("测试 @FeignClient(dismiss404=true) 收到 HTTP 404 时安全返回空值/Optional.empty/404 ResponseEntity 并关闭流")
    void testDismiss404HandlingAndStreamClose() throws Exception {
        AtengFeignDecoder decoder = new AtengFeignDecoder((r, t) -> null, new AtengFeignProperties(), objectMapper);
        Request request = Request.create(Request.HttpMethod.GET, "/api/missing", Collections.emptyMap(), null, StandardCharsets.UTF_8, null);

        java.util.concurrent.atomic.AtomicBoolean closed = new java.util.concurrent.atomic.AtomicBoolean(false);
        java.io.InputStream tracked = new java.io.FilterInputStream(
                new java.io.ByteArrayInputStream("{\"code\":404,\"msg\":\"not found\"}".getBytes(StandardCharsets.UTF_8))) {
            @Override
            public void close() throws java.io.IOException {
                closed.set(true);
                super.close();
            }
        };
        Response resp404 = Response.builder()
                .status(404).reason("Not Found").request(request)
                .headers(java.util.Map.of("X-Trace-Id", java.util.List.of("trace-404")))
                .body(tracked, 31)
                .build();

        java.lang.reflect.Type optType = new org.springframework.core.ParameterizedTypeReference<java.util.Optional<SamplePayload>>() {
        }.getType();
        assertEquals(java.util.Optional.empty(), decoder.decode(resp404, optType));
        assertTrue(closed.get(), "dismiss404 放行后必须确定性关闭响应流");

        Response resp404Obj = Response.builder()
                .status(404).reason("Not Found").request(request).headers(Collections.emptyMap())
                .body("{\"code\":404,\"msg\":\"missing\"}", StandardCharsets.UTF_8).build();
        assertNull(decoder.decode(resp404Obj, SamplePayload.class));

        java.lang.reflect.Type reType = new org.springframework.core.ParameterizedTypeReference<org.springframework.http.ResponseEntity<SamplePayload>>() {
        }.getType();
        Response resp404Re = Response.builder()
                .status(404).reason("Not Found").request(request).headers(Collections.emptyMap())
                .body("{\"code\":404,\"msg\":\"missing\"}", StandardCharsets.UTF_8).build();
        org.springframework.http.ResponseEntity<?> re404 = (org.springframework.http.ResponseEntity<?>) decoder.decode(resp404Re, reType);
        assertEquals(404, re404.getStatusCode().value());
        assertNull(re404.getBody());

        Response resp404Prim = Response.builder()
                .status(404).reason("Not Found").request(request).headers(Collections.emptyMap())
                .body("{}", StandardCharsets.UTF_8).build();
        assertThrows(BusinessException.class, () -> decoder.decode(resp404Prim, int.class));
    }

    record RegionDto(Integer code, String name) {
    }

    @Test
    @DisplayName("测试 strictEnvelopeMatch 精准信封识别：第三方含数字 code 裸 DTO 绝不误判为 Result，且支持 extraEnvelopeFields 扩展")
    void testStrictEnvelopeMatchProtectsThirdPartyBareDtoWithNumericCode() throws Exception {
        AtengFeignProperties strictProps = new AtengFeignProperties();
        AtengFeignDecoder strictDecoder = new AtengFeignDecoder((r, t) -> null, strictProps, objectMapper);
        Request request = Request.create(Request.HttpMethod.GET, "/api/region", Collections.emptyMap(), null, StandardCharsets.UTF_8, null);

        // 1. 第三方行政区划裸 DTO（含数字 code=110101 与业务字段 name）-> 必须原样反序列化，绝不误抛 BusinessException(110101)
        Response regionResp = Response.builder()
                .status(200).reason("OK").request(request).headers(Collections.emptyMap())
                .body("{\"code\":110101,\"name\":\"东城区\"}", StandardCharsets.UTF_8)
                .build();
        RegionDto region = (RegionDto) strictDecoder.decode(regionResp, RegionDto.class);
        assertEquals(110101, region.code());
        assertEquals("东城区", region.name());

        // 2. 携带自定义扩展字段 requestId 的 Result：默认 strict 模式下不识别为 Result，加入 extraEnvelopeFields 后正常识别解包
        String customEnvelope = "{\"code\":200,\"msg\":\"ok\",\"data\":{\"id\":99,\"name\":\"ext\"},\"requestId\":\"req-1\"}";
        assertFalse(FeignResultSupport.isResultObject(objectMapper.readTree(customEnvelope), strictProps));

        AtengFeignProperties extProps = new AtengFeignProperties();
        extProps.getAdaptiveUnwrap().getExtraEnvelopeFields().add("requestId");
        assertTrue(FeignResultSupport.isResultObject(objectMapper.readTree(customEnvelope), extProps));
        AtengFeignDecoder extDecoder = new AtengFeignDecoder((r, t) -> null, extProps, objectMapper);
        Response extResp = Response.builder()
                .status(200).reason("OK").request(request).headers(Collections.emptyMap())
                .body(customEnvelope, StandardCharsets.UTF_8)
                .build();
        SamplePayload payload = (SamplePayload) extDecoder.decode(extResp, SamplePayload.class);
        assertEquals(99L, payload.id());
        assertEquals("ext", payload.name());
    }

    @Test
    @DisplayName("测试 ErrorDecoder 有界截断防 OOM、GZIP 错误体解压、3xx 重定向提示与指标计数")
    void testErrorDecoderBoundedTruncationGzipAndRedirectHint() throws Exception {
        AtengFeignProperties props = new AtengFeignProperties();
        props.getPayload().setMaxErrorBodySize(org.springframework.util.unit.DataSize.ofBytes(256));
        io.micrometer.core.instrument.simple.SimpleMeterRegistry registry =
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        io.github.atengk.cloud.feign.metrics.FeignMetricsManager metricsManager =
                new io.github.atengk.cloud.feign.metrics.FeignMetricsManager(registry, null);
        AtengFeignErrorDecoder boundedDecoder = new AtengFeignErrorDecoder(objectMapper, props, metricsManager);
        Request request = Request.create(Request.HttpMethod.POST, "/api/fail", Collections.emptyMap(), null, StandardCharsets.UTF_8, null);

        // 1. 4KB 超大 HTTP 500 堆栈响应 -> 必须按 256B 安全截断，绝不抛 413 掩盖真实 HTTP 500，并关闭底层流
        java.util.concurrent.atomic.AtomicBoolean streamClosed = new java.util.concurrent.atomic.AtomicBoolean(false);
        byte[] hugeErrorBody = ("<html>500 Error: " + "X".repeat(4096) + "</html>").getBytes(StandardCharsets.UTF_8);
        java.io.InputStream trackedErr = new java.io.FilterInputStream(new java.io.ByteArrayInputStream(hugeErrorBody)) {
            @Override
            public void close() throws java.io.IOException {
                streamClosed.set(true);
                super.close();
            }
        };
        Response huge500 = Response.builder()
                .status(500).reason("Internal Server Error").request(request).headers(Collections.emptyMap())
                .body(trackedErr, hugeErrorBody.length).build();
        Exception err500 = boundedDecoder.decode("OrderClient#fail()", huge500);
        assertInstanceOf(BusinessException.class, err500);
        assertEquals(CommonResultCode.INTERNAL_SERVER_ERROR.getCode(), ((BusinessException) err500).getCode());
        assertTrue(streamClosed.get(), "有界截断读取后必须确定性关闭错误响应流");
        assertEquals(1L, metricsManager.getGovernanceCountersSnapshot().get("payloadGuardRejected"));

        // 2. GZIP 压缩的 HTTP 400 JSON 错误体 -> 透明解压提取业务码与 traceId
        java.io.ByteArrayOutputStream baos = new java.io.ByteArrayOutputStream();
        try (java.util.zip.GZIPOutputStream gzip = new java.util.zip.GZIPOutputStream(baos)) {
            gzip.write("{\"code\":6002,\"msg\":\"压缩业务错误\",\"traceId\":\"trace-gzip-err\"}".getBytes(StandardCharsets.UTF_8));
        }
        Response gzip400 = Response.builder()
                .status(400).reason("Bad Request").request(request)
                .headers(java.util.Map.of("Content-Encoding", java.util.List.of("gzip")))
                .body(baos.toByteArray()).build();
        BusinessException gzipBe = (BusinessException) boundedDecoder.decode("OrderClient#fail()", gzip400);
        assertEquals(6002, gzipBe.getCode());
        assertEquals("压缩业务错误", gzipBe.getMsg());
        assertEquals("trace-gzip-err", gzipBe.getTraceId());

        // 3. HTTP 302 禁止重定向响应 -> 提示检查 follow-redirects
        Response redirect302 = Response.builder()
                .status(302).reason("Found").request(request)
                .headers(java.util.Map.of("Location", java.util.List.of("https://other.example/login")))
                .body("", StandardCharsets.UTF_8).build();
        BusinessException redirectBe = (BusinessException) boundedDecoder.decode("OrderClient#fail()", redirect302);
        assertTrue(redirectBe.getMsg().contains("重定向") || redirectBe.getMsg().contains("follow-redirects"));
    }
}
