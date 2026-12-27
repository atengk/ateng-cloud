package io.github.atengk.cloud.feign.interceptor;

import feign.RequestInterceptor;
import feign.RequestTemplate;
import org.springframework.http.HttpHeaders;

/**
 * Feign GZIP 响应压缩协商拦截器
 * <p>
 * 为出站请求自动挂载 {@code Accept-Encoding: gzip} 标头，与解码端 GZIP 主协商协议保持严格对称
 * （同时解码端仍内置 {@code deflate} 有界解压兜底以兼容强制返回 deflate 的三方服务）。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengFeignAcceptGzipEncodingInterceptor implements RequestInterceptor {

    @Override
    public void apply(RequestTemplate template) {
        if (template == null) {
            return;
        }
        boolean hasAcceptEncoding = template.headers().keySet().stream()
                .anyMatch(HttpHeaders.ACCEPT_ENCODING::equalsIgnoreCase);
        if (!hasAcceptEncoding) {
            template.header(HttpHeaders.ACCEPT_ENCODING, "gzip");
        }
    }
}
