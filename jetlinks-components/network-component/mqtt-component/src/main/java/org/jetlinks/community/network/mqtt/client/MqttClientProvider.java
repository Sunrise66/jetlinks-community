/*
 * Copyright 2025 JetLinks https://www.jetlinks.cn
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.jetlinks.community.network.mqtt.client;

import io.vertx.core.Vertx;
import io.vertx.mqtt.MqttClient;
import io.vertx.mqtt.MqttClientOptions;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.codec.digest.DigestUtils;
import org.jetlinks.community.configure.cluster.Cluster;
import lombok.extern.slf4j.Slf4j;
import org.hswebframework.web.bean.FastBeanCopier;
import org.hswebframework.web.i18n.LocaleUtils;
import org.jetlinks.community.network.*;
import org.jetlinks.core.metadata.ConfigMetadata;
import org.jetlinks.core.metadata.DefaultConfigMetadata;
import org.jetlinks.core.metadata.types.BooleanType;
import org.jetlinks.core.metadata.types.IntType;
import org.jetlinks.core.metadata.types.StringType;
import org.jetlinks.community.network.security.CertificateManager;
import org.jetlinks.community.network.security.VertxKeyCertTrustOptions;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * MQTT Client 网络组件提供商
 *
 * @author zhouhao
 * @since 1.0
 */
@Component
@Slf4j
@ConfigurationProperties(prefix = "jetlinks.network.mqtt-client")
public class MqttClientProvider implements NetworkProvider<MqttClientProperties> {

    private final Vertx vertx;

    private final CertificateManager certificateManager;

    private final Environment environment;

    @Getter
    @Setter
    private MqttClientOptions template = new MqttClientOptions();

    @Setter
    private boolean clusterClientIdSuffixEnabled = true;
    @Setter
    private boolean clusterSharedSubscriptionEnabled = true;
    @Setter
    private String clusterSharedGroup;


    public MqttClientProvider(CertificateManager certificateManager,
                              Vertx vertx,
                              Environment environment) {
        this.vertx = vertx;
        this.certificateManager = certificateManager;
        this.environment = environment;
        template.setTcpKeepAlive(true);
//        options.setReconnectAttempts(10);
        template.setAutoKeepAlive(true);
        template.setKeepAliveInterval(180);
        template.setMaxInflightQueue(65535);
    }

    @Nonnull
    @Override
    public NetworkType getType() {
        return DefaultNetworkType.MQTT_CLIENT;
    }

    @Nonnull
    @Override
    public Mono<Network> createNetwork(@Nonnull MqttClientProperties properties) {
        VertxMqttClient mqttClient = new VertxMqttClient(properties.getId());
        return initMqttClient(mqttClient, properties);
    }

    @Override
    public Mono<Network> reload(@Nonnull Network network, @Nonnull MqttClientProperties properties) {
        VertxMqttClient mqttClient = ((VertxMqttClient) network);
        if (mqttClient.isLoading()) {
            return Mono.just(mqttClient);
        }
        return initMqttClient(mqttClient, properties);
    }

    public Mono<Network> initMqttClient(VertxMqttClient mqttClient, MqttClientProperties properties) {
        return convert(properties)
            .map(options -> {
                mqttClient.setTopicPrefix(properties.getTopicPrefix());
                mqttClient.setClusterMode(clusterEnabled());
                mqttClient.setSharedGroup(sharedGroup());
                mqttClient.setLoading(true);
                MqttClient client = MqttClient.create(vertx, options);
                mqttClient.setClient(client);
                client.connect(properties.getRemotePort(), properties.getRemoteHost(), result -> {
                    mqttClient.setLoading(false);
                    if (!result.succeeded()) {
                        log.warn("connect mqtt [{}@{}:{}] error",
                                 properties.getClientId(),
                                 properties.getRemoteHost(),
                                 properties.getRemotePort(),
                                 result.cause());
                    } else {
                        log.debug("connect mqtt [{}] success", properties.getId());
                    }
                });
                return mqttClient;
            });
    }

    @Nullable
    @Override
    public ConfigMetadata getConfigMetadata() {
        return new DefaultConfigMetadata()
            .add("id", "id", "", new StringType())
            .add("remoteHost", "远程地址", "", new StringType())
            .add("remotePort", "远程端口", "", new IntType())
            .add("certId", "证书ID", "", new StringType())
            .add("secure", "开启TSL", "", new BooleanType())
            .add("clientId", "客户端ID", "", new StringType())
            .add("username", "用户名", "", new StringType())
            .add("password", "密码", "", new StringType());
    }

    @Nonnull
    @Override
    public Mono<MqttClientProperties> createConfig(@Nonnull NetworkProperties properties) {
        return Mono
            .defer(() -> {
                MqttClientProperties config = FastBeanCopier.copy(properties.getConfigurations(), new MqttClientProperties());
                config.setId(properties.getId());
                config.validate();
                return Mono.just(config);
            })
            .as(LocaleUtils::transform);
    }


    Mono<MqttClientOptions> convert(MqttClientProperties config) {
        MqttClientOptions options = new MqttClientOptions(template);

        String clientId = String.valueOf(config.getClientId());

        String username = config.getUsername();

        String password = config.getPassword();

        options.setClientId(clusterClientId(clientId));
        options.setPassword(password);
        options.setUsername(username);
        options.setMaxMessageSize(config.getMaxMessageSize());

        if (config.isSecure()) {
            options.setSsl(true);
            return certificateManager
                .getCertificate(config.getCertId())
                .map(VertxKeyCertTrustOptions::new)
                .doOnNext(options::setKeyCertOptions)
                .doOnNext(options::setTrustOptions)
                .thenReturn(options);
        }
        return Mono.just(options);
    }

    private boolean clusterEnabled() {
        return environment.getProperty("jetlinks.cluster.enabled", Boolean.class, false);
    }

    String sharedGroup() {
        if (!clusterEnabled() || !clusterSharedSubscriptionEnabled) {
            return null;
        }
        String group = clusterSharedGroup == null ? "jetlinks-" + Cluster.name() : clusterSharedGroup;
        if (group.isBlank() || group.indexOf('/') >= 0 || group.indexOf('+') >= 0 || group.indexOf('#') >= 0) {
            throw new IllegalArgumentException("Invalid jetlinks.network.mqtt-client.cluster-shared-group");
        }
        return group;
    }

    String clusterClientId(String clientId) {
        if (!clusterEnabled()) {
            return clientId;
        }
        String node = Cluster.safeId();
        String suffix = "-" + node;
        String candidate = clientId.replace("${cluster.id}", node);
        if (!clientId.contains("${cluster.id}") && clusterClientIdSuffixEnabled && !candidate.endsWith(suffix)) {
            candidate += suffix;
        }
        if (candidate.length() <= 128 || (!clusterClientIdSuffixEnabled && candidate.equals(clientId))) {
            return candidate;
        }
        String hash = DigestUtils.sha256Hex(candidate).substring(0, 8);
        int maxSuffixLength = 128 - hash.length() - 3;
        if (suffix.length() > maxSuffixLength) {
            int prefixEnd = maxSuffixLength - 9;
            if (Character.isHighSurrogate(suffix.charAt(prefixEnd - 1))) {
                prefixEnd--;
            }
            suffix = suffix.substring(0, prefixEnd) + "-" + DigestUtils.sha256Hex(node).substring(0, 8);
        }
        int end = 128 - hash.length() - suffix.length() - 1;
        if (Character.isHighSurrogate(candidate.charAt(end - 1))) {
            end--;
        }
        return candidate.substring(0, end) + "-" + hash + suffix;
    }

    @Override
    public boolean isReusable() {
        return true;
    }
}
