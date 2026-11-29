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
package org.jetlinks.community.configure.cluster;

import org.hswebframework.ezorm.rdb.mapping.ReactiveRepository;
import org.hswebframework.web.crud.events.EntityDeletedEvent;
import org.hswebframework.web.crud.events.EntityModifyEvent;
import org.hswebframework.web.crud.events.EntitySavedEvent;
import org.jetlinks.community.configure.cluster.event.ClusterEventBus;
import org.jetlinks.community.configure.cluster.event.EventBrokerContext;
import org.jetlinks.community.configure.cluster.event.ScalecubeEventBroker;
import org.jetlinks.community.gateway.DeviceGateway;
import org.jetlinks.community.gateway.supports.DeviceGatewayProvider;
import org.jetlinks.community.gateway.supports.DeviceGatewayProviders;
import org.jetlinks.community.gateway.supports.ClusterDeviceGatewayManager;
import org.jetlinks.community.gateway.supports.DeviceGatewayProperties;
import org.jetlinks.community.gateway.supports.DeviceGatewayPropertiesManager;
import org.jetlinks.community.io.FileConstants;
import org.jetlinks.community.io.file.DefaultFileManager;
import org.jetlinks.community.io.file.FileInfo;
import org.jetlinks.community.io.file.FileProperties;
import org.jetlinks.community.io.file.repository.FileInfoRepository;
import org.jetlinks.community.io.file.repository.FileInfoRepositoryHelper;
import org.jetlinks.community.io.file.service.FileServiceProvider;
import org.jetlinks.community.io.file.service.LocalFileServiceProvider;
import org.jetlinks.community.network.manager.web.NetworkResourceController;
import org.jetlinks.community.network.resource.cluster.ClusterNetworkResourceManager;
import org.jetlinks.community.network.resource.cluster.DefaultNetworkResourceManager;
import org.jetlinks.community.network.resource.cluster.NetworkResourceProperties;
import org.jetlinks.community.plugin.PluginDriverInstaller;
import org.jetlinks.community.plugin.PluginDriverListener;
import org.jetlinks.community.plugin.impl.DefaultPluginDriverManager;
import org.jetlinks.community.plugin.impl.PluginDriverEntity;
import org.jetlinks.community.protocol.ProtocolSupportEntity;
import org.jetlinks.community.protocol.manager.LocalProtocolSupportManager;
import org.jetlinks.core.ProtocolSupport;
import org.jetlinks.core.rpc.RpcManager;
import org.jetlinks.plugin.core.PluginDriver;
import org.jetlinks.supports.protocol.management.ProtocolSupportLoader;
import org.jetlinks.supports.scalecube.ExtendedClusterImpl;
import org.jetlinks.supports.scalecube.rpc.ScalecubeRpcManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.DefaultResourceLoader;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.core.ReactiveHashOperations;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.core.ReactiveValueOperations;
import org.springframework.data.redis.core.script.RedisScript;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.Disposables;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class M2ClusterIntegrationTest {
    private static final Duration WAIT = Duration.ofSeconds(8);

    @Test
    void realPeersSynchronizeRuntimeStateAndRouteFileAndNetworkRpc(@TempDir Path root) throws Exception {
        try (var peers = new Peers()) {
            verifyNetwork(peers);
            verifyFiles(peers, root);
            verifyProtocol(peers);
            verifyPlugins(peers);
            verifyGateway(peers);
        }
    }

    @Test
    void standaloneProtocolModifyReloadsAndDisablingRemovesTheLoadedInstance() {
        var loader = mock(ProtocolSupportLoader.class);
        var protocol = mock(ProtocolSupport.class);
        when(protocol.getId()).thenReturn("p");
        doReturn(Mono.just(protocol)).when(loader).load(any());
        var manager = new LocalProtocolSupportManager(null, loader, mock(ReactiveRepository.class));
        var entity = protocol("p", (byte) 1);
        var update = new EntityModifyEvent<>(List.of(entity), List.of(entity), ProtocolSupportEntity.class);
        manager.checkProtocol(update);
        update.getAsync().block(WAIT);
        assertSame(protocol, manager.getProtocol("p").block(WAIT));
        entity.setState((byte) 0);
        var disable = new EntityModifyEvent<>(List.of(entity), List.of(entity), ProtocolSupportEntity.class);
        manager.checkProtocol(disable);
        disable.getAsync().block(WAIT);
        verify(protocol).dispose();
        assertFalse(manager.getProtocols().hasElements().block(WAIT));
    }

    @Test
    void standaloneFileAndNetworkResourcesWorkWithoutRemoteCalls(@TempDir Path root) {
        var rpc = mock(RpcManager.class);
        when(rpc.registerService(any())).thenReturn(Disposables.disposed());
        var local = new LocalFileServiceProvider(rpc, files(root), null);
        assertEquals(5, local.saveFile("local.bin", bytes("local")).block(WAIT).getLength());
        assertEquals("local", read(local, "local.bin"));
        local.delete("local.bin").block(WAIT);
        assertFalse(Files.exists(root.resolve("local.bin")));
        assertThrows(org.hswebframework.web.exception.BusinessException.class, () -> read(local, "local.bin"));
        verify(rpc).registerService(any());
        verifyNoMoreInteractions(rpc);

        var ports = new NetworkResourceProperties();
        ports.setResources(List.of("6000-6001/tcp"));
        var controller = new NetworkResourceController(new DefaultNetworkResourceManager(ports, List.of()));
        for (var resources : List.of(controller.getResources(), controller.getCurrentAliveResources(),
                                     controller.getAllResources())) {
            var resource = resources.single().block(WAIT);
            assertEquals(Set.of(6000, 6001), resource.tcpPorts());
            assertNull(resource.getClusterNodeId());
        }
    }

    @Test
    void configuredFileProviderCanReplaceLocalStorageAndExplicitMetadataWins() {
        var properties = new FileProperties();
        var provider = mock(FileServiceProvider.class);
        FileServiceProvider.providers.register("m2-test-spi", provider);
        properties.setStorageType("m2-test-spi");
        var repository = mock(FileInfoRepository.class);
        var manager = new DefaultFileManager(properties, null, new FileInfoRepositoryHelper(List.of(repository)));
        var legacy = new FileInfo();
        legacy.setId("test-file");
        legacy.setPath("test-file.bin");
        when(repository.isSupported("test-file")).thenReturn(true);
        when(repository.getFileInfo("test-file")).thenReturn(Mono.just(legacy));
        when(provider.read(eq(legacy), any())).thenReturn(bytes("from-custom-storage"));

        var buffer = DataBufferUtils.join(manager.read("test-file")).block(WAIT);
        try {
            assertEquals("from-custom-storage", buffer.toString(StandardCharsets.UTF_8));
        } finally {
            DataBufferUtils.release(buffer);
        }

        var explicitProvider = mock(FileServiceProvider.class);
        FileServiceProvider.providers.register("m2-test-explicit", explicitProvider);
        legacy.withOther(FileConstants.ContextKey.fileService.getKey(), "m2-test-explicit");
        assertSame(explicitProvider, manager.getServiceFromInfo(legacy));
    }

    private void verifyNetwork(Peers peers) {
        var leftProperties = new NetworkResourceProperties();
        leftProperties.setResources(List.of("6000-6002/tcp", "[::]:6100-6101/tcp"));
        var rightProperties = new NetworkResourceProperties();
        rightProperties.setResources(List.of("6001-6003/tcp", "[::]:6101/tcp"));
        var left = new ClusterNetworkResourceManager(leftProperties, List.of(), peers.leftRpc);
        var right = new ClusterNetworkResourceManager(rightProperties, List.of(), peers.rightRpc);
        try {
            await().atMost(WAIT).until(() -> peers.rightRpc
                .getService("left", ClusterNetworkResourceManager.NetworkResourceRpcService.class).hasElement().block(WAIT));
            var controller = new NetworkResourceController(right);
            assertEquals(Set.of("right"), Set.copyOf(controller.getCurrentAliveResources()
                .map(resource -> resource.getClusterNodeId()).collectList().block(WAIT)));
            assertEquals(Set.of("left", "right"), Set.copyOf(controller.getAllResources()
                .map(resource -> resource.getClusterNodeId()).collectList().block(WAIT)));
            assertEquals(Map.of("0.0.0.0", Set.of(6001, 6002), "::", Set.of(6101)),
                controller.getResources().collectMap(resource -> resource.getHost(), resource -> resource.tcpPorts()).block(WAIT));
        } finally {
            right.shutdown();
            left.shutdown();
        }
    }

    private void verifyFiles(Peers peers, Path root) throws Exception {
        var redis = redisForUploads();
        var leftRoot = root.resolve("left");
        var rightRoot = root.resolve("right");
        var left = new LocalFileServiceProvider(peers.leftRpc, files(leftRoot), redis, true);
        var rightProperties = files(rightRoot);
        rightProperties.getLocal().setRpcCacheToLocal(true);
        var right = new LocalFileServiceProvider(peers.rightRpc, rightProperties, redis, true);
        await().atMost(WAIT).until(() -> peers.rightRpc.getService("left", LocalFileServiceProvider.Service.class)
            .hasElement().block(WAIT));
        await().atMost(WAIT).until(() -> peers.leftRpc.getService("right", LocalFileServiceProvider.Service.class)
            .hasElement().block(WAIT));

        var upload = left.saveFile("plain.bin", bytes("plain")).block(WAIT);
        assertEquals(5L, upload.getLength());
        assertEquals("plain", read(right, "plain.bin"));
        assertTrue(Files.isRegularFile(rightRoot.resolve("plain.bin")));
        right.delete("plain.bin").block(WAIT);
        assertFalse(Files.exists(leftRoot.resolve("plain.bin")));
        assertFalse(Files.exists(rightRoot.resolve("plain.bin")));
        assertThrows(org.hswebframework.web.exception.BusinessException.class, () -> read(right, "plain.bin"));

        assertFalse(left.saveFile("upload-1", "file-a", "sharded.bin", 4, 0, bytes("AB")).block(WAIT).isComplete());
        verify(redis).execute(any(RedisScript.class),
            eq(List.of("jetlinks:cluster:{" + Cluster.name() + "}:file-uploading:upload-1")),
            eq(List.of("file-a", Long.toString(Duration.ofHours(1).toMillis()))));
        var result = right.saveFile("upload-1", "file-b", "unused.bin", 4, 2, bytes("CD")).block(WAIT);
        assertTrue(result.isComplete());
        assertEquals("file-a", result.getFileId());
        assertEquals("sharded.bin", result.getResponse().getPath());
        assertEquals(org.apache.commons.codec.digest.DigestUtils.sha256Hex("ABCD"), result.getResponse().getSha256());
        assertFalse(Files.exists(rightRoot.resolve("unused.bin")));
        assertEquals("ABCD", read(right, "sharded.bin"));
    }

    private void verifyProtocol(Peers peers) {
        var entity = protocol("protocol-m2", (byte) 1);
        var loader = mock(ProtocolSupportLoader.class);
        var leftProtocol = mock(ProtocolSupport.class);
        var rightProtocol = mock(ProtocolSupport.class);
        when(leftProtocol.getId()).thenReturn(entity.getId());
        when(rightProtocol.getId()).thenReturn(entity.getId());
        doReturn(Mono.just(leftProtocol)).when(loader).load(any());
        var remoteLoader = mock(ProtocolSupportLoader.class);
        doReturn(Mono.just(rightProtocol)).when(remoteLoader).load(any());
        ReactiveRepository<ProtocolSupportEntity, String> repository = mock(ReactiveRepository.class);
        when(repository.findById(anyString())).thenReturn(Mono.empty());
        when(repository.findById(entity.getId())).thenReturn(Mono.just(entity));
        var left = new LocalProtocolSupportManager(null, loader, repository, peers.leftBus);
        var right = new LocalProtocolSupportManager(null, remoteLoader, repository, peers.rightBus);
        left.listenCluster();
        right.listenCluster();
        try {
            waitRoute(peers, "/_sys/protocol/reload");
            var update = new EntityModifyEvent<>(List.of(entity), List.of(entity), ProtocolSupportEntity.class);
            left.checkProtocol(update);
            update.getAsync().block(WAIT);
            await().atMost(Duration.ofSeconds(5)).until(() -> right.getProtocols().hasElements().block(WAIT));
            var delete = new EntityDeletedEvent<>(List.of(entity), ProtocolSupportEntity.class);
            left.handleProtocolDelete(delete);
            delete.getAsync().block(WAIT);
            await().atMost(Duration.ofSeconds(5)).until(() -> !right.getProtocols().hasElements().block(WAIT));
            verify(rightProtocol).dispose();
        } finally {
            left.stopCluster();
            right.stopCluster();
        }
    }

    private void verifyPlugins(Peers peers) {
        var entity = new PluginDriverEntity();
        entity.setId("plugin-m2");
        entity.setProvider("example");
        ReactiveRepository<PluginDriverEntity, String> repository = mock(ReactiveRepository.class);
        when(repository.findById(anyString())).thenReturn(Mono.empty());
        when(repository.findById(entity.getId())).thenReturn(Mono.just(entity));
        var leftInstaller = mock(PluginDriverInstaller.class);
        var rightInstaller = mock(PluginDriverInstaller.class);
        when(leftInstaller.install(any())).thenReturn(Mono.just(mock(PluginDriver.class)));
        when(rightInstaller.install(any())).thenReturn(Mono.just(mock(PluginDriver.class)));
        when(leftInstaller.uninstall(any())).thenReturn(Mono.empty());
        when(rightInstaller.uninstall(any())).thenReturn(Mono.empty());
        var left = new DefaultPluginDriverManager(repository, leftInstaller, peers.leftBus);
        var right = new DefaultPluginDriverManager(repository, rightInstaller, peers.rightBus);
        var listener = mock(PluginDriverListener.class);
        when(listener.onInstall(anyString(), any())).thenReturn(Mono.empty());
        when(listener.onUninstall(anyString(), any())).thenReturn(Mono.empty());
        right.listen(listener);
        left.listenCluster();
        right.listenCluster();
        try {
            waitRoute(peers, "/_sys/plugin-driver/reload");
            var save = new EntitySavedEvent<>(List.of(entity), PluginDriverEntity.class);
            left.handleEvent(save);
            save.getAsync().block(WAIT);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> verify(listener).onInstall(eq(entity.getId()), any()));
            var delete = new EntityDeletedEvent<>(List.of(entity), PluginDriverEntity.class);
            left.handleEvent(delete);
            delete.getAsync().block(WAIT);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> verify(listener).onUninstall(eq(entity.getId()), any()));
            verify(rightInstaller, timeout(2000)).uninstall(any());
        } finally {
            left.stopCluster();
            right.stopCluster();
        }
    }

    private void verifyGateway(Peers peers) {
        String id = "m2-gateway";
        var properties = new DeviceGatewayProperties();
        properties.setId(id);
        properties.setProvider("m2-test-gateway");
        var configurations = mock(DeviceGatewayPropertiesManager.class);
        when(configurations.getProperties(anyString())).thenReturn(Mono.empty());
        when(configurations.getProperties(id)).thenReturn(Mono.just(properties));
        var gateway = mock(DeviceGateway.class);
        when(gateway.startup()).thenReturn(Mono.empty());
        when(gateway.pause()).thenReturn(Mono.empty());
        when(gateway.shutdown()).thenReturn(Mono.empty());
        var provider = mock(DeviceGatewayProvider.class);
        when(provider.getId()).thenReturn(properties.getProvider());
        doReturn(Mono.just(gateway)).when(provider).createDeviceGateway(properties);
        doReturn(Mono.just(gateway)).when(provider).reloadDeviceGateway(gateway, properties);
        DeviceGatewayProviders.register(provider);
        var blocked = new ClusterDeviceGatewayManager(configurations, peers.leftBus, (candidate, tags) -> false);
        var right = new ClusterDeviceGatewayManager(configurations, peers.rightBus, (candidate, tags) -> true);
        right.listenCluster();
        try {
            blocked.doStart(id).block(WAIT);
            verify(provider, never()).createDeviceGateway(any());
            waitRoute(peers, "/_sys/device-gateway/start");
            blocked.start(id).block(WAIT);
            verify(gateway, timeout(5000)).startup();
            peers.leftBus.publish("/_sys/device-gateway/pause", id).block(WAIT);
            verify(gateway, timeout(5000)).pause();
            blocked.reload(id).block(WAIT);
            verify(provider, timeout(5000)).reloadDeviceGateway(gateway, properties);
            blocked.shutdown(id).block(WAIT);
            verify(gateway, timeout(5000)).shutdown();
        } finally {
            right.stopCluster();
        }
    }

    private static void waitRoute(Peers peers, String topic) {
        await().atMost(WAIT).until(() -> peers.leftBus.publish(topic, "probe-not-found").block(WAIT) > 0L);
    }

    private static ProtocolSupportEntity protocol(String id, byte state) {
        var entity = new ProtocolSupportEntity();
        entity.setId(id);
        entity.setState(state);
        entity.setConfiguration(Map.of());
        return entity;
    }

    private static FileProperties files(Path root) {
        var properties = new FileProperties();
        properties.setStorageBasePath(root.toString());
        return properties;
    }

    private static Flux<DataBuffer> bytes(String value) {
        return Flux.just(DefaultDataBufferFactory.sharedInstance.wrap(value.getBytes(StandardCharsets.UTF_8)));
    }

    private static String read(LocalFileServiceProvider provider, String path) {
        var info = new FileInfo();
        info.setPath(path);
        var data = DataBufferUtils.join(provider.read(info, context -> Mono.empty())).block(WAIT);
        try {
            return data.toString(StandardCharsets.UTF_8);
        } finally {
            DataBufferUtils.release(data);
        }
    }

    @SuppressWarnings("unchecked")
    private static ReactiveRedisTemplate<String, String> redisForUploads() {
        var redis = mock(ReactiveRedisTemplate.class);
        ReactiveValueOperations<String, String> values = mock(ReactiveValueOperations.class);
        ReactiveHashOperations<String, String, String> hashes = mock(ReactiveHashOperations.class);
        Map<String, String> owners = new ConcurrentHashMap<>();
        Map<String, Map<String, String>> sessions = new ConcurrentHashMap<>();
        when(redis.opsForValue()).thenReturn(values);
        when(redis.<String, String>opsForHash()).thenReturn(hashes);
        when(values.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenAnswer(call ->
            Mono.fromSupplier(() -> owners.putIfAbsent(call.getArgument(0), call.getArgument(1)) == null));
        when(values.get(anyString())).thenAnswer(call -> Mono.justOrEmpty(owners.get(call.getArgument(0))));
        when(hashes.putIfAbsent(anyString(), anyString(), anyString())).thenAnswer(call ->
            Mono.fromSupplier(() -> sessions.computeIfAbsent(call.getArgument(0), ignored -> new ConcurrentHashMap<>())
                .putIfAbsent(call.getArgument(1), call.getArgument(2)) == null));
        when(hashes.get(anyString(), anyString())).thenAnswer(call ->
            Mono.justOrEmpty(sessions.get(call.getArgument(0)).get(call.getArgument(1))));
        when(redis.execute(any(RedisScript.class), anyList(), anyList())).thenAnswer(call -> {
            List<String> keys = call.getArgument(1);
            List<String> args = call.getArgument(2);
            if (args.size() == 2) {
                Map<String, String> chunks = sessions.computeIfAbsent(keys.get(0), ignored -> new ConcurrentHashMap<>());
                chunks.putIfAbsent("id", args.get(0));
                return Flux.just(chunks.get("id"));
            }
            Map<String, String> chunks = sessions.get(keys.get(0));
            chunks.putIfAbsent(args.get(0), args.get(1));
            long size = chunks.entrySet().stream().filter(entry -> entry.getKey().startsWith("offset-"))
                .mapToLong(entry -> Long.parseLong(entry.getValue())).sum();
            return Flux.just(String.valueOf(size == Long.parseLong(args.get(2))));
        });
        when(redis.delete(anyString())).thenAnswer(call ->
            Mono.fromSupplier(() -> sessions.remove(call.getArgument(0)) == null ? 0L : 1L));
        return redis;
    }

    private static final class Peers implements AutoCloseable {
        private final ExtendedClusterImpl left;
        private final ExtendedClusterImpl right;
        private final ScalecubeRpcManager leftRpc;
        private final ScalecubeRpcManager rightRpc;
        private final ClusterEventBus leftBus;
        private final ClusterEventBus rightBus;

        Peers() {
            var config = new ClusterConfiguration();
            var environment = new StandardEnvironment();
            var beans = new StaticListableBeanFactory().getBeanProvider(ReactiveRedisConnectionFactory.class);
            String name = "m2-" + UUID.randomUUID();
            var a = node("left", name);
            var b = node("right", name);
            left = config.cluster(a, new DefaultResourceLoader(), environment, beans);
            b.setSeeds(List.of(left.member().address().toString()));
            right = config.cluster(b, new DefaultResourceLoader(), environment, beans);
            leftRpc = config.rpcManager(left, a);
            rightRpc = config.rpcManager(right, b);
            leftRpc.startAwait();
            rightRpc.startAwait();
            leftBus = new ClusterEventBus("left", new ScalecubeEventBroker(new EventBrokerContext("left", name, left, leftRpc, null)));
            rightBus = new ClusterEventBus("right", new ScalecubeEventBroker(new EventBrokerContext("right", name, right, rightRpc, null)));
        }

        private static ClusterProperties node(String id, String name) {
            var properties = new ClusterProperties();
            properties.setEnabled(true);
            properties.setId(id);
            properties.setName(name);
            properties.getDiscovery().setType("static");
            return properties;
        }

        @Override
        public void close() {
            leftBus.shutdown();
            rightBus.shutdown();
            try {
                Mono.whenDelayError(leftRpc.stopAsync(), rightRpc.stopAsync()).block(Duration.ofSeconds(25));
            } finally {
                left.shutdown();
                right.shutdown();
                Mono.whenDelayError(left.onShutdown(), right.onShutdown()).block(WAIT);
            }
        }
    }
}
