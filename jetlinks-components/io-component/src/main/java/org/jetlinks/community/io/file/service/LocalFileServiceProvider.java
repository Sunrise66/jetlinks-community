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
package org.jetlinks.community.io.file.service;

import com.google.common.collect.Lists;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.util.ReferenceCountUtil;
import io.scalecube.services.annotations.ServiceMethod;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.codec.digest.DigestUtils;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.configure.cluster.Cluster;
import org.jetlinks.community.io.file.*;
import org.jetlinks.community.io.file.info.ShardingUploadResult;
import org.jetlinks.community.io.file.info.UploadResponse;
import org.jetlinks.community.io.utils.FileUtils;
import org.jetlinks.community.utils.ConverterUtils;
import org.jetlinks.core.rpc.RpcManager;
import org.jetlinks.core.rpc.RpcService;
import org.jetlinks.core.trace.MonoTracer;
import org.springframework.core.io.FileSystemResource;
import org.springframework.core.io.buffer.*;
import org.springframework.data.redis.core.ReactiveHashOperations;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.lang.Nullable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.*;
import java.nio.channels.AsynchronousFileChannel;
import java.nio.channels.Channel;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.CREATE_NEW;


@Slf4j
public class LocalFileServiceProvider implements FileServiceProvider {

    public static final String TYPE = "local";

    private final FileProperties properties;
    private final RpcManager rpc;
    private final boolean clustered;
    private final Path storageRoot;
    private final ConcurrentHashMap<Path, Object> pendingCaches = new ConcurrentHashMap<>();
    private static final Duration RPC_TIMEOUT = Duration.ofSeconds(3);
    private static final Duration OWNER_TTL = Duration.ofHours(1);

    private final NettyDataBufferFactory bufferFactory = new NettyDataBufferFactory(ByteBufAllocator.DEFAULT);

    private final ReactiveRedisTemplate<String, String> redis;

    public LocalFileServiceProvider(RpcManager rpcManager,
                                    FileProperties properties,
                                    ReactiveRedisTemplate<String, String> redis) {
        this(rpcManager, properties, redis, false);
    }

    public LocalFileServiceProvider(RpcManager rpcManager, FileProperties properties,
                                    ReactiveRedisTemplate<String, String> redis, boolean clustered) {
        this.rpc = rpcManager;
        this.clustered = clustered;
        this.properties = properties;
        this.storageRoot = Paths.get(properties.getStorageBasePath()).toAbsolutePath().normalize();
        storageRoot.toFile().mkdirs();
        this.redis = redis;
        rpcManager.registerService(new ServiceImpl());
    }


    static String redisKey(String chunkId) {
        return "file-uploading:" + chunkId;
    }

    @Override
    public String getType() {
        return TYPE;
    }

    @Override
    public Mono<ShardingUploadResult> saveFile(String sessionId,
                                               String fileId,
                                               String path, long length, long offset,
                                               Flux<DataBuffer> stream,
                                               FileOption... options) {
        Objects.requireNonNull(sessionId, "sessionId can not be null");
        if (!clustered) {
            return new ShardingUploader(sessionId, fileId, path, length, offset, options).doSaveFile(stream);
        }
        String key = "jetlinks:cluster:{" + Cluster.name() + "}:file-upload-owner:" + sessionId;
        String node = rpc.currentServerId();
        return Mono.defer(() -> redis.opsForValue().setIfAbsent(key, node, OWNER_TTL)
            .flatMap(acquired -> acquired ? Mono.just(node) : redis.opsForValue().get(key)))
            .repeatWhenEmpty(2, retry -> retry)
            .switchIfEmpty(Mono.error(() -> new IllegalStateException("Could not resolve upload owner")))
            .flatMap(owner -> {
                ShardingUploader uploader = new ShardingUploader(sessionId, fileId, path, length, offset, options);
                if (node.equals(owner)) {
                    return uploader.doSaveFile(stream);
                }
                return rpc.getService(owner, Service.class)
                    .switchIfEmpty(Mono.error(() -> new IllegalStateException("Upload owner unavailable: " + owner)))
                    .flatMap(service -> service.write(Flux.concat(
                            Mono.fromCallable(uploader::encode),
                            stream.map(ConverterUtils::convertBuffer))
                        .doOnDiscard(ByteBuf.class, ReferenceCountUtil::safeRelease)
                        .doOnDiscard(PooledDataBuffer.class, DataBufferUtils::release))
                        .single()
                        .timeout(properties.getShardingTimeout()));
            });
    }

    static void closeChannel(@Nullable Channel channel) {
        if (channel != null && channel.isOpen()) {
            try {
                channel.close();
            } catch (IOException ignored) {
            }
        }
    }

    @Override
    public Mono<UploadResponse> saveFile(String storagePath, Flux<DataBuffer> stream, FileOption... options) {
        Path path = resolvePath(storagePath);
        path.toFile().getParentFile().mkdirs();
        MessageDigest md5 = DigestUtils.getMd5Digest();
        MessageDigest sha256 = DigestUtils.getSha256Digest();
        return stream
            .map(buffer -> FileUtils.updateDigest(md5, FileUtils.updateDigest(sha256, buffer)))
            .as(buf -> DataBufferUtils
                .write(buf, path,
                       StandardOpenOption.WRITE,
                       CREATE_NEW,
                       StandardOpenOption.TRUNCATE_EXISTING))
            .then(Mono.defer(() -> {
                File savedFile = path.toFile();
                if (!savedFile.exists()) {
                    return Mono.error(new BusinessException("error.file_storage_failed"));
                }
                UploadResponse response = new UploadResponse();
                response.setMd5(ByteBufUtil.hexDump(md5.digest()));
                response.setSha256(ByteBufUtil.hexDump(sha256.digest()));
                response.setLength(savedFile.length());
                return Mono.just(response);
            }));
    }

    @Override
    public Flux<DataBuffer> read(FileInfo fileInfo, Function<FileManager.ReaderContext, Mono<Void>> beforeRead) {
        return Mono.defer(() -> locate(fileInfo.getPath()))
            .flatMapMany(location -> {
                if (fileInfo.getLength() == 0) {
                    fileInfo.setLength(location.length());
                }
                DefaultReaderContext context = new DefaultReaderContext(fileInfo, 0, fileInfo.getLength());
                return beforeRead.apply(context).thenMany(Flux.defer(() -> {
                    if (context.getLength() == 0) {
                        return Flux.empty();
                    }
                    if (location.remote() == null) {
                        return readFile(fileInfo, context.getPosition(), context.getLength());
                    }
                    String path = fileInfo.getPath();
                    if (properties.getLocal().isRpcCacheToLocal() && context.getPosition() == 0
                        && context.getLength() == location.length()) {
                        return cacheRemote(path, location.remote(), location.length());
                    }
                    return readRemote(path, location.remote(), context.getPosition(), context.getLength());
                }));
            });
    }

    private Mono<ReadLocation> locate(String path) {
        Mono<ReadLocation> local = fileLength(path).filter(length -> length >= 0)
            .map(length -> new ReadLocation(null, length));
        if (clustered) {
            local = local.switchIfEmpty(peers().flatMap(peer -> peer.service().fileLength(path)
                .timeout(RPC_TIMEOUT)
                .filter(length -> length >= 0)
                .map(length -> new ReadLocation(peer.service(), length))
                .onErrorResume(error -> {
                    log.warn("Could not locate file on [{}]", peer.serverNodeId(), error);
                    return Mono.empty();
                }), 8).next());
        }
        return local.switchIfEmpty(Mono.error(() -> new BusinessException.NoStackTrace("error.file_does_not_exist")
            .withSource("readFile", path)));
    }

    private Flux<DataBuffer> readRemote(String path, Service remote, long position, long length) {
        return remote.read(new ReadRequest(path, position, length)).<DataBuffer>map(bufferFactory::wrap)
            .doOnDiscard(PooledDataBuffer.class, DataBufferUtils::release);
    }

    private Flux<DataBuffer> cacheRemote(String path, Service remote, long length) {
        return Flux.defer(() -> {
            Path target = resolvePath(path);
            Object token = new Object();
            if (pendingCaches.putIfAbsent(target, token) != null) {
                return readRemote(path, remote, 0, length);
            }
            Mono<Path> temp = Mono.fromCallable(() -> {
                Files.createDirectories(target.getParent());
                return Files.createTempFile(target.getParent(), ".remote-", ".part");
            }).subscribeOn(Schedulers.boundedElastic());
            return Flux.usingWhen(temp, temporary -> DataBufferUtils
                    .write(readRemote(path, remote, 0, length), temporary, StandardOpenOption.WRITE)
                    .then(Mono.fromCallable(() -> {
                        if (Files.size(temporary) != length) {
                            throw new IOException("Incomplete RPC file");
                        }
                        synchronized (pendingCaches) {
                            if (pendingCaches.get(target) != token) {
                                throw new IOException("Remote file was removed during caching");
                            }
                            return Files.move(temporary, target, StandardCopyOption.REPLACE_EXISTING);
                        }
                    }).subscribeOn(Schedulers.boundedElastic()))
                    .thenMany(readFile(path, 0, length)),
                this::deleteTemporary, (temporary, error) -> deleteTemporary(temporary), this::deleteTemporary)
                .doFinally(signal -> pendingCaches.remove(target, token));
        });
    }

    private Mono<Void> deleteTemporary(Path temporary) {
        return Mono.fromCallable(() -> Files.deleteIfExists(temporary)).subscribeOn(Schedulers.boundedElastic())
            .doOnError(error -> log.warn("Could not clean up temporary RPC file [{}]", temporary, error))
            .onErrorReturn(false).then();
    }

    private Flux<RpcService<Service>> peers() {
        return rpc.getServices(Service.class).filter(peer -> !rpc.currentServerId().equals(peer.serverNodeId()));
    }

    private Path resolvePath(String path) {
        Path candidate = Path.of(path);
        Path resolved = storageRoot.resolve(candidate).normalize();
        if (candidate.isAbsolute() || !resolved.startsWith(storageRoot) || resolved.equals(storageRoot)) {
            throw new IllegalArgumentException("Invalid file storage path");
        }
        return resolved;
    }

    private record ReadLocation(Service remote, long length) {
    }

    @Override
    public Mono<Void> delete(String storagePath) {
        Mono<Void> local = deleteLocal(storagePath).then();
        if (!clustered) {
            return local;
        }
        return local.thenMany(peers().flatMap(peer -> peer.service().delete(storagePath)
            .timeout(RPC_TIMEOUT)
            .onErrorResume(error -> {
                log.warn("Could not delete remote file on [{}]", peer.serverNodeId(), error);
                return Mono.empty();
            }), 8)).then();
    }

    private Mono<Boolean> deleteLocal(String storagePath) {
        return Mono
            .fromCallable(() -> {
                Path file = resolvePath(storagePath);
                synchronized (pendingCaches) {
                    pendingCaches.remove(file);
                    return Files.deleteIfExists(file);
                }
            }).subscribeOn(Schedulers.boundedElastic());
    }

    private Flux<DataBuffer> readFile(FileInfo file, long position, long length) {
        if (length == 0) {
            return Flux.empty();
        }
        return readFile(file.getPath(), position, file.getLength() == length ? -1 : length);
    }

    protected Flux<DataBuffer> readFile(String filePath, long position, long length) {
        return DataBufferUtils
            .read(new FileSystemResource(resolvePath(filePath)),
                  position,
                  bufferFactory,
                  (int) properties.getReadBufferSize().toBytes())
            .as(flux -> length <= 0 ? flux : truncate(flux, length))
            .onErrorMap(NoSuchFileException.class,
                        e -> new BusinessException.NoStackTrace("error.file_does_not_exist")
                            .withSource("readFile", filePath));
    }

    private Flux<DataBuffer> truncate(Flux<DataBuffer> data, long length) {
        return Flux.defer(() -> {
            AtomicLong countdown = new AtomicLong(length);
            return data
                .map(buffer -> {
                    long bytesCount = buffer.readableByteCount();
                    long remainder = countdown.addAndGet(-bytesCount);
                    if (remainder < 0) {
                        return buffer.slice(buffer.readPosition(), (int) (bytesCount + remainder));
                    } else {
                        return buffer;
                    }
                })
                .takeUntil(buffer -> countdown.get() <= 0);
        }).doOnDiscard(PooledDataBuffer.class, DataBufferUtils::release);
    }

    @Override
    public int getOrder() {
        return -100;
    }


    @Getter
    @Setter
    @AllArgsConstructor
    @NoArgsConstructor
    public static class ReadRequest {
        private String filePath;
        private long position;
        private long length;
    }

    private static final RedisScript<String> PREPARE_CLUSTER_SHARD = RedisScript.of("""
        redis.call('HSETNX', KEYS[1], 'id', ARGV[1])
        if redis.call('PTTL', KEYS[1]) < 0 then
            redis.call('PEXPIRE', KEYS[1], ARGV[2])
        end
        return redis.call('HGET', KEYS[1], 'id')
        """, String.class);

    static final RedisScript<Object> script = RedisScript.of(
        "local redisKey = KEYS[1] \n" +
            "local offsetKey = ARGV[1] \n" +
            "local offsetValue = ARGV[2] \n" +
            "local totalLength = tonumber(ARGV[3]) \n" +
            "local exists = redis.call(\"HEXISTS\", redisKey, offsetKey)\n" +
            "if exists == 0 then \n" +
            "    redis.call(\"HSET\", redisKey, offsetKey, offsetValue)\n" +
            "    redis.call(\"HINCRBY\", redisKey,\"length\", tonumber(offsetValue))\n" +
            "end \n" +
            "local currentLength = redis.call(\"HGET\", redisKey, \"length\")\n" +
            "if tonumber(currentLength) == totalLength then \n" +
            "    redis.call('DEL', redisKey) \n" +  // 如果等于总长度，删除redisKey
            "    return 'true' \n" +
            "else \n" +
            "    return 'false' \n" +
            "end \n", Object.class);

    class ShardingUploader {
        String chunkId;
        String fileId;
        long length;
        String path;
        FileOption[] options;
        long offset;

        private transient String realFileId;
        private transient String storagePath;
        private transient UploadResponse response;
        private transient String redisKey;
        private transient Path file;
        private transient ReactiveHashOperations<String, String, String> hash;

        public ShardingUploader(String chunkId, String fileId, String path, long length, long offset, FileOption... options) {
            this.chunkId = chunkId;
            this.fileId = fileId;
            this.length = length;
            this.path = path;
            this.offset = offset;
            this.options = options;
        }

        public ShardingUploader() {
        }


        private Mono<Void> computeDigest() {
            MessageDigest md5 = DigestUtils.getMd5Digest();
            MessageDigest sha256 = DigestUtils.getSha256Digest();
            AtomicLong totalSize = new AtomicLong(0);
            //计算完整文件的md5和sha256，文件长度
            return DataBufferUtils
                .read(file,
                      bufferFactory,
                      8 * 1024 * 1024)
                .map(buffer -> FileUtils.updateDigest(md5, FileUtils.updateDigest(sha256, buffer)))
                .doOnNext(buffer -> totalSize.addAndGet(buffer.readableByteCount()))
                .doOnNext(DataBufferUtils::release)
                .then(Mono.fromRunnable(() -> {
                    response.setMd5(ByteBufUtil.hexDump(md5.digest()));
                    response.setSha256(ByteBufUtil.hexDump(sha256.digest()));
                    response.setLength(totalSize.get());
                }));
        }

        private Mono<Long> doWrite(Flux<DataBuffer> stream) {
            return Mono
                .using(() -> AsynchronousFileChannel.open(file, StandardOpenOption.WRITE, CREATE), channel -> {
                    AtomicLong written = new AtomicLong();
                    MessageDigest md5 = DigestUtils.getMd5Digest();
                    MessageDigest sha256 = DigestUtils.getSha256Digest();
                    return DataBufferUtils
                        .write(stream.map(buffer -> FileUtils.updateDigest(md5, FileUtils.updateDigest(sha256, buffer))), channel, offset)
                        .doOnNext(buffer -> {
                            written.addAndGet(buffer.writePosition());
                            DataBufferUtils.release(buffer);
                        })
                        .then(Mono.fromSupplier(() -> {
                            response.setMd5(ByteBufUtil.hexDump(md5.digest()));
                            response.setSha256(ByteBufUtil.hexDump(sha256.digest()));
                            response.setLength(written.get());
                            return written.get();
                        }));
                }, LocalFileServiceProvider::closeChannel)
                .subscribeOn(Schedulers.boundedElastic())
                .as(MonoTracer.create(
                    "/file-sharding/uploading/" + chunkId,
                    (span, val) -> {
                        span.setAttribute("md5", response.getMd5());
                        span.setAttribute("sha256", response.getSha256());
                        span.setAttribute("offset", offset);
                        span.setAttribute("size", val);
                        span.setAttribute("file", file.toString());
                    }));
        }

        private Mono<Void> newFile() {
            return Mono.defer(() -> {
                return hash
                    .putIfAbsent(redisKey, "path", response.getPath())
                    .flatMap(ignore -> hash.get(redisKey, "path"))
                    .doOnNext(path -> {
                        Path file = resolvePath(path);
                        file.toFile().getParentFile().mkdirs();
                        this.storagePath = path;
                        this.file = file;
                    })
                    .then();
            });
        }

        private Mono<Void> prepare() {
            redisKey = clustered ? "jetlinks:cluster:{" + Cluster.name() + "}:file-uploading:" + chunkId : redisKey(chunkId);
            response = new UploadResponse();
            response.setLength(length);
            response.setOptions(options);
            response.setPath(path);
            hash = redis.opsForHash();

            Mono<String> storedId = clustered
                ? redis.execute(PREPARE_CLUSTER_SHARD, List.of(redisKey), List.of(fileId, Long.toString(OWNER_TTL.toMillis()))).next()
                : hash.putIfAbsent(redisKey, "id", fileId).flatMap(ignore -> hash.get(redisKey, "id"));
            return storedId.doOnNext(id -> realFileId = id).then(newFile());
        }


        private Mono<Boolean> isComplete(long length) {
            return redis
                .execute(script,
                         Collections.singletonList(redisKey),
                         Lists.newArrayList("offset-" + offset, String.valueOf(length), String.valueOf(this.length)))
                .take(1)
                .singleOrEmpty()
                .map(complete -> Boolean.parseBoolean(String.valueOf(complete)));
        }

        public Mono<ShardingUploadResult> doSaveFile(Flux<DataBuffer> stream) {
            return this
                .prepare()
                .then(Mono.defer(() -> this.doWrite(stream)))
                .flatMap(this::isComplete)
                .flatMap(completed -> {
                    //更新path,避免后续上传与首次上传生成path不一致
                    response.setPath(storagePath);
                    if (completed) {
                        return redis
                            .delete(redisKey)
                            .then(computeDigest())
                            .then(Mono.defer(() -> Mono.just(new ShardingUploadResult(true, realFileId, response))));
                    } else {
                        return Mono.just(new ShardingUploadResult(false, realFileId, response));
                    }

                });
        }

        ByteBuf encode() throws IOException {
            ByteBuf buffer = ByteBufAllocator.DEFAULT.buffer();
            try (var out = new io.netty.buffer.ByteBufOutputStream(buffer)) {
                writeRequest(out);
                return buffer;
            } catch (IOException | RuntimeException error) {
                buffer.release();
                throw error;
            }
        }

        private void writeRequest(java.io.DataOutput out) throws IOException {
            out.writeUTF(chunkId);
            out.writeUTF(fileId);
            out.writeUTF(path);
            out.writeLong(length);
            out.writeLong(offset);
            if (options != null) {
                out.writeByte(options.length);
                for (FileOption option : options) {
                    out.writeByte(option.ordinal());
                }
            } else {
                out.writeByte(0);
            }
        }

        void readRequest(java.io.DataInput in) throws IOException {
            chunkId = in.readUTF();
            fileId = in.readUTF();
            path = in.readUTF();
            length = in.readLong();
            offset = in.readLong();

            int len = in.readUnsignedByte();
            if (len > 0) {
                options = new FileOption[len];
                for (int i = 0; i < len; i++) {
                    int option = in.readUnsignedByte();
                    if (option >= FileOption.all.length) {
                        throw new IOException("Invalid file option");
                    }
                    options[i] = FileOption.all[option];
                }
            }
        }
    }

    @io.scalecube.services.annotations.Service
    public interface Service {

        @ServiceMethod
        Mono<Boolean> existFile(String storagePath);

        @ServiceMethod
        Mono<Long> fileLength(String storagePath);

        @ServiceMethod
        Flux<ByteBuf> read(ReadRequest request);

        //为什么不能返回Mono? 因为目前RPC底层还不支持...
        @ServiceMethod
        Flux<ShardingUploadResult> write(Flux<ByteBuf> stream);

        @ServiceMethod
        Mono<Boolean> delete(String storagePath);
    }


    public class ServiceImpl implements Service {
        @Override
        public Mono<Boolean> existFile(String storagePath) {
            return LocalFileServiceProvider.this.existFile(storagePath);
        }

        @Override
        public Mono<Long> fileLength(String storagePath) {
            return LocalFileServiceProvider.this.fileLength(storagePath);
        }

        @Override
        public Flux<ShardingUploadResult> write(Flux<ByteBuf> stream) {
            return Flux.defer(() -> {
                var header = new AtomicReference<ShardingUploader>();
                return stream
                    .<ByteBuf>handle((buffer, sink) -> {
                        if (header.get() != null) {
                            sink.next(buffer);
                            return;
                        }
                        var request = new ShardingUploader();
                        try (var input = new io.netty.buffer.ByteBufInputStream(buffer, true)) {
                            request.readRequest(input);
                        } catch (IOException error) {
                            sink.error(error);
                            return;
                        }
                        header.set(request);
                        // Release the real header before preparation can fail or be cancelled.
                        sink.next(Unpooled.EMPTY_BUFFER);
                    })
                    .<ShardingUploadResult>switchOnFirst((signal, byteBufFlux) -> {
                        if (signal.hasValue()) {
                            return header.get().doSaveFile(byteBufFlux.skip(1).map(bufferFactory::wrap));
                        }
                        return signal.isOnError() ? Flux.error(signal.getThrowable()) : Flux.empty();
                    })
                    .doOnDiscard(ByteBuf.class, ReferenceCountUtil::safeRelease)
                    .doOnDiscard(PooledDataBuffer.class, DataBufferUtils::release);
            });
        }

        @Override
        public Mono<Boolean> delete(String storagePath) {
            return LocalFileServiceProvider.this.deleteLocal(storagePath);
        }

        @Override
        public Flux<ByteBuf> read(ReadRequest request) {
            return LocalFileServiceProvider
                .this
                .readFile(request.filePath, request.position, request.length)
                .map(ConverterUtils::convertBuffer);
        }
    }

    public Mono<Boolean> existFile(String storagePath) {
        return fileLength(storagePath).map(length -> length >= 0);
    }

    private Mono<Long> fileLength(String storagePath) {
        return Mono.fromCallable(() -> {
            Path file = resolvePath(storagePath);
            return Files.isRegularFile(file) ? Files.size(file) : -1L;
        }).subscribeOn(Schedulers.boundedElastic());
    }

}
