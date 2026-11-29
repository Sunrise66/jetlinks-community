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



import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

final class DataDirectoryLock implements AutoCloseable {
    private final FileChannel channel;

    private DataDirectoryLock(FileChannel channel) {
        this.channel = channel;
    }

    static DataDirectoryLock acquire(Path directory) {
        Path path = directory.resolve(".cluster-node.lock");
        try {
            Files.createDirectories(directory);
            FileChannel channel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            boolean acquired = false;
            try {
                acquired = channel.tryLock() != null;
                if (acquired) {
                    return new DataDirectoryLock(channel);
                }
            } catch (OverlappingFileLockException ignored) {
                // Another context in this process already owns the directory.
            } finally {
                if (!acquired) {
                    channel.close();
                }
            }
        } catch (IOException e) {
            throw new IllegalStateException("Cannot acquire cluster data directory lock at " + path.toAbsolutePath(), e);
        }
        throw new IllegalStateException("检测到多节点共享 ./data 目录，请为每个节点挂载独立本地卷: " + path.toAbsolutePath());
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
