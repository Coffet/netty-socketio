/**
 * Copyright (c) 2025 The Socketio4j Project
 * Parent project : Copyright (c) 2012-2025 Nikita Koksharov
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.socketio4j.socketio.store.event;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.awaitility.Awaitility;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.socketio4j.socketio.protocol.Packet;
import com.socketio4j.socketio.protocol.PacketType;
import com.socketio4j.socketio.store.postgres.PostgresEventStore;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PostgresEventStoreTest extends AbstractEventStoreTest {

    @Override
    protected GenericContainer<?> createContainer() {
        return new GenericContainer<>(DockerImageName.parse("postgres:16-alpine"))
                .withEnv("POSTGRES_PASSWORD", "test")
                .withExposedPorts(5432)
                .waitingFor(Wait.forLogMessage(".*database system is ready to accept connections.*\\s", 2));
    }

    private PGSimpleDataSource dataSource() {
        PGSimpleDataSource dataSource = new PGSimpleDataSource();
        dataSource.setServerNames(new String[] {container.getHost()});
        dataSource.setPortNumbers(new int[] {container.getMappedPort(5432)});
        dataSource.setDatabaseName("postgres");
        dataSource.setUser("postgres");
        dataSource.setPassword("test");
        return dataSource;
    }

    @Override
    protected EventStore createEventStore(Long nodeId) {
        return new PostgresEventStore(dataSource(), "socketio4j_test", EventStoreMode.MULTI_CHANNEL, nodeId);
    }

    @Test
    public void largeBinaryPayloadReachesOtherNodes() throws InterruptedException {
        byte[] binary = new byte[12000];
        Arrays.fill(binary, (byte) 0xA5);
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<DispatchMessage> received = new AtomicReference<>();
        subscriberStore.subscribe(EventType.DISPATCH, event -> {
            received.set(event);
            latch.countDown();
        }, DispatchMessage.class);
        Packet packet = new Packet(PacketType.MESSAGE);
        packet.setSubType(PacketType.EVENT);
        packet.setData(Arrays.asList(binary));
        publisherStore.publish(EventType.DISPATCH, new DispatchMessage("room", packet, "/"));
        assertTrue(latch.await(10, TimeUnit.SECONDS));
        List<?> data = received.get().getPacket().getData();
        assertArrayEquals(binary, (byte[]) data.get(0));
    }

    @Test
    public void notificationByteLimitUsesAttachmentOnlyAboveLimit() throws Exception {
        ObjectMapper mapper = EventMessageJsonSupport.createObjectMapper();
        Packet packet = new Packet(PacketType.MESSAGE);
        packet.setSubType(PacketType.EVENT);
        packet.setData("");
        DispatchMessage message = new DispatchMessage("room", packet, "/");
        message.setNodeId(publisherNodeId);
        int overhead = ("D" + EventType.DISPATCH.name() + ":" + mapper.writeValueAsString(message))
                .getBytes(StandardCharsets.UTF_8).length;
        int before = attachmentCount();
        CountDownLatch delivered = new CountDownLatch(2);
        subscriberStore.subscribe(EventType.DISPATCH, event -> delivered.countDown(), DispatchMessage.class);

        packet.setData(new String(new char[7999 - overhead]).replace('\0', 'x'));
        assertEquals(7999, ("D" + EventType.DISPATCH.name() + ":" + mapper.writeValueAsString(message))
                .getBytes(StandardCharsets.UTF_8).length);
        publisherStore.publish(EventType.DISPATCH, message);
        assertEquals(before, attachmentCount());

        packet.setData(new String(new char[8000 - overhead]).replace('\0', 'x'));
        assertEquals(8000, ("D" + EventType.DISPATCH.name() + ":" + mapper.writeValueAsString(message))
                .getBytes(StandardCharsets.UTF_8).length);
        publisherStore.publish(EventType.DISPATCH, message);
        assertEquals(before + 1, attachmentCount());
        assertTrue(delivered.await(5, TimeUnit.SECONDS));
    }

    private int attachmentCount() throws Exception {
        try (Connection connection = dataSource().getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT count(*) FROM socketio4j_postgres_attachments");
                ResultSet result = statement.executeQuery()) {
            result.next();
            return result.getInt(1);
        }
    }

    @Test
    public void missingAttachmentDoesNotStopListener() throws Exception {
        CountDownLatch delivered = new CountDownLatch(1);
        subscriberStore.subscribe(EventType.CONNECT, event -> delivered.countDown(), ConnectMessage.class);
        try (Connection connection = dataSource().getConnection();
                PreparedStatement statement = connection.prepareStatement("SELECT pg_notify(?, ?)")) {
            statement.setString(1, "socketio4j_test");
            statement.setString(2, "R" + UUID.randomUUID());
            statement.execute();
        }
        publisherStore.publish(EventType.CONNECT, new ConnectMessage());
        assertTrue(delivered.await(5, TimeUnit.SECONDS));
    }

    @Test
    public void singleChannelRoutesEventsAndFiltersOwnMessages() throws InterruptedException {
        PostgresEventStore first = new PostgresEventStore(dataSource(), "socketio4j_single",
                EventStoreMode.SINGLE_CHANNEL, 11L);
        PostgresEventStore second = new PostgresEventStore(dataSource(), "socketio4j_single",
                EventStoreMode.SINGLE_CHANNEL, 12L);
        try {
            CountDownLatch remote = new CountDownLatch(1);
            CountDownLatch local = new CountDownLatch(1);
            AtomicReference<EventMessage> received = new AtomicReference<>();
            first.subscribe(EventType.ALL_SINGLE_CHANNEL, event -> local.countDown(), EventMessage.class);
            second.subscribe(EventType.ALL_SINGLE_CHANNEL, event -> {
                received.set(event);
                remote.countDown();
            }, EventMessage.class);
            first.publish(EventType.CONNECT, new ConnectMessage());
            assertTrue(remote.await(5, TimeUnit.SECONDS));
            assertEquals(11L, received.get().getNodeId());
            assertFalse(local.await(500, TimeUnit.MILLISECONDS));
        } finally {
            first.shutdown();
            second.shutdown();
        }
    }

    @Test
    public void listenerReconnectsAfterDatabaseConnectionIsTerminated() throws Exception {
        PGSimpleDataSource named = dataSource();
        named.setApplicationName("socketio4j_reconnect_test");
        PostgresEventStore reconnecting = new PostgresEventStore(named, "socketio4j_reconnect",
                EventStoreMode.MULTI_CHANNEL, 21L);
        PostgresEventStore publisher = new PostgresEventStore(dataSource(), "socketio4j_reconnect",
                EventStoreMode.MULTI_CHANNEL, 22L);
        try {
            CountDownLatch delivered = new CountDownLatch(1);
            reconnecting.subscribe(EventType.CONNECT, event -> delivered.countDown(), ConnectMessage.class);
            int oldPid = listenerPid();
            try (Connection connection = dataSource().getConnection();
                    PreparedStatement statement = connection.prepareStatement("SELECT pg_terminate_backend(?)")) {
                statement.setInt(1, oldPid);
                statement.execute();
            }
            Awaitility.await().atMost(15, TimeUnit.SECONDS).until(() -> {
                int currentPid = listenerPid();
                return currentPid != 0 && currentPid != oldPid;
            });
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> {
                publisher.publish(EventType.CONNECT, new ConnectMessage());
                return delivered.await(200, TimeUnit.MILLISECONDS);
            });
        } finally {
            reconnecting.shutdown();
            publisher.shutdown();
        }
    }

    private int listenerPid() throws Exception {
        try (Connection connection = dataSource().getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT pid FROM pg_stat_activity WHERE application_name = ?")) {
            statement.setString(1, "socketio4j_reconnect_test");
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getInt(1) : 0;
            }
        }
    }
}
