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
package com.socketio4j.socketio.store.postgres;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

import javax.sql.DataSource;

import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.socketio4j.socketio.store.event.EventListener;
import com.socketio4j.socketio.store.event.EventMessage;
import com.socketio4j.socketio.store.event.EventMessageJsonSupport;
import com.socketio4j.socketio.store.event.EventStore;
import com.socketio4j.socketio.store.event.EventStoreMode;
import com.socketio4j.socketio.store.event.EventType;

/**
 * Ephemeral event distribution between socketio4j nodes using PostgreSQL.
 * The supplied data source is owned by the caller.
 */
public class PostgresEventStore implements EventStore {
    private static final Logger log = LoggerFactory.getLogger(PostgresEventStore.class);
    private static final ObjectMapper MAPPER = EventMessageJsonSupport.createObjectMapper();
    private static final int MAX_NOTIFY_BYTES = 7999;
    private static final long CLEANUP_INTERVAL_MS = 60000;
    private final DataSource dataSource;
    private final String channel;
    private final EventStoreMode mode;
    private final Long nodeId;
    private final ConcurrentMap<EventType, CopyOnWriteArrayList<Registration<?>>> listeners = new ConcurrentHashMap<>();
    private final AtomicLong lastCleanup = new AtomicLong();
    private final Thread listenerThread;
    private volatile boolean running = true;
    private volatile Connection listenerConnection;

    /**
     * Creates a store and opens a dedicated LISTEN connection.
     * The database user must be able to create and modify the attachment table.
     *
     * @param dataSource PostgreSQL connection source
     * @param channel cluster notification channel (lowercase letters, digits and underscores)
     * @param mode event subscription mode
     * @param nodeId unique node identifier, or null to generate one
     */
    public PostgresEventStore(DataSource dataSource, String channel, EventStoreMode mode, Long nodeId) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.channel = Objects.requireNonNull(channel, "channel");
        if (!channel.matches("[a-z_][a-z0-9_]{0,62}")) {
            throw new IllegalArgumentException("Invalid PostgreSQL notification channel");
        }
        this.mode = Objects.requireNonNull(mode, "mode");
        if (nodeId == null) {
            nodeId = ThreadLocalRandom.current().nextLong(Long.MAX_VALUE);
        }
        this.nodeId = nodeId;
        try {
            try (Connection connection = dataSource.getConnection()) {
                connection.setAutoCommit(true);
                try (Statement statement = connection.createStatement()) {
                    statement.execute("CREATE TABLE IF NOT EXISTS socketio4j_postgres_attachments "
                            + "(id uuid PRIMARY KEY, created_at timestamptz NOT NULL DEFAULT now(), payload text NOT NULL)");
                }
            }
            listenerConnection = openListener();
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to initialize PostgreSQL event store", e);
        }
        listenerThread = new Thread(this::listen, "socketio4j-postgres-listener");
        listenerThread.setDaemon(true);
        listenerThread.start();
    }

    private Connection openListener() throws SQLException {
        Connection connection = dataSource.getConnection();
        try {
            connection.setAutoCommit(true);
            try (Statement statement = connection.createStatement()) {
                statement.execute("LISTEN " + channel);
            }
            return connection;
        } catch (SQLException e) {
            connection.close();
            throw e;
        }
    }

    @Override
    public Long getNodeId() {
        return nodeId;
    }

    @Override
    public EventStoreMode getEventStoreMode() {
        return mode;
    }

    @Override
    public void publish0(EventType type, EventMessage msg) {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(msg, "msg");
        if (!running) {
            throw new IllegalStateException("PostgreSQL event store is shut down");
        }
        msg.setNodeId(nodeId);
        try {
            String payload = type.name() + ":" + MAPPER.writeValueAsString(msg);
            try (Connection connection = dataSource.getConnection()) {
                connection.setAutoCommit(true);
                if (payload.getBytes(StandardCharsets.UTF_8).length + 1 <= MAX_NOTIFY_BYTES) {
                    try (PreparedStatement statement = connection.prepareStatement("SELECT pg_notify(?, ?)")) {
                        statement.setString(1, channel);
                        statement.setString(2, "D" + payload);
                        statement.execute();
                    }
                } else {
                    try (PreparedStatement statement = connection.prepareStatement(
                            "WITH attachment AS (INSERT INTO socketio4j_postgres_attachments (id, payload) "
                            + "VALUES (?, ?) RETURNING id) SELECT pg_notify(?, 'R' || id::text) FROM attachment")) {
                        statement.setObject(1, UUID.randomUUID());
                        statement.setString(2, payload);
                        statement.setString(3, channel);
                        statement.execute();
                    }
                    try {
                        cleanup(connection);
                    } catch (SQLException e) {
                        log.warn("Failed to clean up PostgreSQL event attachments", e);
                    }
                }
            }
        } catch (IOException | SQLException e) {
            throw new IllegalStateException("Failed to publish PostgreSQL event", e);
        }
    }

    private void cleanup(Connection connection) throws SQLException {
        long now = System.currentTimeMillis();
        long previous = lastCleanup.get();
        if (now - previous >= CLEANUP_INTERVAL_MS && lastCleanup.compareAndSet(previous, now)) {
            try (Statement statement = connection.createStatement()) {
                statement.executeUpdate("DELETE FROM socketio4j_postgres_attachments "
                        + "WHERE created_at < now() - interval '1 hour'");
            }
        }
    }

    @Override
    public <T extends EventMessage> void subscribe0(EventType type, EventListener<T> listener, Class<T> clazz) {
        if (!running) {
            throw new IllegalStateException("PostgreSQL event store is shut down");
        }
        listeners.computeIfAbsent(Objects.requireNonNull(type, "type"), key -> new CopyOnWriteArrayList<>())
                .add(new Registration<>(Objects.requireNonNull(listener, "listener"), Objects.requireNonNull(clazz, "clazz")));
    }

    @Override
    public void unsubscribe0(EventType type) {
        listeners.remove(type);
    }

    private void listen() {
        while (running) {
            try {
                Connection connection = listenerConnection;
                if (connection == null) {
                    connection = openListener();
                    listenerConnection = connection;
                }
                PGNotification[] notifications = connection.unwrap(PGConnection.class).getNotifications(1000);
                if (notifications != null) {
                    for (PGNotification notification : notifications) {
                        try {
                            deliver(notification.getParameter());
                        } catch (IOException | SQLException | IllegalArgumentException | IndexOutOfBoundsException e) {
                            log.error("Failed to process PostgreSQL notification", e);
                        }
                    }
                }
            } catch (SQLException e) {
                if (running) {
                    log.warn("PostgreSQL listener disconnected; reconnecting", e);
                }
                closeListener();
                if (running) {
                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        }
        closeListener();
    }

    private void deliver(String notification) throws IOException, SQLException {
        String payload;
        if (notification.startsWith("D")) {
            payload = notification.substring(1);
        } else if (notification.startsWith("R")) {
            try (Connection connection = dataSource.getConnection();
                    PreparedStatement statement = connection.prepareStatement(
                            "SELECT payload FROM socketio4j_postgres_attachments WHERE id = ?")) {
                statement.setObject(1, UUID.fromString(notification.substring(1)));
                try (ResultSet result = statement.executeQuery()) {
                    if (!result.next()) {
                        throw new SQLException("PostgreSQL event attachment not found");
                    }
                    payload = result.getString(1);
                }
            }
        } else {
            throw new IllegalArgumentException("Invalid PostgreSQL notification");
        }
        int separator = payload.indexOf(':');
        EventType type = EventType.valueOf(payload.substring(0, separator));
        EventType subscription = type;
        if (mode == EventStoreMode.SINGLE_CHANNEL) {
            subscription = EventType.ALL_SINGLE_CHANNEL;
        }
        CopyOnWriteArrayList<Registration<?>> registrations = listeners.get(subscription);
        if (registrations == null) {
            return;
        }
        for (Registration<?> registration : registrations) {
            try {
                registration.deliver(payload.substring(separator + 1), nodeId);
            } catch (Exception e) {
                log.error("Failed to deliver PostgreSQL event to listener", e);
            }
        }
    }

    private static final class Registration<T extends EventMessage> {
        private final EventListener<T> listener;
        private final Class<T> clazz;

        private Registration(EventListener<T> listener, Class<T> clazz) {
            this.listener = listener;
            this.clazz = clazz;
        }

        private void deliver(String payload, Long localNodeId) throws IOException {
            T event = MAPPER.readValue(payload, clazz);
            if (!localNodeId.equals(event.getNodeId())) {
                listener.onMessage(event);
            }
        }
    }

    private void closeListener() {
        Connection connection = listenerConnection;
        listenerConnection = null;
        if (connection != null) {
            try {
                connection.close();
            } catch (SQLException e) {
                log.warn("Failed to close PostgreSQL listener", e);
            }
        }
    }

    @Override
    public void shutdown0() {
        running = false;
        listenerThread.interrupt();
        closeListener();
        if (Thread.currentThread() != listenerThread) {
            try {
                listenerThread.join(5000);
                if (listenerThread.isAlive()) {
                    throw new IllegalStateException("PostgreSQL listener did not stop");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while stopping PostgreSQL listener", e);
            }
        }
        listeners.clear();
    }
}
