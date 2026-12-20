/*
 * Copyright 2026 Ratchet Contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package run.ratchet.tck.store.sql;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

/** A loopback JDBC relay with a single fault shared by all connections to one fixture. */
public final class CommitReplyRelay implements AutoCloseable {
  private static final Pattern ADDRESS = Pattern.compile("(?://|@)([^:/;]+):(\\d+)");
  private static final String LOOPBACK = "127.0.0.1";

  private final ServerSocket listener;
  private final InetSocketAddress database;
  private final String jdbcUrl;
  private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
  private final AtomicReference<Fault> pending = new AtomicReference<>();
  private volatile boolean fired;

  public static CommitReplyRelay start(String url) {
    try {
      return new CommitReplyRelay(url);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private CommitReplyRelay(String url) throws IOException {
    var match = ADDRESS.matcher(url);
    if (!match.find()) {
      throw new IllegalArgumentException("Missing JDBC host and port");
    }
    database = new InetSocketAddress(match.group(1), Integer.parseInt(match.group(2)));
    listener = new ServerSocket();
    listener.bind(new InetSocketAddress(LOOPBACK, 0));
    jdbcUrl =
        url.substring(0, match.start(1))
            + LOOPBACK
            + ":"
            + listener.getLocalPort()
            + url.substring(match.end(2));
    daemon(this::accept);
  }

  public String jdbcUrl() {
    return jdbcUrl;
  }

  enum Fault {
    REQUEST,
    REPLY
  }

  void arm(Fault fault) {
    fired = false;
    pending.set(fault);
  }

  void disarm() {
    pending.set(null);
  }

  boolean fired() {
    return fired;
  }

  private static void daemon(Runnable task) {
    var thread = new Thread(task, "commit-reply-relay");
    thread.setDaemon(true);
    thread.start();
  }

  private void accept() {
    while (!listener.isClosed()) {
      try {
        Socket client = listener.accept();
        daemon(() -> forward(client));
      } catch (IOException e) {
        if (!listener.isClosed()) {
          throw new UncheckedIOException(e);
        }
      }
    }
  }

  private void forward(Socket client) {
    var server = new Socket();
    sockets.add(client);
    sockets.add(server);
    try (client;
        server) {
      if (listener.isClosed()) {
        return;
      }
      server.connect(database, 10000);
      client.setTcpNoDelay(true);
      server.setTcpNoDelay(true);
      var pipe = new Pipe();
      daemon(() -> pipe.copy(server, client, false));
      pipe.copy(client, server, true);
    } catch (IOException ignored) {
      // Either endpoint can disconnect during setup or teardown.
    } finally {
      sockets.remove(client);
      sockets.remove(server);
    }
  }

  private final class Pipe {
    private Fault target;

    private void copy(Socket from, Socket to, boolean request) {
      try (from;
          to) {
        var input = from.getInputStream();
        var output = to.getOutputStream();
        var bytes = new byte[16384];
        int size;
        while ((size = input.read(bytes)) != -1) {
          if (request) {
            synchronized (this) {
              if (target == null) {
                target = pending.getAndSet(null);
              }
              if (target == Fault.REQUEST) {
                fired = true;
                return;
              }
            }
            output.write(bytes, 0, size);
          } else {
            // Keep the check and downstream write atomic with respect to target selection.
            synchronized (this) {
              if (target == Fault.REPLY) {
                fired = true;
                return;
              }
              output.write(bytes, 0, size);
            }
          }
        }
      } catch (IOException ignored) {
        // Closing both sockets interrupts the opposite copy loop.
      }
    }
  }

  @Override
  public void close() {
    try {
      listener.close();
      for (Socket socket : sockets) {
        socket.close();
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
