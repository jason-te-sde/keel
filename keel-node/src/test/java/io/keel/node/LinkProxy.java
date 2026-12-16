package io.keel.node;

import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Relays TCP for one direction of one link between two nodes, and can be paused.
 *
 * <p>Pausing models a firewall that drops packets rather than a process that has died: connections
 * stay open, nothing is refused, and bytes simply stop arriving. A sender finds out only when its
 * deadline passes. Bytes written while the link is paused are held, not discarded, and arrive after
 * {@link #resume()}, which is what TCP retransmission does once a partition heals.
 */
final class LinkProxy implements AutoCloseable {

    private final ServerSocket server;
    private final InetSocketAddress target;
    private final List<Socket> sockets = new CopyOnWriteArrayList<>();
    private final Object gate = new Object();
    private boolean paused;
    private volatile boolean closed;

    LinkProxy(int targetPort) throws IOException {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        this.server = new ServerSocket(0, 50, loopback);
        this.target = new InetSocketAddress(loopback, targetPort);
        Thread.ofPlatform().daemon().name("link-proxy-" + port()).start(this::acceptLoop);
    }

    /** The port a node dials instead of the target's own. */
    int port() {
        return server.getLocalPort();
    }

    void pause() {
        synchronized (gate) {
            paused = true;
        }
    }

    void resume() {
        synchronized (gate) {
            paused = false;
            gate.notifyAll();
        }
    }

    @Override
    public void close() {
        closed = true;
        resume();
        quietly(server);
        sockets.forEach(LinkProxy::quietly);
    }

    private void acceptLoop() {
        while (!closed) {
            Socket in;
            try {
                in = server.accept();
            } catch (IOException e) {
                return;
            }
            try {
                Socket out = new Socket();
                out.connect(target, 1_000);
                sockets.add(in);
                sockets.add(out);
                relay(in, out);
                relay(out, in);
            } catch (IOException e) {
                quietly(in);
            }
        }
    }

    private void relay(Socket from, Socket to) {
        Thread.ofPlatform()
                .daemon()
                .start(
                        () -> {
                            byte[] buffer = new byte[16 * 1024];
                            try (InputStream input = from.getInputStream();
                                    OutputStream output = to.getOutputStream()) {
                                while (true) {
                                    awaitOpen();
                                    int read = input.read(buffer);
                                    if (read < 0) {
                                        return;
                                    }
                                    // Bytes read just before a pause are held too, not delivered.
                                    awaitOpen();
                                    output.write(buffer, 0, read);
                                    output.flush();
                                }
                            } catch (IOException e) {
                                // The other side closed, or the proxy did.
                            } finally {
                                quietly(from);
                                quietly(to);
                            }
                        });
    }

    private void awaitOpen() throws InterruptedIOException {
        synchronized (gate) {
            while (paused && !closed) {
                try {
                    gate.wait();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new InterruptedIOException("interrupted while the link was paused");
                }
            }
        }
    }

    private static void quietly(AutoCloseable closeable) {
        try {
            closeable.close();
        } catch (Exception ignored) {
            // Closing during teardown; there is nothing useful to do with a failure here.
        }
    }
}
