package com.example.ftp.e2e;

import static org.awaitility.Awaitility.await;

import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * One of our Spring Boot applications running as a real OS process ({@code java -jar *-exec.jar}).
 * Output goes to {@code target/e2e-logs/<name>.log}.
 *
 * <ul>
 *   <li>{@link #stop()} sends SIGTERM: a graceful shutdown. The consumer leaves its group at once.</li>
 *   <li>{@link #kill()} sends SIGKILL: a crash. No cleanup; the broker detects it only after the session timeout.</li>
 * </ul>
 */
final class AppProcess {

    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private final String name;
    private final Path jar;
    private final List<String> args;
    private final int port;
    private Process process;

    AppProcess(String name, String jarProperty, List<String> args) {
        this.name = name;
        this.jar = Path.of(System.getProperty(jarProperty, "missing-" + jarProperty));
        this.port = freePort();
        this.args = new ArrayList<>(args);
        this.args.add("--server.port=" + port);
    }

    int port() {
        return port;
    }

    String baseUrl() {
        return "http://localhost:" + port;
    }

    Path logFile() {
        return Path.of(System.getProperty("e2e.logs", "target/e2e-logs"), name + ".log");
    }

    /** Starts the process (appending to its log) and waits until /actuator/health reports UP. */
    AppProcess start() {
        if (!Files.exists(jar)) {
            throw new IllegalStateException("Executable jar not found: " + jar + " (run mvn package first)");
        }
        try {
            Files.createDirectories(logFile().getParent());
            List<String> command = new ArrayList<>(List.of(javaBinary(), "-Xmx256m", "-jar", jar.toString()));
            command.addAll(args);
            process = new ProcessBuilder(command)
                    .redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.appendTo(logFile().toFile()))
                    .start();
        } catch (IOException e) {
            throw new IllegalStateException("Could not start " + name, e);
        }
        await("%s healthy (log: %s)".formatted(name, logFile()))
                .atMost(Duration.ofSeconds(90))
                .pollInterval(Duration.ofMillis(500))
                .until(() -> {
                    if (!process.isAlive()) {
                        throw new IllegalStateException(name + " exited early; see " + logFile());
                    }
                    return healthUp();
                });
        return this;
    }

    void stop() {
        terminate(false);
    }

    void kill() {
        terminate(true);
    }

    private void terminate(boolean forcibly) {
        if (process == null || !process.isAlive()) {
            return;
        }
        if (forcibly) {
            process.destroyForcibly();
        } else {
            process.destroy();
        }
        try {
            if (!process.waitFor(30, TimeUnit.SECONDS)) {
                process.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private boolean healthUp() {
        try {
            HttpResponse<String> r = HTTP.send(HttpRequest.newBuilder(URI.create(baseUrl() + "/actuator/health"))
                    .timeout(Duration.ofSeconds(2)).GET().build(), HttpResponse.BodyHandlers.ofString());
            return r.statusCode() == 200 && r.body().contains("\"UP\"");
        } catch (IOException e) {
            return false; // not listening yet
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static String javaBinary() {
        return System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
    }

    private static int freePort() {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
