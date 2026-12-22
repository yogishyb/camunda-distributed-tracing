package com.yogish.camunda.mailnotification.service;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.mail.javamail.JavaMailSenderImpl;

import static org.junit.jupiter.api.Assertions.*;

class SmtpConnectionTest {
    @Test
    @Timeout(20)
    void concurrentJobsUseOneLoginAndSeparateEnvelopes() throws Exception {
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             var pool = Executors.newFixedThreadPool(17)) {
            server.setSoTimeout(5000);
            Future<Set<String>> recipients = pool.submit(() -> receive(server));
            JavaMailSenderImpl sender = new JavaMailSenderImpl();
            sender.setHost(server.getInetAddress().getHostAddress());
            sender.setPort(server.getLocalPort());
            sender.setUsername("sender@example.org");
            sender.setPassword("local-test");
            sender.getJavaMailProperties().setProperty("mail.smtp.auth", "true");
            sender.getJavaMailProperties().setProperty("mail.smtp.connectiontimeout", "2000");
            sender.getJavaMailProperties().setProperty("mail.smtp.timeout", "5000");
            sender.getJavaMailProperties().setProperty("mail.smtp.localhost", "localhost");
            EmailService service = new EmailService(sender, Duration.ofMinutes(15));
            try {
                var jobs = IntStream.range(0, 16).mapToObj(i -> pool.submit(() ->
                        service.sendEmail("user" + i + "@example.org", "Test", "<p>hello</p>"))).toList();
                for (var job : jobs) {
                    job.get();
                }
            } finally {
                service.close();
            }
            assertEquals(16, recipients.get().size());
        }
    }

    // Minimal loopback SMTP peer. No delivery, external credentials or Camunda worker.
    private Set<String> receive(ServerSocket server) throws Exception {
        try (var socket = server.accept();
             var input = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
             var output = new PrintWriter(socket.getOutputStream(), true, StandardCharsets.US_ASCII)) {
            server.close(); // Detect an unexpected second connection immediately.
            socket.setSoTimeout(5000);
            Set<String> recipients = new HashSet<>();
            int logins = 0;
            int messages = 0;
            output.print("220 localhost ready\r\n");
            output.flush();
            while (true) {
                String command = input.readLine();
                assertNotNull(command);
                String reply = switch (command.split(" ", 2)[0]) {
                    case "EHLO" -> "250-localhost\r\n250 AUTH PLAIN";
                    case "AUTH" -> {
                        assertEquals(1, ++logins);
                        yield "235 Authenticated";
                    }
                    case "MAIL", "NOOP", "RSET" -> "250 OK";
                    case "RCPT" -> {
                        assertEquals(1, logins);
                        assertTrue(recipients.add(command));
                        yield "250 OK";
                    }
                    case "DATA" -> {
                        output.print("354 Send message\r\n");
                        output.flush();
                        String line;
                        while ((line = input.readLine()) != null && !line.equals(".")) {
                            // Consume this message up to the SMTP terminator.
                        }
                        assertNotNull(line);
                        messages++;
                        yield "250 Accepted";
                    }
                    case "QUIT" -> "221 Bye";
                    default -> throw new AssertionError("Unexpected SMTP command");
                };
                output.print(reply + "\r\n");
                output.flush();
                if (command.equals("QUIT")) {
                    assertEquals(16, messages);
                    return recipients;
                }
            }
        }
    }
}
