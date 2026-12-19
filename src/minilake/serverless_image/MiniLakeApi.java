package io.minilake;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/** Calls from the engine to MiniLake, which is always on this machine. */
final class MiniLakeApi {
  static final String URL = System.getenv("MINILAKE_URL");
  static final ObjectMapper JSON = new ObjectMapper();

  private static final HttpClient CLIENT =
      HttpClient.newBuilder()
          .proxy(HttpClient.Builder.NO_PROXY)
          .version(HttpClient.Version.HTTP_1_1)
          .connectTimeout(Duration.ofSeconds(2))
          .build();

  private MiniLakeApi() {}

  static String token() {
    String token = System.getenv("DATABRICKS_TOKEN");
    return token == null || token.isEmpty() ? "minilake" : token;
  }

  static JsonNode get(String path) throws IOException {
    return send(request(path, Duration.ofSeconds(5)).GET().build());
  }

  static JsonNode post(String path, JsonNode body, Duration timeout) throws IOException {
    HttpRequest.BodyPublisher content = HttpRequest.BodyPublishers.ofString(body.toString());
    return send(request(path, timeout).header("Content-Type", "application/json").POST(content).build());
  }

  private static HttpRequest.Builder request(String path, Duration timeout) {
    return HttpRequest.newBuilder(URI.create(URL + path)).timeout(timeout).header("Authorization", "Bearer " + token());
  }

  private static JsonNode send(HttpRequest request) throws IOException {
    try {
      HttpResponse<String> response = CLIENT.send(request, HttpResponse.BodyHandlers.ofString());
      JsonNode body = JSON.readTree(response.body());
      if (response.statusCode() >= 400) {
        throw new IOException(body.path("message").asText("HTTP status " + response.statusCode()));
      }
      return body;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("The request was interrupted", e);
    }
  }
}
