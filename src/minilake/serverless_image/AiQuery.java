package io.minilake;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.catalyst.expressions.Cast;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.expressions.JsonToStructs;
import org.apache.spark.sql.catalyst.expressions.Literal;
import org.apache.spark.sql.catalyst.expressions.NamedArgumentExpression;
import org.apache.spark.sql.catalyst.expressions.StructsToJson;
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.MapType;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.unsafe.types.UTF8String;
import scala.Option;
import scala.collection.immutable.Seq;
import scala.jdk.javaapi.CollectionConverters;

/**
 * `ai_query(endpoint, request)`, as on Databricks. MiniLake sends the request to the model server
 * that the user set with MINILAKE_AI_URL.
 */
public final class AiQuery {
  private static final List<String> PARAMETERS =
      List.of("endpoint", "request", "returnType", "failOnError", "modelParameters", "responseFormat");
  private static final Duration TIMEOUT = Duration.ofMinutes(10);

  private AiQuery() {}

  /** The expression for a call. `ai_query` is not deterministic, so Spark runs it once for each row. */
  static Expression build(Seq<Expression> children) {
    Map<String, Expression> arguments = arguments(CollectionConverters.asJava(children));
    if (!arguments.containsKey("endpoint") || !arguments.containsKey("request")) {
      throw new IllegalArgumentException("ai_query needs an endpoint and a request.");
    }
    boolean fails = !Boolean.FALSE.equals(constant(arguments, "failOnError"));
    Object type = constant(arguments, "returnType");
    DataType returnType = type == null ? DataTypes.StringType : DataType.fromDDL(type.toString());
    Object format = constant(arguments, "responseFormat");
    Expression call =
        invoke(
            fails ? "call" : "callWithError",
            arguments.get("endpoint"),
            json(arguments.get("request")),
            json(arguments.getOrDefault("modelParameters", text("{}"))),
            text(format == null ? "" : format.toString()));
    if (!fails) {
      StructType result = new StructType().add("response", returnType).add("errorMessage", DataTypes.StringType);
      return new JsonToStructs(result, emptyMap(), call, Option.empty(), false);
    }
    if (returnType instanceof StructType || returnType instanceof ArrayType || returnType instanceof MapType) {
      return new JsonToStructs(returnType, emptyMap(), call, Option.empty(), false);
    }
    return returnType.equals(DataTypes.StringType) ? call : new Cast(call, returnType, Option.empty());
  }

  private static Map<String, Expression> arguments(List<Expression> children) {
    Map<String, Expression> arguments = new HashMap<>();
    for (int i = 0; i < children.size(); i++) {
      Expression child = children.get(i);
      String name = i < PARAMETERS.size() ? PARAMETERS.get(i) : "argument " + (i + 1);
      if (child instanceof NamedArgumentExpression named) {
        name = PARAMETERS.stream().filter(named.key()::equalsIgnoreCase).findFirst().orElse(named.key());
        child = named.value();
      }
      if (!PARAMETERS.contains(name)) {
        throw new IllegalArgumentException("ai_query in MiniLake does not support the parameter '" + name + "'.");
      }
      arguments.put(name, child);
    }
    return arguments;
  }

  private static Object constant(Map<String, Expression> arguments, String name) {
    Expression argument = arguments.get(name);
    if (argument == null) {
      return null;
    }
    if (!argument.foldable()) {
      throw new IllegalArgumentException("The parameter '" + name + "' of ai_query must be a constant.");
    }
    return argument.eval(null);
  }

  private static Expression text(String value) {
    return Literal.create(value, DataTypes.StringType);
  }

  /** Text stays text. Other values become JSON. */
  private static Expression json(Expression value) {
    DataType type = value.dataType();
    if (type instanceof StructType || type instanceof ArrayType || type instanceof MapType) {
      return new StructsToJson(value);
    }
    return type.equals(DataTypes.StringType) ? value : new Cast(value, DataTypes.StringType, Option.empty());
  }

  private static Expression invoke(String method, Expression... arguments) {
    return new StaticInvoke(
        AiQuery.class, DataTypes.StringType, method, seq(List.of(arguments)), seq(List.of()), true, true, false, Option.empty());
  }

  private static <T> Seq<T> seq(List<T> values) {
    return CollectionConverters.asScala(values).toSeq();
  }

  private static scala.collection.immutable.Map<String, String> emptyMap() {
    return scala.collection.immutable.Map$.MODULE$.empty();
  }

  // Spark calls these for each row.

  public static UTF8String call(UTF8String endpoint, UTF8String request, UTF8String parameters, UTF8String format) {
    JsonNode answer = send(endpoint, request, parameters, format);
    if (answer.hasNonNull("error")) {
      throw new IllegalStateException("[AI_FUNCTION_HTTP_REQUEST_ERROR] " + answer.get("error").asText());
    }
    return UTF8String.fromString(answer.path("response").asText());
  }

  public static UTF8String callWithError(
      UTF8String endpoint, UTF8String request, UTF8String parameters, UTF8String format) {
    JsonNode answer = send(endpoint, request, parameters, format);
    ObjectNode result = MiniLakeApi.JSON.createObjectNode();
    result.set("errorMessage", answer.get("error"));
    // The text of a JSON value stays JSON, so that it can have the type that the user wants.
    String response = answer.path("response").asText();
    try {
      JsonNode value = MiniLakeApi.JSON.readTree(response);
      result.set("response", value.isMissingNode() ? answer.get("response") : value);
    } catch (JsonProcessingException e) {
      result.set("response", answer.get("response"));
    }
    return UTF8String.fromString(result.toString());
  }

  private static JsonNode send(UTF8String endpoint, UTF8String request, UTF8String parameters, UTF8String format) {
    if (MiniLakeApi.URL == null) {
      throw new IllegalStateException("ai_query needs MiniLake, and this engine runs without it.");
    }
    ObjectNode body = MiniLakeApi.JSON.createObjectNode();
    body.put("endpoint", endpoint.toString());
    body.put("request", request.toString());
    body.put("response_format", format.toString());
    try {
      body.set("model_parameters", MiniLakeApi.JSON.readTree(parameters.toString()));
      return MiniLakeApi.post("/_minilake/ai/query", body, TIMEOUT);
    } catch (IOException e) {
      throw new IllegalStateException("ai_query: " + e.getMessage(), e);
    }
  }
}
