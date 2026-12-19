package io.minilake;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import org.apache.spark.SparkConf;
import org.apache.spark.SparkEnv;
import org.apache.spark.connect.proto.AnalyzePlanRequest;
import org.apache.spark.connect.proto.Command;
import org.apache.spark.connect.proto.ConfigRequest;
import org.apache.spark.connect.proto.ExecutePlanRequest;
import org.apache.spark.connect.proto.KeyValue;
import org.apache.spark.connect.proto.Relation;
import org.apache.spark.connect.proto.WriteStreamOperationStart;
import org.apache.spark.sql.connect.service.SessionHolder;
import org.apache.spark.sql.connect.service.SessionKey;
import org.apache.spark.sql.connect.service.SparkConnectService$;
import org.apache.spark.sql.internal.SQLConf;
import org.sparkproject.connect.google_protos.rpc.Code;
import org.sparkproject.connect.google_protos.rpc.ErrorInfo;
import org.sparkproject.connect.google_protos.rpc.Status;
import org.sparkproject.connect.grpc.ForwardingServerCallListener.SimpleForwardingServerCallListener;
import org.sparkproject.connect.grpc.Metadata;
import org.sparkproject.connect.grpc.ServerCall;
import org.sparkproject.connect.grpc.ServerCallHandler;
import org.sparkproject.connect.grpc.ServerInterceptor;
import org.sparkproject.connect.grpc.StatusRuntimeException;
import org.sparkproject.connect.grpc.protobuf.StatusProto;
import org.sparkproject.connect.protobuf.Any;

/** Sees each request before Spark does: adds new catalogs, and refuses what serverless does not have. */
public class MiniLakeInterceptor implements ServerInterceptor {
  private static volatile boolean failed;

  @Override
  public <Q, R> ServerCall.Listener<Q> interceptCall(
      ServerCall<Q, R> call, Metadata headers, ServerCallHandler<Q, R> next) {
    return new SimpleForwardingServerCallListener<Q>(next.startCall(call, headers)) {
      private boolean refused;

      @Override
      @SuppressWarnings("unchecked")
      public void onMessage(Q message) {
        Object request = message;
        try {
          if (request instanceof ExecutePlanRequest r) {
            addCatalogs(r.getUserContext().getUserId(), r.getSessionId());
            check(r);
          } else if (request instanceof AnalyzePlanRequest r) {
            addCatalogs(r.getUserContext().getUserId(), r.getSessionId());
            check(r);
          } else if (request instanceof ConfigRequest r) {
            request = check(r);
          }
        } catch (UnsupportedOperationException e) {
          refused = true;
          StatusRuntimeException error = error(e);
          call.close(error.getStatus(), error.getTrailers());
          return;
        }
        super.onMessage((Q) request);
      }

      @Override
      public void onHalfClose() {
        if (!refused) {
          super.onHalfClose();
        }
      }
    };
  }

  /** With these details the client raises UnsupportedOperationException, and not an error of the network. */
  private static StatusRuntimeException error(UnsupportedOperationException e) {
    ErrorInfo details =
        ErrorInfo.newBuilder()
            .setDomain("org.apache.spark")
            .setReason(e.getClass().getName())
            .putMetadata("classes", "[\"" + e.getClass().getName() + "\"]")
            .build();
    return StatusProto.toStatusRuntimeException(
        Status.newBuilder()
            .setCode(Code.INTERNAL_VALUE)
            .setMessage(e.getMessage())
            .addDetails(Any.pack(details))
            .build());
  }

  // Catalogs

  /** Tell Spark about new catalogs of MiniLake. On Databricks too, each session sees them at once. */
  private static void addCatalogs(String user, String sessionId) {
    if (MiniLakeApi.URL == null) {
      return;
    }
    JsonNode catalogs;
    try {
      catalogs = MiniLakeApi.get("/api/2.1/unity-catalog/catalogs").path("catalogs");
      failed = false;
    } catch (IOException e) {
      if (!failed) {
        failed = true;
        System.err.println("Cannot read the catalogs of MiniLake: " + e);
      }
      return;
    }
    // A new session copies the settings of the engine. A session that exists has its own.
    SparkConf engine = SparkEnv.get().conf();
    addCatalogs(catalogs, engine::contains, engine::set);
    scala.Option<SessionHolder> session =
        SparkConnectService$.MODULE$.sessionManager().getIsolatedSessionIfPresent(new SessionKey(user, sessionId));
    if (session.isDefined()) {
      SQLConf conf = session.get().session().sessionState().conf();
      addCatalogs(catalogs, conf::contains, conf::setConfString);
    }
  }

  private static synchronized void addCatalogs(
      JsonNode catalogs, Predicate<String> exists, BiConsumer<String, String> set) {
    for (JsonNode catalog : catalogs) {
      String prefix = "spark.sql.catalog." + catalog.path("name").asText();
      if (!exists.test(prefix)) {
        set.accept(prefix + ".uri", MiniLakeApi.URL + "/_minilake/serverless/catalog");
        set.accept(prefix + ".token", MiniLakeApi.token());
        set.accept(prefix + ".deltaRestApi.enabled", "false");
        set.accept(prefix + ".managedRoot", "file://" + System.getenv("MINILAKE_DATA_DIR") + "/managed-tables");
        // The last one: Spark uses the catalog as soon as this setting exists.
        set.accept(prefix, MiniLakeCatalog.class.getName());
      }
    }
  }

  // What serverless does not have. Serverless.check does the same for SQL statements.

  private static void refuse(String feature) {
    throw new UnsupportedOperationException(Serverless.notSupported(feature));
  }

  private static void check(ExecutePlanRequest request) {
    if (!Serverless.STRICT) {
      return;
    }
    check(request.getPlan().getRoot());
    Command command = request.getPlan().getCommand();
    switch (command.getCommandTypeCase()) {
      case WRITE_STREAM_OPERATION_START -> check(command.getWriteStreamOperationStart());
      case CHECKPOINT_COMMAND -> refuse("DataFrame.checkpoint");
      case CREATE_RESOURCE_PROFILE_COMMAND -> refuse("A resource profile");
      case CREATE_DATAFRAME_VIEW -> {
        if (command.getCreateDataframeView().getIsGlobal()) {
          refuse("GLOBAL TEMPORARY VIEW");
        }
      }
      default -> {}
    }
  }

  private static void check(Relation relation) {
    switch (relation.getCatalog().getCatTypeCase()) {
      case CACHE_TABLE -> refuse("CACHE TABLE");
      case UNCACHE_TABLE -> refuse("UNCACHE TABLE");
      case CLEAR_CACHE -> refuse("CLEAR CACHE");
      case REFRESH_TABLE, REFRESH_BY_PATH -> refuse("REFRESH TABLE");
      default -> {}
    }
  }

  /** A stream must end by itself. Without a trigger, it would not. */
  private static void check(WriteStreamOperationStart stream) {
    switch (stream.getTriggerCase()) {
      case AVAILABLE_NOW, ONCE -> {}
      case CONTINUOUS_CHECKPOINT_INTERVAL ->
          throw new UnsupportedOperationException(Serverless.triggerNotSupported("Continuous"));
      case REAL_TIME_BATCH_DURATION ->
          throw new UnsupportedOperationException(Serverless.triggerNotSupported("RealTime"));
      default -> throw new UnsupportedOperationException(Serverless.triggerNotSupported("ProcessingTime"));
    }
  }

  private static void check(AnalyzePlanRequest request) {
    if (Serverless.STRICT && Serverless.VERSION < 5 && (request.hasPersist() || request.hasUnpersist())) {
      refuse("DataFrame.cache and DataFrame.persist (before environment version 5)");
    }
  }

  private static ConfigRequest check(ConfigRequest request) {
    if (!Serverless.STRICT) {
      return request;
    }
    for (String key : request.getOperation().getUnset().getKeysList()) {
      if (!Serverless.isAvailable(key)) {
        throw new UnsupportedOperationException(Serverless.settingNotAvailable(key));
      }
    }
    ConfigRequest.Set set = request.getOperation().getSet();
    ConfigRequest.Set.Builder allowed = set.toBuilder().clearPairs();
    for (KeyValue pair : set.getPairsList()) {
      if (Serverless.isAvailable(pair.getKey())) {
        allowed.addPairs(pair);
      } else if (!set.getSilent()) {
        throw new UnsupportedOperationException(Serverless.settingNotAvailable(pair.getKey()));
      }
    }
    if (allowed.getPairsCount() == set.getPairsCount()) {
      return request;
    }
    // The client sent them while it made the session, and ignores the ones that do not work.
    return request.toBuilder().setOperation(request.getOperation().toBuilder().setSet(allowed)).build();
  }
}
