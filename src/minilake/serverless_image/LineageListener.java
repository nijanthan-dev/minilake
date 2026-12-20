package io.minilake;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerApplicationEnd;
import org.apache.spark.scheduler.SparkListenerEvent;
import org.apache.spark.sql.catalyst.TableIdentifier;
import org.apache.spark.sql.catalyst.analysis.ResolvedIdentifier;
import org.apache.spark.sql.catalyst.catalog.CatalogTable;
import org.apache.spark.sql.catalyst.expressions.Alias;
import org.apache.spark.sql.catalyst.expressions.Attribute;
import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression;
import org.apache.spark.sql.catalyst.plans.logical.Command;
import org.apache.spark.sql.catalyst.plans.logical.CommandResult;
import org.apache.spark.sql.catalyst.plans.logical.Generate;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.catalyst.plans.logical.Union;
import org.apache.spark.sql.catalyst.plans.logical.V2CreateTableAsSelectPlan;
import org.apache.spark.sql.catalyst.plans.logical.V2WriteCommand;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.delta.commands.CreateDeltaTableCommand;
import org.apache.spark.sql.delta.commands.MergeIntoCommand;
import org.apache.spark.sql.execution.LogicalRDD;
import org.apache.spark.sql.execution.QueryExecution;
import org.apache.spark.sql.execution.datasources.HadoopFsRelation;
import org.apache.spark.sql.execution.datasources.InsertIntoHadoopFsRelationCommand;
import org.apache.spark.sql.execution.datasources.LogicalRelation;
import org.apache.spark.sql.execution.datasources.SaveIntoDataSourceCommand;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation;
import org.apache.spark.sql.execution.streaming.runtime.IncrementalExecution;
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd;
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart;
import org.apache.spark.sql.streaming.StreamingQueryListener;
import scala.Option;
import scala.jdk.javaapi.CollectionConverters;

/**
 * Tells MiniLake which tables and columns each query reads and writes, for the data lineage.
 *
 * <p>It looks at the analyzed plan, where Spark knows every table and where each column comes from.
 * A problem here must never change the result of a query, so every error ends in the log.
 */
public class LineageListener extends SparkListener {
  private static final boolean DEBUG = "1".equals(System.getenv("MINILAKE_LINEAGE_DEBUG"));
  private static final Pattern SINK = Pattern.compile("^\\w+\\[(.+)\\]$");

  /** A table, or a folder. Only one of the two is set. */
  record Place(String table, String path) {}

  record Source(Place place, String column) {}

  record Flow(Set<Place> sources, Place target, Map<String, Set<Source>> columns) {}

  /**
   * Stands for the rows of a micro-batch that `foreachBatch` got. Its plan does not say where they come from. The
   * columns keep the ids of the stream, so a source column of this place is an id.
   */
  private static final Place BATCH = new Place(null, null);

  private final ExecutorService sender =
      Executors.newSingleThreadExecutor(
          task -> {
            Thread thread = new Thread(task, "minilake-lineage");
            thread.setDaemon(true);
            return thread;
          });
  private final Map<Long, Long> roots = new HashMap<>(); // a query inside of another one -> that one
  private final Map<Long, List<Flow>> inside = new HashMap<>();
  private final Deque<Flow> ofBatches = new ArrayDeque<>(); // writes that wait for the end of their micro-batch
  private final Map<UUID, Flow> streams = new HashMap<>(); // the last batch of each stream
  private final Map<UUID, Flow> sentStreams = new HashMap<>();

  @Override
  public void onOtherEvent(SparkListenerEvent event) {
    try {
      if (event instanceof SparkListenerSQLExecutionStart start) {
        long root = start.rootExecutionId().isDefined() ? (Long) start.rootExecutionId().get() : start.executionId();
        if (root != start.executionId()) {
          roots.put(start.executionId(), root);
        }
      } else if (event instanceof SparkListenerSQLExecutionEnd end) {
        ended(end);
      } else if (event instanceof StreamingQueryListener.QueryProgressEvent progress) {
        progressed(progress.progress().runId(), progress.progress().sink().description());
      } else if (event instanceof StreamingQueryListener.QueryTerminatedEvent stopped) {
        streams.remove(stopped.runId());
        sentStreams.remove(stopped.runId());
      }
    } catch (Exception | LinkageError e) {
      System.err.println("MiniLake found no lineage for a query: " + e);
      if (DEBUG) {
        e.printStackTrace();
      }
    }
  }

  private void ended(SparkListenerSQLExecutionEnd end) {
    Long root = roots.remove(end.executionId());
    List<Flow> children = inside.remove(end.executionId());
    QueryExecution query = end.qe();
    if (query == null || end.executionFailure().isDefined() || end.errorMessage().exists(m -> !m.isEmpty())) {
      return;
    }
    Flow flow = flowOf(query.analyzed());
    if (DEBUG) {
      System.err.println("LINEAGE " + end.executionId() + " in " + root + " " + query.getClass().getSimpleName());
      System.err.println(query.analyzed().getClass().getName() + "\n" + query.analyzed() + "\n=> " + flow);
    }
    if (root != null) {
      if (flow.target() != null) {
        inside.computeIfAbsent(root, key -> new ArrayList<>()).add(flow);
      }
      return;
    }
    if (query instanceof IncrementalExecution batch) {
      streams.put(batch.runId(), flow);
      endBatch(query.analyzed(), flow);
    } else if (flow.target() != null || children == null) {
      send(flow);
      return;
    }
    for (Flow child : children == null ? List.<Flow>of() : children) {
      send(child);
    }
  }

  /** Send what `foreachBatch` wrote with the rows of this batch. Only now the batch says where they come from. */
  private void endBatch(LogicalPlan plan, Flow batch) {
    Map<String, Set<Source>> byId = new HashMap<>();
    for (Attribute column : list(plan.output())) {
      byId.put(String.valueOf(column.exprId().id()), batch.columns().getOrDefault(column.name(), Set.of()));
    }
    for (Flow write : List.copyOf(ofBatches)) {
      Map<String, Set<Source>> columns = new HashMap<>();
      boolean isOfThis = false;
      for (Map.Entry<String, Set<Source>> column : write.columns().entrySet()) {
        for (Source source : column.getValue()) {
          if (source.place() == BATCH && byId.containsKey(source.column())) {
            isOfThis = true;
            add(columns, column.getKey(), byId.get(source.column()));
          }
        }
      }
      if (isOfThis) {
        ofBatches.remove(write);
        send(new Flow(batch.sources(), write.target(), columns));
      }
    }
  }

  /** The plan of a batch has no target. The progress of the stream names it. */
  private void progressed(UUID run, String sink) {
    Flow flow = streams.get(run);
    Matcher match = SINK.matcher(sink);
    if (flow == null || flow.sources().isEmpty() || !match.matches() || !match.group(1).contains("/")) {
      return;
    }
    Flow complete = new Flow(flow.sources(), new Place(null, match.group(1)), flow.columns());
    if (!complete.equals(sentStreams.put(run, complete))) { // each batch reads the same, so once is enough
      send(complete);
    }
  }

  // The plan

  private static Flow flowOf(LogicalPlan plan) {
    while (plan instanceof CommandResult result) {
      plan = result.commandLogicalPlan();
    }
    Place target = null;
    LogicalPlan query = plan;
    List<String> names = null;
    if (plan instanceof V2WriteCommand write) {
      target = write.table() instanceof LogicalPlan table ? placeOf(table) : null;
      query = write.query();
      names = names(((LogicalPlan) write.table()).output());
    } else if (plan instanceof V2CreateTableAsSelectPlan create) {
      target = create.name() instanceof ResolvedIdentifier name ? table(name.catalog().name(), name.identifier()) : null;
      query = create.query();
    } else if (plan instanceof MergeIntoCommand merge) {
      return merged(merge);
    } else if (plan instanceof CreateDeltaTableCommand create) {
      target = placeOf(create.table());
      query = create.query().isDefined() ? create.query().get() : null;
    } else if (plan instanceof InsertIntoHadoopFsRelationCommand insert) {
      target =
          insert.catalogTable().isDefined()
              ? placeOf(insert.catalogTable().get())
              : new Place(null, insert.outputPath().toString());
      query = insert.query();
    } else if (plan instanceof SaveIntoDataSourceCommand save) {
      Option<String> path = save.options().get("path");
      target = path.isDefined() ? new Place(null, path.get()) : null;
      query = save.query();
    } else if (plan instanceof Command) {
      query = null;
    }
    if (query == null) {
      return new Flow(Set.of(), target, Map.of());
    }
    Map<ExprId, Set<Source>> origins = new HashMap<>();
    Set<Place> sources = new LinkedHashSet<>();
    follow(query, origins, sources);
    Map<String, Set<Source>> columns = new HashMap<>();
    List<Attribute> output = list(query.output());
    for (int i = 0; i < output.size(); i++) {
      String name = names != null && i < names.size() ? names.get(i) : output.get(i).name();
      add(columns, name, origins.get(output.get(i).exprId()));
    }
    return new Flow(sources, target, columns);
  }

  private static Flow merged(MergeIntoCommand merge) {
    Map<ExprId, Set<Source>> origins = new HashMap<>();
    Set<Place> sources = new LinkedHashSet<>();
    follow(merge.source(), origins, sources);
    Map<String, Set<Source>> columns = new HashMap<>();
    List<org.apache.spark.sql.catalyst.plans.logical.DeltaMergeIntoClause> clauses = new ArrayList<>();
    clauses.addAll(list(merge.matchedClauses()));
    clauses.addAll(list(merge.notMatchedClauses()));
    clauses.addAll(list(merge.notMatchedBySourceClauses()));
    for (var clause : clauses) {
      for (Expression action : list(clause.actions())) {
        if (action instanceof org.apache.spark.sql.catalyst.plans.logical.DeltaMergeAction set) {
          add(columns, String.join(".", list(set.targetColNameParts())), origins(set.expr(), origins, sources));
        }
      }
    }
    return new Flow(sources, placeOf(merge.target()), columns);
  }

  /** Fill `origins` with the source columns behind each column of a plan, from the tables upwards. */
  private static void follow(LogicalPlan plan, Map<ExprId, Set<Source>> origins, Set<Place> sources) {
    for (LogicalPlan child : list(plan.children())) {
      follow(child, origins, sources);
    }
    Place place = placeOf(plan);
    if (place != null) {
      sources.add(place);
      for (Attribute column : list(plan.output())) {
        origins.put(column.exprId(), Set.of(new Source(place, column.name())));
      }
      return;
    }
    if (plan instanceof LogicalRDD rows) {
      for (Attribute column : list(rows.output())) {
        origins.put(column.exprId(), Set.of(new Source(BATCH, String.valueOf(column.exprId().id()))));
      }
      return;
    }
    if (plan instanceof Union union) {
      List<Attribute> output = list(union.output());
      for (LogicalPlan child : list(union.children())) {
        List<Attribute> part = list(child.output());
        for (int i = 0; i < output.size() && i < part.size(); i++) {
          add(origins, output.get(i).exprId(), origins.get(part.get(i).exprId()));
        }
      }
      return;
    }
    if (plan instanceof Generate generate) {
      Set<Source> found = origins((Expression) generate.generator(), origins, sources);
      for (Attribute column : list(generate.generatorOutput())) {
        add(origins, column.exprId(), found);
      }
    }
    for (Expression expression : list(plan.expressions())) {
      name(expression, origins, sources);
    }
  }

  private static void name(Expression expression, Map<ExprId, Set<Source>> origins, Set<Place> sources) {
    if (expression instanceof Alias alias) {
      add(origins, alias.exprId(), origins(alias.child(), origins, sources));
      return;
    }
    if (expression instanceof SubqueryExpression) {
      origins(expression, origins, sources);
    }
    for (Expression child : list(expression.children())) {
      name(child, origins, sources);
    }
  }

  /** The source columns that an expression uses. A subquery in it adds its tables to `sources`. */
  private static Set<Source> origins(Expression expression, Map<ExprId, Set<Source>> known, Set<Place> sources) {
    Set<Source> found = new LinkedHashSet<>();
    if (expression instanceof Attribute attribute) {
      found.addAll(known.getOrDefault(attribute.exprId(), Set.of()));
    } else if (expression instanceof SubqueryExpression subquery) {
      LogicalPlan plan = (LogicalPlan) subquery.plan();
      follow(plan, known, sources);
      for (Attribute column : list(plan.output())) {
        found.addAll(known.getOrDefault(column.exprId(), Set.of()));
      }
      return found;
    }
    for (Expression child : list(expression.children())) {
      found.addAll(origins(child, known, sources));
    }
    return found;
  }

  private static Place placeOf(LogicalPlan plan) {
    while (plan instanceof org.apache.spark.sql.catalyst.plans.logical.SubqueryAlias alias) {
      plan = alias.child();
    }
    if (plan instanceof DataSourceV2Relation relation) {
      return relation.catalog().isDefined() && relation.identifier().isDefined()
          ? table(relation.catalog().get().name(), relation.identifier().get())
          : null;
    }
    if (plan instanceof LogicalRelation relation) {
      if (relation.catalogTable().isDefined()) {
        return placeOf(relation.catalogTable().get());
      }
      if (relation.relation() instanceof HadoopFsRelation files) {
        var paths = list(files.location().rootPaths());
        String path = paths.isEmpty() ? "" : paths.get(0).toString();
        return path.isEmpty() || path.contains("/_delta_log") ? null : new Place(null, path);
      }
    }
    return null;
  }

  private static Place placeOf(CatalogTable table) {
    TableIdentifier name = table.identifier();
    if (name.catalog().isDefined() && name.database().isDefined() && !name.catalog().get().equals("spark_catalog")) {
      return new Place(String.join(".", name.catalog().get(), name.database().get(), name.table()), null);
    }
    Option<java.net.URI> location = table.storage().locationUri();
    return location.isDefined() ? new Place(null, location.get().toString()) : null;
  }

  private static Place table(String catalog, Identifier name) {
    if (name.namespace().length == 0 || name.name().contains("/")) {
      return name.name().contains("/") ? new Place(null, name.name()) : null;
    }
    return new Place(String.join(".", catalog, String.join(".", name.namespace()), name.name()), null);
  }

  private static List<String> names(scala.collection.immutable.Seq<Attribute> columns) {
    return list(columns).stream().map(Attribute::name).toList();
  }

  private static <K> void add(Map<K, Set<Source>> to, K key, Collection<Source> found) {
    if (found != null && !found.isEmpty()) {
      Set<Source> all = new LinkedHashSet<>(to.getOrDefault(key, Set.of()));
      all.addAll(found);
      to.put(key, all);
    }
  }

  private static <T> List<T> list(scala.collection.Seq<T> items) {
    return CollectionConverters.asJava(items);
  }

  // The report

  private void send(Flow found) {
    Map<String, Set<Source>> known = new HashMap<>();
    found.columns().forEach((name, from) -> add(known, name, from.stream().filter(s -> s.place() != BATCH).toList()));
    if (found.target() != null && !known.equals(found.columns())) {
      ofBatches.add(found);
      if (ofBatches.size() > 100) {
        ofBatches.remove();
      }
    }
    Flow flow = new Flow(found.sources(), found.target(), known);
    if (flow.sources().isEmpty() || MiniLakeApi.URL == null) {
      return;
    }
    JsonNode body = body(flow);
    sender.execute(
        () -> {
          try {
            MiniLakeApi.post("/_minilake/lineage", body, Duration.ofSeconds(10));
          } catch (IOException | RuntimeException e) {
            System.err.println("MiniLake did not take the lineage of a query: " + e.getMessage());
          }
        });
  }

  private static JsonNode body(Flow flow) {
    ObjectNode body = MiniLakeApi.JSON.createObjectNode();
    try {
      String origin = System.getenv("MINILAKE_LINEAGE_ORIGIN");
      body.set("origin", MiniLakeApi.JSON.readTree(origin == null ? "null" : origin));
    } catch (IOException e) {
      body.putNull("origin");
    }
    ObjectNode entry = body.putArray("flows").addObject();
    List<Place> sources = List.copyOf(flow.sources());
    ArrayNode places = entry.putArray("sources");
    sources.forEach(place -> places.add(json(place)));
    if (flow.target() != null) {
      entry.set("target", json(flow.target()));
    }
    ArrayNode columns = entry.putArray("columns");
    flow.columns()
        .forEach(
            (name, found) ->
                found.forEach(
                    source -> columns.addArray().add(sources.indexOf(source.place())).add(source.column()).add(name)));
    return body;
  }

  private static ObjectNode json(Place place) {
    ObjectNode node = MiniLakeApi.JSON.createObjectNode();
    return place.table() != null ? node.put("name", place.table()) : node.put("path", place.path());
  }

  /** Send the last reports before the engine stops. */
  @Override
  public void onApplicationEnd(SparkListenerApplicationEnd end) {
    sender.shutdown();
    try {
      sender.awaitTermination(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
